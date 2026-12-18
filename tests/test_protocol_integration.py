"""Discovery protocol, end to end (Phase 3 integration): code ladders inside ``run_discovery``
(at the start of a run, counted in the report, PROPOSED in either verify_mode, deduplicated
against the LLM's identical proposal), verified on demand with verdict-template reuse like any
PROPOSED relationship, and a code ladder that the rules check suspended comes back PROPOSED when
its family still holds (a person's hold never). Offline: FakeBackend only."""

from __future__ import annotations

import json
import re
from dataclasses import replace

import pytest
from typer.testing import CliRunner

import apab.cli as cli
import apab.discovery.ladders as ladders_mod
from apab.config import Settings
from apab.discovery.ladders import SOURCE, build_code_ladders
from apab.discovery.llm import ClaudeCLIBackend, FakeBackend
from apab.discovery.pipeline import AUTOMATION, RULES_CHANGE, TEMPLATE_KEY, TEMPLATE_OF, run_discovery
from apab.discovery.verify import verify_relationships
from apab.models import Event, Market, RelationshipKind, RelationshipStatus
from apab.storage.db import Database

ST = RelationshipStatus

RULES = ("This market will resolve to \"Yes\" if Bitcoin trades at or above $100,000 on Binance at any time "
         "between {start} and {deadline}, 11:59 PM ET. Otherwise, the market will resolve to \"No\".")
# Two weekly events of one series: each holds a two-deadline ladder with its own window start, so
# the two weeks are two families (they differ in two values) with one template key.
WEEKS = {
    "w1": ("November 10, 2099", "2099-11-08T10:00:00Z",
           (("November 12, 2099", "2099-11-13T04:59:00Z"), ("November 14, 2099", "2099-11-15T04:59:00Z"))),
    "w2": ("November 17, 2099", "2099-11-15T10:00:00Z",
           (("November 19, 2099", "2099-11-20T04:59:00Z"), ("November 21, 2099", "2099-11-22T04:59:00Z"))),
}


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "protocol.db")
    yield d
    d.close()


def settings(**kw) -> Settings:
    s = Settings()
    s.discovery.min_event_liquidity_usd = 1e15  # intra-event groups only
    s.discovery.proposer_runs = 1
    s.discovery.template_audit_share = 0.0
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def mk(cid: str, event: str, start: str, deadline: str, end: str, created: str) -> Market:
    return Market(condition_id=cid, question=f"Will Bitcoin hit $100,000 by {deadline}?", yes_token_id=f"{cid}y",
                  no_token_id=f"{cid}n", event_id=event, event_title="Bitcoin hits $100k by ...?",
                  description=RULES.format(start=start, deadline=deadline), end_date=end, created_at=created,
                  market_id=f"g{cid}")


def catalog(db: Database, weeks=("w1", "w2")) -> None:
    for n, eid in enumerate(weeks):
        start, created, ((d1, e1), (d2, e2)) = WEEKS[eid]
        ms = [mk(f"{eid}a", eid, start, d1, e1, created), mk(f"{eid}b", eid, start, d2, e2, created)]
        db.upsert_events([Event(eid, eid, "Bitcoin hits $100k by ...?", description="Binance BTC/USDT.",
                                market_condition_ids=tuple(m.condition_id for m in ms), liquidity=1e6 / (n + 1))])
        db.upsert_markets(ms)


def by_deadline(system, prompt, schema):
    """The LLM proposer: the same chain the code ladder of the group's event is."""
    found = re.findall(r"### (M\d+)\nquestion: Will Bitcoin hit \$100,000 by November (\d+), 2099\?", prompt)
    found.sort(key=lambda f: int(f[1]))
    return {"relationships": [{"title": "earlier implies later", "markets": [
        {"ref": found[0][0], "alias": "EARLY"}, {"ref": found[1][0], "alias": "LATE"}],
        "constraints": ["EARLY -> LATE"], "reasoning": "r", "edge_cases": [], "risks": [], "confidence": "high"}],
        "notes": ""}


def nothing(system, prompt, schema):
    return {"relationships": [], "notes": ""}


def verdict(v="valid", confidence="high"):
    return {"verdict": v, "counterexample": "" if v == "valid" else "a world", "issues": [],
            "suggested_constraints": [], "confidence": confidence, "failure_category": "none" if v == "valid" else "other"}


def ladders(db: Database) -> dict[str, object]:
    """Stored code ladders by event id."""
    return {r.markets[0].condition_id[:2]: r for r in db.list_relationships() if r.source == SOURCE}


def verify_calls(be: FakeBackend) -> list[dict]:
    return [c for c in be.calls if c["purpose"] == "verify"]


# ====================================================================== run_discovery


async def test_a_run_saves_code_ladders_first_and_the_llm_duplicate_is_skipped(db):
    catalog(db)
    be = FakeBackend({"propose": by_deadline})
    rep = await run_discovery(db, settings(), be)
    assert rep.ladder_families == 2 and rep.ladders_saved == 2 and rep.ladders_check_failed == 0
    assert rep.ladder_duplicates == 0 and rep.ladders_reproposed == 0 and rep.errors == []
    found = ladders(db)
    assert sorted(found) == ["w1", "w2"] and sorted(rep.ladder_ids) == sorted(r.id for r in found.values())
    for rel in found.values():
        assert rel.status is ST.PROPOSED and rel.kind is RelationshipKind.INTRA_EVENT
        assert rel.verification["ladder"]["direction"] == "by"
    # the LLM proposed the identical chains: same ids, skipped as duplicates (never saved twice)
    assert rep.groups_examined == 2 and rep.duplicates == 2 and rep.proposed == 0 and rep.pending == 0
    assert len(db.list_relationships()) == 2
    # a second run: nothing new
    rep2 = await run_discovery(db, settings(), FakeBackend({"propose": by_deadline}))
    assert rep2.ladders_saved == 0 and rep2.ladder_duplicates == 2 and rep2.ladders_held == 0


async def test_code_ladders_off_leaves_the_chains_to_the_llm(db):
    catalog(db)
    rep = await run_discovery(db, settings(code_ladders=False), FakeBackend({"propose": by_deadline}))
    assert rep.ladder_families == 0 and rep.ladders_saved == 0 and ladders(db) == {}
    assert rep.pending == 2 and all(r.source.startswith("llm:") for r in db.list_relationships())


async def test_code_ladders_are_saved_proposed_even_inline_and_cost_no_call(db):
    catalog(db)
    be = FakeBackend({"propose": nothing})
    rep = await run_discovery(db, settings(verify_mode="inline"), be)
    assert rep.ladders_saved == 2 and verify_calls(be) == []
    assert {r.status for r in ladders(db).values()} == {ST.PROPOSED}


async def test_code_ladders_run_even_when_no_group_is_analysed(db):
    catalog(db)
    be = FakeBackend({"propose": nothing})
    rep = await run_discovery(db, settings(), be, max_groups=0)
    assert rep.ladders_saved == 2 and be.calls == [] and rep.groups_examined == 0


async def test_a_code_ladder_failure_is_reported_and_the_run_goes_on(db, monkeypatch):
    catalog(db)

    def boom(*_a, **_k):
        raise RuntimeError("ladder bug")

    monkeypatch.setattr(ladders_mod, "build_code_ladders", boom)
    rep = await run_discovery(db, settings(), FakeBackend({"propose": by_deadline}))
    assert any("code ladders failed (RuntimeError: ladder bug)" in e for e in rep.errors)
    assert rep.groups_examined == 2 and rep.pending == 2  # the LLM proposers still ran


# ====================================================================== verification on demand + templates


async def test_code_ladders_are_verified_on_demand_with_template_reuse(db):
    catalog(db)
    await run_discovery(db, settings(), FakeBackend({"propose": nothing}))
    found = ladders(db)
    be = FakeBackend({"verify": [verdict(), verdict()]})
    rep = await verify_relationships(db, settings(approval_mode="auto_all"), be, include_all=True)
    # w1 (the more liquid event) for real, w2 reuses its verdict: one weekly series, one template key
    assert rep.verified == 2 and rep.template_reused == 1 and len(verify_calls(be)) == 2
    first, second = db.get_relationship(found["w1"].id), db.get_relationship(found["w2"].id)
    assert first.verification[TEMPLATE_KEY] == second.verification[TEMPLATE_KEY]
    assert first.status is ST.ACTIVE and first.source == SOURCE
    assert second.status is ST.VERIFIED and second.verification[TEMPLATE_OF]["relationship_id"] == first.id
    assert "needs its own verification" in second.verification["auto_activation_blocked"][0]
    # the verifier saw the ladder like any proposal: both members, the claimed constraint
    prompt = verify_calls(be)[0]["prompt"]
    assert "Will Bitcoin hit $100,000 by November 12, 2099?" in prompt
    assert "Will Bitcoin hit $100,000 by November 14, 2099?" in prompt


async def test_dry_run_verify_lists_the_code_ladders(db):
    catalog(db)
    await run_discovery(db, settings(), FakeBackend({"propose": nothing}))
    rep = await verify_relationships(db, settings(), None, include_all=True, dry_run=True)
    assert rep.queued == 2 and [i["template"] for i in rep.items] == ["none", "none"]


# ====================================================================== rules changes


def _new_event_description(db: Database, eid: str, text: str) -> None:
    ev = db.get_event(eid)
    db.upsert_events([replace(ev, description=text)])


async def test_a_suspended_code_ladder_comes_back_proposed_when_its_family_still_holds(db):
    catalog(db, ("w1",))
    await run_discovery(db, settings(), FakeBackend({"propose": nothing}))
    rel = ladders(db)["w1"]
    await verify_relationships(db, settings(), FakeBackend({"verify": [verdict(), verdict()]}), include_all=True)
    assert db.get_relationship(rel.id).status is ST.VERIFIED
    # the event description (part of every member's rules fingerprint) changes; the family still holds
    _new_event_description(db, "w1", "Binance BTC/USDT, 1-minute candles.")
    rep = await run_discovery(db, settings(), FakeBackend({"propose": nothing}))
    assert rep.rules_changed == [rel.id] and rep.ladders_reproposed == 1 and rep.ladders_saved == 0
    again = db.get_relationship(rel.id)
    assert again.status is ST.PROPOSED and again.created_at == rel.created_at
    assert again.approved_by is None and "verdicts" not in again.verification and RULES_CHANGE not in again.verification
    notes = again.verification["status_notes"]
    assert notes[-2]["status"] == "suspended" and notes[-2]["by"] == AUTOMATION
    assert notes[-1]["by"] == AUTOMATION and notes[-1]["note"].startswith(
        "found again by the code ladders after its markets' rules changed (was suspended)")
    # verified on demand again, against the new rules
    rep2 = await verify_relationships(db, settings(), FakeBackend({"verify": [verdict(), verdict()]}),
                                      include_all=True)
    assert rep2.verified == 1 and db.get_relationship(rel.id).status is ST.VERIFIED
    # and nothing churns afterwards
    rep3 = await run_discovery(db, settings(), FakeBackend({"propose": nothing}))
    assert rep3.rules_changed == [] and rep3.ladders_reproposed == 0 and rep3.ladder_duplicates == 1


async def test_a_ladder_whose_family_broke_stays_suspended(db):
    catalog(db, ("w1",))
    await run_discovery(db, settings(), FakeBackend({"propose": nothing}))
    rel = ladders(db)["w1"]
    m = db.get_market("w1a")
    db.upsert_markets([replace(m, description=m.description + " Coinbase counts too.")])  # one member only
    rep = await run_discovery(db, settings(), FakeBackend({"propose": nothing}))
    assert rep.rules_changed == [rel.id] and rep.ladders_reproposed == 0 and rep.ladder_families == 0
    assert db.get_relationship(rel.id).status is ST.SUSPENDED


async def test_a_persons_suspension_of_a_code_ladder_is_never_undone(db):
    catalog(db, ("w1",))
    await run_discovery(db, settings(), FakeBackend({"propose": nothing}))
    rel = ladders(db)["w1"]
    db.set_relationship_status(rel.id, ST.SUSPENDED, note="looks odd")
    _new_event_description(db, "w1", "Binance BTC/USDT, 1-minute candles.")
    rep = await run_discovery(db, settings(), FakeBackend({"propose": nothing}))
    assert rep.ladders_reproposed == 0 and rep.ladder_duplicates == 1 and rep.ladders_held == 1
    assert db.get_relationship(rel.id).status is ST.SUSPENDED


def test_build_code_ladders_dry_run_counts_a_reproposal_without_writing(db):
    catalog(db, ("w1",))
    report = build_code_ladders(db, settings())
    rel = db.get_relationship(report.saved_ids[0])
    _new_event_description(db, "w1", "Binance BTC/USDT, 1-minute candles.")
    dry = build_code_ladders(db, settings(), dry_run=True)
    assert dry.reproposed == 1 and dry.reproposed_ids == [] and dry.saved == 0
    stored = db.get_relationship(rel.id)
    assert stored.updated_at == rel.updated_at and stored.status is ST.PROPOSED
    live = build_code_ladders(db, settings())
    assert live.reproposed_ids == [rel.id] and live.as_dict()["reproposed"] == 1


def test_a_reproposal_loses_to_a_change_saved_meanwhile(db, monkeypatch):
    catalog(db, ("w1",))
    rel_id = build_code_ladders(db, settings()).saved_ids[0]
    _new_event_description(db, "w1", "Binance BTC/USDT, 1-minute candles.")
    real_get = db.get_relationship
    changed: list[str] = []

    def stale_read(rid):  # the row a person changes right after the ladder code read it
        rel = real_get(rid)
        if rid == rel_id and not changed:
            changed.append(rid)
            db.set_relationship_status(rid, ST.REJECTED, note="no")
        return rel

    monkeypatch.setattr(db, "get_relationship", stale_read)
    report = build_code_ladders(db, settings())
    monkeypatch.undo()
    assert report.reproposed == 0 and report.errors and "left as it is" in report.errors[0]
    assert db.get_relationship(rel_id).status is ST.REJECTED


# ====================================================================== CLI


def test_cli_discover_llm_reports_the_code_ladders(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("APAB_CONFIG", raising=False)
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path / "data"}"\ndb_path = "{tmp_path / "data" / "x.db"}"\n')
    db = Database(tmp_path / "data" / "x.db")
    catalog(db)
    db.close()

    async def subscription(self):
        return {"loggedIn": True, "authMethod": "claude.ai"}

    monkeypatch.setattr(ClaudeCLIBackend, "auth_status", subscription)
    res = CliRunner().invoke(cli.app, ["--config", str(cfg), "discover", "llm", "--max-groups", "0"],
                             env={"COLUMNS": "250"})
    assert res.exit_code == 0, res.output
    assert re.search(r"ladders_saved\s*\│?\s*2", res.output) or re.search(r"ladders_saved\s+2", res.output)
    assert "2 code ladder(s) saved PROPOSED" in res.output and "apab discover verify" in res.output
    res = CliRunner().invoke(cli.app, ["--config", str(cfg), "discover", "ladders", "--json"], env={"COLUMNS": "250"})
    data = json.loads(res.output)
    assert data["saved"] == 0 and data["duplicates"] == 2 and data["reproposed"] == 0


# ====================================================================== benchmark catalog guard


def test_read_only_catalog_sets_every_attribute_database_init_sets(tmp_path):
    """benchmark.ReadOnlyCatalog skips Database.__init__ (no schema, migration or kv write on open):
    it must still set every instance attribute the read methods may use."""
    from apab.discovery.benchmark import ReadOnlyCatalog

    path = tmp_path / "cat.db"
    full = Database(path)
    catalog(full)
    expected = set(vars(full))
    full.close()
    ro = ReadOnlyCatalog(path)
    try:
        assert expected <= set(vars(ro))
        assert [e.event_id for e in ro.list_events(active_only=False)] == ["w1", "w2"]
    finally:
        ro.close()
