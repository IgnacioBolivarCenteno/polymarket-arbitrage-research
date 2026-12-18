"""Verification on demand (``apab.discovery.verify`` / ``apab discover verify``): the queue (from a
fixture observe.db, read-only while it is being written), verification of PROPOSED relationships
(checks again, verifier calls, template reuse and audits, auto_all), the limits (cost caps, call
budget, usage limit), compare-and-set, clarification refresh, loops, dry runs and the CLI.
Offline: FakeBackend only."""

from __future__ import annotations

import json
import re
import sqlite3
from dataclasses import replace

import httpx
import pytest
from typer.testing import CliRunner

import apab.cli as cli
from apab.config import Settings
from apab.discovery.llm import FakeBackend, LLMError, UsageLimitReached
from apab.discovery.pipeline import (
    AUTO_ALL_APPROVER,
    AUTOMATION,
    DAY_CAP,
    PROPOSER_TIER,
    RULES_FINGERPRINTS,
    RUN_CAP,
    TEMPLATE_AUDIT,
    TEMPLATE_KEY,
    TEMPLATE_OF,
    TEMPLATE_SUSPENDED,
    rules_baseline,
    run_discovery,
    template_suspended,
)
from apab.discovery.templates import template_counters
from apab.discovery.verify import (
    OBSERVED,
    PROPOSED,
    VERIFIED_ON_DEMAND,
    VerifyReport,
    observed_windows,
    verification_queue,
    verify_relationships,
)
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.observe.store import SCHEMA
from apab.storage.db import Database

ST = RelationshipStatus


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "verify.db")
    yield d
    d.close()


def settings(**kw) -> Settings:
    s = Settings()
    s.discovery.min_event_liquidity_usd = 1e15  # intra-event groups only
    s.discovery.proposer_runs = 1
    s.discovery.template_audit_share = 0.0
    # These tests follow LLM proposals: no code ladder may save the chain first (it would make the
    # proposal a duplicate); tests/test_protocol_integration.py covers code ladders end to end.
    s.discovery.code_ladders = False
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


RULES = ("This market will resolve to \"Yes\" if Bitcoin trades at or above $100,000 on Binance at any time "
         "between market creation and {deadline}, 11:59 PM ET. Otherwise, the market will resolve to \"No\".")
WEEKS = {"w1": (("November 12, 2026", "2026-11-13T04:59:00Z"), ("November 14, 2026", "2026-11-15T04:59:00Z")),
         "w2": (("November 19, 2026", "2026-11-20T04:59:00Z"), ("November 21, 2026", "2026-11-22T04:59:00Z")),
         "w3": (("November 26, 2026", "2026-11-27T04:59:00Z"), ("November 28, 2026", "2026-11-29T04:59:00Z"))}


def mk(cid, deadline, end, event):
    return Market(condition_id=cid, question=f"Will Bitcoin hit $100,000 by {deadline}?", yes_token_id=f"{cid}y",
                  no_token_id=f"{cid}n", event_id=event, event_title="Bitcoin hits $100k by ...?",
                  description=RULES.format(deadline=deadline), end_date=end, created_at="2026-11-01T10:00:00Z",
                  market_id=f"g{cid}")


def series(db, weeks=("w1", "w2", "w3"), liquidity=None):
    for n, eid in enumerate(weeks):
        (d1, e1), (d2, e2) = WEEKS[eid]
        ms = [mk(f"{eid}a", d1, e1, eid), mk(f"{eid}b", d2, e2, eid)]
        liq = (liquidity or {}).get(eid, 1e6 / (n + 1))
        db.upsert_events([Event(eid, eid, "Bitcoin hits $100k by ...?", description="Binance BTC/USDT.",
                                market_condition_ids=tuple(m.condition_id for m in ms), liquidity=liq)])
        db.upsert_markets(ms)


def by_deadline(system, prompt, schema):
    found = re.findall(r"### (M\d+)\nquestion: Will Bitcoin hit \$100,000 by November (\d+), 2026\?", prompt)
    found.sort(key=lambda f: int(f[1]))
    return {"relationships": [{"title": "earlier implies later", "markets": [
        {"ref": found[0][0], "alias": "EARLY"}, {"ref": found[1][0], "alias": "LATE"}],
        "constraints": ["EARLY -> LATE"], "reasoning": "r", "edge_cases": [], "risks": [], "confidence": "high"}],
        "notes": ""}


def verdict(v="valid", confidence="high"):
    return {"verdict": v, "counterexample": "" if v == "valid" else "a world", "issues": [],
            "suggested_constraints": [], "confidence": confidence, "failure_category": "none" if v == "valid" else "other"}


async def proposed(db, weeks=("w1", "w2", "w3"), **kw) -> dict[str, Relationship]:
    """The series' relationships, saved PROPOSED by an on-demand discovery run: event id -> rel."""
    series(db, weeks, **kw)
    rep = await run_discovery(db, settings(), FakeBackend({"propose": by_deadline}))
    assert rep.pending == len(weeks)
    return by_event(db)


def by_event(db) -> dict[str, Relationship]:
    return {r.markets[0].condition_id[:2]: r for r in db.list_relationships()}


def verify_calls(be):
    return [c for c in be.calls if c["purpose"] == "verify"]


def observe_db(path, windows):
    """A fixture observe.db (the real schema) with ``windows``: (rel id, opened, last seen, closed, peak)."""
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    conn.execute("PRAGMA journal_mode=WAL")
    for rid, opened, last, closed, peak in windows:
        conn.execute("INSERT INTO obs_windows(relationship_id, opened_ms, last_seen_ms, closed_ms, peak_profit) "
                     "VALUES(?,?,?,?,?)", (rid, opened, last, closed, peak))
    conn.commit()
    return conn


# ====================================================================== the queue


def _rel(db, rid, status=ST.PROPOSED, tier="bulk", event="w1", verification=None):
    a, b = f"{event}a", f"{event}b"
    rel = Relationship(rid, RelationshipKind.INTRA_EVENT, rid, [RelationshipMarket("A", a), RelationshipMarket("B", b)],
                       ["A -> B"], status=status, verification={PROPOSER_TIER: tier, **(verification or {})})
    db.save_relationship(rel)
    return rel


def test_queue_orders_observed_ones_first_then_the_rest(db, tmp_path):
    series(db, liquidity={"w1": 10.0, "w2": 5000.0, "w3": 100.0})
    for rid, tier, event in [("r1", "bulk", "w1"), ("r2", "bulk", "w1"), ("r3", "bulk", "w1"), ("r4", "bulk", "w1"),
                             ("r5", "bulk", "w1"), ("r6", "top", "w1"), ("r7", "bulk", "w2"), ("r8", "bulk", "w3")]:
        _rel(db, rid, tier=tier, event=event)
    _rel(db, "v1", status=ST.VERIFIED)  # verified already: never queued
    held = _rel(db, "h1")
    db.set_relationship_status(held.id, ST.SUSPENDED, note="a person holds it")  # a person's hold: never queued
    _rel(db, "t1", status=ST.SUSPENDED, verification={
        TEMPLATE_SUSPENDED: {"key": "k"}, "status_notes": [{"status": "suspended", "note": "x", "by": AUTOMATION}]})
    conn = observe_db(tmp_path / "observe.db", [
        ("r1", 0, 100_000, 100_000, 5.0), ("r2", 0, 100_000, 300_000, 5.0),  # r2: same peak, longer
        ("r3", 0, 1_000, None, 9.0), ("r3", 5_000, 6_000, 6_000, 1.0),  # r3: best peak (open window)
        ("r5", 0, 50_000, None, None), ("v1", 0, 1, 1, 100.0), ("h1", 0, 1, 1, 100.0), ("t1", 0, 10, 10, 0.5),
    ])
    conn.close()
    observed = observed_windows(tmp_path / "observe.db")
    assert observed["r3"] == (9.0, 2_000, 2) and observed["r2"] == (5.0, 300_000, 1)
    queue = verification_queue(db, observed=observed)
    assert [i.rel_id for i in queue] == ["r3", "r2", "r1", "t1", "r5"]
    assert {i.reason for i in queue} == {OBSERVED} and queue[3].status == "suspended"
    everything = verification_queue(db, observed=observed, include_all=True)
    # the rest: top tier first, then by event liquidity (w2 5000 > w3 100 > w1 10), then oldest first
    assert [i.rel_id for i in everything][5:] == ["r6", "r7", "r8", "r4"]
    assert {i.reason for i in everything[5:]} == {PROPOSED}


def test_observe_db_is_read_while_observe_writes_it(db, tmp_path):
    _rel(db, "r1")
    path = tmp_path / "observe.db"
    writer = observe_db(path, [("r1", 0, 10, None, 2.0)])
    writer.execute("BEGIN IMMEDIATE")  # apab observe holds the write lock with a pending write
    writer.execute("INSERT INTO obs_windows(relationship_id, opened_ms, last_seen_ms, peak_profit) VALUES('r1',0,1,9)")
    assert observed_windows(path) == {"r1": (2.0, 10, 1)}  # the committed snapshot, not blocked
    writer.rollback()
    writer.close()


def test_observe_db_without_windows_or_missing(tmp_path):
    empty = tmp_path / "empty.db"
    sqlite3.connect(empty).close()
    assert observed_windows(empty) == {}
    with pytest.raises(OSError):
        observed_windows(tmp_path / "missing.db")
    assert not (tmp_path / "missing.db").exists()


async def test_an_unreadable_observe_db_is_reported_and_all_still_works(db, tmp_path):
    rels = await proposed(db, ("w1",))
    rep = await verify_relationships(db, settings(), FakeBackend({"verify": [verdict()] * 2}),
                                     observe_db=tmp_path / "missing.db", include_all=True)
    assert "missing.db" in rep.observe_error and rep.verified == 1
    assert db.get_relationship(rels["w1"].id).status is ST.VERIFIED


# ====================================================================== verification


async def test_verify_verifies_an_observed_proposal(db, tmp_path):
    rels = await proposed(db, ("w1", "w2"))
    observe_db(tmp_path / "o.db", [(rels["w2"].id, 0, 10, 10, 3.0)]).close()
    be = FakeBackend({"verify": [verdict(), verdict()]})
    rep = await verify_relationships(db, settings(), be, observe_db=tmp_path / "o.db")
    assert rep.queued == 1 and rep.from_observe == 1 and rep.verified == 1 and rep.llm_calls == 2
    assert len(verify_calls(be)) == 2 and {c["model"] for c in be.calls} == {"claude-opus-5-5"}
    rel = db.get_relationship(rels["w2"].id)
    assert rel.status is ST.VERIFIED and len(rel.verification["verdicts"]) == 2
    assert rel.verification[VERIFIED_ON_DEMAND]["queue"] == OBSERVED
    assert rel.verification[VERIFIED_ON_DEMAND]["peak_profit"] == 3.0
    assert rel.verification["status_notes"][-1]["note"] == "verified on demand (was proposed)"
    assert rel.verification[RULES_FINGERPRINTS] == rules_baseline(db, rel)[RULES_FINGERPRINTS]
    assert db.get_relationship(rels["w1"].id).status is ST.PROPOSED  # not observed, no --all
    tpl = db.get_verdict_template(rel.verification[TEMPLATE_KEY])
    assert tpl["verdict"] == "valid" and tpl["relationship_id"] == rel.id
    calls = [r["purpose"] for r in db.conn.execute("SELECT purpose FROM llm_calls WHERE purpose = 'verify'")]
    assert calls == ["verify", "verify"] and rep.cost_by_tier.keys() <= {"top", "bulk"}


async def test_verify_activates_under_auto_all_like_inline(db):
    rels = await proposed(db, ("w1",))
    rep = await verify_relationships(db, settings(approval_mode="auto_all"), FakeBackend({"verify": [verdict()] * 2}),
                                     include_all=True)
    rel = db.get_relationship(rels["w1"].id)
    assert rel.status is ST.ACTIVE and rel.approved_by == AUTO_ALL_APPROVER and rep.activated == 1


async def test_verify_rejects_on_dissent_and_stops_at_the_first(db):
    rels = await proposed(db, ("w1",))
    be = FakeBackend({"verify": [verdict("invalid"), verdict()]})
    rep = await verify_relationships(db, settings(), be, include_all=True)
    assert len(verify_calls(be)) == 1 and rep.rejected == 1 and rep.rejected_by_checks == 0
    rel = db.get_relationship(rels["w1"].id)
    assert rel.status is ST.REJECTED and db.get_verdict_template(rel.verification[TEMPLATE_KEY])["verdict"] == "invalid"


async def test_verify_runs_the_checks_again_on_the_current_catalog(db):
    rels = await proposed(db, ("w1",))
    m = db.get_market("w1a")
    db.upsert_markets([replace(m, closed=True)])
    be = FakeBackend({"verify": [verdict()] * 2})
    rep = await verify_relationships(db, settings(), be, include_all=True)
    assert be.calls == [] and rep.rejected == 1 and rep.rejected_by_checks == 1
    rel = db.get_relationship(rels["w1"].id)
    assert rel.status is ST.REJECTED and "market EARLY is closed" in rel.verification["checks"]["problems"]
    assert db.verdict_template_stats()["total"] == 0  # a check rejection writes no template


async def test_verify_records_the_rules_it_verified_against(db):
    rels = await proposed(db, ("w1",))
    m = db.get_market("w1a")
    db.upsert_markets([replace(m, description=m.description + " Binance.US counts too.")])
    await verify_relationships(db, settings(), FakeBackend({"verify": [verdict()] * 2}), include_all=True)
    rel = db.get_relationship(rels["w1"].id)
    assert rel.status is ST.VERIFIED
    assert rel.verification[RULES_FINGERPRINTS] != rels["w1"].verification[RULES_FINGERPRINTS]
    assert rel.verification[RULES_FINGERPRINTS] == rules_baseline(db, rel)[RULES_FINGERPRINTS]


async def test_verify_reuses_templates_across_the_series(db):
    rels = await proposed(db)
    be = FakeBackend({"verify": [verdict()] * 2})
    rep = await verify_relationships(db, settings(approval_mode="auto_all"), be, include_all=True)
    assert len(verify_calls(be)) == 2 and rep.verified == 3 and rep.template_reused == 2 and rep.activated == 1
    source = db.get_relationship(rels["w1"].id)
    assert source.status is ST.ACTIVE
    for eid in ("w2", "w3"):
        rel = db.get_relationship(rels[eid].id)
        assert rel.status is ST.VERIFIED and rel.verification[TEMPLATE_OF]["relationship_id"] == source.id
        assert "needs its own verification" in rel.verification["auto_activation_blocked"][0]
        assert rel.verification["status_notes"][-1]["note"].startswith("verdict valid reused on demand from template")


async def test_verify_audit_disagreement_suspends_inheritors_which_are_then_verified_for_real(db):
    rels = await proposed(db)
    await verify_relationships(db, settings(), FakeBackend({"verify": [verdict()] * 2}), include_all=True,
                               max_relationships=2)  # w1 for real, w2 inherits
    assert db.get_relationship(rels["w2"].id).verification[TEMPLATE_OF]
    be = FakeBackend({"verify": [verdict("invalid")]})
    rep = await verify_relationships(db, settings(template_audit_share=1.0), be, include_all=True)  # w3 audited
    assert rep.template_audited == 1 and rep.template_disagreed == 1 and rep.suspended_by_audit == [rels["w2"].id]
    assert db.get_relationship(rels["w3"].id).status is ST.REJECTED
    held = db.get_relationship(rels["w2"].id)
    assert held.status is ST.SUSPENDED and held.verification[TEMPLATE_SUSPENDED]
    # the suspended inheritor is queued for a verification of its own (no reuse: the template is in conflict)
    be2 = FakeBackend({"verify": [verdict(), verdict()]})
    rep2 = await verify_relationships(db, settings(), be2, include_all=True)
    assert [i["id"] for i in rep2.items] == [rels["w2"].id] and len(verify_calls(be2)) == 2
    again = db.get_relationship(rels["w2"].id)
    assert again.status is ST.VERIFIED and TEMPLATE_OF not in again.verification
    assert TEMPLATE_SUSPENDED not in again.verification and "(was suspended)" in again.verification["status_notes"][-1]["note"]
    assert again.verification["template_audit"]["agreed"] is True  # the template's own verdict was "valid"
    assert template_counters(db) == {"reused": 1, "audited": 1, "agreed": 0, "disagreed": 1}


# ====================================================================== limits


async def test_verify_stops_before_a_verification_that_would_pass_the_run_cap(db):
    rels = await proposed(db, ("w1",))
    be = FakeBackend({"verify": [verdict()] * 2})
    rep = await verify_relationships(db, settings(max_cost_usd_per_run=0.01), be, include_all=True)
    assert be.calls == [] and rep.cost_cap == RUN_CAP and "the remaining relationships wait" in rep.stopped
    assert db.get_relationship(rels["w1"].id).status is ST.PROPOSED


async def test_verify_makes_no_call_once_the_day_cap_is_used_up(db):
    rels = await proposed(db, ("w1",))
    db.record_llm_call("fake", "claude-opus-5-5", "verify", ok=True, api_cost_usd=25.0)
    be = FakeBackend({"verify": [verdict()] * 2})
    rep = await verify_relationships(db, settings(max_cost_usd_per_day=20.0), be, include_all=True)
    assert be.calls == [] and rep.cost_cap == DAY_CAP and rep.day_cost_usd >= 25.0
    assert db.get_relationship(rels["w1"].id).status is ST.PROPOSED


async def test_verify_cost_is_tracked_against_the_caps_across_loop_passes(db):
    await proposed(db, ("w1", "w2"))
    be = FakeBackend({"verify": [verdict()] * 4}, usage={"verify": (100_000, 10_000)})
    # one verifier call ~0.75 USD at Opus prices; the run cap fits one relationship's two calls only
    rep = await verify_relationships(db, settings(max_cost_usd_per_run=2.0, template_reuse=False), be,
                                     include_all=True, max_relationships=1, loop_seconds=0, max_passes=5,
                                     sleep=_no_sleep)
    assert rep.verified == 1 and len(verify_calls(be)) == 2 and rep.cost_cap == RUN_CAP and rep.passes == 2


async def _no_sleep(_seconds):
    return None


async def test_verify_respects_the_call_budget(db):
    rels = await proposed(db, ("w1",))
    be = FakeBackend({"verify": [verdict()] * 2})
    rep = await verify_relationships(db, settings(max_llm_calls_per_run=1), be, include_all=True)
    assert be.calls == [] and rep.budget_exhausted and db.get_relationship(rels["w1"].id).status is ST.PROPOSED


async def test_verify_stops_at_a_usage_limit(db):
    rels = await proposed(db, ("w1", "w2"))
    be = FakeBackend({"verify": [verdict(), UsageLimitReached("plan limit")]})
    rep = await verify_relationships(db, settings(template_reuse=False), be, include_all=True)
    assert rep.usage_limit_reached and "usage limit" in rep.stopped and len(be.calls) == 2
    assert {db.get_relationship(r.id).status for r in rels.values()} == {ST.PROPOSED}


async def test_a_failed_verifier_call_leaves_the_relationship_for_later(db):
    rels = await proposed(db, ("w1", "w2"))
    be = FakeBackend({"verify": [LLMError("flaky"), verdict(), verdict()]})
    rep = await verify_relationships(db, settings(template_reuse=False), be, include_all=True)
    assert rep.skipped == 1 and rep.verified == 1 and any("flaky" in e for e in rep.errors)
    assert db.get_relationship(rels["w1"].id).status is ST.PROPOSED
    assert db.get_relationship(rels["w2"].id).status is ST.VERIFIED


# ====================================================================== compare-and-set, clarifications


async def test_a_persons_decision_during_verification_wins(db):
    rels = await proposed(db, ("w1",))
    rid = rels["w1"].id

    def reject_meanwhile(system, prompt, schema):
        db.set_relationship_status(rid, ST.REJECTED, note="a person rejected it")
        return verdict()

    rep = await verify_relationships(db, settings(num_verifiers=1), FakeBackend({"verify": reject_meanwhile}),
                                     include_all=True)
    rel = db.get_relationship(rid)
    assert rel.status is ST.REJECTED and rel.verification["status_notes"][-1]["note"] == "a person rejected it"
    assert rep.skipped == 1 and rep.verified == 0 and any("was not saved" in e for e in rep.errors)
    assert db.verdict_template_stats()["total"] == 0  # nothing stored for an unsaved result


class Gamma:
    def __init__(self, texts=None, fail=()):
        self.texts, self.fail, self.calls = texts or {}, set(fail), []

    async def get_clarifications(self, market_ids):
        (mid,) = market_ids
        self.calls.append(mid)
        if mid in self.fail:
            raise httpx.ConnectError("down")
        return [{"id": 1, "marketId": mid, "content": t, "state": "posted", "createdAt": "2026-11-05T00:00:00Z"}
                for t in self.texts.get(mid, [])]


async def test_clarifications_are_refreshed_before_verifying(db):
    rels = await proposed(db, ("w1",))
    gamma = Gamma({"gw1a": ["Only Binance.com counts."]})
    be = FakeBackend({"verify": [verdict(), verdict()]})
    await verify_relationships(db, settings(), be, include_all=True, gamma=gamma)
    assert set(gamma.calls) == {"gw1a", "gw1b"}
    assert "Only Binance.com counts." in verify_calls(be)[0]["prompt"]
    rel = db.get_relationship(rels["w1"].id)
    assert rel.status is ST.VERIFIED and rel.verification[RULES_FINGERPRINTS] == rules_baseline(db, rel)[RULES_FINGERPRINTS]


async def test_unfetchable_clarifications_leave_it_proposed(db):
    rels = await proposed(db, ("w1",))
    be = FakeBackend({"verify": [verdict()] * 2})
    rep = await verify_relationships(db, settings(), be, include_all=True, gamma=Gamma(fail={"gw1b"}))
    assert be.calls == [] and rep.skipped == 1 and set(rep.clarifications_failed) == {"w1b"}
    assert db.get_relationship(rels["w1"].id).status is ST.PROPOSED


# ====================================================================== loop, dry run, CLI


async def test_loop_reads_the_queue_again_each_pass(db):
    rels = await proposed(db, ("w1",))
    slept = []

    async def sleep(seconds):
        slept.append(seconds)
        series(db, ("w2",))
        await run_discovery(db, settings(), FakeBackend({"propose": by_deadline}))  # a new proposal meanwhile

    be = FakeBackend({"verify": [verdict()] * 4})
    rep = await verify_relationships(db, settings(template_reuse=False), be, include_all=True, loop_seconds=7.5,
                                     max_passes=2, sleep=sleep)
    assert rep.passes == 2 and slept == [7.5] and rep.verified == 2 and len(verify_calls(be)) == 4
    assert db.get_relationship(rels["w1"].id).status is ST.VERIFIED


async def test_max_limits_each_pass(db):
    await proposed(db)
    be = FakeBackend({"verify": [verdict()] * 6})
    rep = await verify_relationships(db, settings(template_reuse=False), be, include_all=True, max_relationships=1)
    assert rep.verified == 1 and len(rep.items) == 1 and rep.queued == 3


def snapshot(db):
    tables = ("relationships", "relationship_markets", "verdict_templates", "kv", "llm_calls", "markets")
    return {t: [tuple(r) for r in db.conn.execute(f"SELECT * FROM {t} ORDER BY 1")] for t in tables}


async def test_dry_run_shows_the_queue_and_writes_nothing(db):
    rels = await proposed(db)
    await verify_relationships(db, settings(), FakeBackend({"verify": [verdict()] * 2}), include_all=True,
                               max_relationships=1)  # w1 verified: a template for the rest
    before = snapshot(db)
    rep = await verify_relationships(db, settings(), None, include_all=True, dry_run=True)
    assert snapshot(db) == before and rep.dry_run and rep.llm_calls == 0
    assert [i["id"] for i in rep.items] == [rels["w2"].id, rels["w3"].id]
    assert {i["template"] for i in rep.items} == {"reuse valid"}
    rep2 = await verify_relationships(db, settings(template_audit_share=1.0), None, include_all=True, dry_run=True)
    assert {i["template"] for i in rep2.items} == {"audit (valid)"}
    with pytest.raises(ValueError):
        await verify_relationships(db, settings(), None)


def test_cli_discover_verify_dry_run(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("APAB_CONFIG", raising=False)
    cfg = tmp_path / "config.toml"
    runner = CliRunner()
    assert runner.invoke(cli.app, ["--config", str(cfg), "init"], env={"COLUMNS": "250"}).exit_code == 0
    s = cli._load_settings(cfg, True)
    db = Database(s.general.db_path)
    series(db, ("w1",))
    _rel(db, "rel-one")
    db.close()
    res = runner.invoke(cli.app, ["--config", str(cfg), "discover", "verify", "--dry-run", "--all", "--json"],
                        env={"COLUMNS": "250"})
    assert res.exit_code == 0, res.output
    out = json.loads(res.stdout[res.stdout.index("{"):])
    assert out["dry_run"] and out["queued"] == 1 and [i["id"] for i in out["items"]] == ["rel-one"]
    res = runner.invoke(cli.app, ["--config", str(cfg), "discover", "verify", "--dry-run"], env={"COLUMNS": "250"})
    assert res.exit_code == 0 and "no observation database" in res.output and "queued" in res.output
    res = runner.invoke(cli.app, ["--config", str(cfg), "discover", "verify", "--max", "-1"], env={"COLUMNS": "250"})
    assert res.exit_code == 2


def test_report_is_a_plain_dataclass():
    assert VerifyReport().items == [] and VerifyReport().suspended_by_audit == []


class _OtherProcessDuringFirstCall(FakeBackend):
    """A FakeBackend whose first call lets ``other`` (another process) run to completion first."""

    def __init__(self, responses, other):
        super().__init__(responses)
        self.other = other
        self.fired = False

    async def complete_json(self, **kw):
        if not self.fired:
            self.fired = True
            await self.other()
        return await super().complete_json(**kw)


async def test_a_template_written_meanwhile_with_the_other_verdict_is_a_disagreement(tmp_path):
    """While this process verifies w3 (no template yet), another process verifies w1
    (valid: template written) and reuses it for w2. w3's verifier says invalid: the template is
    not overwritten but flagged in conflict, and w2 (which inherited "valid") is suspended."""
    db = Database(tmp_path / "cat.db")
    rels = await proposed(db)
    obs = tmp_path / "observe.db"
    observe_db(obs, [(rels["w3"].id, 0, 10, 10, 1.0)]).close()  # this process verifies w3 only
    other_db = Database(tmp_path / "cat.db")

    async def other():
        rep = await verify_relationships(other_db, settings(), FakeBackend({"verify": [verdict()] * 2}),
                                         include_all=True, max_relationships=2)
        assert rep.verified == 2 and rep.template_reused == 1

    rep = await verify_relationships(db, settings(), _OtherProcessDuringFirstCall({"verify": [verdict("invalid")]},
                                                                                  other), observe_db=obs)
    w1, w2, w3 = (db.get_relationship(rels[e].id) for e in ("w1", "w2", "w3"))
    key = w1.verification[TEMPLATE_KEY]
    tpl = db.get_verdict_template(key)
    assert tpl["verdict"] == "valid" and tpl["conflict"]  # kept, flagged: two real verdicts disagree
    assert w1.status is ST.VERIFIED and w3.status is ST.REJECTED  # their own verdicts
    assert w2.status is ST.SUSPENDED and template_suspended(w2)  # it inherited the disputed verdict
    assert rep.template_disagreed == 1 and rep.suspended_by_audit == [w2.id]
    assert w3.verification[TEMPLATE_AUDIT]["agreed"] is False
    assert template_counters(db)["disagreed"] == 1
    other_db.close()
    db.close()


def test_store_verdict_template_is_insert_refresh_or_disagreement(db):
    data = {"summary": "s"}
    assert db.store_verdict_template("k", "valid", "r1", 2, data, "n") == "inserted"
    assert db.store_verdict_template("k", "valid", "r2", 2, data, "n") == "refreshed"
    assert db.get_verdict_template("k")["relationship_id"] == "r2"
    assert db.store_verdict_template("k", "invalid", "r3", 1, data, "disagree") == "disagreed"
    tpl = db.get_verdict_template("k")
    assert tpl["verdict"] == "valid" and tpl["relationship_id"] == "r2" and tpl["conflict"]
    assert tpl["data"]["conflicts"][-1]["note"] == "disagree"
    assert db.store_verdict_template("k", "valid", "r4", 2, data, "n") == "conflict"
    assert db.get_verdict_template("k")["relationship_id"] == "r2"
    with pytest.raises(ValueError):
        db.store_verdict_template("k2", "maybe", "r", 2, data, "n")
    assert db.get_verdict_template("k2") is None
