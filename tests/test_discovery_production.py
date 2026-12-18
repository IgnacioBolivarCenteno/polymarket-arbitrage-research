"""Production discovery: provenance of every finder (k of n proposer runs, code + LLM), the
likely_x4 profile, "seen: subset" skips, parallel calls whose results do not depend on completion
order, the rolling call window, usage-limit retry times, the discovery lock, run summaries and
the plan. Offline: fake backends only."""

from __future__ import annotations

import asyncio
import json
import random
import re
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from apab.config import DiscoverySettings, Settings, discovery_with_profile
from apab.discovery.candidates import KIND_INTRA, ranked_candidate_groups
from apab.discovery.llm import FakeBackend, LLMError, LLMResult, UsageLimitReached, limit_reset_time
from apab.discovery.pipeline import (
    REOPENED_KV,
    RUNS_ASKED,
    RUNS_PROPOSING,
    STOP_GROUP_LIMIT,
    STOP_USAGE_LIMIT,
    STOP_WINDOW,
    llm_relationship_id,
    run_discovery,
    run_summary,
)
from apab.discovery.plan import discovery_plan
from apab.discovery.prompts import (
    FAILURE_CATEGORIES,
    VERDICT_SCHEMA,
    VERIFIER_SYSTEM,
    verdict_failure_category,
)
from apab.discovery.runlock import DiscoveryBusy, DiscoveryLock
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import LLM_FINDER, Database, provenance_label, verification_state

HAIKU = "claude-haiku-5-5"


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "prod.db")
    yield d
    d.close()


def settings(**kw) -> Settings:
    s = Settings()
    s.discovery.min_event_liquidity_usd = 1e15  # intra-event groups only
    s.discovery.top_groups = 0  # every group to the bulk proposer (Haiku)
    s.discovery.code_ladders = s.discovery.code_price_links = s.discovery.code_number_links = False
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def mk(cid, question, event, **kw):
    kw.setdefault("end_date", "2026-12-31T00:00:00Z")
    kw.setdefault("description", f"This market resolves YES if {question.lower()} Otherwise NO.")
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, event_title=f"Event {event}", **kw)


def add(db, event_id, levels=(150, 120, 100), liquidity=1e6, **kw):
    markets = [mk(f"{event_id}{i}", f"Will {event_id} reach {lv}k by Dec 31?", event_id, **kw)
               for i, lv in enumerate(levels)]
    db.upsert_events([Event(event_id, event_id, f"{event_id} thresholds", liquidity=liquidity,
                            market_condition_ids=tuple(m.condition_id for m in markets))])
    db.upsert_markets(markets)
    return markets


def refs(prompt):
    return re.findall(r"### (M\d+)\n", prompt)


def proposal(m, hi, lo, a="HI", b="LO", confidence="high"):
    return {"title": f"{a} implies {b}", "markets": [{"ref": m[hi], "alias": a}, {"ref": m[lo], "alias": b}],
            "constraints": [f"{a} -> {b}"], "reasoning": "nested", "edge_cases": [], "risks": [],
            "confidence": confidence}


def by_run(plan):
    """A proposer whose run i (in call order) proposes the (hi, lo) links of plan[i]."""
    calls = {"n": 0}

    def respond(system, prompt, schema):
        i = calls["n"]
        calls["n"] += 1
        item = plan[i % len(plan)]
        if isinstance(item, Exception):
            raise item
        m = refs(prompt)
        return {"relationships": [proposal(m, hi, lo) for hi, lo in item], "notes": ""}
    return respond


# ------------------------------------------------------------------------------ provenance


async def test_duplicates_across_runs_are_counted_as_k_of_n(db):
    ms = add(db, "a")
    be = FakeBackend({"propose": by_run([[(0, 1)], [(0, 1), (1, 2)], [], [(0, 1)]])})
    rep = await run_discovery(db, settings(proposer_runs=4), be)
    x = llm_relationship_id({"HI": ms[0].condition_id, "LO": ms[1].condition_id}, ["HI -> LO"])
    y = llm_relationship_id({"HI": ms[1].condition_id, "LO": ms[2].condition_id}, ["HI -> LO"])
    rows = db.provenance(x)
    assert [(r["finder"], r["run_index"], r["runs_asked"], r["runs_ok"]) for r in rows] == [
        (LLM_FINDER, 0, 4, 4), (LLM_FINDER, 1, 4, 4), (LLM_FINDER, 3, 4, 4)]
    assert all(r["call_id"] and r["model"] == HAIKU and r["group_key"] for r in rows)
    summary = db.provenance_summary()
    assert summary[x]["label"] == "llm_3_of_4" and (summary[x]["k"], summary[x]["n"]) == (3, 4)
    assert summary[x]["llm"] == {HAIKU: {"votes": 3, "runs_ok": 4, "runs_asked": 4, "events": 1}}
    assert summary[y]["label"] == "llm_1_of_4" and summary[y]["state"] == "proposed" and summary[y]["verdict"] is None
    rel = db.get_relationship(x)
    assert rel.verification[RUNS_PROPOSING] == [0, 1, 3] and rel.verification[RUNS_ASKED] == 4
    assert rel.source == f"llm:{HAIKU}"
    assert rep.provenance_histogram == {"3/4": 1, "1/4": 1}
    event = db.proposer_event(rows[0]["proposer_event"])
    assert event["runs_asked"] == 4 and event["runs_ok"] == 4 and len(event["call_ids"]) == 4


async def test_a_failed_run_is_counted_in_runs_ok(db):
    ms = add(db, "a")
    be = FakeBackend({"propose": by_run([[(0, 1)], LLMError("boom"), [(0, 1)], [(0, 1)]])})
    await run_discovery(db, settings(proposer_runs=4), be)
    x = llm_relationship_id({"HI": ms[0].condition_id, "LO": ms[1].condition_id}, ["HI -> LO"])
    s = db.provenance_summary()[x]
    assert s["llm"][HAIKU] == {"votes": 3, "runs_ok": 3, "runs_asked": 4, "events": 1} and s["label"] == "llm_3_of_4"
    assert [r["run_index"] for r in db.provenance(x)] == [0, 2, 3]  # run indices are the order asked in


async def test_a_code_relationship_proposed_by_the_llm_keeps_both_finders(db):
    ms = add(db, "a")
    a2c = {"HI": ms[0].condition_id, "LO": ms[1].condition_id}
    rid = llm_relationship_id(a2c, ["HI -> LO"])
    db.save_relationship(Relationship(id=rid, kind=RelationshipKind.INTRA_EVENT, title="ladder",
                                      markets=[RelationshipMarket(a, c) for a, c in a2c.items()],
                                      constraints=["HI -> LO"], status=RelationshipStatus.PROPOSED,
                                      source="code:ladder"))
    db.add_provenance(rid, "code:ladder")
    be = FakeBackend({"propose": by_run([[(0, 1)]])})
    rep = await run_discovery(db, settings(proposer_runs=2), be)
    assert rep.duplicates == 2 - 1  # the union processes it once; it is a duplicate of the code ladder
    s = db.provenance_summary()[rid]
    assert s["label"] == "code+llm" and s["code"] == ["code:ladder"] and s["llm"][HAIKU]["votes"] == 2
    assert db.get_relationship(rid).source == "code:ladder"  # the first finder, as before


def test_labels_imports_and_rows_saved_before_provenance(db):
    add(db, "a")
    for rid, source in (("old-llm", f"llm:{HAIKU}"), ("old-code", "code:price"), ("imp", "import:opus_only")):
        db.save_relationship(Relationship(id=rid, kind=RelationshipKind.INTRA_EVENT, title=rid,
                                          markets=[RelationshipMarket("A", "a0"), RelationshipMarket("B", "a1")],
                                          constraints=["A -> B"], status=RelationshipStatus.PROPOSED, source=source))
    db.add_provenance("imp", "import:opus_only")
    s = db.provenance_summary()
    assert s["old-llm"]["label"] == "llm_1_of_1" and s["old-code"]["label"] == "code"
    assert s["imp"]["label"] == "import:opus_only" and s["imp"]["imports"] == ["import:opus_only"]
    assert db.add_provenance("imp", "import:opus_only") is False  # the first record is kept
    assert provenance_label([], {}, []) == {"label": "none", "k": None, "n": None}


def test_verification_state_reads_failure_categories_and_old_verdicts():
    v = {"verdicts": [{"verdict": "valid", "model": "o"}, {"verdict": "invalid", "model": "o",
                                                           "failure_category": "fallback_clause"}],
         "verifiers_required": 2}
    st = verification_state("rejected", v)
    assert st["verdict"] == "invalid" and st["failure_category"] == "fallback_clause" and st["verifier_models"] == ["o"]
    old = verification_state("verified", {"verdicts": [{"verdict": "valid"}] * 2, "verifiers_required": 2})
    assert old["state"] == "verified" and old["verdict"] == "valid" and old["failure_category"] is None
    assert verification_state("rejected", {"checks": {"problems": ["x"]}})["rejected_by_checks"] is True
    assert verdict_failure_category({"verdict": "valid"}) is None
    assert verdict_failure_category({"failure_category": "not_exhaustive"}) == "not_exhaustive"


def test_the_verifier_is_asked_for_a_failure_category():
    assert VERDICT_SCHEMA["properties"]["failure_category"]["enum"] == list(FAILURE_CATEGORIES)
    assert "failure_category" in VERDICT_SCHEMA["required"]
    assert all(c in VERIFIER_SYSTEM for c in FAILURE_CATEGORIES if c != "none")


async def test_negrisk_partitions_record_their_finder(db):
    from apab.discovery.negrisk import build_negrisk_relationships

    markets = [mk(f"n{i}", f"Will {c} win?", "n", neg_risk=True) for i, c in enumerate("XYZ")]
    db.upsert_events([Event("n", "n", "Who wins?", neg_risk=True, market_condition_ids=tuple(m.condition_id for m in markets))])
    db.upsert_markets(markets)
    rels = build_negrisk_relationships(db, Settings())
    assert rels and db.provenance_summary()[rels[0].id]["code"] == ["auto:negrisk"]


# ------------------------------------------------------------------------------ concurrency


class SlowBackend:
    """Answers after a random delay (seeded), so calls finish in a scrambled order."""

    name = "slow"

    def __init__(self, seed, responder):
        self.rng = random.Random(seed)
        self.responder = responder
        self.in_flight = 0
        self.peak = 0

    async def complete_json(self, *, system, prompt, schema, model, effort, purpose):
        self.in_flight += 1
        self.peak = max(self.peak, self.in_flight)
        data = self.responder(prompt)
        await asyncio.sleep(self.rng.random() / 200)
        self.in_flight -= 1
        return LLMResult(data=data, model=model, backend=self.name)


def _by_prompt_order():
    """Run i of each group (by the order its calls START) proposes link i % 2."""
    seen: dict[str, int] = {}

    def respond(prompt):
        i = seen.get(prompt, 0)
        seen[prompt] = i + 1
        m = refs(prompt)
        return {"relationships": [proposal(m, 0, 1)] if i % 2 == 0 else [proposal(m, 1, 2)], "notes": ""}
    return respond


async def _outcome(tmp_path, seed, parallel):
    db = Database(tmp_path / f"c{seed}{parallel}.db")
    for e in ("a", "b", "c"):
        add(db, e)
    be = SlowBackend(seed, _by_prompt_order())
    rep = await run_discovery(db, settings(proposer_runs=2, max_parallel_calls=parallel), be)
    rows = db.conn.execute("SELECT relationship_id, run_index, proposer_event, group_key FROM relationship_provenance "
                           "ORDER BY relationship_id, run_index").fetchall()
    rels = sorted((r.id, r.status.value, r.created_at is not None) for r in db.list_relationships())
    events = db.conn.execute("SELECT id, group_key, runs_ok FROM proposer_events ORDER BY id").fetchall()
    out = ([tuple(r) for r in rows], rels, [tuple(e) for e in events], rep.groups_examined, be.peak)
    db.close()
    return out


async def test_parallel_calls_do_not_change_what_is_saved(tmp_path):
    a = await _outcome(tmp_path, 1, 4)
    b = await _outcome(tmp_path, 2, 4)
    c = await _outcome(tmp_path, 3, 1)
    assert a[:4] == b[:4] == c[:4] and a[3] == 3
    assert a[4] == 4 and c[4] == 1  # two groups x two runs in flight at once; one at a time when told so


# ------------------------------------------------------------------------------ stops


def _ts(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


async def test_the_call_window_stops_the_run_and_says_when_to_resume(db):
    add(db, "a")
    now = datetime.now(UTC)
    first = now - timedelta(hours=4)
    for i in range(3):
        db.record_llm_call("fake", HAIKU, "propose:bulk", ts=_ts(first + timedelta(minutes=i)))
    be = FakeBackend({"propose": by_run([[(0, 1)]])})
    rep = await run_discovery(db, settings(proposer_runs=4, max_calls_per_window=6, window_hours=5.0), be)
    assert be.calls == [] and rep.stop_reason == STOP_WINDOW
    # 3 + 4 calls > 6: the oldest one must leave the 5 h window first
    assert rep.resume_after == (first + timedelta(hours=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    summary = run_summary(rep)
    assert summary["stop_reason"] == STOP_WINDOW and summary["resume_after"] == rep.resume_after
    rep2 = await run_discovery(db, settings(proposer_runs=4, max_calls_per_window=7), be)
    assert len(be.calls) == 4 and rep2.stop_reason == ""


async def test_a_usage_limit_says_when_the_backend_lets_us_retry(db):
    add(db, "a")
    be = FakeBackend({"propose": [UsageLimitReached("Claude AI usage limit reached|1763700000")]})
    rep = await run_discovery(db, settings(proposer_runs=1), be)
    assert rep.usage_limit_reached and rep.stop_reason == STOP_USAGE_LIMIT
    assert rep.resume_after == "2025-11-21T04:40:00Z" and "resets at" in rep.errors[-1]
    assert limit_reset_time("limit hit; try again later") is None
    assert limit_reset_time("resets 2026-11-23T15:00:00+00:00") == "2026-11-23T15:00:00Z"


async def test_a_group_limit_is_a_stop_reason_and_the_rest_is_counted(db):
    add(db, "a")
    add(db, "b", liquidity=1e5)
    be = FakeBackend({"propose": by_run([[]])})
    rep = await run_discovery(db, settings(proposer_runs=2), be, max_groups=1)
    s = run_summary(rep)
    assert rep.stop_reason == STOP_GROUP_LIMIT and s["groups"]["built"] == 2 and s["groups"]["unseen_at_start"] == 2
    assert s["remaining"] == {"groups": 1, "proposer_calls": 2, "screen_events": 0}
    assert s["calls"]["made"] == 2 and json.dumps(s)


# ------------------------------------------------------------------------------ seen: subset


async def test_a_group_that_only_shrank_is_not_asked_again(db):
    ms = add(db, "a", levels=(150, 120, 100, 80))
    be = FakeBackend({"propose": by_run([[(0, 1)]])})
    await run_discovery(db, settings(proposer_runs=2), be)
    assert len(be.calls) == 2
    db.upsert_markets([replace(ms[3], closed=True)])  # one member closed
    rep = await run_discovery(db, settings(proposer_runs=2), be)
    assert len(be.calls) == 2 and rep.groups_skipped == {"subset": 1} and rep.groups_examined == 0
    (key,) = [g.key for g in ranked_candidate_groups(db, settings())]
    assert json.loads(db.conn.execute("SELECT result FROM discovery_seen WHERE key = ?", (key,)).fetchone()[0])[
        "seen"] == "subset"
    assert run_summary(rep)["groups"]["skipped"] == {"subset": 1}


async def test_a_changed_rule_or_a_new_member_is_asked_again(db):
    ms = add(db, "a", levels=(150, 120, 100))
    be = FakeBackend({"propose": by_run([[]])})
    s = settings(proposer_runs=1)
    await run_discovery(db, s, be)
    db.upsert_markets([replace(ms[2], closed=True),
                       replace(ms[1], description=ms[1].description + " Clarified.")])
    await run_discovery(db, s, be)
    assert len(be.calls) == 2  # the remaining members' rules changed: asked again
    db.upsert_markets([mk("a9", "Will a reach 90k by Dec 31?", "a")])
    await run_discovery(db, s, be)
    assert len(be.calls) == 3  # a new member joined: asked again


async def test_a_reopened_group_is_asked_even_when_covered(db):
    add(db, "a")
    be = FakeBackend({"propose": by_run([[]])})
    s = settings(proposer_runs=1)
    await run_discovery(db, s, be)
    (key,) = [g.key for g in ranked_candidate_groups(db, s)]
    bigger = "x" * 40
    members = dict(db.conn.execute("SELECT condition_id, rules_hash FROM discovery_group_members").fetchall())
    db.record_group_members(bigger, KIND_INTRA, members, model=HAIKU, runs=1)
    db.forget_seen(key)
    assert db.covering_group(KIND_INTRA, members, model=HAIKU, runs=1, exclude=key) == bigger
    db.set_kv(REOPENED_KV + key, "now")
    await run_discovery(db, s, be)
    assert len(be.calls) == 2 and db.get_kv(REOPENED_KV + key) is None


def test_covering_group_needs_every_member_with_the_same_rules(db):
    db.record_group_members("g1", KIND_INTRA, {"a": "1", "b": "2", "c": "3"}, model=HAIKU, runs=4)
    assert db.covering_group(KIND_INTRA, {"a": "1", "b": "2"}, model=HAIKU, runs=4) == "g1"
    assert db.covering_group(KIND_INTRA, {"a": "1", "b": "X"}, model=HAIKU, runs=4) is None
    assert db.covering_group(KIND_INTRA, {"a": "1", "d": "4"}, model=HAIKU, runs=4) is None
    assert db.covering_group("screened_pair", {"a": "1"}, model=HAIKU, runs=4) is None
    assert db.covering_group(KIND_INTRA, {"a": "1"}, model=HAIKU, runs=5) is None  # asked fewer times
    assert db.covering_group(KIND_INTRA, {"a": "1"}, model="other", runs=1) is None


# ------------------------------------------------------------------------------ profile


def test_the_likely_x4_profile_is_the_measured_protocol():
    d = DiscoverySettings(profile="likely_x4")
    assert (d.screen_min_strength, d.top_groups, d.proposer_runs, d.bulk_proposer_model, d.intra_event_groups,
            d.cross_event_groups, d.title_screen, d.screen_runs) == ("likely", 0, 4, HAIKU, False, False, True, 2)
    assert d.prompt_notes == ["live_now", "outcome_sets"] and d.max_llm_calls_per_run > 13_500
    legacy = DiscoverySettings()
    assert (legacy.profile, legacy.screen_min_strength, legacy.top_groups, legacy.intra_event_groups) == (
        "legacy", "possible", 300, True)
    # a config file that lists the defaults (apab init) gets the profile's values; pacing may differ
    d2 = DiscoverySettings(profile="likely_x4", top_groups=300, max_calls_per_window=50)
    assert d2.top_groups == 0 and d2.max_calls_per_window == 50
    with pytest.raises(ValidationError, match="conflicts with discovery.profile"):
        DiscoverySettings(profile="likely_x4", proposer_runs=2)
    assert Settings.model_validate({"discovery": {"profile": "likely_x4"}}).discovery.top_groups == 0


def test_switching_profiles_keeps_what_was_changed():
    d = DiscoverySettings(max_calls_per_window=7)
    x4 = discovery_with_profile(d, "likely_x4")
    assert (x4.profile, x4.top_groups, x4.max_calls_per_window) == ("likely_x4", 0, 7)
    back = discovery_with_profile(x4, "legacy")
    assert (back.top_groups, back.screen_min_strength, back.intra_event_groups, back.max_calls_per_window) == (
        300, "possible", True, 7)
    with pytest.raises(ValidationError):
        discovery_with_profile(DiscoverySettings(top_groups=5), "likely_x4")


def _screened(db):
    add(db, "e1", liquidity=10.0)
    add(db, "e2", liquidity=10.0)
    add(db, "e3", liquidity=10.0)
    db.add_screen_pair("e1", "e2", "likely")
    db.add_screen_pair("e1", "e3", "possible")
    db.mark_events_screened(["e1", "e2", "e3"])


def test_the_profile_builds_likely_pair_groups_only(db):
    _screened(db)
    s = Settings(discovery=DiscoverySettings(profile="likely_x4"))
    groups = ranked_candidate_groups(db, s)
    assert [(g.kind, g.event_ids) for g in groups] == [("screened_pair", ["e1", "e2"])]
    legacy = {g.kind for g in ranked_candidate_groups(db, Settings())}
    assert legacy == {"screened_pair", KIND_INTRA}


def test_the_plan_counts_without_calling_anything(db):
    _screened(db)
    s = Settings(discovery=DiscoverySettings(profile="likely_x4"))
    plan = discovery_plan(db, s)
    assert plan["groups_built"] == {"screened_pair:likely": 1} and plan["screen_calls"] == 0
    assert plan["proposer_calls"] == {f"bulk:{HAIKU} x4": 4} and plan["remaining_calls"] == 4
    assert plan["window"]["max_calls_per_window"] == 1500 and plan["runs_needed"] == 1
    legacy = discovery_plan(db, Settings())
    assert legacy["groups_built"] == {"intra_event": 3, "screened_pair:likely": 1, "screened_pair:possible": 1}


# ------------------------------------------------------------------------------ lock


def test_one_discovery_run_per_data_directory(tmp_path):
    first = DiscoveryLock(tmp_path / "discovery.lock")
    first.acquire()
    try:
        with pytest.raises(DiscoveryBusy, match="pid"):
            DiscoveryLock(tmp_path / "discovery.lock").acquire(wait_s=0.2)
    finally:
        first.release()
    with DiscoveryLock(tmp_path / "discovery.lock"):
        pass


# ------------------------------------------------------------------------------ CLI


@pytest.fixture
def cli_env(tmp_path, monkeypatch):
    import httpx
    from typer.testing import CliRunner

    import apab.cli as cli

    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("APAB_CONFIG", raising=False)
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(lambda r: httpx.Response(500)))
    cfg = tmp_path / "config.toml"
    cfg.write_text('[general]\ndata_dir = "data"\ndb_path = "data/apab.db"\n')
    runner = CliRunner()

    def run(*args, code=0):
        res = runner.invoke(cli.app, ["--config", str(cfg), *args], env={"COLUMNS": "250"})
        assert res.exit_code == code, res.output
        return res
    return tmp_path, run, cli, monkeypatch


def test_cli_plan_and_profile(cli_env):
    tmp_path, run, _, _ = cli_env
    plan = json.loads(run("discover", "plan", "--profile", "likely_x4", "--json").stdout)
    assert plan["profile"] == "likely_x4" and plan["remaining_calls"] == 0
    assert "profile legacy" in run("discover", "plan").output
    assert "unknown profile" in run("discover", "plan", "--profile", "x9", code=2).output


def test_cli_llm_writes_a_json_summary_and_respects_the_lock(cli_env):
    tmp_path, run, cli, monkeypatch = cli_env
    monkeypatch.setattr(cli, "_llm_backend", lambda settings, *a, **k: (FakeBackend({}), settings))
    out = tmp_path / "summary.json"
    run("discover", "llm", "--profile", "likely_x4", "--json-summary", str(out))
    s = json.loads(out.read_text())
    assert s["profile"] == "likely_x4" and s["stop_reason"] == "" and s["calls"]["made"] == 0
    lock = DiscoveryLock(tmp_path / "data" / "discovery.lock")
    lock.acquire()
    try:
        res = run("discover", "llm", "--json-summary", str(out), code=1)
        assert "holds" in res.output
    finally:
        lock.release()


# ------------------------------------------------------------------------------ splitting over the world limit


def lines_reply(*lines_by_run):
    """Run i proposes one relationship with the constraint lines lines_by_run[i] (aliases A..F
    are the group's markets M1..M6); an empty tuple proposes nothing."""
    calls = {"n": 0}

    def respond(system, prompt, schema):
        lines = lines_by_run[calls["n"] % len(lines_by_run)]
        calls["n"] += 1
        m = refs(prompt)
        if not lines:
            return {"relationships": [], "notes": ""}
        return {"relationships": [{"title": "big", "markets": [{"ref": m[i], "alias": a} for i, a in enumerate("ABCDEF")],
                                   "constraints": list(lines), "reasoning": "", "edge_cases": [], "risks": [],
                                   "confidence": "high"}], "notes": ""}
    return respond


def split_settings(max_states=4, **kw):
    s = settings(**kw)
    s.strategy.max_states = max_states
    return s


def _rid(ms, lines, aliases):
    idx = {a: i for i, a in enumerate("ABCDEF")}
    return llm_relationship_id({a: ms[idx[a]].condition_id for a in aliases}, list(lines))


def test_split_proposal_by_component_and_by_line():
    from apab.discovery.pipeline import split_proposal

    prop = {"title": "t", "markets": [{"ref": f"M{i}", "alias": a} for i, a in enumerate("ABCDEF", 1)],
            "constraints": ["A -> B", "C -> D", "# a comment", "B -> E"], "confidence": "high"}
    parts = split_proposal(prop)
    assert [(p["constraints"], [m["alias"] for m in p["markets"]], k) for p, k in parts] == [
        (["A -> B", "B -> E"], ["A", "B", "E"], "component"), (["C -> D"], ["C", "D"], "component")]
    assert parts[0][0]["confidence"] == "high" and parts[0][0]["title"] == "t (part 1 of 2)"  # F: named by no line
    lines = split_proposal({**prop, "constraints": ["A -> B", "B -> C"]})  # one component: by line
    assert [(p["constraints"], k) for p, k in lines] == [(["A -> B"], "constraint"), (["B -> C"], "constraint")]
    assert len(split_proposal(prop, components=False)) == 3


async def test_a_proposal_over_the_world_limit_is_split_into_components(db):
    ms = add(db, "a", levels=(160, 150, 140, 130, 120, 110))
    be = FakeBackend({"propose": lines_reply(("A -> B", "C -> D"))})
    rep = await run_discovery(db, split_settings(max_states=4, proposer_runs=1), be)  # 3 x 3 = 9 worlds > 4
    ab, cd = _rid(ms, ["A -> B"], "AB"), _rid(ms, ["C -> D"], "CD")
    rels = {r.id: r for r in db.list_relationships()}
    assert set(rels) == {ab, cd} and all(r.status is RelationshipStatus.PROPOSED for r in rels.values())
    parent = _rid(ms, ["A -> B", "C -> D"], "ABCDEF")
    assert rels[ab].verification["split_of"] == parent and rels[ab].verification["split"] == "component"
    assert (rep.proposals_split, rep.split_pieces, rep.split_pieces_rejected) == (1, 2, {})
    assert run_summary(rep)["split"] == {"proposals_split": 1, "pieces": 2, "pieces_rejected": {}}


async def test_a_component_still_over_the_limit_is_split_by_line_and_a_bad_line_alone_is_rejected(db):
    ms = add(db, "a", levels=(160, 150, 140, 130, 120, 110))
    # A->B->C->D: 5 worlds > 4 -> one piece per line; "E or F" (3 worlds) stays
    # its own component within the limit
    be = FakeBackend({"propose": lines_reply(("A -> B", "B -> C", "C -> D", "E or F"))})
    rep = await run_discovery(db, split_settings(max_states=4, proposer_runs=1), be)
    rels = {r.id: r for r in db.list_relationships()}
    for lines, aliases in ((["A -> B"], "AB"), (["B -> C"], "BC"), (["C -> D"], "CD")):
        r = rels[_rid(ms, lines, aliases)]
        assert r.status is RelationshipStatus.PROPOSED and r.verification["split"] == "constraint"
    assert rels[_rid(ms, ["E or F"], "EF")].verification["split"] == "component"
    assert rep.split_pieces == 4 and rep.proposals_split == 1
    db2 = Database(":memory:")
    ms2 = add(db2, "b", levels=(160, 150, 140, 130, 120, 110))
    be2 = FakeBackend({"propose": lines_reply(("A or B or C", "D -> E"))})  # one line over the limit
    rep2 = await run_discovery(db2, split_settings(max_states=4, proposer_runs=1), be2)
    bad = db2.get_relationship(_rid(ms2, ["A or B or C"], "ABC"))
    assert bad.status is RelationshipStatus.REJECTED and rep2.split_pieces_rejected == {"world limit": 1}
    assert db2.get_relationship(_rid(ms2, ["D -> E"], "DE")).status is RelationshipStatus.PROPOSED
    db2.close()


async def test_pieces_inherit_the_runs_of_their_proposal(db):
    ms = add(db, "a", levels=(160, 150, 140, 130, 120, 110))
    be = FakeBackend({"propose": lines_reply(("A -> B", "C -> D"), (), ("A -> B",), ())})
    rep = await run_discovery(db, split_settings(max_states=4, proposer_runs=4), be)
    s = db.provenance_summary()
    ab, cd = _rid(ms, ["A -> B"], "AB"), _rid(ms, ["C -> D"], "CD")
    assert s[ab]["label"] == "llm_2_of_4" and [r["run_index"] for r in db.provenance(ab)] == [0, 2]
    assert s[cd]["label"] == "llm_1_of_4" and all(r["call_id"] for r in db.provenance(cd))
    assert rep.provenance_histogram == {"2/4": 1, "1/4": 1}


async def test_a_proposal_within_the_limit_is_not_split(db):
    ms = add(db, "a", levels=(160, 150, 140, 130, 120, 110))
    be = FakeBackend({"propose": lines_reply(("A -> B", "C -> D"))})
    rep = await run_discovery(db, split_settings(max_states=20_000, proposer_runs=1), be)
    (rel,) = db.list_relationships()
    assert rel.id == _rid(ms, ["A -> B", "C -> D"], "ABCDEF") and "split_of" not in rel.verification
    assert rep.proposals_split == 0 and rep.split_pieces == 0
