"""The fork of the catalog for a second proposer, the opus_all_x1 profile, the stratified
sample, its report, the stop time and the same-model cost estimate. Offline: fake backends only."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

import apab.discovery.pipeline as pipeline
from apab.config import DiscoverySettings, Settings, discovery_with_profile, stop_time_utc
from apab.discovery.candidates import pair_strength, ranked_candidate_groups
from apab.discovery.fork import FORK_KV, ForkError, fork_baseline, fork_catalog
from apab.discovery.llm import FakeBackend, estimate_cost
from apab.discovery.pipeline import (
    BUDGET_ATTEMPTS_KV,
    FAILED_RUNS_KV,
    REOPENED_KV,
    STOP_DEADLINE,
    STOP_GROUP_LIMIT,
    TOP_REPLY_KV,
    estimate_group_cost,
    fallback_group_cost,
    run_discovery,
)
from apab.discovery.plan import discovery_plan
from apab.discovery.sample import SampleError, draw_sample, load_sample, p90, sample_report
from apab.models import Event, Market
from apab.storage.db import LLM_FINDER, SCREEN_CALL_PREFIX, Database

HAIKU = "claude-haiku-5-5"
OPUS = "claude-opus-5-5"


def mk(cid, question, event):
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, event_title=f"Event {event}", end_date="2026-12-31T00:00:00Z",
                  description=f"This market resolves YES if {question.lower()} Otherwise NO.")


def add(db, event_id, levels=(150, 120, 100)):
    markets = [mk(f"{event_id}{i}", f"Will {event_id} reach {lv}k by Dec 31?", event_id) for i, lv in enumerate(levels)]
    db.upsert_events([Event(event_id, event_id, f"{event_id} thresholds", liquidity=10.0,
                            market_condition_ids=tuple(m.condition_id for m in markets))])
    db.upsert_markets(markets)
    return markets


def refs(prompt):
    return re.findall(r"### (M\d+)\n", prompt)


def proposal(m, hi, lo, confidence="high"):
    return {"title": "HI implies LO", "markets": [{"ref": m[hi], "alias": "HI"}, {"ref": m[lo], "alias": "LO"}],
            "constraints": ["HI -> LO"], "reasoning": "nested", "edge_cases": [], "risks": [],
            "confidence": confidence}


def proposer(*links):
    """Every call proposes the (hi, lo, confidence) links among the group's market refs."""
    def respond(system, prompt, schema):
        m = refs(prompt)
        return {"relationships": [proposal(m, hi, lo, c) for hi, lo, c in links], "notes": ""}
    return respond


def _no_code(s: Settings) -> Settings:
    s.discovery.code_ladders = s.discovery.code_price_links = s.discovery.code_number_links = False
    return s


def haiku_settings() -> Settings:
    return _no_code(Settings(discovery=DiscoverySettings(profile="likely_x4")))


def opus_settings(**kw) -> Settings:
    s = _no_code(Settings(discovery=DiscoverySettings(profile="opus_all_x1")))
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


PAIRS = [("a1", "a2", "likely"), ("b1", "b2", "likely"), ("c1", "c2", "likely"),
         ("d1", "d2", "possible"), ("e1", "e2", "possible"), ("f1", "f2", "possible"), ("g1", "g2", "possible")]


def catalog(db):
    for a, b, strength in PAIRS:
        add(db, a)
        add(db, b)
        db.add_screen_pair(a, b, strength)
    db.mark_events_screened([e for a, b, _ in PAIRS for e in (a, b)])
    db.mark_seen(SCREEN_CALL_PREFIX + "abc", "{}")
    db.mark_seen(SCREEN_CALL_PREFIX + "abc#2", "{}")


def files_digest(path: Path) -> str:
    h = hashlib.sha256()
    for p in (path, Path(f"{path}-wal")):
        if p.exists():
            h.update(p.read_bytes())
    return h.hexdigest()


@pytest.fixture
def source(tmp_path):
    """A run's catalog: screened pairs, and Haiku x4 (likely_x4) analysed every likely pair group."""
    path = tmp_path / "run" / "apab.db"
    db = Database(path)
    catalog(db)
    import asyncio

    rep = asyncio.run(run_discovery(db, haiku_settings(), FakeBackend({"propose": proposer((0, 1, "high"))})))
    assert rep.groups_examined == 3
    db.set_kv(BUDGET_ATTEMPTS_KV + "k1", "1")
    db.set_kv(FAILED_RUNS_KV + "k2", "2")
    db.set_kv(REOPENED_KV + "k3", "x")
    db.set_kv(TOP_REPLY_KV + "k4", "{}")
    db.set_kv("discovery.templates.count", "3")
    db.close()
    return path


def likely_keys(db, settings):
    return sorted(g.key for g in ranked_candidate_groups(db, settings) if pair_strength(g) == "likely")


# ------------------------------------------------------------------------------ fork


def test_fork_resets_the_copy_only_and_writes_the_baseline(source, tmp_path):
    before = files_digest(source)
    src = Database(source)
    seen_keys = likely_keys(src, opus_settings())
    assert all(src.was_seen(k) for k in seen_keys)
    n_rel = len(src._query("SELECT id FROM relationships"))
    max_event = src._query("SELECT MAX(id) FROM proposer_events")[0][0]
    max_call = src._query("SELECT MAX(id) FROM llm_calls")[0][0]
    pairs = src.screen_pairs()
    src.close()
    before = files_digest(source)

    into = tmp_path / "opus" / "apab.db"
    res = fork_catalog(source, into, label="opus-1", data_dir=source.parent)
    assert files_digest(source) == before  # never written
    assert res["reset"]["group_marks"] == 3 and res["reset"]["llm_calls"] == max_call
    assert res["reset"]["kv"] == {BUDGET_ATTEMPTS_KV: 1, FAILED_RUNS_KV: 1, REOPENED_KV: 1, TOP_REPLY_KV: 1}
    assert res["kept"]["screen_call_marks"] == 2 and res["kept"]["relationships"] == n_rel

    fork = Database(into)
    try:
        assert fork.screen_pairs() == pairs and len(fork.screened_events()) == 14
        assert fork.was_seen(SCREEN_CALL_PREFIX + "abc") and fork.was_seen(SCREEN_CALL_PREFIX + "abc#2")
        assert not any(fork.was_seen(k) for k in seen_keys)
        assert fork._query("SELECT COUNT(*) FROM llm_calls")[0][0] == 0
        assert fork.get_kv(BUDGET_ATTEMPTS_KV + "k1") is None and fork.get_kv(TOP_REPLY_KV + "k4") is None
        assert fork.get_kv("discovery.templates.count") == "3"  # not the proposer's bookkeeping: kept
        base = fork_baseline(fork)
        assert base is not None and json.loads(fork.get_kv(FORK_KV)) == base
        assert (base["label"], base["from"], base["max_proposer_event"]) == ("opus-1", str(source.resolve()), max_event)
        assert base["max_relationship_rowid"] == fork._query("SELECT MAX(rowid) FROM relationships")[0][0]
    finally:
        fork.close()


def test_fork_refuses_an_existing_target_the_source_and_its_data_directory(source, tmp_path):
    before = files_digest(source)
    with pytest.raises(ForkError, match="source catalog itself"):
        fork_catalog(source, source, label="x")
    with pytest.raises(ForkError, match="data directory"):
        fork_catalog(source, source.parent / "other.db", label="x", data_dir=source.parent)
    existing = tmp_path / "taken.db"
    existing.write_text("")
    with pytest.raises(ForkError, match="exists"):
        fork_catalog(source, existing, label="x")
    with pytest.raises(ForkError, match="no catalog"):
        fork_catalog(tmp_path / "missing.db", tmp_path / "new.db", label="x")
    with pytest.raises(ForkError, match="label"):
        fork_catalog(source, tmp_path / "new.db", label=" ")
    assert existing.read_text() == "" and not (tmp_path / "new.db").exists()
    assert files_digest(source) == before


@pytest.fixture
def fork(source, tmp_path):
    into = tmp_path / "opus" / "apab.db"
    fork_catalog(source, into, label="opus-1")
    db = Database(into)
    yield db
    db.close()


# ------------------------------------------------------------------------------ the Opus pass on the fork


async def test_opus_reanalyses_the_groups_the_source_saw_and_keeps_haiku_relationships(fork):
    old_max_call = int(fork._query("SELECT seq FROM sqlite_sequence WHERE name = 'llm_calls'")[0][0])
    haiku_rows = {r["id"]: (r["status"], r["updated_at"]) for r in fork._query(
        "SELECT id, status, updated_at FROM relationships")}
    be = FakeBackend({"propose": proposer((0, 1, "high"), (1, 2, "high"))})
    s = opus_settings()
    rep = await run_discovery(fork, s, be)
    assert rep.groups_examined == 7 and rep.groups_by_tier == {"bulk": 7}
    assert {c["model"] for c in be.calls} == {OPUS} and {c["effort"] for c in be.calls} == {"high"}
    assert len(be.calls) == 7  # proposer_runs 1
    assert all(fork.was_seen(k) for k in likely_keys(fork, s))
    for rid, (status, updated) in haiku_rows.items():
        rel = fork.get_relationship(rid)
        assert (str(rel.status), rel.updated_at) == (status, updated)  # no status change
        rows = fork.provenance(rid)
        assert {r["model"] for r in rows if r["finder"] == LLM_FINDER} == {HAIKU, OPUS}
        opus = [r for r in rows if r["model"] == OPUS]
        assert len(opus) == 1 and opus[0]["call_id"] > old_max_call  # new call ids never reuse the old ones
    new = [r for r in fork._query("SELECT id, source FROM relationships") if r["id"] not in haiku_rows]
    assert new and {r["source"] for r in new} == {f"llm:{OPUS}"}


# ------------------------------------------------------------------------------ the sample


def test_the_sample_is_stratified_and_the_same_for_the_same_seed(fork):
    s = opus_settings()
    one = draw_sample(fork, s, name="s1", likely=2, possible=3, seed=7)
    again = draw_sample(fork, s, name="s1", likely=2, possible=3, seed=7, replace=True)
    assert one["strata"] == again["strata"]
    assert sorted(one["strata"].values()) == ["likely"] * 2 + ["possible"] * 3
    assert one["unseen_at_draw"] == {"likely": 3, "possible": 4} and one["model"] == OPUS
    by_key = {g.key: pair_strength(g) for g in ranked_candidate_groups(fork, s)}
    assert all(by_key[k] == v for k, v in one["strata"].items())
    with pytest.raises(SampleError, match="exists"):
        draw_sample(fork, s, name="s1", likely=1, possible=1, seed=7)
    every = draw_sample(fork, s, name="all", likely=10, possible=10, seed=1)
    assert len(every["strata"]) == 7  # fewer unseen than asked: all of them
    some_key = next(iter(every["strata"]))
    fork.mark_seen(some_key, "{}")
    assert some_key not in draw_sample(fork, s, name="s2", likely=10, possible=10, seed=1)["strata"]
    assert load_sample(fork, "s1")["seed"] == 7


async def test_a_sample_run_touches_only_its_groups_and_resumes(fork):
    s = opus_settings(max_parallel_calls=1)
    rec = draw_sample(fork, s, name="s", likely=1, possible=1, seed=3)
    keys = set(rec["strata"])
    be = FakeBackend({"propose": proposer()})
    first = await run_discovery(fork, s, be, only_keys=keys, max_groups=1)
    assert first.groups_examined == 1 and first.groups_unseen == 2 and first.groups_built == 2
    assert first.stop_reason == STOP_GROUP_LIMIT and first.remaining_groups == 1
    second = await run_discovery(fork, s, be, only_keys=keys)
    assert second.groups_examined == 1 and second.groups_unseen == 1 and second.remaining_groups == 0
    third = await run_discovery(fork, s, be, only_keys=keys)
    assert third.groups_examined == 0
    seen = {g.key for g in ranked_candidate_groups(fork, s) if fork.was_seen(g.key)}
    assert seen == keys and len(be.calls) == 2


async def test_the_sample_report_on_known_costs(fork):
    s = opus_settings()
    likely = likely_keys(fork, s)
    rec = draw_sample(fork, s, name="s", likely=2, possible=1, seed=5)
    # (0, 1): Haiku's relationship on the likely groups ("found too"); (1, 2): new; (2, 0) low confidence: rejected
    be = FakeBackend({"propose": proposer((0, 1, "high"), (1, 2, "high"), (2, 0, "low"))},
                     usage={"propose": (1000, 200)})
    rep = await run_discovery(fork, s, be, only_keys=set(rec["strata"]))
    assert rep.groups_examined == 3
    out = sample_report(fork, s, "s")
    per_call = estimate_cost(OPUS, 1000, 200)
    assert per_call == pytest.approx(0.008)
    for g in out["groups"]:
        assert g["state"] == "analysed" and g["calls"] == 1 and g["api_cost_usd"] == pytest.approx(per_call)
        assert (g["input_tokens"], g["output_tokens"]) == (1000, 200) and g["seconds"] >= 0
        assert g["proposed"] == 3 and g["model_only_rejected"] == 1
        if g["key"] in likely:
            assert (g["found_too"], g["new"]) == (1, 1)
        else:
            assert (g["found_too"], g["new"]) == (0, 2)
    li, po = out["strata"]["likely"], out["strata"]["possible"]
    assert (li["analysed"], po["analysed"]) == (2, 1)
    assert li["mean_api_cost_usd"] == pytest.approx(per_call) and li["p90_calls"] == 1.0
    assert (li["mean_new"], li["mean_found_too"], po["mean_new"]) == (1.0, 1.0, 2.0)
    assert (li["unseen_now"], po["unseen_now"]) == (1, 3)
    assert li["extrapolated"]["api_cost_usd"] == pytest.approx(per_call)
    assert po["extrapolated"]["new_relationships"] == pytest.approx(6.0)
    assert out["extrapolated_total"]["calls"] == pytest.approx(4.0)
    assert any("weekly" in line for line in out["cannot_know"])
    with pytest.raises(SampleError):
        sample_report(fork, s, "missing")


def test_p90_is_the_nearest_rank():
    assert p90([]) is None and p90([3.0]) == 3.0
    assert p90([float(i) for i in range(1, 11)]) == 9.0 and p90([1.0, 2.0]) == 2.0


# ------------------------------------------------------------------------------ stop time


async def test_no_group_is_started_at_or_after_the_stop_time(fork, monkeypatch):
    s = opus_settings(max_parallel_calls=1)
    be = FakeBackend({"propose": proposer()})
    past = datetime.now(UTC) - timedelta(minutes=1)
    rep = await run_discovery(fork, s, be, until=past)
    assert rep.groups_examined == 0 and rep.stop_reason == STOP_DEADLINE and not be.calls
    assert rep.remaining_groups == 7

    # mid-run: the clock passes the stop time during the first group's call
    deadline = datetime.now(UTC) + timedelta(hours=1)
    late = {"on": False}
    real = pipeline._now_ms

    def respond(system, prompt, schema):
        late["on"] = True
        return {"relationships": [], "notes": ""}

    monkeypatch.setattr(pipeline, "_now_ms", lambda: real() + (7_200_000 if late["on"] else 0))
    rep = await run_discovery(fork, s, FakeBackend({"propose": respond}), until=deadline)
    assert rep.groups_examined == 1 and rep.stop_reason == STOP_DEADLINE and rep.remaining_groups == 6
    monkeypatch.setattr(pipeline, "_now_ms", real)
    # the setting, resumable: the rest is done by a later run
    s.discovery.stop_at_utc = (datetime.now(UTC) + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M")
    rep = await run_discovery(fork, s, be)
    assert rep.groups_examined == 6 and rep.stop_reason == ""


def test_stop_time_forms():
    now = datetime(2026, 12, 6, 23, 10, tzinfo=UTC)
    assert stop_time_utc("21:30", now) == datetime(2026, 12, 6, 21, 30, tzinfo=UTC)  # today, even when past
    assert stop_time_utc("2026-12-07T21:30", now) == datetime(2026, 12, 7, 21, 30, tzinfo=UTC)
    assert stop_time_utc("", now) is None
    for bad in ("25:00", "9", "tomorrow"):
        with pytest.raises(ValueError):
            stop_time_utc(bad, now)
    with pytest.raises(ValidationError):
        DiscoverySettings(stop_at_utc="21h30")
    assert DiscoverySettings(stop_at_utc="21:30").stop_at_utc == "21:30"


# ------------------------------------------------------------------------------ profile, plan, estimate


def test_the_opus_profile_passes_apply_profile():
    d = DiscoverySettings(profile="opus_all_x1")
    assert (d.bulk_proposer_model, d.bulk_proposer_effort, d.proposer_runs, d.top_groups) == (OPUS, "high", 1, 0)
    assert (d.screen_min_strength, d.screen_runs, d.screen_split_pairs, d.title_screen) == ("possible", 2, True, True)
    assert (d.intra_event_groups, d.cross_event_groups, d.verify_mode, d.skip_taker_delayed) == (
        False, False, "on_demand", True)
    assert d.prompt_notes == DiscoverySettings(profile="likely_x4").prompt_notes
    assert d.cross_event_notes == DiscoverySettings(profile="likely_x4").cross_event_notes
    assert (d.max_parallel_calls, d.max_calls_per_window, d.max_cost_usd_per_day) == (4, 350, 600.0)
    assert DiscoverySettings(profile="opus_all_x1", opus_proposer_model="claude-opus-5").bulk_proposer_model == \
        "claude-opus-5"
    assert DiscoverySettings(profile="opus_all_x1", max_calls_per_window=200).max_calls_per_window == 200
    cfg = Settings.model_validate({"discovery": {"profile": "opus_all_x1", "bulk_proposer_model": OPUS}})
    assert cfg.discovery.bulk_proposer_model == OPUS
    for bad in ({"screen_min_strength": "likely"}, {"bulk_proposer_model": "claude-sonnet-5-5"},
                {"bulk_proposer_effort": "low"}, {"proposer_runs": 2}):
        with pytest.raises(ValidationError):
            DiscoverySettings(profile="opus_all_x1", **bad)
    switched = discovery_with_profile(DiscoverySettings(profile="likely_x4"), "opus_all_x1")
    assert (switched.profile, switched.bulk_proposer_model, switched.proposer_runs) == ("opus_all_x1", OPUS, 1)
    assert DiscoverySettings(profile="likely_x4").bulk_proposer_model == HAIKU  # unchanged


def test_the_plan_on_a_fork_counts_both_strengths_and_opus_calls(fork):
    plan = discovery_plan(fork, opus_settings())
    assert plan["profile"] == "opus_all_x1"
    assert plan["groups_built"] == {"screened_pair:likely": 3, "screened_pair:possible": 4}
    assert plan["groups_unseen"] == {"screened_pair:likely": 3, "screened_pair:possible": 4}
    assert plan["proposer_calls"] == {f"bulk:{OPUS} x1": 7} and plan["screen_calls"] == 0


def test_the_group_cost_estimate_uses_the_same_models_history(tmp_path):
    db = Database(tmp_path / "c.db")
    try:
        s = opus_settings()
        for _ in range(3):
            db.record_llm_call("fake", HAIKU, "propose:bulk", input_tokens=1000, output_tokens=100, ok=True,
                               api_cost_usd=0.01)
        assert estimate_group_cost(db, s, "bulk", runs=1, verify=False, model=HAIKU) == pytest.approx(0.01)
        opus = estimate_group_cost(db, s, "bulk", runs=1, verify=False, model=OPUS)
        assert opus == pytest.approx(fallback_group_cost(s, "bulk", runs=1, verify=False)) and opus > 0.01
        db.record_llm_call("fake", OPUS + "-20261101", "propose:bulk", input_tokens=1, output_tokens=1, ok=True,
                           api_cost_usd=0.5)  # a served snapshot id is the same model
        assert estimate_group_cost(db, s, "bulk", runs=2, verify=False, model=OPUS) == pytest.approx(1.0)
        assert estimate_group_cost(db, s, "bulk", runs=1, verify=False) == pytest.approx((0.03 + 0.5) / 4)
    finally:
        db.close()


# ------------------------------------------------------------------------------ CLI


def test_cli_fork_sample_run_and_report(source, tmp_path, monkeypatch):
    import httpx
    from typer.testing import CliRunner

    import apab.cli as cli

    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("APAB_CONFIG", raising=False)
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(lambda r: httpx.Response(500)))
    run_cfg = tmp_path / "run.toml"
    run_cfg.write_text(f'[general]\ndata_dir = "{source.parent}"\ndb_path = "{source}"\n')
    opus_dir = tmp_path / "apab-opus"
    opus_cfg = tmp_path / "opus.toml"
    opus_cfg.write_text(f'[general]\ndata_dir = "{opus_dir / "data"}"\ndb_path = "{opus_dir / "data" / "apab.db"}"\n'
                        '[discovery]\nprofile = "opus_all_x1"\n')
    runner = CliRunner()

    def run(cfg, *args, code=0):
        res = runner.invoke(cli.app, ["--config", str(cfg), *args], env={"COLUMNS": "250"})
        assert res.exit_code == code, res.output
        return res

    before = files_digest(source)
    out = json.loads(run(run_cfg, "discover", "fork", "--into", str(opus_dir / "data" / "apab.db"), "--label", "o1",
                         "--json").stdout)
    assert out["reset"]["group_marks"] == 3 and files_digest(source) == before
    assert "exists" in run(run_cfg, "discover", "fork", "--into", str(opus_dir / "data" / "apab.db"), "--label", "o1",
                           code=1).output
    assert "itself" in run(run_cfg, "discover", "fork", "--into", str(source), "--label", "o1", code=1).output

    drawn = json.loads(run(opus_cfg, "discover", "sample", "--name", "s", "--likely", "1", "--possible", "1",
                           "--seed", "9", "--json").stdout)
    assert sorted(drawn["strata"].values()) == ["likely", "possible"]

    def fake_backend(settings, *a, **k):
        _no_code(settings)
        return FakeBackend({"propose": proposer((0, 1, "high"))}, usage={"propose": (100, 10)}), settings

    async def no_change(*a, **k):  # the clarifications of Polymarket: nothing failed, nothing changed
        from apab.discovery.catalog import ClarificationRefresh  # noqa: PLC0415

        return ClarificationRefresh()

    monkeypatch.setattr(cli, "_llm_backend", fake_backend)
    monkeypatch.setattr(pipeline, "refresh_clarifications", no_change)
    summary = tmp_path / "sum.json"
    run(opus_cfg, "discover", "llm", "--sample", "s", "--until", "2099-01-01T00:00", "--json-summary", str(summary))
    got = json.loads(summary.read_text())
    assert got["profile"] == "opus_all_x1" and got["groups"]["analysed"] == 2 and got["calls"]["screen_ok"] == 0
    rep = json.loads(run(opus_cfg, "discover", "sample-report", "s", "--json").stdout)
    assert [g["state"] for g in rep["groups"]] == ["analysed", "analysed"] and rep["model"] == OPUS
    assert "Not known" in run(opus_cfg, "discover", "sample-report", "s").output
    assert "no sample" in run(opus_cfg, "discover", "llm", "--sample", "nope", code=1).output
    assert "HH:MM" in run(opus_cfg, "discover", "llm", "--until", "soon", code=2).output
    res = run(opus_cfg, "discover", "llm", "--until", "2000-01-01T00:00")
    assert "stop time reached" in res.output
    assert json.loads(run(opus_cfg, "discover", "plan", "--json").stdout)["profile"] == "opus_all_x1"


def test_fork_while_another_process_holds_the_source_open(source, tmp_path):
    writer = Database(source)  # the nightly job, say: committed rows still in its WAL
    try:
        writer.set_kv("written.meanwhile", "1")
        before = files_digest(source)
        fork_catalog(source, tmp_path / "f" / "apab.db", label="x")
        assert files_digest(source) == before
        writer.set_kv("after.fork", "1")  # the source stays writable
    finally:
        writer.close()
    copy = Database(tmp_path / "f" / "apab.db")
    try:
        assert copy.get_kv("written.meanwhile") == "1" and copy.get_kv("after.fork") is None
    finally:
        copy.close()
