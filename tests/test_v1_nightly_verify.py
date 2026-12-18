"""The nightly judge (``apab daily`` step ``verify``, apab.discovery.verify.judge_night), ``apab
discover judge`` and ``apab daily install-launchd --label``. Offline: fake backends only, observe.db
written by the real store."""

import asyncio
import plistlib
import sqlite3
import time
from dataclasses import replace
from datetime import UTC, datetime

import pytest
from test_discovery_verify import proposed, verdict
from test_discovery_verify import settings as _settings
from test_discovery_verify_requests import T0, Lock, Wall, observe_db, results, sample_entry, windows
from typer.testing import CliRunner

import apab.cli as cli
from apab.daily import (
    FAILED,
    HOLD_STEPS,
    LAUNCHD_LABEL,
    OK,
    SKIPPED,
    STEP_FUNCTIONS,
    STEPS,
    WARNING,
    run_daily,
)
from apab.discovery.llm import FakeBackend, UsageLimitReached
from apab.discovery.pipeline import TEMPLATE_OF
from apab.discovery.prompts import _other_markets, current_time_line, format_market
from apab.discovery.templates import template_counters
from apab.discovery.verify import (
    NIGHT_CAP,
    NIGHT_DONE,
    NIGHT_TIME,
    STATE_OF_TODAY,
    NightRefused,
    judge_night,
    judge_relationships,
    share_allocation,
    verify_from_requests,
    verify_relationships,
)
from apab.models import RelationshipStatus
from apab.observe.gap import Gap
from apab.observe.status import reload_hold_path
from apab.observe.verify_requests import sample_u
from apab.storage.db import Database

ST = RelationshipStatus
DAYS = (("w1", "November 12"), ("w2", "November 19"), ("w3", "November 26"))


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "apab.db")
    yield d
    d.close()


def settings(tmp_path=None, **kw):
    s = _settings(**{"nightly_verify": True, **kw})
    if tmp_path is not None:
        s.general.data_dir = str(tmp_path)
        s.general.db_path = str(tmp_path / "apab.db")
    return s


async def daily(*a, **kw):
    """run_daily from a test that runs an event loop (the step runs its own)."""
    return await asyncio.to_thread(run_daily, *a, **kw)


def which(prompt):
    return next(e for e, day in DAYS if day in prompt)


def snapshot(path, skip=("llm_calls",)):
    """Every table's rows (and the schema) of a SQLite file, except ``skip`` (and the llm_calls
    counter of sqlite_sequence)."""
    conn = sqlite3.connect(path)
    try:
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")]
        out = {t: sorted(map(repr, conn.execute(f"SELECT * FROM {t}").fetchall())) for t in tables if t not in skip}
        if "sqlite_sequence" in out:
            out["sqlite_sequence"] = sorted(map(repr, conn.execute(
                f"SELECT * FROM sqlite_sequence WHERE name NOT IN ({','.join('?' * len(skip))})", skip)))
        out["__schema__"] = sorted(r[0] or "" for r in conn.execute("SELECT sql FROM sqlite_master"))
    finally:
        conn.close()
    return out


def schema(path):
    conn = sqlite3.connect(path)
    try:
        return sorted((r[0], r[1] or "") for r in conn.execute("SELECT name, sql FROM sqlite_master"))
    finally:
        conn.close()


async def night(db, store, backend, wall=None, *, s=None, lock=None, **kw):
    store.flush()
    return await judge_night(db, s or settings(), backend, observe_db=store.path, lock=lock or Lock(),
                             wall_ms=wall or Wall(), **kw)


def three_requests(store, vr, rels):
    """w3 open (peak 9), w2 open (peak 3), w1 near, plus a sample request of w1."""
    w2, w3 = windows(store, (rels["w2"].id, T0 + 5, None, 3.0), (rels["w3"].id, T0 + 6, T0 + 7, 9.0))
    vr.on_universe([sample_entry(rels["w1"], "k1")], T0)
    vr.on_near(rels["w1"].id, Gap(0.01, ("t",), 10.0), T0 + 1)
    vr.on_window_open(rels["w2"].id, w2, -0.01, 10.0, T0 + 5)
    vr.on_window_open(rels["w3"].id, w3, -0.02, 10.0, T0 + 6)
    store.flush()


# ====================================================================== what it judges, in which order


async def test_open_by_peak_then_sample_near_never_one_judge_and_the_report(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    three_requests(store, vr, rels)
    wall = Wall()
    order = []

    def answer(system, prompt, schema):
        order.append(which(prompt))
        wall.t += Wall.MODEL_MS
        if which(prompt) == "w3":
            return {**verdict("invalid"), "failure_category": "wrong_direction", "counterexample": "dip to 50k only"}
        return verdict()

    be = FakeBackend({"verify": answer})
    rep = await night(db, store, be, wall, s=settings(verify_parallel=1))
    assert order == ["w3", "w2", "w1"]  # open by peak profit, then the sample; one judge each
    got = {(r["rid"], r["trigger"]): r for r in results(db).values()}
    assert (rels["w1"].id, "near") not in got  # near is never served
    assert {k[1] for k in got} == {"open", "sample"}
    for r in got.values():
        assert r["calls"] == 1 and r["reused"] == 0 and r["done_ms"] - r["picked_ms"] == Wall.MODEL_MS + 1
    w3 = got[(rels["w3"].id, "open")]
    assert (w3["verdict"], w3["failure_category"]) == ("invalid", "wrong_direction")
    assert any("dip to 50k only" in i for i in w3["issues"])  # the counterexample is kept
    assert {r["status_after"] for r in got.values()} == {"proposed"}
    assert all(db.get_relationship(r.id).status is ST.PROPOSED for r in rels.values())
    s = rep.summary()
    assert (s["judged"], s["calls"], s["reused"], s["errors"], s["wrong_direction"]) == (3, 3, 0, 0, 1)
    assert s["verdicts"] == {"open": {"valid": 1, "invalid": 1, "uncertain": 0},
                             "sample": {"valid": 1, "invalid": 0, "uncertain": 0}}
    assert s["pending_left"] == {"sample": 0, "near": 1, "open": 0}
    assert s["judge_s"]["median"] == s["judge_s"]["p90"] == (Wall.MODEL_MS + 1) / 1000
    assert s["delay_s"]["median"] > 0
    assert s["invalid_with_windows"] == {"relationships": 1, "peak_profit_sum": 9.0, "ids": [rels["w3"].id]}
    assert s["stopped"] == NIGHT_DONE and "wrong_direction 1" in rep.line()
    # a second night: nothing left of open / sample, the near request still waits
    rep2 = await night(db, store, be, wall)
    assert rep2.judged == 0 and len(order) == 3 and rep2.pending_after["near"] == 1


async def test_sample_round_robin_by_u_after_open(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    lo, hi = sorted(("k-a", "k-b"), key=lambda k: sample_u(vr.seed, k))
    vr.on_universe([sample_entry(rels["w2"], hi), sample_entry(rels["w3"], lo)], T0)
    order = []
    be = FakeBackend({"verify": lambda system, prompt, schema: (order.append(which(prompt)), verdict())[1]})
    await night(db, store, be, s=settings(verify_parallel=1))
    assert order == ["w3", "w2"]  # increasing u


def test_shares_of_the_night():
    shares = {"open": 0.7, "sample": 0.3}
    none = {"open": 0, "sample": 0}
    assert share_allocation(10, none, {"open": 50, "sample": 50}, shares, order=["open", "sample"]) == {
        "open": 7, "sample": 3}
    # an unused share goes to the other
    assert share_allocation(10, none, {"open": 2, "sample": 50}, shares, order=["open", "sample"]) == {
        "open": 2, "sample": 8}
    assert share_allocation(10, {"open": 4, "sample": 0}, {"open": 50, "sample": 50}, shares,
                            order=["open", "sample"]) == {"open": 3, "sample": 3}


class SlowBackend(FakeBackend):
    """Concurrent fake: each call sleeps (per relationship) and the peak concurrency is recorded."""

    def __init__(self, delays, data=None):
        super().__init__({"verify": lambda system, prompt, schema: dict(data or verdict())})
        self.delays = delays
        self.inflight = 0
        self.peak = 0

    async def complete_json(self, **kw):
        self.inflight += 1
        self.peak = max(self.peak, self.inflight)
        try:
            await asyncio.sleep(self.delays[which(kw["prompt"])])
            return await super().complete_json(**kw)
        finally:
            self.inflight -= 1


async def test_parallel_judging_reserves_the_share_and_times_each_relationship(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    ids = windows(store, *((rels[e].id, T0 + i, None, float(9 - i)) for i, e in enumerate(("w1", "w2", "w3"))))
    for i, e in enumerate(("w1", "w2", "w3")):
        vr.on_window_open(rels[e].id, ids[i], -0.01, 1.0, T0 + i)
    be = SlowBackend({"w1": 0.20, "w2": 0.05, "w3": 0.05})
    loop_ms = lambda: int(time.monotonic() * 1000)  # noqa: E731
    # cap 2 with 4 in parallel: the share is reserved before each judgement starts, so a third never starts
    rep = await night(db, store, be, loop_ms, s=settings(verify_parallel=4, verify_max_per_night=2))
    assert be.peak == 2 and len(be.calls) == 2 and rep.judged == 2 and rep.stopped == NIGHT_CAP
    assert rep.pending_after["open"] == 1
    assert {r["rid"] for r in results(db).values()} == {rels["w1"].id, rels["w2"].id}  # the best peaks
    # the next night: the one left
    rep = await night(db, store, SlowBackend({"w3": 0.0}), loop_ms, s=settings(verify_max_per_night=10))
    assert rep.judged == 1 and rep.stopped == NIGHT_DONE


async def test_picked_and_done_per_relationship_under_parallel_judging(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    ids = windows(store, *((rels[e].id, T0 + i, None, float(9 - i)) for i, e in enumerate(("w1", "w2", "w3"))))
    for i, e in enumerate(("w1", "w2", "w3")):
        vr.on_window_open(rels[e].id, ids[i], -0.01, 1.0, T0 + i)
    be = SlowBackend({"w1": 0.3, "w2": 0.3, "w3": 0.3})
    rep = await night(db, store, be, lambda: int(time.monotonic() * 1000), s=settings(verify_parallel=2))
    assert be.peak == 2 and rep.judged == 3
    rows = sorted(results(db).values(), key=lambda r: r["picked_ms"])
    for r in rows:  # each one's own judgement (~300 ms), never the wait for a slot (>= 600 ms for the third)
        assert 280 <= r["done_ms"] - r["picked_ms"] < 560, r
    assert rows[2]["picked_ms"] - rows[0]["picked_ms"] >= 280  # the third started when a slot came free


async def test_time_limit_stops_new_judgements(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    three_requests(store, vr, rels)
    clock = {"t": 0.0}

    def answer(system, prompt, schema):
        clock["t"] += 61.0  # one judgement takes past the limit
        return verdict()

    rep = await night(db, store, FakeBackend({"verify": answer}), s=settings(verify_parallel=1, verify_max_minutes=1),
                      monotonic=lambda: clock["t"])
    assert rep.judged == 1 and rep.stopped == NIGHT_TIME
    assert rep.pending_after["open"] + rep.pending_after["sample"] == 2


async def test_usage_limit_leaves_the_rest_pending_and_the_step_warns(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    three_requests(store, vr, rels)
    calls = []

    def factory(s):
        calls.append(1)
        return FakeBackend({"verify": [UsageLimitReached("usage limit reached")] * 5})

    code, rec = await daily(settings(tmp_path, verify_parallel=1), only="verify", backend_factory=factory)
    step = rec["steps"]["verify"]
    assert step["status"] == WARNING and step["message"].startswith("usage limit, 3 left"), step
    assert code == 0 and calls == [1]
    assert results(db) == {}  # nothing answered: all pending for a later night
    assert step["summary"]["stopped"] == "usage_limit" and step["summary"]["calls"] == 1


async def test_a_reached_day_cost_cap_is_reported_not_silent(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    vr.on_universe([sample_entry(rels["w1"], "k1")], T0)
    store.flush()
    db.record_llm_call("fake", "m", "propose", ok=True, api_cost_usd=5.0)  # the llm step spent the day's cap
    be = FakeBackend({"verify": [verdict()]})
    code, rec = await daily(settings(tmp_path, max_cost_usd_per_day=1.0), only="verify", backend_factory=lambda s: be)
    step = rec["steps"]["verify"]
    assert step["status"] == WARNING and "cost cap" in step["message"] and "1 left" in step["message"], step
    assert be.calls == []


# ====================================================================== no side effect


async def _template_conflict_setup(db, tmp_path, trigger):
    """w1 verified for real (its template says valid), w2 inherits it (VERIFIED), w3 PROPOSED;
    one request of ``trigger`` for each."""
    rels = await proposed(db)
    await verify_relationships(db, _settings(), FakeBackend({"verify": [verdict()] * 2}), include_all=True,
                               max_relationships=2)
    assert db.get_relationship(rels["w2"].id).verification[TEMPLATE_OF]
    store, vr = observe_db(tmp_path, rels)
    ids = windows(store, *((rels[e].id, T0 + 5, None, 1.0) for e in ("w1", "w2", "w3")))
    for i, e in enumerate(("w1", "w2", "w3")):
        if trigger == "near":
            vr.on_near(rels[e].id, Gap(0.01, (), 1.0), T0)
        else:
            vr.on_window_open(rels[e].id, ids[i], -0.01, 1.0, T0 + 5)
    store.flush()
    return rels, store


INVALID = FakeBackend({"verify": lambda system, prompt, schema: verdict("invalid")})


async def test_a_conflicting_template_changes_nothing_from_a_request_verification(db, tmp_path):
    rels, store = await _template_conflict_setup(db, tmp_path, "near")
    before = snapshot(tmp_path / "apab.db", skip=("llm_calls", "verification_results"))
    counters = template_counters(db)
    # the manual command with template reuse ON and every reuse audited: w3's "invalid" disagrees
    # with the template - this must not mark it in conflict or suspend w2
    be = FakeBackend({"verify": lambda system, prompt, schema: verdict("invalid")})
    await verify_from_requests(db, _settings(template_audit_share=1.0), be, observe_db=store.path, lock=Lock(),
                               wall_ms=Wall(), once=True)
    assert len(be.calls) == 1 and results(db)  # w3 audited for real: invalid
    assert snapshot(tmp_path / "apab.db", skip=("llm_calls", "verification_results")) == before
    assert template_counters(db) == counters
    assert db.get_relationship(rels["w2"].id).status is ST.VERIFIED


async def test_the_nightly_judge_under_a_conflicting_template_changes_nothing(db, tmp_path):
    rels, store = await _template_conflict_setup(db, tmp_path, "open")
    before = snapshot(tmp_path / "apab.db", skip=("llm_calls", "verification_results"))
    counters = template_counters(db)
    be = FakeBackend({"verify": lambda system, prompt, schema: verdict("invalid")})
    # template reuse on and audits at 1.0 in the config: the step turns reuse off (every verdict its own)
    rep = await night(db, store, be, s=settings(template_audit_share=1.0))
    assert rep.judged == 3 and len(be.calls) == 3 and len(rep.invalid) == 3  # the VERIFIED ones judged too
    assert snapshot(tmp_path / "apab.db", skip=("llm_calls", "verification_results")) == before
    assert template_counters(db) == counters
    got = {r["rid"]: r["status_after"] for r in results(db).values()}
    assert got == {rels["w1"].id: "verified", rels["w2"].id: "verified", rels["w3"].id: "proposed"}


async def test_a_suspended_relationship_is_judged_without_a_status_write_retired_never(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    db.set_relationship_status(rels["w1"].id, ST.SUSPENDED, note="a person holds it")
    db.set_relationship_status(rels["w2"].id, ST.RETIRED, note="gone")
    store, vr = observe_db(tmp_path, rels)
    ids = windows(store, (rels["w1"].id, T0, None, 2.0), (rels["w2"].id, T0, None, 1.0))
    vr.on_window_open(rels["w1"].id, ids[0], -0.01, 1.0, T0)
    vr.on_window_open(rels["w2"].id, ids[1], -0.01, 1.0, T0)
    store.flush()
    before = snapshot(tmp_path / "apab.db", skip=("llm_calls", "verification_results"))
    be = FakeBackend({"verify": lambda system, prompt, schema: verdict("invalid")})
    rep = await night(db, store, be)
    got = {r["rid"]: r for r in results(db).values()}
    assert (got[rels["w1"].id]["verdict"], got[rels["w1"].id]["status_after"]) == ("invalid", "suspended")
    assert got[rels["w2"].id]["verdict"] is None and got[rels["w2"].id]["calls"] == 0  # retired: never judged
    assert rep.judged == 1 and len(be.calls) == 1
    assert snapshot(tmp_path / "apab.db", skip=("llm_calls", "verification_results")) == before


async def test_without_judge_any_status_a_held_relationship_is_not_judged(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    db.set_relationship_status(rels["w1"].id, ST.SUSPENDED, note="a person holds it")
    store, vr = observe_db(tmp_path, rels)
    ids = windows(store, (rels["w1"].id, T0, None, 2.0))
    vr.on_window_open(rels["w1"].id, ids[0], -0.01, 1.0, T0)
    be = FakeBackend({"verify": [verdict()]})
    rep = await night(db, store, be, s=settings(verify_judge_any_status=False))
    assert rep.judged == 0 and be.calls == [] and rep.error_rows == 1  # as --from-requests: no verdict stored


async def test_refused_when_requests_change_status(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    with pytest.raises(NightRefused):
        await night(db, store, FakeBackend({}), s=settings(verify_requests_change_status=True))
    code, rec = await daily(settings(tmp_path, verify_requests_change_status=True), only="verify",
                          backend_factory=lambda s: FakeBackend({}))
    step = rec["steps"]["verify"]
    assert code == 1 and step["status"] == FAILED and "verify_requests_change_status" in step["message"]


async def test_the_schema_is_unchanged(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    three_requests(store, vr, rels)
    apab_before, obs_before = schema(tmp_path / "apab.db"), schema(store.path)
    obs_rows = snapshot(store.path, skip=())
    await night(db, store, FakeBackend({"verify": lambda system, prompt, schema: verdict()}))
    assert schema(tmp_path / "apab.db") == apab_before and schema(store.path) == obs_before
    assert snapshot(store.path, skip=()) == obs_rows  # observe.db is only read


# ====================================================================== the daily step


def test_the_step_is_off_by_default_and_after_llm():
    i = {n: k for k, n in enumerate(STEPS)}
    assert i["llm"] < i["verify"] < i["report"] and "verify" not in HOLD_STEPS
    from apab.config import Settings

    d = Settings().discovery
    assert d.nightly_verify is False and d.verify_requests_change_status is False
    assert (d.verify_request_triggers, d.verify_requests_num_verifiers, d.verify_max_per_night,
            d.verify_max_minutes, d.verify_parallel, d.verify_judge_any_status,
            d.verify_night_share_open, d.verify_night_share_sample) == (
        ["open", "sample"], 1, 150, 180.0, 4, True, 0.7, 0.3)


async def test_step_off_dry_run_and_only_verify(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    three_requests(store, vr, rels)
    code, rec = await daily(settings(tmp_path, nightly_verify=False), only="verify",
                          backend_factory=lambda s: pytest.fail("no backend when off"))
    assert rec["steps"]["verify"]["status"] == SKIPPED and "nightly_verify is off" in rec["steps"]["verify"]["message"]
    code, rec = await daily(settings(tmp_path), dry_run=True, only="verify",
                            backend_factory=lambda s: pytest.fail("dry run"))
    step = rec["steps"]["verify"]
    assert step["status"] == SKIPPED and step["message"].startswith("dry run: pending")
    assert step["summary"]["pending_before"] == {"sample": 1, "near": 1, "open": 2}
    assert step["summary"]["allowed"] == {"open": 2, "sample": 1}
    assert [q["trigger"] for q in step["summary"]["queue"]] == ["open", "open", "sample"]
    assert results(db) == {}
    be = FakeBackend({"verify": lambda system, prompt, schema: verdict()})
    code, rec = await daily(settings(tmp_path), only="verify", backend_factory=lambda s: be)
    step = rec["steps"]["verify"]
    assert code == 0 and step["status"] == OK and step["summary"]["judged"] == 3, step
    assert step["message"].startswith("3 judged (3 call(s))")


def test_the_reload_hold_is_released_when_llm_ends_not_when_verify_ends(tmp_path):
    s = settings(tmp_path)
    path = reload_hold_path(s.general.data_dir)
    seen = {}

    def make(name):
        def step(ctx):
            seen[name] = path.exists()
            return "ok", name, {}
        return step

    run_daily(s, functions={n: make(n) for n in STEP_FUNCTIONS})
    assert seen["llm"] is True and seen["verify"] is False and seen["report"] is False
    seen.clear()
    run_daily(s, functions={n: make(n) for n in STEP_FUNCTIONS}, only="code,verify")
    assert seen == {"code": True, "verify": False}
    assert not path.exists()


# ====================================================================== apab discover judge


async def test_judge_writes_only_llm_calls(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    db.set_relationship_status(rels["w2"].id, ST.SUSPENDED, note="a person holds it")
    before = snapshot(tmp_path / "apab.db")
    calls_before = db._query("SELECT COUNT(*) AS n FROM llm_calls")[0]["n"]
    be = FakeBackend({"verify": [{**verdict("invalid"), "failure_category": "wrong_direction"}, verdict()]})
    wall = Wall()
    rows = await judge_relationships(db, settings(), be, [rels["w2"].id, rels["w1"].id, "nope"], wall_ms=wall)
    assert snapshot(tmp_path / "apab.db") == before  # no verification_results row, no status, no template
    assert db._query("SELECT COUNT(*) AS n FROM llm_calls")[0]["n"] == calls_before + 2
    assert (rows[0]["verdict"], rows[0]["failure_category"], rows[0]["status"], rows[0]["calls"]) == (
        "invalid", "wrong_direction", "suspended", 1)
    assert rows[1]["verdict"] == "valid" and rows[1]["judge_s"] is not None
    assert rows[2]["error"] == "no such relationship"


async def test_cli_judge_prints_the_verdict(db, tmp_path, monkeypatch):
    rels = await proposed(db, weeks=("w1",))
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path}"\ndb_path = "{tmp_path / "apab.db"}"\n')
    be = FakeBackend({"verify": [{**verdict("invalid"), "failure_category": "wrong_direction",
                                  "issues": ["reversed: 55k does not imply 50k"]}]})
    monkeypatch.setattr(cli, "_llm_backend", lambda settings, *a, **k: (be, settings))
    before = snapshot(tmp_path / "apab.db")
    result = await asyncio.to_thread(CliRunner().invoke, cli.app,
                                     ["--config", str(cfg), "discover", "judge", "--id", rels["w1"].id])
    assert result.exit_code == 0, result.output
    assert "verdict invalid, wrong_direction" in result.output and "reversed: 55k" in result.output
    assert snapshot(tmp_path / "apab.db") == before


# ====================================================================== install-launchd --label


def test_install_launchd_label_writes_another_plist_and_never_replaces_another_job(tmp_path, monkeypatch):
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr("subprocess.run", lambda *a, **k: pytest.fail("never runs launchctl"))
    agents = home / "Library" / "LaunchAgents"

    def config(name):
        d = tmp_path / name
        d.mkdir()
        cfg = d / "config.toml"
        cfg.write_text(f'[general]\ndata_dir = "{d / "data"}"\ndb_path = "{d / "data" / "apab.db"}"\n')
        return cfg

    run_cfg, opus_cfg = config("apab"), config("apab-opus")

    def run(cfg, *a):
        return CliRunner().invoke(cli.app, ["--config", str(cfg), "daily", "install-launchd", "--at", "22:00", *a])

    assert run(run_cfg).exit_code == 0
    assert run(run_cfg).exit_code == 0  # the same job again: fine
    first = (agents / f"{LAUNCHD_LABEL}.plist").read_bytes()
    result = run(opus_cfg)  # another config under the default label: refused, the run's job kept
    assert result.exit_code == 2 and "--label" in result.output
    assert (agents / f"{LAUNCHD_LABEL}.plist").read_bytes() == first
    result = run(opus_cfg, "--label", "com.apab.daily.opus")
    assert result.exit_code == 0, result.output
    p = plistlib.loads((agents / "com.apab.daily.opus.plist").read_bytes())
    assert p["Label"] == "com.apab.daily.opus" and p["WorkingDirectory"] == str(opus_cfg.parent.resolve())
    assert str(opus_cfg.parent) in p["StandardOutPath"]
    assert (agents / f"{LAUNCHD_LABEL}.plist").read_bytes() == first
    assert run(opus_cfg, "--label", "bad label/x").exit_code == 2
    assert run(opus_cfg, "--replace").exit_code == 0  # explicitly
    assert plistlib.loads((agents / f"{LAUNCHD_LABEL}.plist").read_bytes())["WorkingDirectory"] == str(
        opus_cfg.parent.resolve())



# ====================================================================== judged on the stored rules


def resolve_all(db, rels, *, gone=()):
    """Every member market of ``rels`` closed and resolved, as the catalog keeps such a market
    (rules kept, prices at 1/0); the aliases of ``gone`` lose their rules text."""
    cids = [rm.condition_id for r in rels.values() for rm in r.markets]
    lost = {rm.condition_id for r in rels.values() for rm in r.markets if rm.alias in gone}
    out = []
    for m in db.get_markets(cids).values():
        out.append(replace(m, closed=True, active=False, accepting_orders=False, resolution_status="resolved",
                           v2_resolution_status="resolved", outcome_prices=(1.0, 0.0),
                           description="" if m.condition_id in lost else m.description))
    db.upsert_markets(out)


HINDSIGHT = ("tradeable", "closed", "resolved", "1.0", "outcome price")


def assert_blind(prompt, rel, db):
    """The prompt holds the stored rules and nothing about the markets' state or resolution."""
    for m in db.get_markets(rm.condition_id for rm in rel.markets).values():
        assert m.description in prompt
    low = prompt.lower()
    for word in HINDSIGHT:
        assert word not in low, word


async def test_closed_resolved_markets_are_judged_by_the_model_in_the_night_step(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    (w1,) = windows(store, (rels["w1"].id, T0 + 5, T0 + 9, 4.0))
    vr.on_window_open(rels["w1"].id, w1, -0.01, 10.0, T0 + 5)
    vr.on_universe([sample_entry(rels["w2"], "k2")], T0)
    store.flush()
    resolve_all(db, rels)
    before = snapshot(tmp_path / "apab.db", skip=("llm_calls", "verification_results"))
    prompts = {}

    def answer(system, prompt, schema):
        e = which(prompt)
        prompts[e] = prompt
        if e == "w1":
            return {**verdict("invalid"), "failure_category": "wrong_direction"}
        return verdict()

    be = FakeBackend({"verify": answer})
    rep = await night(db, store, be, s=settings(verify_parallel=1))
    got = {r["rid"]: r for r in results(db).values()}
    assert rep.calls == 2 and rep.errors == 0
    w1r, w2r = got[rels["w1"].id], got[rels["w2"].id]
    assert (w1r["verdict"], w1r["failure_category"], w1r["calls"], w1r["model"]) != (None, None, 0, "checks")
    assert (w1r["verdict"], w1r["failure_category"], w1r["calls"]) == ("invalid", "wrong_direction", 1)
    assert (w2r["verdict"], w2r["calls"]) == ("valid", 1)
    for r in (w1r, w2r):  # what was skipped is named, the verdict is the model's
        assert any(i.startswith(STATE_OF_TODAY) and "is closed" in i for i in r["issues"])
        assert any(i.startswith(STATE_OF_TODAY) and "tradeable" in i for i in r["issues"])
    for e in ("w1", "w2"):
        assert_blind(prompts[e], rels[e], db)
    # the prompt's time is the request's (the window opened at T0 + 5; the sample at T0)
    assert current_time_line(datetime.fromtimestamp((T0 + 5) / 1000, tz=UTC)) in prompts["w1"]
    assert current_time_line(datetime.fromtimestamp(T0 / 1000, tz=UTC)) in prompts["w2"]
    # nothing but llm_calls and verification_results written
    assert snapshot(tmp_path / "apab.db", skip=("llm_calls", "verification_results")) == before


async def test_discover_judge_judges_closed_markets_and_names_what_it_skipped(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    (w1,) = windows(store, (rels["w1"].id, T0 + 5, None, 4.0))
    vr.on_window_open(rels["w1"].id, w1, -0.01, 10.0, T0 + 5)
    store.flush()
    resolve_all(db, rels)
    before = snapshot(tmp_path / "apab.db")
    be = FakeBackend({"verify": [{**verdict("invalid"), "failure_category": "wrong_direction"}, verdict()]})
    rows = await judge_relationships(db, settings(), be, [rels["w1"].id, rels["w2"].id], observe_db=store.path)
    assert snapshot(tmp_path / "apab.db") == before  # llm_calls only
    assert [(r["verdict"], r["failure_category"], r["calls"]) for r in rows] == [
        ("invalid", "wrong_direction", 1), ("valid", "none", 1)]
    for r in rows:
        assert any("is closed" in x for x in r["state_of_today"]) and r["state_of_today"][0].startswith(STATE_OF_TODAY)
    calls = [c["prompt"] for c in be.calls if c["purpose"] == "verify"]
    assert len(calls) == 2
    assert_blind(calls[0], rels["w1"], db)
    assert current_time_line(datetime.fromtimestamp((T0 + 5) / 1000, tz=UTC)) in calls[0]  # its open request
    assert rows[0]["as_of_ms"] == T0 + 5 and rows[1]["as_of_ms"] is not None  # w2: its creation


async def test_cli_judge_prints_the_checks_skipped_as_state_of_today(db, tmp_path, monkeypatch):
    rels = await proposed(db, weeks=("w1",))
    resolve_all(db, rels)
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path}"\ndb_path = "{tmp_path / "apab.db"}"\n')
    be = FakeBackend({"verify": [{**verdict("invalid"), "failure_category": "wrong_direction"}]})
    monkeypatch.setattr(cli, "_llm_backend", lambda settings, *a, **k: (be, settings))
    result = await asyncio.to_thread(CliRunner().invoke, cli.app,
                                     ["--config", str(cfg), "discover", "judge", "--id", rels["w1"].id])
    assert result.exit_code == 0, result.output
    assert "skipped as state of today (not deciding): market EARLY is closed" in result.output
    assert "verdict invalid, wrong_direction" in result.output and "1 call(s)" in result.output


async def test_a_logic_failure_still_decides_without_a_call(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    for e in ("w1", "w2"):
        rel = db.get_relationship(rels[e].id)
        rel.constraints = ["EARLY -> GHOST"]  # an unknown alias: the relationship's logic, not its state
        assert db.save_relationship(rel)
    rels = {e: db.get_relationship(rels[e].id) for e in ("w1", "w2")}
    resolve_all(db, rels)
    store, vr = observe_db(tmp_path, rels)
    vr.on_universe([sample_entry(rels["w1"], "k1")], T0)
    store.flush()
    be = FakeBackend({"verify": lambda system, prompt, schema: verdict()})
    rep = await night(db, store, be)
    (row,) = results(db).values()
    assert (row["verdict"], row["model"], row["calls"]) == ("invalid", "checks", 0) and rep.calls == 0
    assert any("invalid constraints" in i for i in row["issues"])
    rows = await judge_relationships(db, settings(), be, [rels["w2"].id])
    assert (rows[0]["verdict"], rows[0]["calls"]) == ("invalid", 0) and not be.calls


async def test_a_member_whose_rules_are_gone_is_an_error_and_stays_pending(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    vr.on_universe([sample_entry(rels["w1"], "k1")], T0)
    store.flush()
    resolve_all(db, rels, gone=("LATE",))
    be = FakeBackend({"verify": lambda system, prompt, schema: verdict()})
    rep = await night(db, store, be)
    assert results(db) == {} and rep.errors == 1 and rep.calls == 0 and not be.calls
    assert rep.pending_after["sample"] == 1
    assert any("LATE" in m and "gone" in m for m in rep.messages)
    rows = await judge_relationships(db, settings(), be, [rels["w1"].id])
    assert "verdict" not in rows[0] and "gone" in rows[0]["error"]


async def test_the_status_saving_paths_still_reject_a_closed_market(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    vr.on_universe([sample_entry(rels["w2"], "k2")], T0)
    store.flush()
    resolve_all(db, rels)
    be = FakeBackend({"verify": lambda system, prompt, schema: verdict()})
    # apab discover verify (no requests): saves the status
    await verify_relationships(db, settings(), be, include_all=True, max_relationships=1)
    assert db.get_relationship(rels["w1"].id).status is ST.REJECTED and not be.calls
    # --from-requests with verify_requests_change_status: saves the status, rejects as before
    await verify_from_requests(db, settings(verify_requests_change_status=True), be, observe_db=store.path,
                               once=True, lock=Lock(), wall_ms=Wall())
    (row,) = results(db).values()
    assert (row["verdict"], row["model"], row["calls"]) == ("invalid", "checks", 0) and not be.calls
    assert not any(STATE_OF_TODAY in i for i in row["issues"])
    assert db.get_relationship(rels["w2"].id).status is ST.REJECTED


async def test_from_requests_without_status_changes_judges_as_the_night_does(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    vr.on_universe([sample_entry(rels["w1"], "k1")], T0)
    store.flush()
    resolve_all(db, rels)
    be = FakeBackend({"verify": lambda system, prompt, schema: verdict()})
    await verify_from_requests(db, settings(), be, observe_db=store.path, once=True, lock=Lock(), wall_ms=Wall())
    (row,) = results(db).values()
    assert (row["verdict"], row["calls"]) == ("valid", 1) and any(STATE_OF_TODAY in i for i in row["issues"])
    assert db.get_relationship(rels["w1"].id).status is ST.PROPOSED
    assert_blind(be.calls[0]["prompt"], rels["w1"], db)


def test_the_status_saving_prompt_still_says_whether_a_market_is_tradeable():
    from test_discovery_verify import mk

    m = mk("c1", "November 12, 2026", "2026-11-13T04:59:00Z", "e")
    closed = replace(m, closed=True)
    assert "currently tradeable: yes" in format_market("A", m)
    assert "currently tradeable" not in format_market("A", m, market_state=False)
    assert "(closed)" in _other_markets([m], [m, replace(closed, condition_id="c2", question="Q2")])
    assert "(closed)" not in _other_markets([m], [m, replace(closed, condition_id="c2", question="Q2")],
                                            market_state=False)
