"""The nightly model step survives one bad proposal or group (part A), and the reload hold
keeps the observer's universe while the daily job runs (part B)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
import time
from pathlib import Path

import observe_worker_fakes as fakes
import pytest

import apab.daily as daily_mod
import apab.observe.workers as workers_mod
from apab.config import Settings
from apab.daily import FAILED, STEP_FUNCTIONS, daily_lock_path, run_daily
from apab.discovery import pipeline
from apab.discovery.llm import FakeBackend
from apab.discovery.pipeline import FAILED_RUNS_KV, run_discovery, run_summary
from apab.discovery.runlock import DiscoveryLock
from apab.models import Event, Market, RelationshipStatus
from apab.observe.doctor import OK, WARN, check_reload_hold, run_checks
from apab.observe.status import read_reload_hold, reload_hold_line, reload_hold_path, render
from apab.observe.workers import Coordinator
from apab.storage.db import Database

# ====================================================================== part A


def settings(tmp_path: Path | None = None, **kw) -> Settings:
    s = Settings()
    if tmp_path is not None:
        s.general.data_dir = str(tmp_path / "data")
        s.general.db_path = str(tmp_path / "data" / "apab.db")
    s.discovery.min_event_liquidity_usd = 1e15  # intra-event groups only
    s.discovery.top_groups = 0
    s.discovery.title_screen = False
    s.discovery.code_ladders = s.discovery.code_price_links = s.discovery.code_number_links = False
    s.discovery.verify_mode = "on_demand"
    s.discovery.max_parallel_calls = 1
    s.discovery.proposer_runs = s.discovery.top_proposer_runs = 1
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def mk(cid, question, event):
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, event_title=f"Event {event}", end_date="2026-12-31T00:00:00Z",
                  description=f"This market resolves YES if {question.lower()} Otherwise NO.")


def add(db, event_id, levels=(150, 120)):
    markets = [mk(f"{event_id}{i}", f"Will {event_id} reach {lv}k by Dec 31?", event_id) for i, lv in enumerate(levels)]
    db.upsert_events([Event(event_id, event_id, f"{event_id} thresholds", liquidity=1e6,
                            market_condition_ids=tuple(m.condition_id for m in markets))])
    db.upsert_markets(markets)
    return markets


def _refs(prompt):
    """[(ref, event id)] in prompt order."""
    return re.findall(r"### (M\d+)\nquestion: Will (\w+) reach", prompt)


def proposer(bad_event: str):
    """Group of ``bad_event``: a reply naming its two legs under ONE alias; other groups: a valid ladder."""
    def respond(system, prompt, schema):
        refs = _refs(prompt)
        alias2 = "HI" if refs[0][1] == bad_event else "LO"
        return {"relationships": [{"title": "t", "markets": [{"ref": refs[0][0], "alias": "HI"},
                                                             {"ref": refs[1][0], "alias": alias2}],
                                   "constraints": ["HI -> LO"], "reasoning": "nested", "edge_cases": [], "risks": [],
                                   "confidence": "high"}], "notes": ""}
    return respond


def _seen(db):
    return {r[0] for r in db.conn.execute("SELECT key FROM discovery_seen")}


async def test_two_legs_under_one_alias_are_rejected_saved_and_the_run_goes_on(tmp_path):
    s = settings(tmp_path)
    db = Database(s.general.db_path)
    try:
        bad = add(db, "a")
        add(db, "b")
        rep = await run_discovery(db, s, FakeBackend({"propose": proposer("a")}))
        assert rep.groups_examined == 2 and rep.llm_calls == 2 and not rep.groups_failed and not rep.stop_reason
        assert rep.rejected == 1 and rep.pending == 1 and rep.new_relationships == 2
        rejected = db.list_relationships(status=RelationshipStatus.REJECTED)
        assert len(rejected) == 1
        rel = rejected[0]
        # the first leg of the alias is stored, the other is named in the problems
        assert [(m.alias, m.condition_id) for m in rel.markets] == [("HI", bad[0].condition_id)]
        checks = rel.verification["checks"]
        assert checks["dropped_legs"] == [{"alias": "HI", "condition_id": bad[1].condition_id}]
        assert any("repeated alias" in p and bad[1].condition_id in p for p in checks["problems"])
        assert any("invalid constraints" in p for p in checks["problems"])  # the checks' own reason is kept
        # the healthy reply's relationship keeps both legs
        (ok,) = db.list_relationships(status=RelationshipStatus.PROPOSED)
        assert [m.alias for m in ok.markets] == ["HI", "LO"]
        assert len(_seen(db)) == 2  # both groups done
    finally:
        db.close()


async def test_an_exception_in_one_group_is_caught_and_the_group_is_asked_again(tmp_path, monkeypatch):
    s = settings(tmp_path)
    db = Database(s.general.db_path)
    real = pipeline._Runner.process_proposal

    async def exploding(self, proposal, refs, events, group, *a, **kw):
        if any(m.event_id == "a" for m in refs.values()):
            raise RuntimeError("injected")
        return await real(self, proposal, refs, events, group, *a, **kw)

    monkeypatch.setattr(pipeline._Runner, "process_proposal", exploding)
    try:
        add(db, "a")
        add(db, "b")
        rep = await run_discovery(db, s, FakeBackend({"propose": proposer("none")}))
        assert rep.groups_examined == 2 and rep.new_relationships == 1 and not rep.stop_reason
        (key,) = rep.groups_failed
        assert rep.groups_failed[key] == 1 and db.get_kv(FAILED_RUNS_KV + key) == "1"
        assert any("injected" in e and "asked again by the next run" in e for e in rep.errors)
        assert key not in _seen(db) and len(_seen(db)) == 1
        summary = run_summary(rep)
        assert summary["groups"]["failed"] == 1 and summary["groups"]["failed_runs"] == {key[:12]: 1}
        # it fails again the next night: counted, never blocking
        rep2 = await run_discovery(db, s, FakeBackend({"propose": proposer("none")}))
        assert rep2.groups_examined == 1 and rep2.groups_failed == {key: 2}
        # once it succeeds: done, and its count is gone
        monkeypatch.setattr(pipeline._Runner, "process_proposal", real)
        rep3 = await run_discovery(db, s, FakeBackend({"propose": proposer("none")}))
        assert rep3.groups_examined == 1 and not rep3.groups_failed and key in _seen(db)
        assert db.get_kv(FAILED_RUNS_KV + key) is None
    finally:
        db.close()


async def test_an_exception_preparing_a_group_does_not_end_the_run(tmp_path, monkeypatch):
    s = settings(tmp_path)
    db = Database(s.general.db_path)
    real = pipeline._Runner._prepare
    calls = []

    async def exploding(self, group, *a, **kw):
        calls.append(group.key)
        if len(calls) == 1:
            raise ValueError("bad group")
        return await real(self, group, *a, **kw)

    monkeypatch.setattr(pipeline._Runner, "_prepare", exploding)
    try:
        add(db, "a")
        add(db, "b")
        rep = await run_discovery(db, s, FakeBackend({"propose": proposer("none")}))
        assert rep.groups_examined == 1 and rep.llm_calls == 1 and list(rep.groups_failed) == [calls[0]]
        assert any("preparing the group failed (ValueError: bad group)" in e for e in rep.errors)
    finally:
        db.close()


def test_the_daily_llm_step_says_what_was_done_when_the_pass_raises(tmp_path, monkeypatch):
    s = settings(tmp_path)
    db = Database(s.general.db_path)
    add(db, "a")
    add(db, "b")
    db.close()
    real = pipeline._run_groups

    async def then_raise(runner, groups):
        await real(runner, groups)
        raise RuntimeError("late failure")

    monkeypatch.setattr(pipeline, "_run_groups", then_raise)
    code, rec = run_daily(s, only="llm,report", backend_factory=lambda settings: FakeBackend(
        {"propose": proposer("none")}))
    llm = rec["steps"]["llm"]
    assert llm["status"] == FAILED and "late failure" in llm["message"]
    assert "after 2 group(s), 2 call(s), 2 new relationship(s)" in llm["message"]
    summ = llm["summary"]
    assert summ["calls"]["made"] == 2 and summ["groups"]["analysed"] == 2 and summ["relationships"]["new"] == 2
    assert summ["catalog"] == {"calls": 2, "groups": 2, "new_relationships": 2}
    assert summ["failed"] == "RuntimeError: late failure"
    assert rec["steps"]["report"]["summary"]["calls_made"] == 2


def test_the_daily_step_counts_from_the_catalog_when_the_report_is_lost(tmp_path, monkeypatch):
    s = settings(tmp_path)
    db = Database(s.general.db_path)
    add(db, "a")
    add(db, "b")
    db.close()
    real = pipeline.run_discovery

    async def lost(db, settings, backend, **kw):
        kw.pop("report", None)  # the report object never reaches the step
        await real(db, settings, backend, **kw)
        raise RuntimeError("lost")

    monkeypatch.setattr(pipeline, "run_discovery", lost)
    code, rec = run_daily(s, only="llm,report", backend_factory=lambda settings: FakeBackend(
        {"propose": proposer("none")}))
    summ = rec["steps"]["llm"]["summary"]
    assert rec["steps"]["llm"]["status"] == FAILED
    assert summ["calls"]["made"] == 2 and summ["groups"]["analysed"] == 2 and summ["relationships"]["new"] == 2
    assert rec["steps"]["report"]["summary"]["calls_made"] == 2


def test_the_report_counts_calls_from_the_catalog_without_an_llm_summary(tmp_path):
    s = settings(tmp_path)
    db = Database(s.general.db_path)
    add(db, "a")
    db.close()

    def llm_without_summary(ctx):
        ctx.db.conn.execute("INSERT INTO llm_calls(ts, backend, model, purpose, ok) VALUES('x', 'fake', 'm', 'p', 1)")
        ctx.db.conn.commit()
        raise RuntimeError("no summary")

    functions = dict(STEP_FUNCTIONS)
    functions["llm"] = llm_without_summary
    _, rec = run_daily(s, only="llm,report", functions=functions)
    assert rec["steps"]["llm"]["status"] == FAILED and rec["steps"]["llm"]["summary"] == {}
    assert rec["steps"]["report"]["summary"]["calls_made"] == 1


# ====================================================================== part B: the reload hold

T0 = 1_780_000_000_000  # wall ms at fake monotonic 0


def _noop_steps(seen: list[str], hold_path: Path, *, raise_in: str = "", fail_in: str = ""):
    """Every step a recorder that notes whether the hold file exists while it runs."""
    def make(name):
        def step(ctx):
            seen.append(f"{name}:{hold_path.exists()}")
            if name == raise_in:
                raise RuntimeError("boom")
            return (FAILED if name == fail_in else "ok"), name, {}
        return step
    return {name: make(name) for name in STEP_FUNCTIONS}


def test_the_daily_run_holds_reloads_while_it_runs_and_releases_at_the_end(tmp_path, monkeypatch):
    s = settings(tmp_path)
    path = reload_hold_path(s.general.data_dir)
    seen: list[str] = []
    code, _ = run_daily(s, functions=_noop_steps(seen, path))
    # held up to the end of the last step that changes the observed universe (llm): not while the
    # nightly judge (verify) and the report run
    after = ("verify", "report")
    assert code == 0 and len(seen) == len(STEP_FUNCTIONS)
    assert all(x.endswith(":False" if x.split(":")[0] in after else ":True") for x in seen), seen
    assert not path.exists()  # a normal end
    seen.clear()
    code, _ = run_daily(s, functions=_noop_steps(seen, path, fail_in="code", raise_in="llm"))
    assert code == 1 and not path.exists()  # a failed / raising step
    assert all(x.endswith(":False" if x.split(":")[0] in after else ":True") for x in seen), seen
    seen.clear()

    def exploding(ctx, selected, functions=None):
        seen.append(f"hold:{path.exists()}")
        raise RuntimeError("out of the steps")

    monkeypatch.setattr(daily_mod, "run_steps", exploding)
    with pytest.raises(RuntimeError):
        run_daily(s)
    assert seen == ["hold:True"] and not path.exists()  # an exception out of the run


def test_the_hold_file_holds_what_the_brief_says(tmp_path):
    s = settings(tmp_path)
    s.observe.reload_hold_max_s = 3600.0
    path = reload_hold_path(s.general.data_dir)
    docs = []

    def step(ctx):
        docs.append(json.loads(path.read_text()))
        return "ok", "", {}

    functions = dict(_noop_steps([], path))
    functions["sync"] = step
    run_daily(s, only="sync", functions=functions)
    (doc,) = docs
    assert doc["by"] == "daily" and doc["pid"] == os.getpid() and doc["until_ms"] - doc["since_ms"] == 3_600_000
    assert not path.exists()


@pytest.mark.parametrize(("kw", "setting"), [({"dry_run": True}, None), ({"only": "report"}, None),
                                             ({"only": "ship,prune,report"}, None), ({}, 0.0)])
def test_no_hold_for_a_dry_run_a_run_without_catalog_steps_or_the_setting_0(tmp_path, kw, setting):
    s = settings(tmp_path)
    if setting is not None:
        s.observe.reload_hold_max_s = setting
    path = reload_hold_path(s.general.data_dir)
    seen: list[str] = []
    run_daily(s, functions=_noop_steps(seen, path), **kw)
    assert seen and all(x.endswith(":False") for x in seen), seen


def _hold(tmp_path: Path, *, until_ms: int, text: str | None = None) -> Path:
    path = reload_hold_path(tmp_path / "data")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text if text is not None else json.dumps(
        {"by": "daily", "pid": os.getpid(), "since_ms": T0, "until_ms": until_ms}))
    return path


@contextlib.contextmanager
def _job(tmp_path: Path):
    """A live `apab daily` behind the hold (a hold nobody stands behind is void): this process
    holds the daily lock, and the hold names this pid."""
    lock = DiscoveryLock(tmp_path / "data" / "daily.lock")
    lock.acquire()
    try:
        yield lock
    finally:
        lock.release()


def test_read_reload_hold_is_fail_safe(tmp_path):
    data = tmp_path / "data"
    assert read_reload_hold(data, T0) is None  # no file
    _hold(tmp_path, until_ms=T0 + 1000)
    with _job(tmp_path):
        assert read_reload_hold(data, T0) == {"by": "daily", "pid": os.getpid(), "since_ms": T0, "until_ms": T0 + 1000}
        assert read_reload_hold(data, T0 + 1000) is None  # void at until_ms
    for bad in ("", "{", "[]", '{"by": "daily"}', '{"until_ms": "soon"}', '{"until_ms": true}'):
        _hold(tmp_path, until_ms=0, text=bad)
        assert read_reload_hold(data, T0) is None, bad
    reload_hold_path(data).unlink()
    reload_hold_path(data).mkdir()  # not even a file
    assert read_reload_hold(data, T0) is None


class _Lock:
    path = "lock"

    def held(self) -> bool:
        return True


class _Store:
    def pending_rows(self) -> int:
        return 0

    def record_worker_stats(self, rows) -> None:
        return None


def _drive(tmp_path: Path, script, *, steps: int, interval_s: float = 10.0) -> tuple[Coordinator, list[float]]:
    """The coordinator's loop on a fake clock (1 s per check): ``script(t)`` runs at each check
    before the reload decision; returns the fake times at which a periodic reload started."""
    clock = [0.0]
    s = fakes.make_settings(tmp_path, workers=2)
    co = Coordinator(s, None, clock=lambda: clock[0], wall_ms=lambda: int(T0 + clock[0] * 1000),
                     reload_interval_s=interval_s, check_s=0.0001, status_interval_s=1e9)
    co.obs_store = _Store()
    started: list[float] = []
    n = [0]

    async def check_workers(now):
        script(now)
        n[0] += 1
        if n[0] >= steps:
            co._stop.set()

    async def nothing():
        return None

    def reload_job():  # called when the loop creates the task: the time of the decision
        started.append(clock[0])
        return nothing()

    co._check_workers = check_workers
    co._check_sleep = lambda now, now_ms: None
    co._check_startup = lambda now: None
    co._reload_job = reload_job
    co.write_status = lambda state=None: True

    async def run():
        loop_task = asyncio.ensure_future(co._loop(None, _Lock()))
        while not loop_task.done():
            await asyncio.sleep(0)
            clock[0] = float(n[0])  # one fake second per check
        await loop_task

    asyncio.run(run())
    return co, started


def test_a_due_reload_waits_for_the_hold_and_runs_at_the_next_check_after_it(tmp_path, caplog):
    path = _hold(tmp_path, until_ms=T0 + 10**9)

    def script(t):
        if t >= 15 and path.exists():
            path.unlink()

    with caplog.at_level(logging.WARNING, logger="apab.observe.workers"), _job(tmp_path):
        co, started = _drive(tmp_path, script, steps=30)
    assert started == [15.0, 25.0]  # due at 10, held; at once when the file went; then the usual interval
    events = [getattr(r, "event", None) for r in caplog.records]
    assert events.count("reload_held") == 1 and events.count("reload_released") == 1
    released = next(r for r in caplog.records if getattr(r, "event", None) == "reload_released")
    assert released.by == "daily" and released.held_s == 5.0 and released.reason == "ended"
    assert co.reload_held is None


def test_a_hold_past_its_until_is_void(tmp_path):
    _hold(tmp_path, until_ms=T0 + 20_000)
    with _job(tmp_path):
        _, started = _drive(tmp_path, lambda t: None, steps=25)
    assert started == [20.0]


def test_an_unreadable_hold_is_no_hold(tmp_path):
    _hold(tmp_path, until_ms=0, text="{not json")
    co, started = _drive(tmp_path, lambda t: None, steps=25)
    assert started == [10.0, 20.0] and co.reload_held is None


def test_the_hold_is_read_only_when_a_reload_is_due(tmp_path, monkeypatch):
    reads: list[int] = []
    real = workers_mod.reload_hold_state
    monkeypatch.setattr(workers_mod, "reload_hold_state", lambda d, now_ms: reads.append(now_ms) or real(d, now_ms))
    _drive(tmp_path, lambda t: None, steps=25)
    assert len(reads) == 2  # at 10 and 20 only


def test_the_first_plan_ignores_a_hold_and_the_status_shows_one(tmp_path):
    settings_ = fakes.make_settings(tmp_path, workers=2)
    db = Database(settings_.general.db_path)
    fakes.seed(db)
    co = Coordinator(settings_, db, parts="observe_worker_fakes:parts", reload_interval_s=1000.0, check_s=0.02,
                     status_interval_s=0.05)
    co._start_worker = lambda w: setattr(w, "next_start", None)  # no processes
    now_ms = int(time.time() * 1000)
    _hold(tmp_path, until_ms=now_ms + 3_600_000)
    try:
        asyncio.run(co.run(0.2))
    finally:
        db.close()
    assert co.reloads == 1 and len(co.assignment) == 2  # planned although held
    assert co.status_doc()["universe"]["reloads"] == {"held": None}  # no periodic reload was due
    co.reload_held = read_reload_hold(tmp_path / "data", now_ms, holder=False)
    held = co.status_doc()["universe"]["reloads"]["held"]
    assert held == {"by": "daily", "pid": os.getpid(), "since_ms": T0, "until_ms": now_ms + 3_600_000}


def test_the_status_text_line_while_held(tmp_path):
    held = {"by": "daily", "pid": 1, "since_ms": T0, "until_ms": T0 + 8 * 3_600_000}
    line = reload_hold_line(held)
    assert line.startswith("universe reload held by the daily job since ") and "until at most" in line
    status = {"state": "running", "process": {"pid": 1}, "universe": {"reloads": {"held": held}}}
    assert line in render(status, {"healthy": True, "alive": True}, None, tmp_path / "status.json")
    status["universe"]["reloads"]["held"] = None
    assert not any("reload held" in x for x in render(status, {"healthy": True, "alive": True}, None,
                                                      tmp_path / "status.json"))


def test_the_doctor_warns_on_a_hold_without_a_daily_job(tmp_path):
    hold = {"by": "daily", "pid": 9, "since_ms": T0, "until_ms": T0 + 3_600_000}
    (c,) = check_reload_hold(None, False)
    assert c.level == OK
    (c,) = check_reload_hold(hold, True)
    assert c.level == OK and "daily job runs" in c.detail
    (c,) = check_reload_hold(hold, False)
    assert c.level == WARN and "void" in c.detail and "never delete" in c.remedy and c.data["until_ms"] == T0 + 3_600_000
    # through run_checks: the file in force, the daily lock free -> WARN; held -> OK
    s = fakes.make_settings(tmp_path, workers=2)
    now_ms = T0
    _hold(tmp_path, until_ms=T0 + 3_600_000)
    found = [x for x in run_checks(s, offline=True, now_ms=now_ms, env={}) if x.name == "reload_hold"]
    assert [x.level for x in found] == [WARN]
    lock = DiscoveryLock(daily_lock_path(s))
    lock.acquire()
    try:
        found = [x for x in run_checks(s, offline=True, now_ms=now_ms, env={}) if x.name == "reload_hold"]
    finally:
        lock.release()
    assert [x.level for x in found] == [OK]
    with contextlib.suppress(FileNotFoundError):
        reload_hold_path(tmp_path / "data").unlink()
