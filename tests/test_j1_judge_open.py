"""The judge on the first window (apab.discovery.judge_open / judge_open_tick): the tick's
gates, picks, budgets, back-off and writes; the watcher's beat, watchdog, restarts, crash loop,
wake, locks and stop; the nightly step's judging lock. Offline: fake backends, fake clocks, no
real sleeping (one test starts a real child process that only sleeps, to kill its group)."""

import asyncio
import os
import signal
import subprocess
import sys
import time

import pytest
from test_discovery_verify import proposed, verdict
from test_discovery_verify_requests import T0, Lock, Wall, observe_db, sample_entry, windows
from test_v1_nightly_verify import settings as _night_settings
from test_v1_nightly_verify import snapshot

from apab.discovery import judge_open as jo
from apab.discovery import judge_open_tick as jt
from apab.discovery.llm import FakeBackend, LLMAuthError, LLMError, UsageLimitReached
from apab.discovery.runlock import DiscoveryBusy, DiscoveryLock
from apab.discovery.verify import NightJudge, NightRefused, NightReport, judge_night
from apab.observe.verify_requests import OPEN, UID_KEY, definition_hash
from apab.storage.db import Database

HOUR = 3_600_000
NOW = T0 + 600_000  # Wall's start: 10 minutes after the requests


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "apab.db")
    yield d
    d.close()


def settings(tmp_path, **kw):
    """The night's test settings with the judge on the first window on (1 judge, 1 at a time)."""
    s = _night_settings(tmp_path, verify_parallel=1)
    s.discovery.judge_open = True
    s.discovery.verify_max_per_night = 400
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


class Mono:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


def requests(store, vr, rels, *rows):
    """open requests: (event, requested_ms, peak) -> window ids."""
    wids = windows(store, *[(rels[e].id, ms, None, peak) for e, ms, peak in rows])
    for (e, ms, _), wid in zip(rows, wids, strict=True):
        vr.on_window_open(rels[e].id, wid, -0.01, 10.0, ms)
    store.flush()
    return wids


async def tick(s, be, wall=None, *, mono=None, avail=10_000.0, **kw):
    return await jt.run_tick(s, backend_factory=lambda _s: be, wall_ms=wall or Wall(), monotonic=mono or Mono(),
                             avail_mb=lambda: avail, **kw)


def rows(db):
    return {r["req_id"]: r for r in db.verification_results()}


def which(prompt):
    return next(e for e, day in (("w1", "November 12"), ("w2", "November 19"), ("w3", "November 26")) if day in prompt)


def recorder(wall, order, answer=None):
    def fn(system, prompt, schema):
        order.append(which(prompt))
        wall.t += 14_000
        return answer(which(prompt)) if answer else verdict()
    return fn


# ====================================================================== the tick: picks, order, writes


async def test_fresh_open_by_peak_then_newest_source_open_day_and_only_two_tables_change(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 2.0), ("w2", T0 + 6, 9.0), ("w3", T0 + 7, 2.0))
    s = settings(tmp_path)
    before_cat, before_obs = snapshot(s.general.db_path, skip=("llm_calls", "verification_results")), \
        snapshot(store.path, skip=())
    wall, order = Wall(), []
    out = await tick(s, FakeBackend({"verify": recorder(wall, order)}), wall)
    assert out["result"] == "done" and out["judged"] == 3 and out["calls"] == 3
    assert order == ["w2", "w3", "w1"]  # peak first, then the newest of equal peaks
    got = rows(db)
    assert {r["source_trigger"] for r in got.values()} == {"open_day"}
    assert {r["trigger"] for r in got.values()} == {"open"}
    assert all(r["picked_ms"] < r["done_ms"] and r["calls"] == 1 for r in got.values())
    assert snapshot(s.general.db_path, skip=("llm_calls", "verification_results")) == before_cat
    assert snapshot(store.path, skip=()) == before_obs
    st = jo.read_state(s)
    assert st["result"] == "done" and st["today"]["judged"] == 3 and st["today"]["verdicts"]["valid"] == 3
    assert st["attempts"] == {}
    assert db.verified_relationships_since(0, sources=("open_day",)) == 3


async def test_old_requests_go_to_the_night_sample_is_never_served_and_reuse_needs_no_call(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    s = settings(tmp_path, judge_open_max_age_min=5.0)  # w1's request is 10 min old
    requests(store, vr, rels, ("w1", T0 + 5, 9.0), ("w2", NOW - 60_000, 3.0))
    vr.on_universe([sample_entry(rels["w3"], "k3")], NOW - 60_000)
    store.flush()
    wall, order = Wall(), []
    out = await tick(s, FakeBackend({"verify": recorder(wall, order)}), wall)
    assert order == ["w2"] and out["left_to_night"] == 1
    got = rows(db)
    assert [r["rid"] for r in got.values()] == [rels["w2"].id]  # w1 (old) and the w3 sample stay pending


async def test_a_relationship_judged_already_is_reused_without_a_call(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 1.0))
    s = settings(tmp_path)
    be = FakeBackend({"verify": [verdict()]})
    # the night judged w1 already (another observe.db's request; same definition)
    db.save_verification_results([{"obs_uid": "older", "req_id": 1, "rid": rels["w1"].id, "trigger": "open",
                                   "def_hash": definition_hash(rels["w1"]), "requested_ms": T0 - HOUR,
                                   "picked_ms": T0 - HOUR, "done_ms": T0 - HOUR + 14_000, "verdict": "valid",
                                   "failure_category": "none", "model": "m", "issues": [], "reused": 0, "calls": 1,
                                   "source_trigger": "open"}])
    out = await tick(s, be)
    assert be.calls == [] and out["reused"] == 1 and out["judged"] == 0
    row = [r for r in rows(db).values() if r["obs_uid"] != "older"][0]
    assert row["reused"] == 1 and row["source_trigger"] == "open" and row["calls"] == 0


# ====================================================================== budgets


def night_row(db, i, rid, done_ms, *, source="open", calls=1, trigger="open"):
    db.save_verification_results([{"obs_uid": "x", "req_id": i, "rid": rid, "trigger": trigger, "def_hash": f"d{i}",
                                   "requested_ms": done_ms - 1000, "picked_ms": done_ms - 900, "done_ms": done_ms,
                                   "verdict": "valid", "failure_category": "none", "model": "m", "issues": [],
                                   "reused": 0, "calls": calls, "source_trigger": source}])


@pytest.mark.parametrize("budget, setting, value, n_rows, source", [
    ("hour", "judge_open_max_calls_per_hour", 2, 2, "open_day"),
    ("5h", "judge_open_max_calls_per_5h", 2, 2, "open_day"),
    ("day_own", "judge_open_max_per_day", 2, 2, "open_day"),
    ("day_total", "verify_max_per_night", 2, 2, "open"),  # the night's rows count in the one daily total
])
async def test_each_budget_stops_the_tick_before_a_call(db, tmp_path, budget, setting, value, n_rows, source):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 1.0))
    # rows of the last 30 minutes (also inside the UTC day of NOW: T0 + 10 min is 14:03 UTC)
    for i in range(n_rows):
        night_row(db, 100 + i, f"r{i}", NOW - 30 * 60_000, source=source)
    s = settings(tmp_path, **{setting: value})
    be = FakeBackend({"verify": [verdict()]})
    out = await tick(s, be)
    assert out["result"] == f"budget ({budget})" and be.calls == []
    assert out["budgets"][budget] == [n_rows, value]


async def test_the_allowance_reserves_within_a_tick_and_max_judgements(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 3.0), ("w2", T0 + 6, 2.0), ("w3", T0 + 7, 1.0))
    s = settings(tmp_path, judge_open_max_calls_per_hour=2)
    wall, order = Wall(), []
    out = await tick(s, FakeBackend({"verify": recorder(wall, order)}), wall)
    assert order == ["w1", "w2"] and out["judged"] == 2
    order.clear()
    s2 = settings(tmp_path)
    out = await tick(s2, FakeBackend({"verify": recorder(wall, order)}), wall, max_judgements=0)
    assert order == [] and out["judged"] == 0


async def test_the_nights_allowance_after_day_rows(db, tmp_path):
    """The night counts the day's rows (trigger open) in its open share and the one daily total."""
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 3.0), ("w2", T0 + 6, 2.0))
    s = settings(tmp_path)
    wall = Wall()
    await tick(s, FakeBackend({"verify": recorder(wall, [])}), wall)
    night = NightReport(triggers=["open", "sample"])
    judge = NightJudge(db, settings(tmp_path, verify_max_per_night=3), None, night, observe_db=store.path, lock=Lock())
    night.waiting = {"open": 1, "sample": 5}
    allowed = judge.night_allowance(wall())
    assert night.used_today == {"open": 2, "sample": 0}
    assert sum(allowed.values()) == 1  # 3 a day, 2 used by the day judge


# ====================================================================== usage limit, failures, back-off


async def test_usage_limit_one_probe_backoff_doubles_and_resets_after_a_success(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 3.0), ("w2", T0 + 6, 2.0), ("w3", T0 + 7, 1.0))
    s = settings(tmp_path)
    wall = Wall()
    be = FakeBackend({"verify": [UsageLimitReached("limit reached")] * 5})
    out = await tick(s, be, wall)
    assert out["result"] == "usage_limit" and len(be.calls) == 1  # one probe, never a storm
    st = jo.read_state(s)
    assert st["consecutive_limits"] == 1 and st["backoff_reason"] == "usage limit"
    assert st["backoff_until_ms"] - wall.t == pytest.approx(60 * 60_000, abs=1000)
    assert st["attempts"] == {}  # a limit is not the relationship's failure
    assert len(rows(db)) == 0
    out = await tick(s, be, wall)
    assert out["result"] == "backing off" and len(be.calls) == 1
    # an hour later (and the llm_calls row of the limit older than the back-off): the next probe
    wall.t += 61 * 60_000
    with db.transaction() as c:
        c.execute("UPDATE llm_calls SET ts = '2020-01-01T00:00:00.000000Z'")
    out = await tick(s, be, wall)
    assert out["result"] == "usage_limit" and len(be.calls) == 2
    st = jo.read_state(s)
    assert st["consecutive_limits"] == 2 and st["backoff_until_ms"] - wall.t == pytest.approx(120 * 60_000, abs=1000)
    # the reset time named in the message wins; a success sets the count back
    wall.t += 121 * 60_000
    with db.transaction() as c:
        c.execute("UPDATE llm_calls SET ts = '2020-01-01T00:00:00.000000Z'")
    be.responses["verify"] = [verdict(), verdict(), verdict()]
    s3 = settings(tmp_path, judge_open_max_age_min=10_000.0)
    out = await tick(s3, be, wall)
    assert out["result"] == "done" and jo.read_state(s)["consecutive_limits"] == 0


async def test_a_usage_limit_met_by_another_process_backs_off_without_trying(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 1.0))
    s = settings(tmp_path)
    wall = Wall()
    db.record_llm_call("claude_cli", "m", "propose", ok=False, error="UsageLimitReached: Claude subscription limit "
                       "reached: resets|" + str((wall.t + 2 * HOUR) // 1000))
    be = FakeBackend({"verify": [verdict()]})
    out = await tick(s, be, wall)
    assert out["result"] == "backing off" and "seen in llm_calls" in out["detail"] and be.calls == []
    # without a reset time: its time + judge_open_backoff_min (the row is now, so still in force)
    with db.transaction() as c:
        c.execute("DELETE FROM llm_calls")
    db.record_llm_call("claude_cli", "m", "propose", ok=False, error="UsageLimitReached: limit")
    jo_look = jo.look(s, int(time.time() * 1000), {})
    assert jo_look["result"] == "backing off"


async def test_failed_judgements_count_attempts_retry_after_ten_minutes_then_leave_it_to_the_night(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 1.0))
    s = settings(tmp_path)
    wall = Wall()
    be = FakeBackend({"verify": [LLMError("bad JSON")] * 3})
    out = await tick(s, be, wall)
    assert out["errors"] == 1 and len(rows(db)) == 0
    rid = rels["w1"].id
    assert jo.read_state(s)["attempts"][rid][0] == 1
    out = await tick(s, be, wall)
    assert out["result"] == "idle" and out["waiting_retry"] == 1 and len(be.calls) == 1
    wall.t += 11 * 60_000
    out = await tick(s, be, wall)
    assert len(be.calls) == 2 and jo.read_state(s)["attempts"][rid][0] == 2
    wall.t += 11 * 60_000
    out = await tick(s, be, wall)
    assert out["result"] == "idle" and out["left_to_night"] == 1 and len(be.calls) == 2


async def test_three_failures_in_a_row_end_the_tick_with_a_ten_minute_backoff(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 3.0), ("w2", T0 + 6, 2.0), ("w3", T0 + 7, 1.0))
    s = settings(tmp_path)
    wall = Wall()
    be = FakeBackend({"verify": [LLMError("x")] * 5})
    out = await tick(s, be, wall)
    assert out["result"] == "errors" and len(be.calls) == 3
    st = jo.read_state(s)
    assert st["backoff_until_ms"] - wall.t == pytest.approx(10 * 60_000, abs=1000)


async def test_a_login_failure_backs_off_an_hour(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 3.0), ("w2", T0 + 6, 2.0))
    s = settings(tmp_path)
    wall = Wall()
    be = FakeBackend({"verify": [LLMAuthError("not logged in")] * 2})
    out = await tick(s, be, wall)
    assert out["result"] == "auth" and len(be.calls) == 1
    assert jo.read_state(s)["backoff_until_ms"] - wall.t == pytest.approx(60 * 60_000, abs=1000)


async def test_a_backend_refused_by_the_billing_guard_exits_1_and_backs_off(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 1.0))
    s = settings(tmp_path)

    def refuse(_s):
        raise RuntimeError("API billing refused")

    out = await jt.run_tick(s, backend_factory=refuse, wall_ms=Wall(), monotonic=Mono(), avail_mb=lambda: 1e5)
    assert out["result"] == "backend" and out["exit"] == jo.EXIT_REFUSED
    assert jo.read_state(s)["backoff_reason"].startswith("backend")


async def test_the_backend_factory_may_run_its_own_event_loop(db, tmp_path):
    """The subscription factory (apab.daily.subscription_backend) checks the CLI's login with
    asyncio.run; the tick already runs in a loop, so the factory is called in a thread (called on
    the loop it fails with "asyncio.run() cannot be called from a running event loop")."""
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 1.0))
    s = settings(tmp_path)
    be = FakeBackend({"verify": [verdict()]})

    def factory(_s):
        asyncio.run(asyncio.sleep(0))  # as _check_cli_auth is run
        return be

    out = await jt.run_tick(s, backend_factory=factory, wall_ms=Wall(), monotonic=Mono(), avail_mb=lambda: 1e5)
    assert out["result"] != "backend" and len(be.calls) == 1
    assert "backoff_reason" not in jo.read_state(s) or not jo.read_state(s).get("backoff_until_ms")


# ====================================================================== gates


async def test_off_refused_and_off_writes_no_lock(db, tmp_path):
    s = settings(tmp_path, judge_open=False)
    out = await tick(s, FakeBackend({}))
    assert out["result"] == "off"
    s = settings(tmp_path, verify_requests_change_status=True)
    out = await tick(s, FakeBackend({}))
    assert out["result"] == "refused" and out["exit"] == jo.EXIT_REFUSED
    assert not (tmp_path / jo.JUDGING_LOCK).exists() and not (tmp_path / jo.NIGHT_LOCK).exists()


async def test_pause_before_and_mid_tick_and_hours(db, tmp_path):
    rels = await proposed(db)
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 3.0), ("w2", T0 + 6, 2.0), ("w3", T0 + 7, 1.0))
    s = settings(tmp_path)
    wall = Wall()
    jo.write_pause(s, wall.t, hours=1)
    be = FakeBackend({"verify": [verdict()] * 3})
    out = await tick(s, be, wall)
    assert out["result"] == "paused" and be.calls == []
    wall.t += 2 * HOUR  # the pause ended by itself
    order = []

    def answer(system, prompt, schema):
        order.append(which(prompt))
        jo.write_pause(s, wall.t)  # paused while the first judgement runs: it ends, nothing more starts
        return verdict()

    out = await tick(s, FakeBackend({"verify": answer}), wall)
    assert out["result"] == "paused" and order == ["w1"] and len(rows(db)) == 1
    assert jo.remove_pause(s) and not jo.remove_pause(s)


async def test_memory_gate_before_the_tick_and_before_each_judgement(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 3.0), ("w2", T0 + 6, 2.0))
    s = settings(tmp_path)
    be = FakeBackend({"verify": [verdict()] * 2})
    out = await tick(s, be, avail=100.0)
    assert out["result"] == "memory" and be.calls == []
    out = await jt.run_tick(s, backend_factory=lambda _s: be, wall_ms=Wall(), monotonic=Mono(),
                            avail_mb=lambda: 10.0 if be.calls else 10_000.0)  # low once the first one ran
    assert out["result"] == "memory" and len(be.calls) == 1


async def test_own_lock_busy_and_the_night_judge_held_start_nothing(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 1.0))
    s = settings(tmp_path)
    be = FakeBackend({"verify": [verdict()]})
    other = DiscoveryLock(jo.own_lock_path(s))
    other.acquire()
    try:
        out = await tick(s, be)
        assert out["result"] == "busy" and not jo.state_path(s).exists()
    finally:
        other.release()
    night = DiscoveryLock(jo.night_lock_path(s))
    night.acquire()
    try:
        out = await tick(s, be)
        assert out["result"] == "night judge" and be.calls == []
        assert jo.look(s, NOW, {})["result"] == "night judge"
    finally:
        night.release()
    judging = DiscoveryLock(jo.judging_lock_path(s))
    judging.acquire()
    try:
        out = await tick(s, be)
        assert out["result"] == "night judge" and be.calls == []
    finally:
        judging.release()


async def test_the_night_arriving_mid_tick_stops_new_judgements(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 3.0), ("w2", T0 + 6, 2.0))
    s = settings(tmp_path)
    night = DiscoveryLock(jo.night_lock_path(s))

    def answer(system, prompt, schema):
        night.acquire()  # the nightly verify step announces itself during the first judgement
        return verdict()

    try:
        be = FakeBackend({"verify": answer})
        out = await tick(s, be)
        assert out["result"] == "night judge" and len(be.calls) == 1
    finally:
        night.release()


async def test_the_deadline_stops_new_judgements_and_cancels_one_in_flight(db, tmp_path, monkeypatch):
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 3.0), ("w2", T0 + 6, 2.0))
    s = settings(tmp_path, judge_open_max_tick_s=60.0)
    mono = Mono()

    def slow(system, prompt, schema):
        mono.t += 61.0  # the first judgement ends past the tick's limit: no second one
        return verdict()

    be = FakeBackend({"verify": slow})
    out = await tick(s, be, mono=mono)
    assert out["result"] == "time" and len(be.calls) == 1 and len(rows(db)) == 1

    class Hung:
        name = "hung"

        def __init__(self):
            self.started = 0

        async def complete_json(self, **kw):
            self.started += 1
            await asyncio.sleep(3600)

    monkeypatch.setattr(jt, "TICK_GRACE_S", 0.05)
    hung = Hung()
    out = await jt.run_tick(settings(tmp_path, judge_open_max_tick_s=60.0), backend_factory=lambda _s: hung,
                            wall_ms=Wall(), monotonic=Mono(), avail_mb=lambda: 1e5)
    assert hung.started == 1 and out["result"] == "time"
    assert len(rows(db)) == 1  # w2 stays pending
    assert jo.read_state(s)["attempts"] == {}  # cancelled: not counted against the relationship


async def test_stop_mid_judgement_leaves_the_request_pending_kills_the_child_and_says_stopped(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 1.0))
    s = settings(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
    started = asyncio.Event()

    class Hung:
        name = "hung"

        async def complete_json(self, **kw):
            jt.CHILDREN.add(child.pid)  # as track_children registers a claude child
            started.set()
            await asyncio.sleep(3600)

    task = asyncio.ensure_future(jt.run_tick(s, backend_factory=lambda _s: Hung(), wall_ms=Wall(), monotonic=Mono(),
                                             avail_mb=lambda: 1e5))
    await asyncio.wait_for(started.wait(), 10)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    try:
        assert child.wait(timeout=10) == -signal.SIGKILL
    finally:
        jt.CHILDREN.discard(child.pid)
    assert rows(db) == {}
    st = jo.read_state(s)
    assert st["result"] == "stopped" and st["attempts"] == {}


async def test_dry_run_writes_nothing_and_takes_no_lock(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 3.0), ("w2", T0 + 6, 2.0))
    s = settings(tmp_path)
    before = snapshot(s.general.db_path, skip=())
    be = FakeBackend({"verify": [verdict()]})
    other = DiscoveryLock(jo.own_lock_path(s))
    other.acquire()  # a watcher runs: a dry run still looks
    try:
        out = await tick(s, be, dry_run=True)
    finally:
        other.release()
    assert out["result"] == "dry run" and [q["rid"] for q in out["queue"]] == [rels["w1"].id, rels["w2"].id]
    assert out["allowed"] == 2 and be.calls == []
    assert snapshot(s.general.db_path, skip=()) == before
    assert not jo.state_path(s).exists() and not (tmp_path / jo.JUDGING_LOCK).exists()


# ====================================================================== the night and the day


async def test_the_night_step_takes_and_releases_judging_lock_only_with_judge_open(db, tmp_path):
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 1.0))
    seen = []

    def answer(system, prompt, schema):
        seen.append((jo.held(jo.judging_lock_path(s)), jo.held(jo.night_lock_path(s))))
        return verdict()

    s = settings(tmp_path, judge_open=False)
    await judge_night(db, s, FakeBackend({"verify": answer}), observe_db=store.path, lock=Lock(), wall_ms=Wall())
    assert seen == [(False, False)]
    assert not (tmp_path / jo.JUDGING_LOCK).exists() and not (tmp_path / jo.NIGHT_LOCK).exists()
    requests(store, vr, rels, ("w2", T0 + 10, 1.0))
    s = settings(tmp_path)
    await judge_night(db, s, FakeBackend({"verify": answer}), observe_db=store.path, lock=Lock(), wall_ms=Wall())
    assert seen[1:] == [(True, True)]
    assert not jo.held(jo.judging_lock_path(s)) and not jo.held(jo.night_lock_path(s))
    s.discovery.verify_requests_change_status = True
    with pytest.raises(NightRefused):
        await judge_night(db, s, FakeBackend({}), observe_db=store.path, lock=Lock(), wall_ms=Wall())


async def test_the_night_waits_for_a_day_judgement_then_fails_cleanly_when_it_never_ends(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 1.0))
    s = settings(tmp_path)
    day = jo.JudgingLock(jo.judging_lock_path(s))
    assert day.enter()
    try:
        with pytest.raises(DiscoveryBusy), jo.NightTurn(s, wait_s=0.2):
            pass
        assert not jo.held(jo.night_lock_path(s))  # its announcement is withdrawn
    finally:
        day.leave()
    with jo.NightTurn(s, wait_s=0.2):
        assert not day.enter()  # the day judge cannot start while the night holds it
    await judge_night(db, s, FakeBackend({"verify": [verdict()]}), observe_db=store.path, lock=Lock(), wall_ms=Wall())


async def test_day_and_night_meeting_never_judge_one_request_twice(db, tmp_path):
    """The day planned before the night judged; under judging.lock it sees the answer and makes no call."""
    rels = await proposed(db, weeks=("w1", "w2"))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 3.0), ("w2", T0 + 6, 2.0))
    s = settings(tmp_path)
    st = {}
    night = NightReport(triggers=["open"])
    day_be = FakeBackend({"verify": [verdict()] * 2})
    judge = jt.DayJudge(db, s, day_be, night, observe_db=store.path, judging=jo.JudgingLock(jo.judging_lock_path(s)),
                        state=st, wall_ms=Wall(), avail_mb=lambda: 1e5)
    plan = judge._plan()
    await judge_night(db, s, FakeBackend({"verify": [verdict()] * 2}), observe_db=store.path, lock=Lock(),
                      wall_ms=Wall())
    judge._plan = lambda: plan  # the stale plan
    await judge.run_day(float("inf"))
    assert day_be.calls == [] and night.judged == 0
    got = rows(db)
    assert len(got) == 2 and {r["source_trigger"] for r in got.values()} == {"open"}


# ====================================================================== look (the watcher's poll)


async def test_look_sees_work_then_idle_and_reads_nothing_when_off(db, tmp_path):
    rels = await proposed(db, weeks=("w1",))
    store, vr = observe_db(tmp_path, rels)
    requests(store, vr, rels, ("w1", T0 + 5, 1.0))
    s = settings(tmp_path)
    seen = jo.look(s, NOW, {})
    assert seen["result"] == "work" and seen["pending_fresh"] == 1 and seen["budgets"]["hour"] == [0, 40]
    wall = Wall()
    await tick(s, FakeBackend({"verify": [verdict()]}), wall)
    assert jo.look(s, NOW, jo.read_state(s))["result"] == "idle"
    assert jo.look(s, NOW + 4 * HOUR, {})["result"] == "idle"

    def boom():
        raise AssertionError("the catalog must not be opened when off")

    assert jo.look(settings(tmp_path, judge_open=False), NOW, {}, catalog=boom)["result"] == "off"
    assert (jo.OPEN, jo.UID_KEY) == (OPEN, UID_KEY)  # the light module's copies of the constants


# ====================================================================== the watcher


class Clock:
    """Wall (ms) and monotonic (s) clocks that only move when the watcher sleeps (or a test says)."""

    def __init__(self):
        self.wall = NOW
        self.mono = 1000.0
        self.on_sleep = []

    def wall_ms(self):
        return self.wall

    def monotonic(self):
        return self.mono

    def sleep(self, s):
        self.wall += int(s * 1000)
        self.mono += s
        for fn in list(self.on_sleep):
            fn()


class Child:
    """A fake tick process: ends after ``polls`` polls with ``code``, writing ``result`` (as a tick does)."""

    def __init__(self, s, polls=2, code=0, result="done"):
        self.s, self.polls, self.code, self.result = s, polls, code, result
        self.pid = 424242
        self.signals = []
        self.peak_mb = 95.0
        self.ended = False

    def poll(self):
        if self.ended:
            return self.code
        if self.signals:
            self.ended, self.code = True, -self.signals[-1]
            return self.code
        self.polls -= 1
        if self.polls <= 0:
            self.ended = True
            jo.update_state(self.s, {"result": self.result})
            return self.code
        return None

    def signal_group(self, sig):
        self.signals.append(sig)


def config_file(tmp_path, **kw):
    lines = ["[general]", f'data_dir = "{tmp_path}"', f'db_path = "{tmp_path / "apab.db"}"', "[discovery]",
             "judge_open = true"] + [f"{k} = {str(v).lower() if isinstance(v, bool) else v}" for k, v in kw.items()]
    path = tmp_path / "config.toml"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def watcher(tmp_path, clock, *, look=None, spawn=None, rss=lambda: 30.0, max_polls=5, **kw):
    cfg = config_file(tmp_path, **kw)
    exits = []
    w = jo.Watcher(cfg, wall_ms=clock.wall_ms, monotonic=clock.monotonic, sleep=clock.sleep, rss=rss,
                   spawn=spawn or (lambda c, p: pytest.fail("no tick expected")),
                   look_fn=look or (lambda s, now, st: {"result": "idle", "work": False}),
                   exit_now=exits.append, pid=4242, max_polls=max_polls)
    w.exits = exits
    return w


def log_lines(tmp_path):
    out = []
    for f in sorted((tmp_path / "observe" / "logs").glob("judge-open-*.jsonl")):
        out += [__import__("json").loads(x) for x in f.read_text().splitlines()]
    return out


def test_the_watcher_beats_at_every_poll_and_ends_stopped(tmp_path):
    clock = Clock()
    beats = []
    w = watcher(tmp_path, clock, max_polls=3)
    clock.on_sleep.append(lambda: beats.append(w._beat))
    assert w.run(watchdog=False) == jo.EXIT_OK
    assert w.polls == 3 and len(set(beats)) > 3 and beats == sorted(beats)
    st = jo.read_state(w.settings)
    assert st["state"] == "stopped" and st["mode"] == "watch" and st["pid"] is None
    assert st["rss_mb"] == 30.0 and st["rss_peak_mb"] == 30.0 and st["starts"][0]["ms"] == NOW
    assert st["beat_ms"] >= NOW + 2 * 10_000
    assert not jo.held(jo.own_lock_path(w.settings))


def test_work_starts_one_tick_child_waits_beating_and_spaces_after_a_gate_result(tmp_path):
    clock = Clock()
    children = []

    def spawn(cfg, parent):
        assert parent == 4242
        children.append(Child(w.settings, polls=3, result="memory" if not children else "done"))
        return children[-1]

    w = watcher(tmp_path, clock, look=lambda s, now, st: {"result": "work", "work": True, "pending_fresh": 1},
                spawn=spawn, max_polls=13, judge_open_interval_s=120)
    w.run(watchdog=False)
    # poll 1 (at NOW): a tick of 2 s that ends on "memory": the next waits judge_open_interval_s, so
    # polls 2-12 (NOW + 12 s ... + 112 s) wait and poll 13 (NOW + 122 s) starts the second tick
    assert len(children) == 2
    st = jo.read_state(w.settings)
    assert st["tick_peak_mb"] == 95.0 and st["child_pid"] is None
    states = [x["state"] for x in log_lines(tmp_path) if x.get("event") == "poll"]
    assert states[0] == "after tick (memory)"
    assert states[1] == f"waiting until {jo.iso(NOW + 2000 + 120_000)} (after memory)"
    assert states[2] == "after tick (done)"


def test_a_hung_loop_is_ended_by_the_watchdog_which_kills_the_childs_group(tmp_path):
    clock = Clock()
    w = watcher(tmp_path, clock, judge_open_hang_s=300)
    w._reload(first=True)
    w.child = Child(w.settings, polls=10**6)
    w.beat()
    clock.mono += 299
    assert w.watchdog_check() is False and w.exits == []
    clock.mono += 2
    assert w.watchdog_check() is True
    assert w.exits == [jo.EXIT_HANG] and w.child.signals == [signal.SIGKILL]
    st = jo.read_state(w.settings)
    assert st["state"] == "hang" and "no beat" in st["last_error"]
    assert w.watchdog_check() is False  # once
    # the default limit: the call timeout + 120 s
    assert jo.hang_s(_night_settings(tmp_path)) == 900.0 + 120.0


def test_a_crash_loop_sleeps_without_any_tick_then_doubles(tmp_path):
    clock = Clock()
    w = watcher(tmp_path, clock, look=lambda s, now, st: {"result": "work", "work": True},
                spawn=lambda c, p: pytest.fail("no tick in a crash loop"), max_polls=0)
    w._reload(first=True)
    jo.update_state(w.settings, {"starts": [{"ms": NOW - i * 60_000, "prev": "starting"} for i in range(1, 6)],
                                 "state": "starting"})
    states = []
    clock.on_sleep.append(lambda: states.append(jo.read_state(w.settings).get("state")))
    w.run(watchdog=False)
    assert set(states[:-1]) == {"crash loop"} and clock.mono - 1000.0 >= 600.0
    st = jo.read_state(w.settings)
    assert st["crash_sleeps"] == 1 and len(st["starts"]) == 6
    # it crashes again five times within minutes after the sleep: the next sleep is twice as long
    starts = jo.read_state(w.settings)["starts"]
    jo.update_state(w.settings, {"starts": starts + [{"ms": clock.wall - i * 1000, "prev": "crashed"}
                                                     for i in range(5, 0, -1)]})
    t0 = clock.mono
    watcher(tmp_path, clock, max_polls=0).run(watchdog=False)
    assert jo.read_state(w.settings)["crash_sleeps"] == 2 and clock.mono - t0 >= 1200.0
    # a start without a loop keeps the count; one that runs 30 minutes sets it back
    clock.wall += 2 * HOUR
    watcher(tmp_path, clock, max_polls=0).run(watchdog=False)
    assert jo.read_state(w.settings)["crash_sleeps"] == 2
    watcher(tmp_path, clock, max_polls=200).run(watchdog=False)
    assert jo.read_state(w.settings)["crash_sleeps"] == 0


def test_rss_and_uptime_restart_cleanly_between_judgements_never_during_one(tmp_path):
    clock = Clock()
    sizes = iter([30.0, 900.0, 900.0])
    calls = []

    def rss():
        calls.append(w.child is None)
        return next(sizes)

    children = []
    w = watcher(tmp_path, clock, look=lambda s, now, st: {"result": "work", "work": True},
                spawn=lambda c, p: children.append(Child(w.settings, polls=5)) or children[-1], rss=rss, max_polls=10)
    assert w.run(watchdog=False) == jo.EXIT_OK
    assert all(calls) and len(children) == 1 and children[0].signals == []  # never measured during the tick
    assert w.exit_reason == "restart (memory)" and jo.read_state(w.settings)["state"] == "restart (memory)"
    clock2 = Clock()
    w = watcher(tmp_path, clock2, max_polls=10**6, judge_open_max_uptime_h=0.01)  # 36 s
    assert w.run(watchdog=False) == jo.EXIT_OK
    assert w.exit_reason == "restart (uptime)" and w.polls == 5


def test_a_wake_holds_the_first_tick_one_poll_and_is_logged(tmp_path):
    clock = Clock()
    children = []
    w = watcher(tmp_path, clock, look=lambda s, now, st: {"result": "work" if w.polls > 1 else "idle",
                                                          "work": w.polls > 1},
                spawn=lambda c, p: children.append(Child(w.settings, polls=1)) or children[-1], max_polls=3)
    jumped = []

    def jump():
        if not jumped:
            jumped.append(1)
            clock.wall += 2 * HOUR  # the machine slept: the wall clock ran, the monotonic one did not
    clock.on_sleep.append(jump)
    w.run(watchdog=False)
    events = log_lines(tmp_path)
    assert any(e.get("event") == "wake" and e["jump_s"] >= 7200 for e in events)
    assert [e["state"] for e in events if e.get("event") == "poll"][:2] == ["idle", "waiting (wake)"]
    assert len(children) == 1  # at the third poll
    assert jo.read_state(w.settings)["last_wake_ms"] > NOW


def test_a_second_watcher_ends_busy_and_a_bad_config_ends_2(tmp_path):
    clock = Clock()
    w = watcher(tmp_path, clock)
    w._reload(first=True)
    other = DiscoveryLock(jo.own_lock_path(w.settings))
    other.acquire()
    try:
        assert watcher(tmp_path, clock).run(watchdog=False) == jo.EXIT_BUSY
    finally:
        other.release()
    bad = tmp_path / "bad.toml"
    bad.write_text("[discovery]\njudge_open_parallel = 7\n")
    assert jo.Watcher(bad).run(watchdog=False) == jo.EXIT_CONFIG


def test_the_night_judge_held_means_no_tick_and_the_state_says_so(db, tmp_path):
    clock = Clock()
    w = watcher(tmp_path, clock, look=jo.look, max_polls=2)
    w._reload(first=True)
    night = DiscoveryLock(jo.night_lock_path(w.settings))
    night.acquire()
    try:
        w.run(watchdog=False)
    finally:
        night.release()
    assert [e["state"] for e in log_lines(tmp_path) if e.get("event") == "poll"] == ["night judge"]


def test_sigterm_mid_tick_terms_the_childs_group_and_writes_stopped(tmp_path):
    clock = Clock()
    children = []

    def spawn(c, p):
        children.append(Child(w.settings, polls=10**6))
        clock.on_sleep.append(lambda: w.request_stop("SIGTERM"))
        return children[-1]

    w = watcher(tmp_path, clock, look=lambda s, now, st: {"result": "work", "work": True}, spawn=spawn)
    assert w.run(watchdog=False) == jo.EXIT_OK
    assert children[0].signals == [signal.SIGTERM]
    st = jo.read_state(w.settings)
    assert st["state"] == "stopped" and st["child_pid"] is None


def test_a_tick_past_its_deadline_is_killed_and_the_next_waits(tmp_path):
    clock = Clock()
    children = []
    w = watcher(tmp_path, clock, look=lambda s, now, st: {"result": "work", "work": True},
                spawn=lambda c, p: children.append(Child(w.settings, polls=10**6)) or children[-1], max_polls=2,
                judge_open_max_tick_s=60)
    w.run(watchdog=False)
    assert children[0].signals == [signal.SIGKILL] and len(children) == 1
    assert "past its deadline" in jo.read_state(w.settings)["last_error"]


def test_an_unexpected_error_ends_5_with_the_error_in_the_state(tmp_path):
    clock = Clock()

    def boom(s, now, st):
        raise RuntimeError("disk on fire")

    w = watcher(tmp_path, clock, look=boom)
    assert w.run(watchdog=False) == jo.EXIT_CRASH
    st = jo.read_state(w.settings)
    assert st["state"] == "crashed" and "disk on fire" in st["last_error"]
    assert not jo.held(jo.own_lock_path(w.settings))


def test_config_is_read_again_when_its_file_changes(tmp_path):
    clock = Clock()
    seen = []

    def look(s, now, st):
        seen.append(s.discovery.judge_open)
        if len(seen) == 2:
            text = cfg.read_text().replace("judge_open = true", "judge_open = false")
            cfg.write_text(text)
            os.utime(cfg, (time.time() + 5, time.time() + 5))
        return {"result": "idle", "work": False}

    w = watcher(tmp_path, clock, look=look, max_polls=4)
    cfg = w.config_path
    w.run(watchdog=False)
    assert seen == [True, True, False, False]
    assert any(e.get("event") == "config" for e in log_lines(tmp_path))


def test_a_start_reports_a_child_left_by_a_hard_kill_without_killing_it(tmp_path):
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        clock = Clock()
        w = watcher(tmp_path, clock, max_polls=1)
        w._reload(first=True)
        jo.update_state(w.settings, {"child_pid": child.pid})
        w.run(watchdog=False)
        assert child.poll() is None  # not killed
        assert jo.read_state(w.settings)["orphan"]["pid"] == child.pid
    finally:
        child.kill()
        child.wait()


def test_a_real_tick_process_group_is_killed_with_its_children(tmp_path):
    """A child in its own session that starts a grandchild: one signal to the group ends both."""
    marker = tmp_path / "grandchild.pid"
    code = ("import subprocess, sys, time; p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
            f"open({str(marker)!r}, 'w').write(str(p.pid)); time.sleep(60)")
    proc = jo.TickProcess(subprocess.Popen([sys.executable, "-c", code], start_new_session=True))
    deadline = time.monotonic() + 10
    while not marker.exists() and time.monotonic() < deadline:  # (real: the grandchild must exist)
        time.sleep(0.05)
    grandchild = int(marker.read_text())
    assert proc.poll() is None
    proc.signal_group(signal.SIGKILL)
    deadline = time.monotonic() + 10
    while proc.poll() is None and time.monotonic() < deadline:
        time.sleep(0.05)
    assert proc.returncode == -signal.SIGKILL and proc.peak_mb is not None

    def gone(pid):
        out = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
        return out == "" or out.startswith("Z")  # gone, or dead and not yet reaped by init

    while not gone(grandchild) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert gone(grandchild)


def test_the_tick_watchdog_kills_the_children_when_its_watcher_is_gone(tmp_path):
    s = _night_settings(tmp_path)
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    jt.CHILDREN.add(child.pid)
    exits = []
    try:
        done = jt._watchdog(s, parent_pid=-1, exit_now=exits.append, period_s=0.05)  # never our parent: orphaned
        assert child.wait(timeout=10) == -signal.SIGKILL
        deadline = time.monotonic() + 5
        while not exits and time.monotonic() < deadline:
            time.sleep(0.05)
        assert exits == [jo.EXIT_HANG]
        done.set()
    finally:
        jt.CHILDREN.discard(child.pid)


# ====================================================================== the command line and the defaults


def test_off_by_default_and_the_example_config_says_so():
    from pathlib import Path

    from apab.config import Settings
    d = Settings().discovery
    assert d.judge_open is False and d.judge_open_parallel == 1 and d.judge_open_poll_s == 10.0
    assert (d.judge_open_max_calls_per_hour, d.judge_open_max_calls_per_5h, d.judge_open_max_per_day) == (40, 120, 250)
    text = (Path(__file__).parents[1] / "config.example.toml").read_text(encoding="utf-8")
    assert "\njudge_open = false" in text


def test_cli_pause_resume_status_and_run(db, tmp_path):
    from typer.testing import CliRunner

    import apab.cli as cli
    cfg = config_file(tmp_path)
    runner = CliRunner()
    r = runner.invoke(cli.app, ["--config", str(cfg), "discover", "judge-open", "pause", "--hours", "2"])
    assert r.exit_code == 0 and "paused" in r.output
    r = runner.invoke(cli.app, ["--config", str(cfg), "discover", "judge-open", "status", "--json"])
    info = __import__("json").loads(r.output)
    assert r.exit_code == 0 and info["enabled"] is True and info["now"]["result"] == "paused"
    assert info["pause"]["until"] is not None and info["watcher_running"] is False
    r = runner.invoke(cli.app, ["--config", str(cfg), "discover", "judge-open", "run", "--json"])
    assert r.exit_code == 0 and '"result": "paused"' in r.output
    r = runner.invoke(cli.app, ["--config", str(cfg), "discover", "judge-open", "resume"])
    assert r.exit_code == 0 and "resumed" in r.output
    r = runner.invoke(cli.app, ["--config", str(cfg), "discover", "judge-open", "status"])
    assert r.exit_code == 0 and r.output.startswith("judge on open: on (")
    r = runner.invoke(cli.app, ["--config", str(cfg), "discover", "judge-open", "run", "--dry-run", "--json"])
    assert r.exit_code == 0 and '"result": "idle"' in r.output  # (no observe.db: nothing to judge)


def test_the_lean_entry_point_runs_a_tick_as_a_process(tmp_path):
    cfg = config_file(tmp_path, judge_open=False)
    cfg.write_text(cfg.read_text().replace("judge_open = true\n", ""))
    env = {**os.environ, "PYTHONPATH": str(__import__("pathlib").Path(jo.__file__).parents[2])}
    r = subprocess.run([sys.executable, "-m", "apab.discovery.judge_open", "run", "--config", str(cfg), "--json"],
                       capture_output=True, text=True, timeout=120, env=env)
    assert r.returncode == 0, r.stderr
    assert __import__("json").loads(r.stdout)["result"] == "off"
