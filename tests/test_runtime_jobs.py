"""Jobs of the runtime core: crashed jobs restart with a backoff when the runtime asks for it
(observe), end the run otherwise (the trading monitor), and the fatal conditions always end it."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from test_observe_runtime import _close_dbs, build, no_trading, wait_for  # noqa: F401 - fixtures

from apab.config import GeneralSettings, Settings
from apab.observe import runtime as observe_runtime
from apab.runtime.core import (
    JOB_BACKOFF_MAX_S,
    JOB_HEALTHY_S,
    FatalRuntimeError,
    JobState,
    MonitorLock,
    RuntimeCore,
)


class FakeTime:
    """A monotonic clock that only the fake sleep moves."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def wall_ms(self) -> int:
        return int(self.now * 1000)

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds
        await asyncio.sleep(0)


class Core(RuntimeCore):
    def __init__(self, tmp_path: Path, t: FakeTime, *, restart: bool):
        settings = Settings(general=GeneralSettings(data_dir=str(tmp_path), db_path=str(tmp_path / "x.db")))
        super().__init__(settings, None, gamma=None, clob=None, clock=t.clock, wall_ms=t.wall_ms, sleep=t.sleep)
        self.RESTART_JOBS = restart
        self.shut = False

    async def _shutdown(self) -> None:
        self.shut = True


def test_backoff_doubles_to_the_maximum_and_resets_after_a_healthy_spell():
    st = JobState("x")
    st.started(0.0, 0)
    delays = [st.crashed(RuntimeError("boom"), 1.0, 1) for _ in range(12)]
    assert delays[:4] == [1.0, 2.0, 4.0, 8.0]
    assert delays[-1] == JOB_BACKOFF_MAX_S and max(delays) == JOB_BACKOFF_MAX_S
    assert st.restarts == 12 and st.state == "restarting" and st.last_error == "RuntimeError: boom"
    st.started(10.0, 10)
    assert st.snapshot(11.0)["state"] == "degraded"
    assert st.snapshot(10.0 + JOB_HEALTHY_S + 1)["state"] == "running"  # healthy again
    assert st.crashed(RuntimeError("again"), 10.0 + JOB_HEALTHY_S + 1, 0) == 1.0  # backoff starts over


async def test_a_crashed_job_restarts_with_backoff_and_the_run_goes_on(tmp_path):
    t = FakeTime()
    core = Core(tmp_path, t, restart=True)
    calls = {"n": 0}
    ok = asyncio.Event()

    async def flaky():
        calls["n"] += 1
        if calls["n"] <= 3:
            raise RuntimeError(f"crash {calls['n']}")
        ok.set()
        await asyncio.Event().wait()

    async def steady():
        await asyncio.Event().wait()

    task = asyncio.create_task(core._run_jobs({"flaky": flaky, "steady": steady}, None))
    await asyncio.wait_for(ok.wait(), 5)
    assert t.sleeps == [1.0, 2.0, 4.0]
    st = core.jobs_status()
    assert st["flaky"]["restarts"] == 3 and st["flaky"]["state"] == "degraded"
    assert st["flaky"]["last_error"] == "RuntimeError: crash 3"
    assert st["steady"]["state"] == "running" and st["steady"]["restarts"] == 0
    assert not task.done()
    core.stop()
    await asyncio.wait_for(task, 5)
    assert core.shut


async def test_without_the_restart_policy_a_crash_ends_the_run(tmp_path):
    """The trading monitor's behaviour (fail closed) is unchanged."""
    core = Core(tmp_path, FakeTime(), restart=False)

    async def crash():
        raise RuntimeError("boom")

    async def steady():
        await asyncio.Event().wait()

    with pytest.raises(RuntimeError, match="boom"):
        await asyncio.wait_for(core._run_jobs({"crash": crash, "steady": steady}, None), 5)
    assert core.shut


async def test_a_fatal_error_ends_the_run_even_with_restarts(tmp_path):
    core = Core(tmp_path, FakeTime(), restart=True)

    async def fatal():
        raise FatalRuntimeError("lock lost")

    async def steady():
        await asyncio.Event().wait()

    with pytest.raises(FatalRuntimeError):
        await asyncio.wait_for(core._run_jobs({"fatal": fatal, "steady": steady}, None), 5)


async def test_a_coroutine_job_cannot_be_restarted_and_ends_the_run(tmp_path):
    core = Core(tmp_path, FakeTime(), restart=True)

    async def crash():
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        await asyncio.wait_for(core._run_jobs({"crash": crash()}, None), 5)


async def test_periodic_jobs_raise_under_the_restart_policy_and_log_otherwise(tmp_path):
    t = FakeTime()
    runs = {"n": 0}

    async def job():
        runs["n"] += 1
        if runs["n"] == 1:
            raise RuntimeError("periodic boom")

    monitor_like = Core(tmp_path, t, restart=False)
    monitor_like.jobs = {"p": JobState("p")}
    task = asyncio.create_task(monitor_like._periodic("p", 1.0, job))
    while runs["n"] < 3:
        await asyncio.sleep(0)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert monitor_like.jobs["p"].last_run_ms is not None  # it went on after the failure

    runs["n"] = 0
    observe_like = Core(tmp_path, t, restart=True)
    with pytest.raises(RuntimeError, match="periodic boom"):
        await observe_like._periodic("p", 1.0, job)

    async def fatal():
        raise FatalRuntimeError("x")

    with pytest.raises(FatalRuntimeError):  # fatal errors pass through even the trading monitor's loop
        await monitor_like._periodic("p", 1.0, fatal)


def test_the_lock_knows_when_its_file_was_removed(tmp_path):
    lock = MonitorLock(tmp_path / "monitor.lock")
    assert not lock.held()
    lock.acquire()
    try:
        assert lock.held()
        (tmp_path / "monitor.lock").unlink()
        assert not lock.held()
    finally:
        lock.release()


async def test_observe_restarts_a_crashed_job_and_shows_it_in_the_status(tmp_path, no_trading):  # noqa: F811
    async def fast_sleep(seconds: float) -> None:
        await asyncio.sleep(min(seconds, 0.01))

    box = build(tmp_path, sleep=fast_sleep)
    rt = box.rt
    original = rt._recheck_windows
    crashes = {"n": 0}

    async def recheck():
        if crashes["n"] < 2:
            crashes["n"] += 1
            raise RuntimeError("recheck bug")
        await original()

    rt._recheck_windows = recheck
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: rt.jobs.get("windows") is not None and rt.jobs["windows"].restarts == 2
                   and rt.jobs["windows"].state == "degraded", task)
    assert rt.jobs_status()["windows"]["last_error"] == "RuntimeError: recheck bug"
    assert not task.done()
    rt.stop()
    await asyncio.wait_for(task, 5)
    assert rt.end_reason == "stopped"


async def test_observe_health_check_raises_when_the_lock_is_lost_or_the_db_cannot_be_written(tmp_path, no_trading):  # noqa: F811
    t = FakeTime()
    box = build(tmp_path, clock=t.clock)
    rt = box.rt
    lock = MonitorLock(tmp_path / "held.lock")
    lock.acquire()
    rt._lock = lock
    counters = {"flushes": 5, "flush_errors": 0}
    rt._store_counters = lambda: dict(counters)
    try:
        await rt._check_health()
        counters["flush_errors"] += 1
        await rt._check_health()  # failing from now on
        t.now += observe_runtime.DB_UNWRITABLE_S - 1
        counters["flush_errors"] += 1
        await rt._check_health()
        t.now += 2
        with pytest.raises(FatalRuntimeError, match="observe.db"):
            await rt._check_health()
        counters["flushes"] += 1  # a flush succeeded: healthy again
        await rt._check_health()
        (tmp_path / "held.lock").unlink()
        with pytest.raises(FatalRuntimeError, match="lock"):
            await rt._check_health()
    finally:
        lock.release()
        rt._lock = None
