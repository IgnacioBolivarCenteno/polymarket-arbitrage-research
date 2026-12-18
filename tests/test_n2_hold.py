"""A stopped nightly job leaves no reload hold behind (part 1: ``apab daily`` stops cleanly on
SIGTERM / SIGHUP / SIGINT), and the coordinator does not obey a hold nobody stands behind (part 2)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import observe_worker_fakes as fakes
import pytest

import apab
from apab.daily import EXIT_STOPPED, OK, SKIPPED, STEPS, STOPPED, daily_lock_path
from apab.discovery.runlock import DiscoveryLock
from apab.observe.doctor import OK as DOC_OK
from apab.observe.doctor import WARN, run_checks
from apab.observe.status import (
    HOLDER_GONE,
    lock_held,
    pid_alive,
    read_reload_hold,
    reload_hold_path,
    reload_hold_state,
)
from apab.observe.workers import Coordinator

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals and flock")

T0 = 1_780_000_000_000

# ====================================================================== part 1: a real job, stopped

_JOB = textwrap.dedent('''
    import asyncio, os, sys, time
    from pathlib import Path
    from apab.config import Settings
    from apab import daily

    tmp = Path(sys.argv[1])
    mode = sys.argv[2]
    s = Settings()
    s.general.data_dir = str(tmp / "data")
    s.general.db_path = str(tmp / "data" / "apab.db")

    def quick(ctx):
        return "ok", "quick", {}

    def slow(ctx):  # the step the signal interrupts
        try:
            (tmp / "ready").write_text("1")
            for _ in range(600):
                time.sleep(0.1)
            return "ok", "not interrupted", {}
        finally:
            if mode == "second":  # a cleanup that takes a while: the test signals again meanwhile
                (tmp / "cleaning").write_text("1")
                time.sleep(1.5)
                (tmp / "cleaned").write_text("1")

    def slow_async(ctx):  # an event loop, a child process, and a gather that swallows exceptions
        from apab.discovery.llm import ClaudeCLIBackend
        backend = ClaudeCLIBackend(workdir=str(tmp / "wd"), timeout_s=600)

        async def call():
            cmd = ["sh", "-c", f"echo $$ > {tmp / 'child.pid'}; exec sleep 60"]
            return await backend._run(cmd, "", dict(os.environ))

        async def go():
            async def ready():
                await asyncio.sleep(0.3)
                (tmp / "ready").write_text("1")
            res = await asyncio.gather(call(), ready(), return_exceptions=True)
            return res

        daily._arun(ctx, go())
        return "ok", "not interrupted", {}

    functions = {name: quick for name in daily.STEPS}
    functions["llm" if mode == "async" else "code"] = slow_async if mode == "async" else slow
    code, record = daily.run_daily(s, functions=functions)
    sys.exit(code)
''')


def _start(tmp_path: Path, mode: str) -> subprocess.Popen[bytes]:
    script = tmp_path / "job.py"
    script.write_text(_JOB)
    env = dict(os.environ)
    src = str(Path(apab.__file__).resolve().parents[1])
    env["PYTHONPATH"] = src + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    return subprocess.Popen([sys.executable, str(script), str(tmp_path), mode], env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)


def _wait_for(path: Path, proc: subprocess.Popen[bytes], timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not path.exists():
        if proc.poll() is not None:
            raise AssertionError(f"the job ended early ({proc.returncode}): {proc.stdout.read().decode()}")
        if time.monotonic() > deadline:
            proc.kill()
            raise AssertionError(f"{path.name} never came")
        time.sleep(0.02)


def _record(tmp_path: Path) -> dict:
    (day,) = (tmp_path / "data" / "observe" / "daily").glob("*.json")
    (run,) = json.loads(day.read_text())["runs"]
    return run


def _gone(pid: int, timeout_s: float = 10.0) -> bool:
    """The process ended (a zombie waiting for a reaper counts as ended)."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if not pid_alive(pid):
            return True
        try:
            state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
        except (OSError, IndexError):
            state = None
        if state == "Z":
            return True
        time.sleep(0.05)
    return False


def _check_stopped(tmp_path: Path, proc: subprocess.Popen[bytes], interrupted: str) -> dict:
    out = proc.stdout.read().decode()
    assert proc.wait(30) == EXIT_STOPPED, out
    data = tmp_path / "data"
    assert not reload_hold_path(data).exists(), out
    assert lock_held(data / "daily.lock") is False
    rec = _record(tmp_path)
    steps = {k: v["status"] for k, v in rec["steps"].items()}
    at = STEPS.index(interrupted)
    assert all(steps[s] == OK for s in STEPS[:at]), steps
    assert steps[interrupted] == STOPPED and rec["steps"][interrupted]["message"] == "interrupted: signal SIGTERM"
    for s in STEPS[at + 1:]:
        assert steps[s] == SKIPPED and rec["steps"][s]["message"].startswith("not run: the job was stopped"), s
    assert rec["exit_code"] == EXIT_STOPPED and rec["stopped"]["signal"] == "SIGTERM"
    return rec


def test_sigterm_stops_the_job_cleanly(tmp_path):
    proc = _start(tmp_path, "plain")
    _wait_for(tmp_path / "ready", proc)
    data = tmp_path / "data"
    hold, void = reload_hold_state(data, int(time.time() * 1000))  # a live job holds: in force
    assert hold is not None and hold["pid"] == proc.pid and void is None
    assert lock_held(data / "daily.lock") is True
    proc.send_signal(signal.SIGTERM)
    rec = _check_stopped(tmp_path, proc, "code")
    assert rec["stopped"]["ignored"] == []


def test_a_second_signal_while_it_cleans_up_is_ignored(tmp_path):
    proc = _start(tmp_path, "second")
    _wait_for(tmp_path / "ready", proc)
    proc.send_signal(signal.SIGTERM)
    _wait_for(tmp_path / "cleaning", proc)
    assert not reload_hold_path(tmp_path / "data").exists()  # the first signal removed the hold at once
    proc.send_signal(signal.SIGTERM)
    time.sleep(0.2)
    proc.send_signal(signal.SIGINT)
    rec = _check_stopped(tmp_path, proc, "code")
    assert (tmp_path / "cleaned").exists()  # the cleanup ran to its end
    assert rec["stopped"]["ignored"] == ["SIGTERM", "SIGINT"]


def test_sigterm_cancels_an_event_loop_step_and_kills_its_child(tmp_path):
    proc = _start(tmp_path, "async")
    _wait_for(tmp_path / "ready", proc)
    _wait_for(tmp_path / "child.pid", proc)
    child = int((tmp_path / "child.pid").read_text())
    assert pid_alive(child)
    proc.send_signal(signal.SIGTERM)
    _check_stopped(tmp_path, proc, "llm")
    assert _gone(child), "the child process was left behind"


# ====================================================================== part 1: in process


def test_a_signal_the_step_does_not_see_still_stops_the_run(tmp_path):
    from apab.config import Settings
    from apab.daily import run_daily
    from apab.storage.db import Database

    s = Settings()
    s.general.data_dir = str(tmp_path / "data")
    s.general.db_path = str(tmp_path / "data" / "apab.db")
    ran: list[str] = []

    def step(name):
        def run(ctx):
            ran.append(name)
            if name == "sync":
                ctx.stop.armed = False  # as if the signal came just after the step returned
                os.kill(os.getpid(), signal.SIGHUP)
                ctx.stop.armed = True
                return "ok", "done before the signal", {}
            return "ok", name, {}
        return run

    code, rec = run_daily(s, functions={n: step(n) for n in STEPS})
    assert ran == ["sync"] and code == EXIT_STOPPED and rec["stopped"]["signal"] == "SIGHUP"
    # (the signal came while sync ran, so sync is not counted as finished; it said what it did)
    assert rec["steps"]["sync"]["status"] == STOPPED and "returned ok" in rec["steps"]["sync"]["message"]
    assert rec["steps"]["code"]["status"] == SKIPPED
    assert not reload_hold_path(tmp_path / "data").exists()
    db = Database(s.general.db_path)
    try:
        assert json.loads(db.get_kv("discovery.last_run"))["result"] == "stopped"
    finally:
        db.close()


def test_the_handlers_are_restored_after_a_run(tmp_path):
    from apab.config import Settings
    from apab.daily import run_daily

    s = Settings()
    s.general.data_dir = str(tmp_path / "data")
    s.general.db_path = str(tmp_path / "data" / "apab.db")
    before = {n: signal.getsignal(getattr(signal, n)) for n in ("SIGTERM", "SIGHUP", "SIGINT")}
    code, _ = run_daily(s, functions={n: (lambda ctx: ("ok", "", {})) for n in STEPS})
    assert code == 0
    assert {n: signal.getsignal(getattr(signal, n)) for n in before} == before


# ====================================================================== part 2: a hold nobody stands behind


def _hold(tmp_path: Path, pid: int | None, *, until_ms: int = T0 + 10**9) -> Path:
    path = reload_hold_path(tmp_path / "data")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"by": "daily", "pid": pid, "since_ms": T0, "until_ms": until_ms}))
    return path


@contextlib.contextmanager
def _lock(tmp_path: Path):
    lock = DiscoveryLock(tmp_path / "data" / "daily.lock")
    lock.acquire()
    try:
        yield
    finally:
        lock.release()


def _dead_pid() -> int:
    p = subprocess.Popen([sys.executable, "-c", "pass"])
    p.wait()
    assert not pid_alive(p.pid)
    return p.pid


def test_the_holder_rules(tmp_path):
    data = tmp_path / "data"
    me = os.getpid()
    _hold(tmp_path, _dead_pid())
    assert reload_hold_state(data, T0)[1] == HOLDER_GONE and read_reload_hold(data, T0) is None
    with _lock(tmp_path):  # the lock held (by someone) does not revive a dead pid
        assert reload_hold_state(data, T0)[1] == HOLDER_GONE
    _hold(tmp_path, me)  # alive, but nobody holds daily.lock (a reused pid)
    assert reload_hold_state(data, T0)[1] == HOLDER_GONE and read_reload_hold(data, T0) is None
    with _lock(tmp_path):  # alive and holding the lock: in force
        hold, void = reload_hold_state(data, T0)
        assert void is None and hold["pid"] == me and read_reload_hold(data, T0) == hold
    other = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        _hold(tmp_path, other.pid)  # alive, the lock held, but the lock names another pid
        with _lock(tmp_path):
            assert reload_hold_state(data, T0)[1] == HOLDER_GONE
    finally:
        other.kill()
        other.wait()
    # the raw reading is still there for whoever wants the file as written
    assert read_reload_hold(data, T0, holder=False)["pid"] == other.pid
    # where flock does not exist the pid alone decides (and the until_ms ends a stale one)
    _hold(tmp_path, me)
    assert reload_hold_state(data, T0, held=lambda p: None)[1] is None
    _hold(tmp_path, _dead_pid())
    assert reload_hold_state(data, T0, held=lambda p: None)[1] == HOLDER_GONE


def _drive(tmp_path: Path, script, *, steps: int, interval_s: float = 10.0) -> tuple[Coordinator, list[float]]:
    """The coordinator's loop on a fake clock (1 s per check), as in test_n1_nightly."""
    clock = [0.0]
    s = fakes.make_settings(tmp_path, workers=2)
    co = Coordinator(s, None, clock=lambda: clock[0], wall_ms=lambda: int(T0 + clock[0] * 1000),
                     reload_interval_s=interval_s, check_s=0.0001, status_interval_s=1e9)

    class _Store:
        def pending_rows(self):
            return 0

        def record_worker_stats(self, rows):
            return None

    class _MonLock:
        path = "lock"

        def held(self):
            return True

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

    def reload_job():
        started.append(clock[0])
        return nothing()

    co._check_workers = check_workers
    co._check_sleep = lambda now, now_ms: None
    co._check_startup = lambda now: None
    co._reload_job = reload_job
    co.write_status = lambda state=None: True

    async def run():
        loop_task = asyncio.ensure_future(co._loop(None, _MonLock()))
        while not loop_task.done():
            await asyncio.sleep(0)
            clock[0] = float(n[0])
        await loop_task

    asyncio.run(run())
    return co, started


def _released(caplog) -> list[logging.LogRecord]:
    return [r for r in caplog.records if getattr(r, "event", None) == "reload_released"]


def test_the_coordinator_reloads_through_a_hold_with_a_dead_pid_and_says_so_once(tmp_path, caplog):
    path = _hold(tmp_path, _dead_pid())
    with caplog.at_level(logging.WARNING, logger="apab.observe.workers"):
        co, started = _drive(tmp_path, lambda t: None, steps=35)
    assert started == [10.0, 20.0, 30.0]  # as without a hold
    (rel,) = _released(caplog)
    assert rel.reason == HOLDER_GONE and rel.held_s == 0.0
    assert not [r for r in caplog.records if getattr(r, "event", None) == "reload_held"]
    assert co.reload_held is None and co.status_doc()["universe"]["reloads"] == {"held": None}
    assert path.exists()  # never deleted by the coordinator


def test_a_honoured_hold_whose_job_dies_is_released_at_the_next_check(tmp_path, caplog):
    _hold(tmp_path, os.getpid())
    lock = DiscoveryLock(tmp_path / "data" / "daily.lock")
    lock.acquire()

    def script(t):
        if t >= 15:
            lock.release()  # the job is gone (as at kill -9: the kernel drops its flock)

    try:
        with caplog.at_level(logging.WARNING, logger="apab.observe.workers"):
            co, started = _drive(tmp_path, script, steps=30)
    finally:
        lock.release()
    assert started == [15.0, 25.0]  # held at 10, released when the holder went
    (rel,) = _released(caplog)
    assert rel.reason == HOLDER_GONE and rel.held_s == 5.0
    assert co.reload_held is None


def test_a_hold_with_its_job_alive_still_holds(tmp_path):
    _hold(tmp_path, os.getpid())
    with _lock(tmp_path):
        co, started = _drive(tmp_path, lambda t: None, steps=25)
    assert started == [] and co.reload_held["pid"] == os.getpid()


def test_the_doctor_says_a_void_hold_is_void(tmp_path):
    s = fakes.make_settings(tmp_path, workers=2)
    _hold(tmp_path, _dead_pid())

    def found():
        return [x for x in run_checks(s, offline=True, now_ms=T0, env={}) if x.name == "reload_hold"]

    (c,) = found()
    assert c.level == WARN and "void" in c.detail and c.data["void"] == HOLDER_GONE
    with _lock(tmp_path):  # a lock held by another job does not make a dead pid's hold valid
        (c,) = found()
    assert c.level == WARN
    _hold(tmp_path, os.getpid())
    with _lock(tmp_path):
        (c,) = found()
    assert c.level == DOC_OK and "daily job runs" in c.detail
    (c,) = found()  # pid alive, lock free: void
    assert c.level == WARN
    assert daily_lock_path(s) == tmp_path / "data" / "daily.lock"
