"""The coordinator's loop does not wait for the periodic reload.

If the loop awaited the reload (universe selection in a thread: about 9 s at 35,000 relationships),
two of its checks would be more than 10 s apart and ``_check_sleep`` would take that for a clock
jump, writing a ``sleep`` gap of 11 to 28 s every 300 s. The reload is a task beside the loop, its
planning and recording run in threads, and the worker checks and the reload take turns at
stopping and restarting workers.

No worker process is started here (``_start_worker`` is replaced): the reload does not need one.
"""

from __future__ import annotations

import asyncio
import sqlite3
import sys
import threading
import time

import observe_worker_fakes as fakes
import pytest

from apab.models import Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.observe import workers as workers_mod
from apab.observe.workers import Coordinator
from apab.storage.db import Database

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")


def _coordinator(tmp_path, **kw) -> tuple[Coordinator, Database]:
    settings = fakes.make_settings(tmp_path, workers=2)
    db = Database(settings.general.db_path)
    fakes.seed(db)
    co = Coordinator(settings, db, parts="observe_worker_fakes:parts", **kw)
    co._start_worker = lambda w: setattr(w, "next_start", None)  # no processes in these tests
    return co, db


def _gaps(co: Coordinator, kind: str) -> int:
    conn = sqlite3.connect(co.db_path)
    try:
        return conn.execute("SELECT COUNT(*) FROM obs_gaps WHERE kind = ?", (kind,)).fetchone()[0]
    finally:
        conn.close()


def test_the_loop_keeps_checking_while_a_reload_selects(tmp_path, monkeypatch):
    """A selection of 1 s (the laptop's takes 9): the checks stay ``check_s`` apart, and with the
    sleep rule at 0.5 s no ``sleep`` gap is written (a loop that waited for the reload would
    write one per reload)."""
    monkeypatch.setattr(workers_mod, "SLEEP_GAP_S", 0.5)
    co, db = _coordinator(tmp_path, reload_interval_s=0.2, check_s=0.05, status_interval_s=0.1)
    select = co._select

    def slow_select(now_ms: int):
        time.sleep(1.0)  # (a thread: the event loop is free)
        return select(now_ms)

    co._select = slow_select
    checks: list[float] = []
    check_sleep = co._check_sleep

    def noting(now: float, now_ms: int) -> None:
        checks.append(time.monotonic())
        check_sleep(now, now_ms)

    co._check_sleep = noting
    asyncio.run(co.run(2.6))
    db.close()
    assert co.reloads >= 3  # the first (before the loop) and at least two periodic ones, each 1 s long
    apart = [b - a for a, b in zip(checks, checks[1:], strict=False)]
    assert len(apart) > 10 and max(apart) < 0.5, max(apart)
    assert "sleep" not in co.gap_counts and _gaps(co, "sleep") == 0
    assert co.checks_status()["late"] == 0 and co.checks_status()["worst_ms"] < 500.0
    assert co._reload_task is None  # the one under way at the end was awaited before the workers' stop
    assert co.reload_s["max"] is not None and co.reload_s["max"] >= 1.0


def test_one_reload_at_a_time_and_its_failure_is_logged(tmp_path, caplog):
    co, db = _coordinator(tmp_path, reload_interval_s=0.05, check_s=0.02, status_interval_s=0.1)
    select = co._select
    running, most, calls = [0], [0], [0]

    def counting(now_ms: int):
        calls[0] += 1
        running[0] += 1
        most[0] = max(most[0], running[0])
        try:
            time.sleep(0.2)
            if calls[0] == 2:
                raise RuntimeError("the catalog could not be read")
            return select(now_ms)
        finally:
            running[0] -= 1

    co._select = counting
    asyncio.run(co.run(1.2))
    db.close()
    assert most[0] == 1 and calls[0] >= 3  # never two selections at once; the failed one did not end them
    assert any(getattr(r, "event", None) == "job_crashed" for r in caplog.records)
    assert co.end_reason == "duration"


def test_planning_and_recording_run_off_the_event_loop(tmp_path, monkeypatch):
    """At 35,000 relationships the plan and the universe rows are about a second of Python: they
    are computed in threads, not on the event loop."""
    from apab.observe import assignment

    co, db = _coordinator(tmp_path)
    where: dict[str, int] = {}

    def noting(name: str, fn):
        def wrapped(*a, **kw):
            where[name] = threading.get_ident()
            return fn(*a, **kw)
        return wrapped

    monkeypatch.setattr(assignment, "plan", noting("plan", assignment.plan))

    async def scenario() -> int:
        co._open()
        co.obs_store.record_universe = noting("record_universe", co.obs_store.record_universe)
        co.verify.on_universe = noting("verify", co.verify.on_universe)
        await co._reload()
        return threading.get_ident()

    loop_thread = asyncio.run(scenario())
    assert set(where) == {"plan", "record_universe", "verify"} and loop_thread not in where.values()
    assert co.assignment == {"nr-a": 0, "nr-b": 1}  # what it always planned for the two components
    rows = sqlite3.connect(co.db_path).execute(
        "SELECT relationship_id, worker, reason FROM obs_assignment ORDER BY relationship_id").fetchall()
    assert rows == [("nr-a", 0, "start"), ("nr-b", 1, "start")]
    co._close("stopped")
    db.close()


class _Proc:
    def __init__(self, pid: int, exitcode: int | None = None) -> None:
        self.pid, self.exitcode = pid, exitcode

    def is_alive(self) -> bool:
        return self.exitcode is None


def test_worker_checks_and_a_reloads_move_take_turns(tmp_path):
    """While a reload stops the workers of a move it holds the lifecycle lock: the loop's worker
    check of that round is skipped (it does not wait: the loop goes on), and the next one runs."""
    co, db = _coordinator(tmp_path)
    gone: list[int] = []

    async def worker_gone(w, why, code):
        gone.append(w.index)
        w.proc = None

    co._worker_gone = worker_gone
    co.workers[0].proc = _Proc(1000, exitcode=1)  # died without being asked

    async def scenario() -> None:
        async with co._lifecycle:
            await asyncio.wait_for(co._check_workers(0.0), 1.0)  # returns at once
            assert gone == []
        await co._check_workers(1.0)
        assert gone == [0]

    asyncio.run(scenario())
    db.close()


def test_a_failure_after_a_move_does_not_leave_the_workers_stopped(tmp_path):
    co, db = _coordinator(tmp_path)

    async def scenario() -> None:
        co._open()
        await co._reload()
        db.save_relationship(Relationship(
            id="x-ab", kind=RelationshipKind.CROSS_EVENT, title="a1 implies b1",
            markets=[RelationshipMarket("p", "0xa1"), RelationshipMarket("q", "0xb1")], constraints=["p -> q"],
            status=RelationshipStatus.VERIFIED))

        def broken(u, now_ms):
            raise RuntimeError("no universe rows")

        co._record_universe = broken
        with pytest.raises(RuntimeError):
            await co._reload()  # the join is a move: both workers are stopped first
        assert co.moves == 1
        assert all(not w.stopping and w.next_start is not None for w in co.workers)
        assert co.assignment == {"nr-a": 0, "nr-b": 1}  # nothing of the failed reload is in force

    asyncio.run(scenario())
    co._close("stopped")
    db.close()


def test_a_late_check_is_counted_with_the_step_that_took_longest(tmp_path, caplog):
    co, db = _coordinator(tmp_path, check_s=0.5)
    co._note_late(0.2, {"check_workers": 0.19})
    assert co.checks_status() == {"interval_ms": 500.0, "late_over_ms": 1000.0, "late": 0, "worst_ms": 200.0,
                                  "worst_step": "check_workers", "last_ms": None, "last_step": None}
    co._note_late(3.5, {"check_workers": 0.01, "flush": 3.4})
    s = co.checks_status()
    assert (s["late"], s["worst_ms"], s["worst_step"], s["last_ms"], s["last_step"]) == (1, 3500.0, "flush", 3500.0,
                                                                                         "flush")
    assert any(getattr(r, "event", None) == "coordinator_check_late" for r in caplog.records)
    doc = co.status_doc()  # (no store opened: the storage section says so itself)
    assert doc["stall"]["coordinator"]["checks"]["late"] == 1
    assert doc["assignment"]["reload_last_s"] is None and "reload_max_s" in doc["assignment"]
    db.close()
