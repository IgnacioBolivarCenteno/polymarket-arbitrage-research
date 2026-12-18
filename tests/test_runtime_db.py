"""Another process holding the SQLite write lock neither stalls the
event loop nor stops the monitor, and an execution finished meanwhile is journaled first, then
recorded once the database is free - or trips the kill switch if it never is."""

from __future__ import annotations

import asyncio
import sqlite3

import pytest
from test_e2e import _OPEN_DBS, FakePolymarket, monitor_for, seed, wait_until

import apab.monitor as monitor_mod
from apab.models import ExecutionStatus, Fill, PositionStatus, Side


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN_DBS:
        _OPEN_DBS.pop().close()


class FillsAfterGo:
    """Order gateway filling every order at its limit, the first one only once ``go`` is set."""

    def __init__(self):
        self.go = asyncio.Event()
        self.waiting = asyncio.Event()
        self.fills = 0

    async def buy_fok(self, token_id, limit_price, shares):
        self.waiting.set()
        await self.go.wait()
        self.fills += 1
        return Fill(token_id, Side.BUY, limit_price, shares, 0.0, f"o{self.fills}", self.fills)

    async def sell_fak(self, token_id, limit_price, shares):
        return None


def lock_db(path: str) -> sqlite3.Connection:
    """Another process (an sqlite3 shell, a backup...) holding the write lock."""
    other = sqlite3.connect(path, isolation_level=None)
    other.execute("BEGIN IMMEDIATE")
    return other


async def max_loop_gap(seconds: float) -> float:
    """Longest stall of the event loop seen by a 10 ms heartbeat over ``seconds``."""
    loop = asyncio.get_running_loop()
    last = start = loop.time()
    worst = 0.0
    while last - start < seconds:
        await asyncio.sleep(0.01)
        now = loop.time()
        worst = max(worst, now - last)
        last = now
    return worst


async def test_locked_database_neither_stalls_the_loop_nor_stops_the_monitor(tmp_path):
    settings, db, _ = seed(tmp_path)
    settings.data_path.mkdir(parents=True, exist_ok=True)
    settings.kill_switch_path.write_text("x")  # measure only: windows open, nothing trades
    mon, _ = monitor_for(settings, db, FakePolymarket())
    task = asyncio.create_task(mon.run(duration_s=30))
    await wait_until(lambda: mon.stats.windows_opened == 1)
    other = lock_db(settings.general.db_path)
    try:
        gap = await max_loop_gap(0.6)
        assert gap < 1.0  # not: every window update blocked the loop for 5 s, then crashed it
        assert not task.done() and mon.stats.db_errors >= 1
        assert mon.stats.evaluations > 0
    finally:
        other.execute("ROLLBACK")
        other.close()
    evals = mon.stats.evaluations
    await wait_until(lambda: mon.stats.evaluations > evals + 3)
    mon.stop()
    await asyncio.wait_for(task, 5)
    assert all(w["status"] != "open" for w in db.list_opportunities())  # pending closes written


async def test_execution_during_a_db_lock_is_journaled_then_recorded(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor_mod, "CRITICAL_BUSY_MS", 30)
    monkeypatch.setattr(monitor_mod, "DB_RETRY_DELAYS_S", (0.05,) * 100)
    settings, db, _ = seed(tmp_path)
    gw = FillsAfterGo()
    mon, _ = monitor_for(settings, db, FakePolymarket(), gateway=gw)
    task = asyncio.create_task(mon.run(duration_s=30))
    await wait_until(gw.waiting.is_set)  # the execution is under way
    other = lock_db(settings.general.db_path)
    try:
        gw.go.set()  # every leg fills while the database is locked
        await wait_until(lambda: mon.journal.entries())
        await asyncio.sleep(0.3)
        assert [e["event"] for e in mon.journal.entries()] == ["pending"]  # write-ahead
        assert db.list_executions() == [] and not task.done()
        assert await max_loop_gap(0.2) < 0.5  # the retries do not block the loop
    finally:
        other.execute("ROLLBACK")
        other.close()
    await wait_until(lambda: len(mon.journal.entries()) == 2)  # confirmed once all of it is stored
    assert [e["event"] for e in mon.journal.entries()] == ["pending", "recorded"]
    (execution,) = db.list_executions()
    assert execution["status"] == str(ExecutionStatus.FILLED)
    (pos,) = db.list_positions(mode="paper")
    assert pos.status is PositionStatus.OPEN and pos.execution_id == execution["id"]
    assert mon.journal.unconfirmed() == [] and not settings.kill_switch_active()
    mon.stop()
    await asyncio.wait_for(task, 5)


async def test_execution_the_database_never_takes_trips_the_kill_switch(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor_mod, "CRITICAL_BUSY_MS", 20)
    monkeypatch.setattr(monitor_mod, "DB_RETRY_DELAYS_S", (0.02, 0.02))
    settings, db, _ = seed(tmp_path)
    gw = FillsAfterGo()
    mon, _ = monitor_for(settings, db, FakePolymarket(), gateway=gw)
    task = asyncio.create_task(mon.run(duration_s=30))
    await wait_until(gw.waiting.is_set)
    other = lock_db(settings.general.db_path)
    try:
        gw.go.set()
        await wait_until(lambda: mon.stats.record_failures == 1)
        assert settings.kill_switch_active() and not task.done()  # stopped trading, still running
        pending, failed = mon.journal.entries()
        assert (pending["event"], failed["event"]) == ("pending", "failed") and pending["key"] == failed["key"]
        assert failed["missing"] == ["execution", "risk accounting", "position"]
        assert len(pending["result"]["fills"]) == gw.fills == 3  # the fills are not lost
        assert "kill=ON" in mon.status_line()
    finally:
        other.execute("ROLLBACK")
        other.close()
    mon.stop()
    await asyncio.wait_for(task, 5)
    assert db.list_executions() == []
    # a human deletes the kill switch without reconciling: the next start trips it again
    settings.kill_switch_path.unlink()
    mon2, _ = monitor_for(settings, db, FakePolymarket(), books={})
    await mon2.run(duration_s=0.05)
    assert settings.kill_switch_active() and pending["key"] in settings.kill_switch_path.read_text()


async def test_kill_switch_that_cannot_be_written_halts_trading_in_memory(tmp_path):
    settings, db, _ = seed(tmp_path)
    mon, _ = monitor_for(settings, db, FakePolymarket(), books={})

    def broken(reason):
        raise OSError("read-only file system")

    mon.risk.trip_kill_switch = broken
    mon._trip_kill_switch("test")
    assert mon._halted == "test"
    assert await mon.review_positions() == []
    assert "kill=HALTED" in mon.status_line()
