"""Stopping the monitor never loses an execution, exit review or resolution booking in flight,
and the write-ahead execution journal."""

from __future__ import annotations

import asyncio
import json

import pytest
from test_e2e import _OPEN_DBS, FakeFeed, FakePolymarket, clients, monitor_for, seed, token, wait_until

from apab.models import ExecutionStatus, Fill, Position, PositionStatus, Side
from apab.monitor import ExecutionJournal, Monitor
from apab.storage.db import utc_now_iso


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN_DBS:
        _OPEN_DBS.pop().close()


class SecondLegInFlight:
    """Order gateway: the first BUY fills at its limit; every later BUY is "in flight" until the
    test sets ``release`` and then does not fill; SELLs never fill (no unwind possible)."""

    def __init__(self):
        self.calls: list[tuple[str, str, float]] = []
        self.in_flight = asyncio.Event()
        self.release = asyncio.Event()

    async def buy_fok(self, token_id, limit_price, shares):
        self.calls.append(("BUY", token_id, shares))
        if len(self.calls) == 1:
            return Fill(token_id, Side.BUY, limit_price, shares, 0.0, "o1", 1)
        self.in_flight.set()
        await self.release.wait()
        return None

    async def sell_fak(self, token_id, limit_price, shares):
        self.calls.append(("SELL", token_id, shares))
        return None


def assert_partial_recorded(mon: Monitor, db, gw: SecondLegInFlight) -> None:
    """The leg that filled is in the database: execution + fill rows, a position, exposure."""
    first = gw.calls[0][1]
    (execution,) = db.list_executions()
    assert execution["status"] == str(ExecutionStatus.PARTIAL)
    fills = db._query("SELECT token_id, side, shares FROM fills WHERE execution_id = ?", (execution["id"],))
    assert [(f["token_id"], f["side"]) for f in fills] == [(first, "BUY")]
    (pos,) = db.list_positions(mode="paper")
    assert pos.status is PositionStatus.OPEN and pos.holdings == {first: pytest.approx(gw.calls[0][2])}
    assert pos.execution_id == execution["id"]
    assert db.exposure("paper") > 0
    assert mon.journal.unconfirmed("paper") == []  # journaled, then confirmed
    events = [e["event"] for e in mon.journal.entries()]
    assert events == ["pending", "recorded"]


async def test_stop_waits_for_the_execution_in_flight_and_records_its_fills(tmp_path):
    settings, db, _ = seed(tmp_path)
    gw = SecondLegInFlight()
    mon, _ = monitor_for(settings, db, FakePolymarket(), gateway=gw)
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(gw.in_flight.is_set)  # leg 1 filled, leg 2 in flight
    mon.stop()  # what SIGINT / SIGTERM do
    await asyncio.sleep(0.05)
    assert not task.done()  # waits for the execution instead of cancelling it
    assert db.list_executions() == []
    gw.release.set()
    await asyncio.wait_for(task, 5)
    assert_partial_recorded(mon, db, gw)


async def test_duration_elapsing_mid_execution_records_its_fills(tmp_path):
    settings, db, _ = seed(tmp_path)
    gw = SecondLegInFlight()
    mon, _ = monitor_for(settings, db, FakePolymarket(), gateway=gw)
    task = asyncio.create_task(mon.run(duration_s=0.3))
    await wait_until(gw.in_flight.is_set)
    await asyncio.sleep(0.4)  # --duration elapsed while leg 2 is in flight
    assert not task.done()
    gw.release.set()
    await asyncio.wait_for(task, 5)
    assert_partial_recorded(mon, db, gw)


async def test_crashed_task_still_lets_the_execution_finish_and_be_recorded(tmp_path):
    settings, db, _ = seed(tmp_path)
    gw = SecondLegInFlight()
    fake = FakePolymarket()
    gamma, clob = clients(fake)
    feeds: list = []

    class ExplodingFeed(FakeFeed):
        explode = asyncio.Event()

        async def run(self):
            while not self.explode.is_set():
                self.store.mark_feed_alive(self.assets)
                await asyncio.sleep(0.005)
            raise RuntimeError("feed exploded")

    def factory(store, on_event):
        feeds.append(ExplodingFeed(store, on_event, dict(fake.books)))
        return feeds[-1]

    mon = Monitor(settings, db, gamma=gamma, clob=clob, feed_factory=factory, gateway=gw, debounce_s=0.0,
                  resolution_interval_s=1000, status_interval_s=1000, window_recheck_s=1000, reload_interval_s=1000)
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(gw.in_flight.is_set)
    ExplodingFeed.explode.set()  # an unrelated core task crashes mid-execution
    await asyncio.sleep(0.05)
    assert not task.done()
    gw.release.set()
    with pytest.raises(RuntimeError, match="feed exploded"):
        await asyncio.wait_for(task, 5)
    assert_partial_recorded(mon, db, gw)
    await gamma.aclose()
    await clob.aclose()


async def test_cancelling_the_monitor_mid_execution_records_its_fills(tmp_path):
    settings, db, _ = seed(tmp_path)
    gw = SecondLegInFlight()
    mon, _ = monitor_for(settings, db, FakePolymarket(), gateway=gw)
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(gw.in_flight.is_set)
    task.cancel()
    await asyncio.sleep(0.05)
    assert not task.done()
    gw.release.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 5)
    assert_partial_recorded(mon, db, gw)


async def test_drain_timeout_cancels_the_execution_but_records_what_it_filled(tmp_path):
    settings, db, _ = seed(tmp_path)
    gw = SecondLegInFlight()  # leg 2 never comes back
    mon, _ = monitor_for(settings, db, FakePolymarket(), gateway=gw, drain_timeout_s=0.2)
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(gw.in_flight.is_set)
    mon.stop()
    await asyncio.wait_for(task, 5)
    assert_partial_recorded(mon, db, gw)
    (execution,) = db.list_executions()
    assert "INTERRUPTED" in execution["detail"]


async def test_second_stop_stops_waiting_and_records_what_was_filled(tmp_path):
    settings, db, _ = seed(tmp_path)
    gw = SecondLegInFlight()
    mon, _ = monitor_for(settings, db, FakePolymarket(), gateway=gw, drain_timeout_s=30)
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(gw.in_flight.is_set)
    mon.stop()
    await asyncio.sleep(0.05)
    assert not task.done()
    mon.stop()  # second Ctrl-C: do not wait 30 s
    await asyncio.wait_for(task, 5)
    assert_partial_recorded(mon, db, gw)


async def test_stop_waits_for_an_exit_review_in_flight(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    settings.data_path.mkdir(parents=True, exist_ok=True)
    settings.kill_switch_path.write_text("x")  # no entries: only the review runs
    db.open_position(Position(rel.id, "paper", {token("A-NO"): 10.0}, 6.0, 0.0, utc_now_iso()))
    mon, _ = monitor_for(settings, db, FakePolymarket())
    started, release = asyncio.Event(), asyncio.Event()

    async def slow_review(store, evaluators, gateway, **kwargs):
        started.set()  # e.g. a sell filled, the next one is in flight
        await release.wait()
        db.set_kv("review", "booked")  # stands in for booking the sells
        return ["sold"]

    mon.positions.review = slow_review
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(started.is_set)
    mon.stop()
    await asyncio.sleep(0.05)
    assert not task.done()
    release.set()
    await asyncio.wait_for(task, 5)
    assert db.get_kv("review") == "booked"


async def test_execution_queued_behind_the_lock_does_not_start_while_stopping(tmp_path):
    settings, db, _ = seed(tmp_path)
    gw = SecondLegInFlight()
    mon, _ = monitor_for(settings, db, FakePolymarket(), gateway=gw)
    await mon._exec_lock.acquire()  # e.g. an exit review in flight
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(lambda: mon._critical)  # an execution waits for the lock
    mon.stop()
    await asyncio.sleep(0.05)
    assert not task.done()
    mon._exec_lock.release()
    await asyncio.wait_for(task, 5)
    assert gw.calls == [] and db.list_executions() == []  # nothing new was sent while stopping


# ===================================================================================== journal


def test_journal_lists_executions_not_confirmed_in_the_database(tmp_path):
    j = ExecutionJournal(tmp_path / "data" / "journal.jsonl")
    assert j.entries() == [] and j.unconfirmed() == []
    j.append({"event": "pending", "key": "a", "mode": "paper"})
    j.append({"event": "pending", "key": "b", "mode": "paper"})
    j.append({"event": "pending", "key": "c", "mode": "other"})
    j.append({"event": "recorded", "key": "a", "mode": "paper", "execution_id": 1})
    j.append({"event": "failed", "key": "b", "mode": "paper", "missing": ["position"]})
    assert [e["key"] for e in j.unconfirmed("paper")] == ["b"]
    assert [e["key"] for e in j.unconfirmed("other")] == ["c"]
    j.append({"event": "reconciled", "key": "b"})  # written by a human after checking
    assert j.unconfirmed("paper") == []
    with j.path.open("a") as fh:
        fh.write('{"event": "pending", "key": "torn"')  # a crash while writing
    (torn,) = j.unconfirmed("paper")
    assert torn["event"] == "unreadable" and torn["line"] == 7
    assert all("ts" in e for e in j.entries()[:6])


async def test_unconfirmed_journal_entries_trip_the_kill_switch_at_start(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    mon, _ = monitor_for(settings, db, FakePolymarket(), books={})
    mon.journal.append({"event": "pending", "key": "k1", "mode": "paper", "relationship_id": rel.id})
    await mon.run(duration_s=0.05)
    assert settings.kill_switch_active() and "k1" in settings.kill_switch_path.read_text()
    assert "kill=ON" in mon.status_line()
    # after a human reconciled it, the next start trades again
    mon.journal.append({"event": "reconciled", "key": "k1"})
    settings.kill_switch_path.unlink()
    mon2, _ = monitor_for(settings, db, FakePolymarket(), books={})
    await mon2.run(duration_s=0.05)
    assert not settings.kill_switch_active()


async def test_recorded_execution_carries_its_journal_key(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    mon, _ = monitor_for(settings, db, FakePolymarket())
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(lambda: db.list_positions(mode="paper"))
    mon.stop()
    await task
    (execution,) = db.list_executions()
    pending, recorded = mon.journal.entries()
    assert pending["event"] == "pending" and recorded["event"] == "recorded"
    assert pending["key"] == recorded["key"] == json.loads(execution["detail"])["journal_key"]
    assert recorded["execution_id"] == execution["id"]
    assert {f["token_id"] for f in pending["result"]["fills"]} == {token(f"{x}-NO") for x in "ABC"}
    assert pending["opportunity"]["relationship_id"] == rel.id
