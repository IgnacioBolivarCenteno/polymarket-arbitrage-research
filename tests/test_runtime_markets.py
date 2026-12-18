"""Resolved markets stay closed across reloads and restarts, REST resyncs never make a book fresh
or revive it with older data, and reloads and resolution bookings are serialised with executions
and exits."""

from __future__ import annotations

import asyncio

import pytest
from test_e2e import _OPEN_DBS, FakePolymarket, cid, monitor_for, seed, token, wait_until

from apab.execution.paper import PaperGateway
from apab.execution.positions import PositionManager
from apab.models import BookSnapshot, ExecutionStatus, Level, Position, PositionStatus, RelationshipStatus
from apab.monitor import apply_rest_book
from apab.polymarket.books import OrderBookStore
from apab.storage.db import utc_now_iso


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN_DBS:
        _OPEN_DBS.pop().close()


# ============================================================================= resolved


async def test_resolved_market_stays_closed_across_reload_and_restart(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    settings.data_path.mkdir(parents=True, exist_ok=True)
    settings.kill_switch_path.write_text("x")  # measure only
    mon, feeds = monitor_for(settings, db, FakePolymarket())
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(lambda: feeds and mon.stats.evaluations > 0)
    feeds[0].on_event({"event_type": "market_resolved", "market": cid("A"),
                       "assets_ids": [token("A-YES"), token("A-NO")]})
    assert not mon.evaluators[rel.id].markets[cid("A")].tradeable
    await mon.reload()  # rebuilds the markets from the database
    ev = mon.evaluators[rel.id]
    assert ev.markets[cid("A")].closed and not ev.markets[cid("A")].tradeable
    assert mon.markets_by_token[token("A-NO")].closed and mon.markets_by_token[token("A-YES")].closed
    assert not {token("A-YES"), token("A-NO")} & mon.subscribed  # its frozen books are not watched
    res = mon.evaluate(rel.id, 20.0)
    assert res is not None and (res.opportunity is None
                                or token("A-NO") not in {leg.token_id for leg in res.opportunity.legs})
    assert db.get_market(cid("A")).closed  # persisted for restarts and other processes
    mon.stop()
    await task
    mon2, _ = monitor_for(settings, db, FakePolymarket())
    await mon2.refresh_market_info()  # a restart: CLOB check, then load
    mon2.load_relationships()
    assert not mon2.evaluators[rel.id].markets[cid("A")].tradeable
    assert mon2.evaluators[rel.id].markets[cid("B")].tradeable


async def test_resolution_is_saved_once_the_database_is_free(tmp_path, monkeypatch):
    settings, db, (rel,) = seed(tmp_path)
    mon, _ = monitor_for(settings, db, FakePolymarket(), books={})
    await mon.refresh_market_info()
    mon.load_relationships()
    assert mon.evaluators[rel.id].markets[cid("B")].tradeable
    calls = []

    def busy(condition_id):
        import sqlite3

        calls.append(condition_id)
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(db, "mark_market_closed", busy)
    mon._stop_trading_market(cid("B"), [token("B-YES"), token("B-NO")])
    assert calls == [cid("B")] and not mon.evaluators[rel.id].markets[cid("B")].tradeable
    monkeypatch.undo()
    mon._bookkeeping_paused_until = None  # the pause is over
    await mon.reload()
    assert db.get_market(cid("B")).closed and not mon.evaluators[rel.id].markets[cid("B")].tradeable


# ================================================================================ resync


def test_rest_snapshot_never_revives_a_disconnected_book_or_makes_it_fresh():
    clock = [100.0]
    store = OrderBookStore(clock=lambda: clock[0])
    store.apply_snapshot("T", [(0.40, 10)], [(0.50, 10)], exchange_ts_ms=1_700_000_100_000)  # WS
    assert store.get_fresh("T", 3000) is not None
    store.mark_feed_down(["T"])  # the shard disconnects
    phantom = BookSnapshot("T", (Level(0.29, 500),), (Level(0.30, 500),), exchange_ts_ms=1_700_000_000_000)
    assert apply_rest_book(store, phantom) is False  # 100 s older: never applied
    assert store.get_fresh("T", 3000) is None and store.get("T").asks[0].price == 0.50
    current = BookSnapshot("T", (Level(0.41, 10),), (Level(0.50, 10),), exchange_ts_ms=1_700_000_200_000)
    assert apply_rest_book(store, current) is True and store.get("T").bids[0].price == 0.41  # levels healed
    assert store.is_dirty("T") and store.get_fresh("T", 3000) is None  # not tradeable while the feed is down
    clock[0] += 1
    store.mark_feed_alive(["T"])  # WebSocket traffic again (another asset's book, a PONG)...
    assert store.get_fresh("T", 3000) is None  # ...but T's REST copy waits for T's own feed snapshot
    store.apply_snapshot("T", [(0.41, 10)], [(0.50, 10)], exchange_ts_ms=1_700_000_200_000)  # it arrives
    assert store.get_fresh("T", 3000).bids[0].price == 0.41
    clock[0] += 2.9
    assert apply_rest_book(store, current) is False  # identical: confirmed, but...
    clock[0] += 0.2
    assert store.get_fresh("T", 3000) is None  # ...a REST answer does not keep a silent feed alive
    assert store.update_age_ms("T") == pytest.approx(200.0)  # the book itself was just confirmed


async def test_resync_during_an_outage_does_not_make_books_tradeable(tmp_path):
    settings, db, _ = seed(tmp_path, approval="manual")
    db.set_relationship_status(db.list_relationships()[0].id, RelationshipStatus.ACTIVE, approved_by="human")
    fake = FakePolymarket()
    mon, _ = monitor_for(settings, db, fake, books={})
    await mon.refresh_market_info()
    mon.subscribed = mon.load_relationships()
    assert len(mon.subscribed) == 6
    for t in mon.subscribed:  # WS books, then the shard drops
        bids, asks = fake.books.get(t, ([], []))
        mon.store.apply_snapshot(t, bids, asks, exchange_ts_ms=1_600_000_000_000)
    mon.store.mark_feed_down(mon.subscribed)
    assert await mon.resync_books() == len(mon.subscribed)  # REST replaces every book's levels...
    assert all(mon.store.is_dirty(t) for t in mon.subscribed)  # ...each waits for the feed's snapshot
    assert mon.status()["fresh_books"] == 0  # none is fresh without the feed
    (rid,) = mon.trading_ids
    assert mon.evaluate(rid, 20.0).opportunity is None
    await mon.clob.aclose()
    await mon.gamma.aclose()


# ================================================================================ reload


class SecondBuyWaits:
    """Wraps a paper gateway: the second BUY waits for ``release`` (an order in flight)."""

    def __init__(self, inner: PaperGateway):
        self.inner = inner
        self.buys = 0
        self.in_flight = asyncio.Event()
        self.release = asyncio.Event()

    def view(self, token_id, book):
        return self.inner.view(token_id, book)

    async def buy_fok(self, token_id, limit_price, shares):
        self.buys += 1
        if self.buys == 2:
            self.in_flight.set()
            await self.release.wait()
        return await self.inner.buy_fok(token_id, limit_price, shares)

    async def sell_fak(self, token_id, limit_price, shares):
        return await self.inner.sell_fak(token_id, limit_price, shares)


async def test_reload_waits_for_the_execution_in_flight(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    mon, _ = monitor_for(settings, db, FakePolymarket())
    gw = SecondBuyWaits(PaperGateway(mon.store, mon.markets_by_token, 0.0))
    mon._gateway_arg = gw
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(gw.in_flight.is_set)  # leg 1 filled, leg 2 in flight
    db.set_relationship_status(rel.id, RelationshipStatus.SUSPENDED)  # `apab rel suspend`
    reload = asyncio.create_task(mon.reload())
    await asyncio.sleep(0.05)
    assert not reload.done()  # not: the basket's markets were dropped between its legs
    gw.release.set()
    await asyncio.wait_for(reload, 5)
    (execution,) = db.list_executions()
    assert execution["status"] == str(ExecutionStatus.FILLED)  # legs 2 and 3 still filled
    (pos,) = db.list_positions(mode="paper")
    assert len(pos.holdings) == 3
    assert mon.trading_ids == set() and rel.id in mon.evaluators  # kept for exits only
    mon.stop()
    await asyncio.wait_for(task, 5)


async def test_execution_is_dropped_when_a_reload_replaced_its_evaluator(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    fake = FakePolymarket()
    mon, _ = monitor_for(settings, db, fake)
    await mon.refresh_market_info()
    for t in mon.load_relationships():  # books as the feed would deliver them
        bids, asks = fake.books[t]
        mon.store.apply_snapshot(t, bids, asks, min_order_size=5)
    old_ev = mon.evaluators[rel.id]
    await mon._setup_gateway()
    res = mon.evaluate(rel.id, 20.0)
    assert res.opportunity is not None
    mon.load_relationships()  # a reload between the evaluation and the execution
    assert mon.evaluators[rel.id] is not old_ev
    await mon._maybe_execute(rel.id, res.opportunity, None, old_ev)
    assert db.list_executions() == [] and mon.stats.executions == 0
    assert rel.id in mon._dirty  # re-evaluated with the new evaluator instead
    await mon.clob.aclose()
    await mon.gamma.aclose()


# ======================================================================= booking races


async def test_resolution_is_booked_under_the_execution_lock_after_fetching_gamma(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    fake = FakePolymarket()
    mon, _ = monitor_for(settings, db, fake, books={})
    holdings = {token(f"{x}-NO"): 10.0 for x in "ABC"}
    pid = db.open_position(Position(rel.id, "paper", holdings, 19.0, 20.0, utc_now_iso()))
    fake.resolutions = {cid("A"): (1.0, 0.0), cid("B"): (0.0, 1.0), cid("C"): (0.0, 1.0)}
    seen: list[bool] = []

    async def booking(gamma):
        seen.append(mon._exec_lock.locked())
        return await PositionManager.check_resolutions(mon.positions, gamma)

    mon.positions.check_resolutions = booking
    await mon._exec_lock.acquire()  # an exit is selling this basket right now
    try:
        check = asyncio.create_task(mon.check_resolutions())
        await wait_until(lambda: any(c.endswith("/markets/keyset") for c in fake.calls))  # Gamma: no lock
        await asyncio.sleep(0.05)
        assert seen == []  # not: booked from stale holdings while the exit was still selling
        assert db.get_position(pid).status is PositionStatus.OPEN
    finally:
        mon._exec_lock.release()
    msgs = await asyncio.wait_for(check, 5)
    assert seen == [True] and any("resolved" in m for m in msgs)
    pos = db.get_position(pid)
    assert pos.status is PositionStatus.CLOSED and pos.exit_value == pytest.approx(20.0)
    assert sum(c.endswith("/markets/keyset") for c in fake.calls) == 1  # served from the prefetch
    await mon.clob.aclose()
    await mon.gamma.aclose()
