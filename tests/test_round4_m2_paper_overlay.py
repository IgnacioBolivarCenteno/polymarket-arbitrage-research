"""Paper's consumed-liquidity records are durable.

The exchange never sees a paper fill, so the feed keeps showing the resting orders paper took.
If the records of what paper took lived in memory only, a restarted monitor (a new PaperGateway)
would start with none, and a book the store forgot (an unsubscribed token) would lose its records
at the next paper fill: paper would buy the very same orders again, overstating its P&L and its
"executed" opportunity counts. The monitor's gateway keeps the records in the database (kv) and
drops one only when a book the store has shows its level gone.
"""

from __future__ import annotations

import asyncio
import json
import math
import sqlite3

import pytest
from test_e2e import _OPEN_DBS, FakePolymarket, monitor_for, seed, token, wait_until
from test_executor import World, make_settings, no_sleep, put_market

from apab.execution import paper
from apab.execution.paper import PaperGateway
from apab.models import Level, Side
from apab.polymarket.books import OrderBookStore
from apab.storage.db import Database

KEY = "paper:consumed_liquidity"  # paper.CONSUMED_KV_KEY (spelled out: the old module has no such name)


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN_DBS:
        _OPEN_DBS.pop().close()


@pytest.fixture
def db():
    d = Database(":memory:")
    yield d
    d.close()


def world(tmp_path, db=None) -> World:
    """The standard negRisk world: A-N asks 0.60 x 50 / 0.65 x 100 (mirrored by the A-Y bids 0.40 /
    0.35), B the same, C-N asks 0.70 x 50; its markets are in ``db``'s catalog."""
    w = World(make_settings(tmp_path))
    if db is not None:
        db.upsert_markets(w.markets.values())
    return w


def gateway(w: World, db=None, store=None) -> PaperGateway:
    kw = {"db": db} if db is not None else {}
    return PaperGateway(w.store if store is None else store, w.by_token, latency_ms=0, sleep=no_sleep, **kw)


def resubscribe_a(w: World, store=None, yes_bid: float = 0.40) -> None:
    """The feed's snapshot of A (as at the start, unless ``yes_bid`` moves its best levels)."""
    put_market(w.store if store is None else store, w.markets["A"], yes_bids=[(yes_bid, 50), (0.35, 100)],
               yes_asks=[(0.42, 100)])


def saved(db) -> list:
    return json.loads(db.get_kv(KEY))["records"]


# ------------------------------------------------------------------ restarts


async def test_a_restarted_paper_monitor_does_not_book_the_same_static_basket_again(tmp_path):
    """Three runs of the paper monitor on one database while the books never change (a quiet
    market). Only the first run may buy the 50-set basket, not every run (3 executions would take
    150 NO shares per leg from levels that only ever offered 50)."""
    settings, db, _ = seed(tmp_path, cooldown=0.05)
    settings.risk.max_cost_per_trade_usd = 200.0
    settings.risk.max_total_exposure_usd = 1000.0
    settings.execution.paper_starting_balance_usd = 1000.0
    fake = FakePolymarket()  # nobody else trades: every snapshot shows the same levels
    for run in range(3):
        mon, _ = monitor_for(settings, db, fake)
        task = asyncio.create_task(mon.run(duration_s=20))
        try:
            if run == 0:
                await wait_until(lambda: len(db.list_executions()) >= 1, timeout=5)
            await wait_until(lambda: mon.stats.evaluations >= 1, timeout=5)  # noqa: B023
            await asyncio.sleep(0.3)  # more evaluations of the unchanged books
        finally:
            mon.stop()
            await asyncio.wait_for(task, 5)
            await mon.gamma.aclose()
            await mon.clob.aclose()
    execs = db.list_executions()
    assert len(execs) == 1, f"paper bought the same resting orders again after a restart: {len(execs)} executions"
    (pos,) = db.list_positions(mode="paper")
    assert pos.holdings[token("A-NO")] == pytest.approx(50)
    assert any(rec[0] == token("A-NO") and rec[1] == "ask" for rec in saved(db))


async def test_records_outlive_the_gateway_until_a_book_shows_the_level_gone(tmp_path, db):
    """A restart (a new gateway and store on the same database): what the first gateway took
    stays subtracted - also while the token is not subscribed yet - until a book shows the
    level gone. Exits consume bids, which are kept the same way."""
    w = world(tmp_path, db)
    first = gateway(w, db)
    assert (await first.buy_fok("A-N", 0.60, 30)).shares == 30
    assert (await first.sell_fak("B-Y", 0.40, 20)).shares == 20  # e.g. an early exit hitting a bid
    await first.aclose()

    store = OrderBookStore(clock=w.clock)  # restarted: nothing subscribed yet
    second = gateway(w, db, store=store)
    taken = {("A-N", "ask", 0.6): 30, ("A-Y", "bid", 0.4): 30, ("B-Y", "bid", 0.4): 20, ("B-N", "ask", 0.6): 20}
    assert second.consumed() == pytest.approx(taken)
    resubscribe_a(w, store)  # the exchange never saw paper's fill: the same 50 shares are shown
    put_market(store, w.markets["B"], yes_bids=[(0.40, 50), (0.35, 100)], yes_asks=[(0.42, 100)])
    assert second.view("A-N", store.get("A-N")).asks[0] == Level(0.60, pytest.approx(20))
    assert second.view("B-Y", store.get("B-Y")).bids[0] == Level(0.40, pytest.approx(30))
    assert await second.buy_fok("A-N", 0.60, 30) is None  # not: the same 30 shares bought again
    store.apply_level("A-N", Side.SELL, 0.60, 0)  # the level vanishes: its record goes
    await second.aclose()

    third = gateway(w, db, store=OrderBookStore(clock=w.clock))
    assert ("A-N", "ask", 0.6) not in third.consumed()
    assert third.consumed()[("A-Y", "bid", 0.4)] == pytest.approx(30)  # A-Y's level never vanished


# ------------------------------------------------------------------ forget, then resubscribe


async def test_a_forgotten_book_keeps_its_records_until_its_next_snapshot(tmp_path):
    """Paper takes the whole A-N 0.60 level; a reload unsubscribes A (store.forget); another
    paper fill happens elsewhere; A is subscribed again and the feed's snapshot still shows the
    orders paper took. A's records must survive that other fill, or paper would buy the same
    50 shares a second time. Holds without a database too."""
    w = world(tmp_path)
    gw = gateway(w)
    assert (await gw.buy_fok("A-N", 0.60, 50)).shares == 50
    w.store.forget(["A-N", "A-Y"])
    assert await gw.buy_fok("C-N", 0.70, 10) is not None  # any paper fill while A is unsubscribed
    resubscribe_a(w)
    assert gw.view("A-N", w.store.get("A-N")).asks[0].price == pytest.approx(0.65)
    assert await gw.buy_fok("A-N", 0.60, 50) is None
    w.store.forget(["A-N", "A-Y"])
    resubscribe_a(w, yes_bid=0.38)  # back again, and the 0.60 ask (the 0.40 bid) is gone: new liquidity
    assert ("A-N", "ask", 0.6) not in gw.consumed()
    assert ("A-Y", "bid", 0.4) not in gw.consumed()


# ------------------------------------------------------------------ bounded, cheap, fail-safe


async def test_saved_records_of_closed_or_unknown_markets_are_dropped_at_load(tmp_path, db):
    w = world(tmp_path, db)
    db.set_kv(KEY, json.dumps({"version": 1, "records": [
        ["A-N", "ask", 0.6, 30.0], ["B-N", "ask", 0.6, 10.0], ["Z-N", "ask", 0.5, 5.0]]}))
    assert db.mark_market_closed("B")
    gw = gateway(w, db, store=OrderBookStore())
    assert gw.consumed() == {("A-N", "ask", 0.6): 30.0}
    await gw.aclose()
    assert saved(db) == [["A-N", "ask", 0.6, 30.0]]


async def test_book_updates_write_nothing_fills_write_once(tmp_path, db, monkeypatch):
    w = world(tmp_path, db)
    writes: list[str] = []
    real = db.set_kv
    monkeypatch.setattr(db, "set_kv", lambda k, v: (writes.append(k), real(k, v)))
    gw = gateway(w, db)
    for size in range(100, 150):
        w.store.apply_level("A-N", Side.SELL, 0.65, size)
    assert writes == []
    assert (await gw.buy_fok("A-N", 0.60, 10)).shares == 10
    assert writes == [KEY]
    for size in range(150, 200):
        w.store.apply_level("A-N", Side.SELL, 0.65, size)
    w.store.apply_level("A-N", Side.SELL, 0.60, 0)  # a record goes: saved with the next write
    assert writes == [KEY]
    await gw.aclose()
    assert writes == [KEY, KEY]
    assert saved(db) == [["A-Y", "bid", 0.4, 10.0]]
    await gw.aclose()  # nothing changed since: nothing written
    assert writes == [KEY, KEY]


async def test_a_failed_save_is_retried(tmp_path, db, monkeypatch):
    w = world(tmp_path, db)
    real = db.set_kv
    fail = [1]

    def flaky(k, v):
        if fail[0]:
            fail[0] -= 1
            raise sqlite3.OperationalError("database is locked")
        real(k, v)

    monkeypatch.setattr(db, "set_kv", flaky)
    monkeypatch.setattr(paper, "SAVE_RETRY_S", 0.01)
    gw = gateway(w, db)
    assert (await gw.buy_fok("A-N", 0.60, 10)).shares == 10  # the fill stands though its save failed
    assert db.get_kv(KEY) is None
    await wait_until(lambda: db.get_kv(KEY) is not None, timeout=2)
    assert sorted(saved(db)) == [["A-N", "ask", 0.6, 10.0], ["A-Y", "bid", 0.4, 10.0]]
    await gw.aclose()


@pytest.mark.parametrize("stored", [
    "{not json",
    json.dumps({"version": 2, "records": []}),  # a format this version cannot read
    json.dumps([["A-N", "ask", 0.6, 30.0]]),
    json.dumps({"version": 1, "records": [["A-N", "ask", "0.6", 30.0]]}),
    json.dumps({"version": 1, "records": [["A-N", "ask", 0.6, -30.0]]}),
    json.dumps({"version": 1, "records": [["A-N", "ask", 0.6, 30.0], ["B-N", "offer", 0.6, 3.0]]}),
    '{"version": 1, "records": [["A-N", "ask", 0.6, NaN]]}',
])
async def test_unreadable_saved_records_count_the_liquidity_as_taken(tmp_path, db, stored):
    """Fail safe: when the saved records cannot be read exactly, every level a book shows when
    paper first sees it counts as already taken (until it vanishes) - never as free - and the
    unreadable value is kept, so the next run does the same."""
    w = world(tmp_path, db)  # the store already shows the books
    db.set_kv(KEY, stored)
    gw = gateway(w, db)
    assert gw.view("A-N", w.store.get("A-N")).asks == ()
    assert gw.view("A-Y", w.store.get("A-Y")).bids == ()
    assert await gw.buy_fok("A-N", 0.65, 10) is None
    assert await gw.sell_fak("A-Y", 0.35, 10) is None
    w.store.apply_level("A-N", Side.SELL, 0.60, 0)  # gone, then posted again: new liquidity
    w.store.apply_level("A-N", Side.SELL, 0.60, 20)
    w.store.apply_level("A-N", Side.SELL, 0.61, 5)  # a new level: new liquidity too
    assert gw.view("A-N", w.store.get("A-N")).asks == (Level(0.60, 20), Level(0.61, 5))
    assert math.isinf(gw.consumed()[("A-N", "ask", 0.65)])
    late = OrderBookStore()  # a book first seen later in the run counts as taken as well
    gw2 = gateway(w, db, store=late)
    resubscribe_a(w, late)
    assert gw2.view("A-N", late.get("A-N")).asks == ()
    assert (await gw.buy_fok("A-N", 0.60, 20)).shares == 20
    await gw.aclose()
    await gw2.aclose()
    assert db.get_kv(KEY) == stored  # never overwritten


async def test_a_database_that_cannot_be_read_stops_paper_from_starting(tmp_path, db, monkeypatch):
    w = world(tmp_path, db)

    def broken(*_a, **_k):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(db, "get_kv", broken)
    with pytest.raises(RuntimeError, match="consumed"):
        gateway(w, db)
