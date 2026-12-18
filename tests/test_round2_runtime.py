"""Monitor runtime: a REST copy never becomes fresh before the feed's own snapshot
after a reconnect, an unknown order state or a failed booking stops all trading even when the
kill switch cannot be written, exits and resolutions are journaled and recorded off the event
loop with retries, the monitor's rules check fails closed, a feed-reported resolution survives
catalog syncs and restarts, and per-asset update age is shown but never gates trading.
(negRiskFeeBips failing closed is tested in test_gamma.py.)"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import sqlite3

import pytest
from test_e2e import _OPEN_DBS, FakePolymarket, book_table, cid, clients, monitor_for, seed, token, wait_until
from test_exec_positions import BASKET, Env, Gateway
from test_ws import FakeConnector, FakeTime, Running, book, drain, make_feed, started, until

import apab.execution.positions as positions_mod
import apab.monitor as monitor_mod
from apab.discovery.catalog import sync_catalog
from apab.discovery.pipeline import RULES_FINGERPRINTS, member_fingerprints, rules_baseline
from apab.execution.base import OrderStateUnknown
from apab.execution.positions import PositionManager
from apab.models import (
    BookSnapshot,
    Fill,
    Level,
    Market,
    Position,
    PositionStatus,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    RelationshipStatus,
    Side,
)
from apab.monitor import apply_rest_book
from apab.storage.db import Database, utc_now_iso


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN_DBS:
        _OPEN_DBS.pop().close()


# ============================================================ REST resync during a feed outage


async def test_rest_copy_waits_for_the_feeds_own_snapshot_after_a_reconnect():
    feed, store, connector, ft, _ = make_feed(FakeTime("manual"), ping_interval_s=1.0, pong_timeout_s=30.0)
    run = await started(feed, connector, ["X", "Y"])
    try:
        c0 = connector.conns[0]
        c0.feed(book("X", [("0.40", "100")], [("0.45", "100")], timestamp="1700000000000"))
        c0.feed(book("Y", [("0.50", "100")], [("0.55", "100")], timestamp="1700000000000"))
        await drain(c0)
        assert store.get_fresh("X", 3000) is not None
        c0.drop()  # the connection is lost
        await until(lambda: feed.stats()["connected"] == 0)
        # a REST resync during the outage (newer than the local book): its levels are applied...
        rest = BookSnapshot("X", bids=(Level(0.40, 100.0),), asks=(Level(0.30, 500.0),),
                            exchange_ts_ms=1700000005000, received_mono=ft.now)
        assert apply_rest_book(store, rest)
        assert store.get("X").asks[0].price == 0.30 and store.get_fresh("X", 3000) is None
        ft.now += 50.0  # the outage goes on; the REST copy ages
        await ft.fire()  # the reconnect backoff elapses
        await until(lambda: len(connector.conns) == 2 and connector.conns[1].sent)
        c1 = connector.conns[1]
        c1.feed(book("Y", [("0.50", "100")], [("0.55", "100")], timestamp="1700000060000"))  # Y's dump first
        await drain(c1)
        assert store.get_fresh("Y", 3000) is not None
        # ...but the reconnected connection's first frame does not vouch for X's REST copy
        assert store.get_fresh("X", 3000) is None  # not: the 50 s old REST copy (ask 0.30) counted
        c1.feed(book("X", [("0.40", "100")], [("0.46", "100")], timestamp="1700000060000"))  # X's own dump
        await drain(c1)
        fresh = store.get_fresh("X", 3000)
        assert fresh is not None and fresh.asks[0].price == 0.46
    finally:
        await run.__aexit__()


async def test_rest_copy_of_a_book_the_feed_never_delivered_waits_for_its_snapshot():
    """The first connection attempt fails: a REST resync fills the books, then the connection
    comes up and another asset's book arrives first."""
    feed, store, connector, ft, _ = make_feed(FakeTime("manual"), connector=FakeConnector(fail_first=1),
                                              ping_interval_s=1.0, pong_timeout_s=30.0)
    await feed.set_assets(["X", "Y"])
    run = Running(feed)
    await run.__aenter__()
    try:
        await until(lambda: len(connector.urls) == 1)  # refused
        assert apply_rest_book(store, BookSnapshot("X", (Level(0.40, 10.0),), (Level(0.45, 10.0),),
                                                   exchange_ts_ms=1700000000000))
        await ft.fire()  # backoff, then a connection
        await until(lambda: connector.conns and connector.conns[0].sent)
        c0 = connector.conns[0]
        c0.feed(book("Y", [("0.50", "100")], [("0.55", "100")]))
        await drain(c0)
        assert store.get_fresh("Y", 3000) is not None and store.get_fresh("X", 3000) is None
        c0.feed(book("X", [("0.40", "100")], [("0.45", "100")]))
        await drain(c0)
        assert store.get_fresh("X", 3000) is not None
    finally:
        await run.__aexit__()


# ============================================================ a feed-reported resolution sticks


def test_catalog_upsert_never_reopens_a_market_the_feed_reported_resolved(tmp_path):
    db = Database(tmp_path / "t.db")
    try:
        lagging = Market(condition_id="c1", question="Q?", yes_token_id="y1", no_token_id="n1", event_id="e1",
                         tags=("x",), accepting_orders=True, enable_order_book=True)
        other = Market(condition_id="c2", question="Q2?", yes_token_id="y2", no_token_id="n2", event_id="e1",
                       accepting_orders=True, enable_order_book=True)
        db.upsert_markets([lagging, other])
        assert db.mark_market_closed("c1") is True and db.mark_market_closed("nope") is False
        lagging.question = "Q (edited)?"  # Gamma still lists it open and accepting orders
        db.upsert_markets([lagging, other])
        m = db.get_market("c1")
        assert m.closed and not m.tradeable  # not: closed reset to 0 by the catalog sync
        assert m.question == "Q (edited)?" and m.tags == ("x",)  # everything else follows Gamma
        assert [x.condition_id for x in db.list_markets()] == ["c2"]  # the column too
        assert db.get_market("c2").tradeable  # other markets are untouched
        db.upsert_markets([lagging])  # and again: the flag itself survives the upsert
        assert db.get_market("c1").closed
    finally:
        db.close()


async def test_resolved_market_stays_closed_after_a_lagging_catalog_sync_and_a_restart(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    settings.data_path.mkdir(parents=True, exist_ok=True)
    settings.kill_switch_path.write_text("measure only")
    fake = FakePolymarket()
    mon, feeds = monitor_for(settings, db, fake)
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(lambda: feeds and mon.stats.evaluations > 0)
    feeds[0].on_event({"event_type": "market_resolved", "market": cid("A"),
                       "assets_ids": [token("A-YES"), token("A-NO")]})
    await wait_until(lambda: db.get_market(cid("A")).closed)
    gamma, clob = clients(fake)
    try:
        stats = await sync_catalog(db, gamma)  # Gamma still lists A open, accepting orders
        assert stats.complete and stats.markets == 4
        assert db.get_market(cid("A")).closed  # not: reopened
        await mon.reload()
        assert not mon.evaluators[rel.id].markets[cid("A")].tradeable
        mon.stop()
        await task
        settings.kill_switch_path.unlink()
        mon2, _ = monitor_for(settings, db, fake)  # a restart
        await mon2.refresh_market_info(wait_s=5)
        tokens = mon2.load_relationships()
        assert not mon2.evaluators[rel.id].markets[cid("A")].tradeable
        assert token("A-NO") not in tokens and token("B-NO") in tokens  # not: A-NO subscribed again
        await mon2.gamma.aclose()
        await mon2.clob.aclose()
    finally:
        await gamma.aclose()
        await clob.aclose()


# ============================================ unknown order state, kill switch cannot be written


def unwritable_data_dir(tmp_path, settings) -> None:
    """Point the data dir (kill switch, journal) below a regular file: nothing can be written there."""
    blocker = tmp_path / "not-a-directory"
    blocker.write_text("x")
    settings.general.data_dir = str(blocker)
    assert not settings.kill_switch_active()


async def test_unknown_state_halts_the_review_even_when_the_kill_switch_cannot_be_written(tmp_path):
    env = Env(tmp_path)
    unwritable_data_dir(tmp_path, env.settings)
    for c in "ABC":
        env.no_book(c, bids=[(0.95, 400)])
    first = env.position(BASKET, cost=190.0, payout=200.0)
    second = env.position(BASKET, cost=190.0, payout=200.0)
    gw = Gateway(env, unknown_call=2)  # the first sell fills, the second one's fate is unknown
    msgs = await env.review(gw)
    assert len(gw.calls) == 2  # not: 3 more sells (the next position was exited) after the unknown state
    assert env.db.get_position(first).holdings == {"B-N": 100.0, "C-N": 100.0}  # the known fill is booked
    assert env.db.get_position(second).holdings == BASKET
    assert not env.settings.kill_switch_active() and "order state unknown" in env.pm.halted
    assert any("ORDER STATE UNKNOWN - trading HALTED" in m for m in msgs) and "review stopped" in msgs[-1]
    assert (await env.review(gw))[0].startswith("review skipped: trading halted")  # and stays halted
    assert len(gw.calls) == 2


async def test_unrecorded_exit_halts_when_the_kill_switch_cannot_be_written(tmp_path, monkeypatch):
    env = Env(tmp_path)
    unwritable_data_dir(tmp_path, env.settings)
    for c in "ABC":
        env.no_book(c, bids=[(0.75, 400)])
    env.position(BASKET, 190.0, 200.0)
    env.position(BASKET, 190.0, 200.0)

    def locked(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(env.db, "close_position", locked)
    monkeypatch.setattr(positions_mod, "DB_RETRY_DELAYS_S", (0.01,), raising=False)
    gw = Gateway(env)
    msgs = await env.review(gw)
    assert len(gw.calls) == 3 and "NOT RECORDED" in msgs[0] and "HALTED" in msgs[0]
    assert "could not be recorded" in env.pm.halted
    assert (await env.review(gw))[0].startswith("review skipped: trading halted") and len(gw.calls) == 3


class SellStateUnknown:
    """Order gateway: every SELL's fate is unknown; BUYs fill at their limit (and are counted)."""

    def __init__(self):
        self.sells = 0
        self.buys: list[str] = []

    async def buy_fok(self, token_id, limit_price, shares):
        self.buys.append(token_id)
        return Fill(token_id, Side.BUY, limit_price, shares, 0.0, f"b{len(self.buys)}", 1)

    async def sell_fak(self, token_id, limit_price, shares):
        self.sells += 1
        raise OrderStateUnknown("connection reset after the order was sent")


async def test_monitor_stops_all_trading_after_a_review_halt(tmp_path):
    """The position manager halts (unknown order state, kill switch unwritable): the monitor sends
    no further entry or exit for the rest of the run although an arbitrage appears."""
    rich_no_bids = {x: ([(0.03, 100)], [(0.05, 100)]) for x in "ABC"}  # NO bids 0.95: exit, no entry
    settings, db, (rel,) = seed(tmp_path, review=0.02)
    db.open_position(Position(rel.id, "paper", {token(f"{x}-NO"): 10.0 for x in "ABC"}, 19.0, 20.0, utc_now_iso()))
    unwritable_data_dir(tmp_path, settings)
    gw = SellStateUnknown()
    mon, feeds = monitor_for(settings, db, FakePolymarket(), gateway=gw, books=book_table(rich_no_bids))
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(lambda: mon.halted is not None)
        assert gw.sells == 1 and "order state unknown" in mon.halted
        assert mon.status()["halted"] == mon.halted and "kill=HALTED" in mon.status_line()
        opps = mon.stats.opportunities
        for t, (bids, asks) in book_table().items():  # the planted NO-basket arbitrage appears
            feeds[0].push(t, bids, asks)
        await wait_until(lambda: mon.stats.opportunities > opps)
        await asyncio.sleep(0.1)  # several review intervals and evaluations
        assert gw.buys == [] and gw.sells == 1  # not: the entry was executed (and the exit retried)
        assert db.list_executions() == []
    finally:
        mon.stop()
        await asyncio.wait_for(task, 5)


# ========================================== exits and resolutions: journaled, retried off the loop


def lock_db(path) -> sqlite3.Connection:
    """Another process (an sqlite3 shell, another apab command) holding the write lock."""
    other = sqlite3.connect(str(path), isolation_level=None)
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


def file_env(tmp_path) -> Env:
    """Env with an on-disk database (another connection can lock it)."""
    env = Env(tmp_path)
    env.db.close()
    env.db = Database(tmp_path / "positions.db")
    _OPEN_DBS.append(env.db)
    env.db.upsert_markets(env.markets.values())
    env.pm = PositionManager(env.db, env.settings, env.mode)
    return env


@pytest.fixture
def fast_retries(monkeypatch):
    monkeypatch.setattr(positions_mod, "CRITICAL_BUSY_MS", 30, raising=False)
    monkeypatch.setattr(positions_mod, "DB_RETRY_DELAYS_S", (0.05,) * 200, raising=False)


async def test_exit_during_a_db_lock_is_journaled_then_recorded_without_stalling_the_loop(tmp_path, fast_retries):
    env = file_env(tmp_path)
    for c in "ABC":
        env.no_book(c, bids=[(0.95, 400)])
    pid = env.position(BASKET, cost=190.0, payout=200.0)
    other = lock_db(env.db.path)
    try:
        review = asyncio.create_task(env.review(Gateway(env)))  # the sells fill at once (paper)
        assert await max_loop_gap(0.3) < 0.25  # not: the booking blocked the loop for the 5 s busy timeout
        assert not review.done() and env.db.get_position(pid).status is PositionStatus.OPEN
        assert [e["event"] for e in env.pm.journal.entries()] == ["pending"]  # write-ahead
    finally:
        other.execute("ROLLBACK")
        other.close()
    msgs = await asyncio.wait_for(review, 5)
    assert env.db.get_position(pid).status is PositionStatus.CLOSED and "closed by early exit" in msgs[0]
    pending, recorded = env.pm.journal.entries()
    assert (pending["kind"], recorded["event"], recorded["booked"]) == ("exit", "recorded", True)
    assert pending["key"] == recorded["key"] and pending["position_id"] == pid
    assert env.pm.journal.unconfirmed() == [] and not env.settings.kill_switch_active()


A_WINS = {"A": ("1", "0"), "B": ("0", "1"), "C": ("0", "1")}


class ResolvedGamma:
    async def get_markets(self, *, condition_ids=(), **filters):
        return [{"conditionId": c, "closed": True, "outcomes": json.dumps(["Yes", "No"]),
                 "outcomePrices": json.dumps(list(A_WINS[c]))} for c in condition_ids if c in A_WINS]


async def test_resolution_during_a_db_lock_is_journaled_then_recorded(tmp_path, fast_retries):
    env = file_env(tmp_path)
    pid = env.position({"A-N": 50.0, "B-N": 50.0, "C-N": 50.0}, cost=95.0, payout=100.0)
    other = lock_db(env.db.path)
    try:
        check = asyncio.create_task(env.pm.check_resolutions(ResolvedGamma()))
        assert await max_loop_gap(0.3) < 0.25  # not: close_position blocked the loop for 5 s, then raised
        assert not check.done() and env.db.get_position(pid).status is PositionStatus.OPEN
        assert [e["event"] for e in env.pm.journal.entries()] == ["pending"]
    finally:
        other.execute("ROLLBACK")
        other.close()
    assert await asyncio.wait_for(check, 5) == [f"position {pid}: resolved, payout 100.0000, pnl +5.0000"]
    pending, recorded = env.pm.journal.entries()
    assert (pending["kind"], pending["payout"], recorded["event"]) == ("resolution", 100.0, "recorded")
    assert env.db.get_position(pid).realized_pnl == pytest.approx(5.0)


async def test_resolution_the_database_never_takes_stops_trading(tmp_path, monkeypatch):
    monkeypatch.setattr(positions_mod, "CRITICAL_BUSY_MS", 10, raising=False)
    monkeypatch.setattr(positions_mod, "DB_RETRY_DELAYS_S", (0.01, 0.01), raising=False)
    env = file_env(tmp_path)
    first = env.position({"A-N": 50.0, "B-N": 50.0, "C-N": 50.0}, cost=95.0, payout=100.0)
    second = env.position({"A-N": 10.0, "B-N": 10.0, "C-N": 10.0}, cost=19.0, payout=20.0)
    other = lock_db(env.db.path)
    try:
        msgs = await env.pm.check_resolutions(ResolvedGamma())
    finally:
        other.execute("ROLLBACK")
        other.close()
    assert "NOT RECORDED" in msgs[0] and msgs[-1].startswith("resolution check stopped") and len(msgs) == 2
    assert env.settings.kill_switch_active() and "could not be recorded" in env.settings.kill_switch_path.read_text()
    assert {env.db.get_position(p).status for p in (first, second)} == {PositionStatus.OPEN}
    pending, failed = env.pm.journal.entries()
    assert (pending["kind"], failed["event"]) == ("resolution", "failed") and pending["key"] == failed["key"]
    assert [e["key"] for e in env.pm.journal.unconfirmed("paper")] == [pending["key"]]


async def test_unconfirmed_exit_in_the_journal_trips_the_kill_switch_at_start(tmp_path):
    settings, db, _ = seed(tmp_path)
    mon, _ = monitor_for(settings, db, FakePolymarket(), books={})
    assert mon.positions.journal is mon.journal  # one journal for executions, exits and resolutions
    mon.journal.append({"event": "pending", "kind": "exit", "key": "k-exit", "mode": "paper", "position_id": 7})
    await mon.run(duration_s=0.05)
    assert settings.kill_switch_active() and "exit k-exit" in settings.kill_switch_path.read_text()


# ================================================================== the rules check fails closed


def llm_relationship(db) -> Relationship:
    """An ACTIVE (approved) LLM relationship on markets A and B with the baseline the pipeline
    records when it verifies one (rules fingerprints and negRisk event market sets). It covers
    only part of the negRisk event, so auto_all could not have activated it: a person did."""
    rel = Relationship(
        id="llm-ab", kind=RelationshipKind.INTRA_EVENT, title="A and B exclusive",
        markets=[RelationshipMarket("X", cid("A")), RelationshipMarket("Y", cid("B"))],
        constraints=["not (X and Y)"], status=RelationshipStatus.ACTIVE, source="llm:test",
        approved_by="human", approved_at="2026-01-01T00:00:00Z",
    )
    rel.verification = rules_baseline(db, rel)
    db.save_relationship(rel)
    return rel


def change_rules_of_a(db) -> None:
    m = db.get_market(cid("A"))
    m.description = "CLARIFICATION: now resolves on a different source and date."
    m.end_date = "2030-01-01T00:00:00Z"
    db.upsert_markets([m])


async def test_rules_change_is_not_traded_while_its_suspension_cannot_be_saved(tmp_path):
    settings, db, (partition,) = seed(tmp_path)
    rel = llm_relationship(db)
    mon, _ = monitor_for(settings, db, FakePolymarket())
    await mon.refresh_market_info()
    mon.load_relationships()
    assert mon.trading_ids == {rel.id, partition.id}
    change_rules_of_a(db)
    other = lock_db(settings.general.db_path)  # e.g. a catalog-sync batch holding the write lock
    try:
        tokens = mon.load_relationships()
    finally:
        other.execute("ROLLBACK")
        other.close()
    assert db.get_relationship(rel.id).status is RelationshipStatus.ACTIVE  # the suspension was not saved...
    assert rel.id not in mon.trading_ids and rel.id not in mon.evaluators  # ...but it is not traded
    assert partition.id in mon.trading_ids and tokens  # the rest trades on
    assert mon.rules_excluded == {rel.id} and mon.status()["rules_excluded"] == [rel.id]
    assert mon.stats.rules_check_failures == 1
    mon._bookkeeping_paused_until = None
    mon.load_relationships()  # the next reload saves it
    assert db.get_relationship(rel.id).status is RelationshipStatus.SUSPENDED
    assert rel.id not in mon.trading_ids and mon.rules_excluded == set()
    await mon.gamma.aclose()
    await mon.clob.aclose()


async def test_rules_check_that_raises_still_keeps_changed_relationships_out(tmp_path, monkeypatch):
    settings, db, (partition,) = seed(tmp_path)
    rel = llm_relationship(db)
    held = Relationship(id="llm-held", kind=RelationshipKind.INTRA_EVENT, title="held",
                        markets=[RelationshipMarket("X", cid("A")), RelationshipMarket("Y", cid("C"))],
                        constraints=["not (X and Y)"], status=RelationshipStatus.ACTIVE, source="llm:test")
    markets = db.get_markets([cid("A"), cid("C")])
    held.verification = {RULES_FINGERPRINTS: member_fingerprints(
        held, markets, {m.event_id: db.get_event(m.event_id) for m in markets.values()})}
    db.save_relationship(held)
    db.open_position(Position(held.id, "paper", {token("A-NO"): 1.0, token("C-NO"): 1.0}, 0.9, 1.0, utc_now_iso()))
    change_rules_of_a(db)

    def broken(target):
        raise RuntimeError("boom")  # any failure, not only a busy database

    monkeypatch.setattr(monitor_mod, "check_rules_changes", broken)  # the read-only rules_changes still works
    mon, _ = monitor_for(settings, db, FakePolymarket())
    await mon.refresh_market_info()
    mon.load_relationships()
    assert mon.trading_ids == {partition.id} and mon.rules_excluded == {rel.id, held.id}
    assert held.id in mon.evaluators and rel.id not in mon.evaluators  # an open position keeps its exits
    # even the dry run fails: nothing the rules check covers is traded (negRisk partitions are not covered)
    monkeypatch.setattr(monitor_mod, "rules_changes", lambda target: 1 / 0)
    db.save_relationship(dataclasses.replace(db.get_relationship(rel.id), id="llm-unchanged",
                                             markets=[RelationshipMarket("X", cid("B")),
                                                      RelationshipMarket("Y", cid("C"))]))
    mon.load_relationships()
    assert mon.trading_ids == {partition.id} and "llm-unchanged" in mon.rules_excluded
    await mon.gamma.aclose()
    await mon.clob.aclose()


# ====================================================== per-asset update age: informational only


async def test_status_shows_book_update_ages_but_quiet_books_stay_tradeable(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    clock = [1000.0]
    mon, _ = monitor_for(settings, db, FakePolymarket(), books={}, clock=lambda: clock[0])
    await mon.refresh_market_info()
    mon.subscribed = mon.load_relationships()
    books = book_table()
    for t in mon.subscribed:  # the feed's snapshots...
        mon.store.apply_snapshot(t, *books[t], min_order_size=5)
    clock[0] += 600  # ...then ten quiet minutes: no book changed
    mon.store.mark_feed_alive(mon.subscribed)  # while the connection kept answering (PONG)
    status = mon.status()
    assert status["book_update_age_ms"] == {t: 600_000.0 for t in mon.subscribed}
    assert "oldest_book_update=600s" in mon.status_line()
    assert status["fresh_books"] == len(mon.subscribed)  # never a freshness gate
    assert mon.evaluate(rel.id, 20.0).opportunity is not None
    await mon.gamma.aclose()
    await mon.clob.aclose()
