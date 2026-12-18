"""Pending top-of-book state of the market feed (no network: fake connections, fake time).

Polymarket splits one exchange event into several ``price_change`` frames with the same
timestamp, and each frame carries the ``best_bid``/``best_ask`` as they stand after the WHOLE
batch. A book that disagrees with a frame is therefore *pending* - unusable for every reader,
but no resync yet - until a later frame confirms it, a snapshot replaces it, or the deadline
passes (then dirty + resync).
"""

from __future__ import annotations

import asyncio
import json

import pytest
from test_ws import book, drain, entry, make_feed, pc, started

from apab.models import BookSnapshot, Side
from apab.observe.recorder import FreshBooks
from apab.polymarket.books import OrderBookStore
from apab.polymarket.ws import DEFAULT_PENDING_TIMEOUT_S, MarketFeed, _Shard

UNSUB = {"operation": "unsubscribe", "assets_ids": ["a"]}
RESUB = {"operation": "subscribe", "assets_ids": ["a"], "custom_feature_enabled": True}


def bids_of(snap: BookSnapshot | None) -> list[tuple[float, float]] | None:
    return None if snap is None else [(lv.price, lv.size) for lv in snap.bids]


async def with_book(**kw) -> tuple:
    """A running feed with asset "a" holding bids 0.11 x 50, 0.10 x 100 and asks 0.13 x 10."""
    feed, store, connector, ft, events = make_feed(**kw)
    run = await started(feed, connector, ["a"])
    conn = connector.conns[0]
    conn.feed(book("a", [("0.11", "50"), ("0.10", "100")], [("0.13", "10")]))
    await drain(conn)
    ft.now += 6  # past the subscribe's resync guard: a dirty mark would resync at once
    return feed, store, conn, ft, run


def split_batch_first() -> dict:
    # The batch removes the 0.11 bid and resizes 0.10; this first frame only resizes 0.10 but
    # already carries the top after the whole batch (best bid 0.10).
    return pc(entry("a", "0.10", "361.73", "BUY", best_bid="0.1", best_ask="0.13"), ts="1757908893000")


def split_batch_second() -> dict:
    return pc(entry("a", "0.11", "0", "BUY", best_bid="0.1", best_ask="0.13"), ts="1757908893000")


async def test_split_batch_never_marks_dirty_and_no_reader_sees_the_in_between_book():
    feed, store, conn, ft, run = await with_book()
    seen: list[tuple[str, list | None]] = []

    def deferred_evaluation(token: str) -> None:
        # like the runtimes: a book change only schedules an evaluation, which runs later on the
        # loop and reads the fresh books
        asyncio.get_running_loop().call_soon(lambda: seen.append((token, bids_of(store.get_fresh(token, 3000)))))

    store.add_listener(deferred_evaluation)
    try:
        conn.feed(split_batch_first())
        await drain(conn)
        # the in-between book (0.11 still on top) is held but unusable for everyone
        assert bids_of(store.get("a")) == [(0.11, 50.0), (0.10, 361.73)]
        assert store.is_pending("a") and store.is_dirty("a") and store.get_fresh("a", 3000) is None
        assert FreshBooks(store, 3000).fresh("a") is None
        assert seen and all(b is None for _, b in seen)
        conn.feed(split_batch_second())
        await drain(conn)
        assert not store.is_pending("a") and not store.is_dirty("a")
        assert bids_of(store.get_fresh("a", 3000)) == [(0.10, 361.73)]
        # every evaluation saw either no book or the whole batch's book, never the phantom 0.11
        assert {tuple(b) if b else None for _, b in seen} == {None, ((0.10, 361.73),)}
        assert seen[-1] == ("a", [(0.10, 361.73)])  # the confirmation woke the readers
        st = feed.stats()
        assert st["pending_set"] == 1 and st["pending_cleared"] == 1 and st["pending_expired"] == 0
        assert st["dirty_marks"] == 0 and st["dirty"] == 0 and st["pending"] == 0
        assert UNSUB not in conn.json_sent()
        # the deadline passing later changes nothing
        ft.now += 2 * DEFAULT_PENDING_TIMEOUT_S
        conn.feed("PONG")
        await drain(conn)
        assert not store.is_dirty("a") and UNSUB not in conn.json_sent()
    finally:
        await run.__aexit__()


async def test_batch_split_over_three_frames_stays_pending_until_the_last():
    feed, store, conn, ft, run = await with_book()
    try:
        ts = "1757908893000"
        conn.feed(pc(entry("a", "0.12", "5", "BUY", best_bid="0.1", best_ask="0.14"), ts=ts))
        conn.feed(pc(entry("a", "0.12", "0", "BUY", best_bid="0.1", best_ask="0.14"), ts=ts))
        await drain(conn)
        assert store.is_pending("a")  # still 0.11 / 0.13 locally
        ft.now += 0.3
        conn.feed(pc(entry("a", "0.11", "0", "BUY", best_bid="0.1", best_ask="0.14"),
                     entry("a", "0.13", "0", "SELL", best_bid="0.1", best_ask="0.14"),
                     entry("a", "0.14", "7", "SELL", best_bid="0.1", best_ask="0.14"), ts=ts))
        await drain(conn)
        assert not store.is_pending("a") and store.get_fresh("a", 3000) is not None
        assert feed.stats()["pending_cleared"] == 1 and feed.stats()["dirty_marks"] == 0
    finally:
        await run.__aexit__()


async def test_really_missing_frame_marks_dirty_and_resyncs_at_the_deadline():
    feed, store, conn, ft, run = await with_book()
    try:
        conn.feed(split_batch_first())  # the frame removing 0.11 never comes
        await drain(conn)
        ft.now += DEFAULT_PENDING_TIMEOUT_S * 0.8
        conn.feed("PONG")
        await drain(conn)
        assert store.is_pending("a") and UNSUB not in conn.json_sent()
        ft.now += DEFAULT_PENDING_TIMEOUT_S * 0.4  # past the deadline: the next frame expires it
        conn.feed("PONG")
        await drain(conn)
        assert store.is_dirty("a") and not store.is_pending("a") and store.get_fresh("a", 3000) is None
        sent = conn.json_sent()
        assert sent.index(RESUB) == sent.index(UNSUB) + 1
        st = feed.stats()
        assert st["pending_expired"] == 1 and st["top_dirty_marks"] == 1 and st["resync_requests"] == 1
        # the feed's fresh dump heals it, as before
        conn.feed(book("a", [("0.10", "361.73")], [("0.13", "10")]))
        await drain(conn)
        assert not store.is_dirty("a") and store.get_fresh("a", 3000) is not None
    finally:
        await run.__aexit__()


async def test_later_mismatching_frames_keep_the_first_deadline():
    feed, store, conn, ft, run = await with_book()
    try:
        conn.feed(split_batch_first())
        await drain(conn)
        for _ in range(4):  # a busy, really broken book: every frame disagrees
            ft.now += DEFAULT_PENDING_TIMEOUT_S / 4
            conn.feed(pc(entry("a", "0.10", "300", "BUY", best_bid="0.1", best_ask="0.13"), ts="1757908894000"))
            await drain(conn)
        assert store.is_dirty("a") and not store.is_pending("a") and UNSUB in conn.json_sent()
        assert feed.stats()["pending_set"] == 1 and feed.stats()["pending_expired"] == 1
    finally:
        await run.__aexit__()


async def test_feed_snapshot_clears_pending():
    feed, store, conn, ft, run = await with_book()
    try:
        conn.feed(split_batch_first())
        await drain(conn)
        assert store.is_pending("a")
        conn.feed(book("a", [("0.10", "361.73")], [("0.13", "10")]))
        await drain(conn)
        assert not store.is_pending("a") and store.get_fresh("a", 3000) is not None
        ft.now += 2 * DEFAULT_PENDING_TIMEOUT_S
        conn.feed("PONG")
        await drain(conn)
        assert not store.is_dirty("a") and UNSUB not in conn.json_sent()
        st = feed.stats()
        assert st["pending_snapshot"] == 1 and st["pending_expired"] == 0 and st["dirty_marks"] == 0
    finally:
        await run.__aexit__()


async def test_rest_snapshot_clears_pending_and_the_deadline_is_then_ignored():
    feed, store, conn, ft, run = await with_book()
    try:
        conn.feed(split_batch_first())
        await drain(conn)
        store.apply_snapshot("a", [(0.10, 361.73)], [(0.13, 10)], mark_alive=False)  # a REST resync
        assert not store.is_pending("a") and store.get_fresh("a", 3000) is not None
        ft.now += 2 * DEFAULT_PENDING_TIMEOUT_S
        conn.feed("PONG")
        await drain(conn)
        assert not store.is_dirty("a") and feed.stats()["pending_expired"] == 0
        # a later mismatch starts a new episode with a new deadline
        conn.feed(pc(entry("a", "0.10", "5", "BUY", best_bid="0.09", best_ask="0.13")))
        await drain(conn)
        assert store.is_pending("a")
        ft.now += 2 * DEFAULT_PENDING_TIMEOUT_S
        conn.feed("PONG")
        await drain(conn)
        assert store.is_dirty("a") and feed.stats()["pending_expired"] == 1
    finally:
        await run.__aexit__()


async def test_dirty_book_is_marked_again_at_once_not_pending():
    feed, store, conn, ft, run = await with_book()
    try:
        conn.feed(pc(entry("a", "0.10", None, "BUY")))  # missing size: dirty + resync
        await drain(conn)
        assert store.is_dirty("a") and conn.json_sent().count(UNSUB) == 1
        ft.now += 6  # past the resync rate limit
        conn.feed(pc(entry("a", "0.10", "5", "BUY", best_bid="0.09", best_ask="0.13")))
        await drain(conn)
        assert not store.is_pending("a") and conn.json_sent().count(UNSUB) == 2  # asked again, as before
        assert feed.stats()["pending_set"] == 0
    finally:
        await run.__aexit__()


async def test_unparseable_top_is_dirty_at_once():
    feed, store, conn, ft, run = await with_book()
    try:
        conn.feed(pc(entry("a", "0.10", "5", "BUY", best_bid="n/a", best_ask="0.13")))
        await drain(conn)
        assert store.is_dirty("a") and not store.is_pending("a") and UNSUB in conn.json_sent()
    finally:
        await run.__aexit__()


async def test_disconnect_supersedes_pending():
    feed, store, connector, ft, events = make_feed(ft=None)
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        conn.feed(book("a", [("0.11", "50"), ("0.10", "100")], [("0.13", "10")]))
        await drain(conn)
        conn.feed(split_batch_first())
        await drain(conn)
        assert store.is_pending("a")
        feed._on_disconnect(feed._shards[0])
        assert not store.is_pending("a") and store.is_dirty("a")
        assert feed._shards[0].pending == {}
    finally:
        await run.__aexit__()


async def test_unsubscribe_forgets_pending():
    feed, store, conn, ft, run = await with_book()
    try:
        conn.feed(split_batch_first())
        await drain(conn)
        await feed.set_assets([])
        assert not store.is_pending("a") and all(not s.pending for s in feed._shards)
    finally:
        await run.__aexit__()


def test_deadline_is_per_connection_and_a_queued_confirmation_still_counts():
    """After an event-loop stall, frames queued on the book's connection are processed late:
    frames of other connections do not expire it, and its own confirming frame - processed
    after the deadline - clears it before the deadline is checked."""
    now = [100.0]
    store = OrderBookStore(clock=lambda: now[0])
    feed = MarketFeed("wss://x", store, clock=lambda: now[0])
    a, b = _Shard(index=0, assets={"a": None}), _Shard(index=1, assets={"b": None})
    feed._shards = [a, b]
    feed._shard_of = {"a": a, "b": b}
    for sh in (a, b):
        sh.connected = True
        store.join_feed_group(list(sh.assets), sh)
    frame = json.dumps
    feed._process_frame(a, frame(book("a", [("0.11", "50"), ("0.10", "100")], [("0.13", "10")])))
    feed._process_frame(a, frame(split_batch_first()))
    assert store.is_pending("a")
    now[0] += 2.0  # the loop stalls
    assert feed._process_frame(b, "PONG") == set()  # another connection: not this book's deadline
    assert store.is_pending("a")
    assert feed._process_frame(a, frame(split_batch_second())) == set()
    assert not store.is_pending("a") and not store.is_dirty("a")
    assert feed.stats()["pending_cleared"] == 1 and feed.stats()["pending_expired"] == 0


def test_store_pending_api():
    now = [0.0]
    store = OrderBookStore(clock=lambda: now[0])
    woken: list[str] = []
    store.add_listener(woken.append)
    assert not store.mark_pending("x", "no book")  # nothing held: cannot be pending
    store.apply_snapshot("x", [(0.4, 1)], [(0.6, 1)])
    woken.clear()
    assert store.mark_pending("x", "best_bid 0.3 != local 0.4")
    assert not store.mark_pending("x", "again")  # already pending (reason updated)
    assert woken == [] and store.is_pending("x") and store.is_dirty("x") and store.get_fresh("x", 1e9) is None
    assert store.get("x") is not None and store.top("x") == (0.4, 0.6)  # held, just not usable
    assert store.clear_pending("x") and woken == ["x"] and store.get_fresh("x", 1e9) is not None
    assert not store.clear_pending("x")
    store.mark_pending("x", "m")
    store.mark_dirty("x", "gap")  # dirty supersedes pending
    assert not store.is_pending("x") and store.is_dirty("x")
    assert not store.mark_pending("x", "m")  # a dirty book stays dirty
    store.apply_snapshot("x", [(0.4, 1)], [(0.6, 1)])
    store.mark_pending("x", "m")
    store.mark_feed_down(["x"])
    assert not store.is_pending("x") and store.is_dirty("x")
    store.apply_snapshot("x", [(0.4, 1)], [(0.6, 1)])
    store.mark_pending("x", "m")
    store.apply_level("x", Side.BUY, 0.4, 0)  # deltas keep it pending
    assert store.is_pending("x")
    store.apply_snapshot("x", [(0.4, 1)], [(0.6, 1)], mark_alive=False)  # any snapshot clears it
    assert not store.is_pending("x")


def test_pending_timeout_validated():
    with pytest.raises(ValueError):
        MarketFeed("wss://x", OrderBookStore(), pending_timeout_s=-1)
    assert MarketFeed("wss://x", OrderBookStore(), pending_timeout_s=0)._pending_timeout_s == 0


async def test_zero_timeout_is_the_old_immediate_check():
    feed, store, conn, ft, run = await with_book(pending_timeout_s=0.0)
    try:
        conn.feed(split_batch_first())
        await drain(conn)
        # deadline == now: expired right after the frame's own entries (old behaviour)
        assert store.is_dirty("a") and not store.is_pending("a") and UNSUB in conn.json_sent()
    finally:
        await run.__aexit__()



def test_observe_status_line_shows_dirty_marks_and_pending_outcomes_since_the_previous_status(tmp_path):
    from test_observe_runtime import build

    box = build(tmp_path)
    rt = box.rt
    totals = {"dirty_marks": 3, "top_dirty_marks": 1, "pending_set": 10, "pending_cleared": 8,
              "pending_snapshot": 1, "pending_expired": 1}

    class Feed:
        def stats(self):
            return {"connected": 1, "connections": 1, "frames": 0, **totals}

    rt.feed = Feed()
    assert "dirty_marks=3 pending=8/1 " in rt.status_line()  # since the start
    assert rt.status()["book_checks"] == dict.fromkeys(totals, 0)  # nothing since the line above
    totals.update(dirty_marks=5, pending_cleared=20, pending_expired=1)
    s = rt.status()
    assert (s["book_checks"]["dirty_marks"], s["book_checks"]["pending_cleared"], s["book_checks"]["pending_expired"]) \
        == (2, 12, 0)
    rt.feed = None  # no feed (or one that does not count): "-"
    assert "dirty_marks=- pending=-/- " in rt.status_line()


# every test above with the fake connection as it is and through the core's sockets (conftest)
pytestmark = pytest.mark.usefixtures("feed_sockets")
