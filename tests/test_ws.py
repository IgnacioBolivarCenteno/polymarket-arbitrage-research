"""Tests for the WebSocket market feed (no network: fake connections and fake time)."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable

import pytest

from apab.config import Settings
from apab.models import Side
from apab.polymarket.books import OrderBookStore
from apab.polymarket.ws import MarketFeed, parse_frame

# ---------------------------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------------------------

_CLOSE = object()


class FakeConn:
    """A fake websocket: async iteration over queued frames, send() recording, close()."""

    def __init__(self) -> None:
        self.queue: asyncio.Queue = asyncio.Queue()
        self.sent: list[str] = []
        self.closed = False
        self.fail_send = False

    def feed(self, frame: object) -> None:
        self.queue.put_nowait(frame if isinstance(frame, str) else json.dumps(frame))

    def drop(self) -> None:
        self.queue.put_nowait(_CLOSE)

    async def send(self, text: str) -> None:
        if self.fail_send or self.closed:
            raise ConnectionError("send on closed socket")
        self.sent.append(text)

    async def close(self) -> None:
        self.closed = True

    def __aiter__(self) -> FakeConn:
        return self

    async def __anext__(self) -> str:
        item = await self.queue.get()
        if item is _CLOSE:
            raise StopAsyncIteration
        return item

    def json_sent(self) -> list[dict]:
        return [json.loads(s) for s in self.sent if s.startswith("{")]


class FakeConnector:
    def __init__(self, fail_first: int = 0) -> None:
        self.conns: list[FakeConn] = []
        self.urls: list[str] = []
        self.fail_first = fail_first

    async def __call__(self, url: str) -> FakeConn:
        self.urls.append(url)
        if self.fail_first > 0:
            self.fail_first -= 1
            raise OSError("connection refused")
        c = FakeConn()
        self.conns.append(c)
        return c


class FakeTime:
    """Fake clock + sleep.

    ``block``: sleeps never return (no pings, no reconnect delay).
    ``manual``: each sleep waits until the test calls ``fire()``, which advances the clock by
    that sleep's duration and lets it return.
    """

    def __init__(self, mode: str = "block") -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []
        self.mode = mode
        self.pending: list[tuple[float, asyncio.Future]] = []

    def clock(self) -> float:
        return self.now

    async def sleep(self, d: float) -> None:
        self.sleeps.append(d)
        if self.mode == "block":
            await asyncio.Event().wait()
        fut = asyncio.get_running_loop().create_future()
        self.pending.append((d, fut))
        await fut

    async def fire(self) -> float:
        """Complete the oldest live sleep; returns its duration."""
        def live() -> bool:
            self.pending = [(d, f) for d, f in self.pending if not f.done()]
            return bool(self.pending)

        await until(live)
        d, fut = self.pending.pop(0)
        self.now += d
        fut.set_result(None)
        for _ in range(10):
            await asyncio.sleep(0)
        return d


async def until(cond: Callable[[], bool], steps: int = 2000) -> None:
    for _ in range(steps):
        if cond():
            return
        await asyncio.sleep(0)
    raise AssertionError("condition not reached")


def make_feed(
    ft: FakeTime | None = None, **kw
) -> tuple[MarketFeed, OrderBookStore, FakeConnector, FakeTime, list[dict]]:
    ft = ft or FakeTime()
    store = OrderBookStore(clock=ft.clock)
    connector = kw.pop("connector", None) or FakeConnector()
    events: list[dict] = []
    feed = MarketFeed(
        "wss://example.invalid/ws/market",
        store,
        connect=connector,
        on_event=events.append,
        clock=ft.clock,
        sleep=ft.sleep,
        rand=lambda: 1.0,
        **kw,
    )
    return feed, store, connector, ft, events


class Running:
    """Async context manager running ``feed.run()`` in a task."""

    def __init__(self, feed: MarketFeed) -> None:
        self.feed = feed
        self.task: asyncio.Task | None = None

    async def __aenter__(self) -> Running:
        self.task = asyncio.create_task(self.feed.run())
        await asyncio.sleep(0)
        return self

    async def __aexit__(self, *exc) -> None:
        assert self.task is not None
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)


def book(asset: str, bids, asks, **extra) -> dict:
    ev = {
        "event_type": "book",
        "market": "0xabc",
        "asset_id": asset,
        "timestamp": "1757908892351",
        "hash": "0xhash",
        "bids": [{"price": p, "size": s} for p, s in bids],
        "asks": [{"price": p, "size": s} for p, s in asks],
    }
    ev.update(extra)
    return ev


def pc(*entries: dict, ts: str = "1757908892400") -> dict:
    return {"event_type": "price_change", "market": "0xabc", "timestamp": ts, "price_changes": list(entries)}


def entry(asset: str, price: str, size: str | None, side: str, best_bid: str = "", best_ask: str = "") -> dict:
    e = {"asset_id": asset, "price": price, "side": side, "hash": "h", "best_bid": best_bid, "best_ask": best_ask}
    if size is not None:
        e["size"] = size
    return e


async def started(feed: MarketFeed, connector: FakeConnector, assets: list[str], n_conns: int = 1):
    await feed.set_assets(assets)
    run = Running(feed)
    await run.__aenter__()
    await until(lambda: len(connector.conns) >= n_conns and all(c.sent for c in connector.conns))
    return run


async def drain(conn: FakeConn) -> None:
    await until(lambda: conn.queue.empty())
    for _ in range(5):
        await asyncio.sleep(0)


# ---------------------------------------------------------------------------------------------
# parse_frame
# ---------------------------------------------------------------------------------------------


def test_parse_frame_variants():
    assert parse_frame('{"event_type":"book","asset_id":"1"}') == [{"event_type": "book", "asset_id": "1"}]
    assert parse_frame('[{"a":1}, 2, "x", {"b":2}]') == [{"a": 1}, {"b": 2}]
    assert parse_frame("PONG") == []
    assert parse_frame("NO NEW ASSETS") == []
    assert parse_frame("") == []
    assert parse_frame("   ") == []
    assert parse_frame("{not json") == []
    assert parse_frame("[1, 2]") == []
    assert parse_frame("123") == []
    assert parse_frame("INVALID OPERATION") == []
    assert parse_frame('  {"x": 1}\n') == [{"x": 1}]


# ---------------------------------------------------------------------------------------------
# Subscription / sharding
# ---------------------------------------------------------------------------------------------


async def test_initial_subscribe_frame_format():
    feed, _, connector, _, _ = make_feed()
    run = await started(feed, connector, ["111", "222"])
    try:
        first = json.loads(connector.conns[0].sent[0])
        assert first == {"type": "market", "assets_ids": ["111", "222"], "custom_feature_enabled": True}
        assert connector.urls == ["wss://example.invalid/ws/market"]
        assert feed.stats()["connected"] == 1
    finally:
        await run.__aexit__()


async def test_sharding_250_assets_at_200_per_connection():
    feed, _, connector, _, _ = make_feed(max_assets_per_connection=200)
    tokens = [str(i) for i in range(250)]
    run = await started(feed, connector, tokens, n_conns=2)
    try:
        firsts = sorted((json.loads(c.sent[0]) for c in connector.conns), key=lambda m: -len(m["assets_ids"]))
        assert [len(m["assets_ids"]) for m in firsts] == [200, 50]
        assert firsts[0]["assets_ids"] + firsts[1]["assets_ids"] == tokens
        st = feed.stats()
        assert [s["assets"] for s in st["shards"]] == [200, 50]
        assert st["assets"] == 250 and st["connections"] == 2
    finally:
        await run.__aexit__()


def test_invalid_shard_size_rejected():
    with pytest.raises(ValueError):
        MarketFeed("u", OrderBookStore(), max_assets_per_connection=0)


async def test_set_assets_add_remove_frames_and_new_shard_when_full():
    feed, store, connector, _, _ = make_feed(max_assets_per_connection=3)
    run = await started(feed, connector, ["a", "b"])
    try:
        conn = connector.conns[0]
        conn.feed(book("a", [("0.4", "1")], [("0.6", "1")]))
        await drain(conn)
        assert store.get("a") is not None

        await feed.set_assets(["b", "c", "d", "e"])
        msgs = conn.json_sent()
        assert {"operation": "unsubscribe", "assets_ids": ["a"]} in msgs
        assert {"operation": "subscribe", "assets_ids": ["c", "d"], "custom_feature_enabled": True} in msgs
        assert store.get("a") is None and "a" not in store.tokens()  # forgotten
        # shard 0 is full (b, c, d) -> "e" opens a second connection
        await until(lambda: len(connector.conns) == 2 and connector.conns[1].sent)
        assert json.loads(connector.conns[1].sent[0])["assets_ids"] == ["e"]

        # removing everything from shard 1 closes it
        await feed.set_assets(["b", "c", "d"])
        assert feed.stats()["connections"] == 1
        assert connector.conns[1].closed
        # no-op set_assets sends nothing
        n = len(conn.sent)
        await feed.set_assets(["d", "c", "b"])
        assert len(conn.sent) == n
    finally:
        await run.__aexit__()


async def test_assets_changed_while_initial_frame_in_flight_are_reconciled(feed_sockets):
    if feed_sockets == "core":
        pytest.skip("the core's send never suspends (the actor queues it): no frame is in flight on the loop;"
                    " test_assets_changed_while_the_core_connection_opens covers that path")
    gate = asyncio.Event()

    class SlowConn(FakeConn):
        async def send(self, text: str) -> None:
            if not self.sent:
                await gate.wait()
            await super().send(text)

    class SlowConnector(FakeConnector):
        async def __call__(self, url: str) -> FakeConn:
            c = SlowConn()
            self.conns.append(c)
            return c

    feed, _, connector, _, _ = make_feed(connector=SlowConnector())
    await feed.set_assets(["a", "b"])
    run = Running(feed)
    await run.__aenter__()
    try:
        await until(lambda: bool(connector.conns))
        await asyncio.sleep(0)
        await feed.set_assets(["b", "c"])  # not connected yet: nothing sent, state updated
        gate.set()
        conn = connector.conns[0]
        await until(lambda: len(conn.sent) >= 3)
        msgs = conn.json_sent()
        assert msgs[0]["assets_ids"] == ["a", "b"]  # serialised before the change
        assert {"operation": "unsubscribe", "assets_ids": ["a"]} in msgs[1:]
        assert {"operation": "subscribe", "assets_ids": ["c"], "custom_feature_enabled": True} in msgs[1:]
    finally:
        await run.__aexit__()


async def test_assets_changed_while_the_core_connection_opens(feed_sockets):
    """With the core's sockets the window in which the assets can change under the feed is the
    open itself: the first frame carries the set as it is when the connection is up, and later
    changes go as operations (the same end state as the reconciliation above)."""
    gate = asyncio.Event()

    class SlowConnector(FakeConnector):
        async def __call__(self, url: str) -> FakeConn:
            await gate.wait()
            return await super().__call__(url)

    feed, _, connector, _, _ = make_feed(connector=SlowConnector())
    await feed.set_assets(["a", "b"])
    run = Running(feed)
    await run.__aenter__()
    try:
        for _ in range(20):
            await asyncio.sleep(0)
        await feed.set_assets(["b", "c"])  # not connected yet: nothing sent, state updated
        gate.set()
        await until(lambda: bool(connector.conns) and bool(connector.conns[0].sent))
        conn = connector.conns[0]
        assert conn.json_sent()[0]["assets_ids"] == ["b", "c"]
        await feed.set_assets(["c", "d"])
        await until(lambda: len(conn.sent) >= 3)
        msgs = conn.json_sent()
        assert {"operation": "unsubscribe", "assets_ids": ["b"]} in msgs[1:]
        assert {"operation": "subscribe", "assets_ids": ["d"], "custom_feature_enabled": True} in msgs[1:]
        if feed_sockets == "core":
            from apab.polymarket.core_sockets import CoreSockets

            assert isinstance(feed.sockets, CoreSockets)
            conn.feed({"event_type": "tick_size_change", "asset_id": "c", "new_tick_size": "0.01"})
            await until(lambda: feed.sockets.frames_handled >= 1)
    finally:
        await run.__aexit__()


async def test_set_assets_before_run_only_records():
    feed, _, connector, _, _ = make_feed()
    await feed.set_assets(["x"])
    assert connector.conns == []
    assert feed.stats()["assets"] == 1 and feed.stats()["connected"] == 0


# ---------------------------------------------------------------------------------------------
# Keepalive / reconnect
# ---------------------------------------------------------------------------------------------


async def test_ping_sent_every_interval():
    feed, _, connector, ft, _ = make_feed(FakeTime("manual"), ping_interval_s=10.0, pong_timeout_s=30.0)
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        assert "PING" not in conn.sent
        assert await ft.fire() == 10.0
        assert conn.sent[-1] == "PING"
        await ft.fire()
        assert conn.sent.count("PING") == 2
    finally:
        await run.__aexit__()


async def test_pong_keeps_connection_alive():
    feed, _, connector, ft, _ = make_feed(FakeTime("manual"), ping_interval_s=10.0, pong_timeout_s=30.0)
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        for i in range(8):  # 80 s of fake time, each PING answered with PONG
            await ft.fire()
            assert conn.sent.count("PING") == i + 1
            conn.feed("PONG")
            await drain(conn)
        assert len(connector.conns) == 1 and not conn.closed
        assert feed.stats()["shards"][0]["frames"] == 8
    finally:
        await run.__aexit__()


async def test_pong_timeout_reconnects_marks_feed_down_and_resubscribes():
    feed, store, connector, ft, _ = make_feed(FakeTime("manual"), ping_interval_s=10.0, pong_timeout_s=30.0)
    run = await started(feed, connector, ["a"])
    try:
        first = connector.conns[0]
        first.feed(book("a", [("0.4", "1")], [("0.6", "1")]))
        await drain(first)
        assert not store.is_dirty("a")
        for _ in range(4):  # pings at +10, +20, +30; at +40 the silence exceeds 30 s
            await ft.fire()
        assert first.closed
        assert first.sent.count("PING") == 3
        assert store.is_dirty("a") and store.silence_ms("a") is None  # feed down
        assert feed.stats()["connected"] == 0
        # the session saw a frame, so the backoff restarts at the 1 s base (rand=1.0 -> full)
        assert await ft.fire() == 1.0
        await until(lambda: len(connector.conns) == 2 and connector.conns[1].sent)
        assert json.loads(connector.conns[1].sent[0]) == {
            "type": "market", "assets_ids": ["a"], "custom_feature_enabled": True}
        assert feed.stats()["shards"][0]["reconnects"] == 1
        # the new dump restores the book
        connector.conns[1].feed(book("a", [("0.41", "2")], []))
        await drain(connector.conns[1])
        assert not store.is_dirty("a") and store.get("a").bids[0].price == 0.41
    finally:
        await run.__aexit__()


async def test_disconnect_marks_down_and_reconnects_with_backoff():
    feed, store, connector, ft, _ = make_feed(FakeTime("manual"), ping_interval_s=10.0)
    run = await started(feed, connector, ["a"])
    try:
        c0 = connector.conns[0]
        c0.feed(book("a", [("0.4", "1")], [("0.6", "1")]))
        await drain(c0)
        assert store.get_fresh("a", 1000.0) is not None
        connector.fail_first = 2  # the next two connect attempts fail
        c0.drop()
        await until(lambda: feed.stats()["connected"] == 0)
        assert store.is_dirty("a") and store.silence_ms("a") is None
        # healthy session -> 1 s, then two failed attempts -> 2 s, 4 s
        assert [await ft.fire() for _ in range(3)] == [1.0, 2.0, 4.0]
        await until(lambda: len(connector.conns) == 2 and connector.conns[1].sent)
        assert len(connector.urls) == 4
        assert feed.stats()["reconnects"] == 3 and feed.stats()["connected"] == 1
    finally:
        await run.__aexit__()


async def test_pong_keeps_quiet_books_fresh_with_default_settings():
    """A quiet but healthy connection only answers PINGs. With the default keepalive its books
    must never count as stale (with a 10 s PING they would be stale ~7 s out of every 10)."""
    settings = Settings()
    pm, max_age = settings.polymarket, settings.strategy.max_book_age_ms
    feed, store, connector, ft, _ = make_feed(
        FakeTime("manual"), ping_interval_s=pm.ws_ping_interval_s, pong_timeout_s=pm.ws_pong_timeout_s)
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        conn.feed(book("a", [("0.4", "1")], [("0.6", "1")]))
        await drain(conn)
        for _ in range(30):  # 30 keepalive rounds, no market data at all
            assert await ft.fire() == pm.ws_ping_interval_s
            assert conn.sent[-1] == "PING"
            assert store.get_fresh("a", max_age) is not None  # still fresh right before the PONG
            conn.feed("PONG")
            await drain(conn)
            assert store.silence_ms("a") == 0.0  # the PONG itself renews liveness
        assert not conn.closed and len(connector.conns) == 1
        # if the PONGs stop, the same book goes stale once the silence passes max_book_age_ms
        for _ in range(int(max_age / 1000 / pm.ws_ping_interval_s) + 1):
            await ft.fire()
        assert store.get_fresh("a", max_age) is None
    finally:
        await run.__aexit__()


def test_default_ping_interval_matches_settings_and_book_age():
    settings = Settings()
    feed = MarketFeed("u", OrderBookStore())
    assert feed.ping_interval_s == settings.polymarket.ws_ping_interval_s
    assert feed.pong_timeout_s == settings.polymarket.ws_pong_timeout_s
    # a PONG round trip must fit well inside the freshness window, not just barely
    assert feed.ping_interval_s * 1000 <= settings.strategy.max_book_age_ms / 2


def test_backoff_caps_and_jitters():
    feed = MarketFeed("u", OrderBookStore(), rand=lambda: 0.0)
    assert feed._backoff_s(0) == 0.5
    assert feed._backoff_s(10) == 15.0  # cap 30 s * 0.5 jitter
    feed2 = MarketFeed("u", OrderBookStore(), rand=lambda: 1.0)
    assert feed2._backoff_s(3) == 8.0 and feed2._backoff_s(100) == 30.0


# ---------------------------------------------------------------------------------------------
# Book / price_change handling
# ---------------------------------------------------------------------------------------------


async def test_book_replaces_and_parses_fields():
    feed, store, connector, _, _ = make_feed()
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        conn.feed(book("a", [("0.48", "30"), ("0.50", "15"), (".49", "20")], [("0.54", "10"), ("0.52", "25")],
                       tick_size="0.01", min_order_size="5"))
        await drain(conn)
        b = store.get("a")
        assert [lv.price for lv in b.bids] == [0.50, 0.49, 0.48]
        assert [lv.price for lv in b.asks] == [0.52, 0.54]
        assert b.exchange_ts_ms == 1757908892351 and b.book_hash == "0xhash"
        assert b.tick_size == 0.01 and b.min_order_size == 5.0
        # second snapshot replaces: missing levels are gone, zero sizes dropped
        conn.feed([book("a", [("0.30", "1"), ("0.31", "0")], [])])
        await drain(conn)
        b = store.get("a")
        assert [(lv.price, lv.size) for lv in b.bids] == [(0.30, 1.0)] and b.asks == ()
    finally:
        await run.__aexit__()


async def test_malformed_book_marks_dirty_and_resubscribes():
    feed, store, connector, ft, _ = make_feed()
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        conn.feed(book("a", [("0.4", "1")], [("0.6", "1")]))
        await drain(conn)
        ft.now += 10
        conn.feed(book("a", [("0.4", "")], [("0.6", "1")]))
        await drain(conn)
        assert store.is_dirty("a")
        assert store.get("a").bids[0].size == 1.0  # not half-applied
        msgs = conn.json_sent()
        assert {"operation": "unsubscribe", "assets_ids": ["a"]} in msgs
    finally:
        await run.__aexit__()


async def test_price_change_absolute_sizes_zero_removes_and_multi_asset_routing():
    feed, store, connector, _, _ = make_feed()
    run = await started(feed, connector, ["yes", "no"])
    try:
        conn = connector.conns[0]
        conn.feed([book("yes", [("0.48", "30")], [("0.52", "25")]), book("no", [("0.47", "10")], [("0.53", "5")])])
        await drain(conn)
        conn.feed(pc(
            entry("yes", "0.48", "50", "BUY", best_bid="0.48", best_ask="0.52"),  # new total, not +50
            entry("no", "0.53", "0", "sell", best_bid="0.47", best_ask=""),  # removes; lower-case side
            entry("no", "0.55", "7", "SELL", best_bid="0.47", best_ask="0.55"),
        ))
        await drain(conn)
        y, n = store.get("yes"), store.get("no")
        assert [(lv.price, lv.size) for lv in y.bids] == [(0.48, 50.0)]
        assert [(lv.price, lv.size) for lv in y.asks] == [(0.52, 25.0)]
        assert [(lv.price, lv.size) for lv in n.asks] == [(0.55, 7.0)]
        assert y.exchange_ts_ms == 1757908892400
        assert not store.is_dirty("yes") and not store.is_dirty("no")
        assert feed.stats()["dirty"] == 0 and feed.stats()["resync_requests"] == 0
    finally:
        await run.__aexit__()


@pytest.mark.parametrize("bad", [None, "", "  ", "abc", "-1"])
async def test_missing_or_bad_size_marks_dirty_and_resubscribes(bad):
    feed, store, connector, ft, _ = make_feed()
    run = await started(feed, connector, ["a", "b"])
    try:
        conn = connector.conns[0]
        conn.feed([book("a", [("0.40", "10")], []), book("b", [("0.30", "1")], [])])
        await drain(conn)
        ft.now += 6  # past the post-subscribe resync cooldown
        conn.feed(pc(entry("a", "0.40", bad, "BUY"), entry("b", "0.30", "2", "BUY")))
        await drain(conn)
        assert store.is_dirty("a")
        assert store.get("a").bids[0].size == 10.0  # never treated as 0
        assert store.get("b").bids[0].size == 2.0 and not store.is_dirty("b")
        msgs = conn.json_sent()
        i = msgs.index({"operation": "unsubscribe", "assets_ids": ["a"]})
        assert msgs[i + 1] == {"operation": "subscribe", "assets_ids": ["a"], "custom_feature_enabled": True}
        # a fresh dump clears the dirty flag
        conn.feed(book("a", [("0.40", "9")], []))
        await drain(conn)
        assert not store.is_dirty("a")
    finally:
        await run.__aexit__()


async def test_resync_is_rate_limited_per_asset():
    feed, store, connector, ft, _ = make_feed()
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        conn.feed(book("a", [("0.40", "10")], []))
        await drain(conn)
        conn.feed(pc(entry("a", "0.40", None, "BUY")))  # within 5 s of subscribe: no resync yet
        await drain(conn)
        assert store.is_dirty("a")
        unsub = {"operation": "unsubscribe", "assets_ids": ["a"]}
        assert unsub not in conn.json_sent()
        ft.now += 5
        conn.feed(pc(entry("a", "0.40", None, "BUY")))
        conn.feed(pc(entry("a", "0.40", None, "BUY")))
        await drain(conn)
        assert conn.json_sent().count(unsub) == 1
        ft.now += 5
        conn.feed(pc(entry("a", "0.40", None, "BUY")))
        await drain(conn)
        assert conn.json_sent().count(unsub) == 2
        assert feed.stats()["resync_requests"] == 2
    finally:
        await run.__aexit__()


@pytest.mark.parametrize(
    "best_bid,best_ask,outcome",
    [
        ("0.48", "0.52", "ok"),
        ("0.47", "0.52", "pending"),  # bid mismatch
        ("0.48", "0.51", "pending"),  # ask mismatch
        ("", "", "ok"),  # absent -> no check
        ("0.48", "1", "pending"),  # server says ask side empty, local has asks
        ("garbage", "0.52", "dirty"),  # unreadable: dirty at once
    ],
)
async def test_best_bid_ask_integrity_check(best_bid, best_ask, outcome):
    # A mismatch does not mark the book dirty at once (that would raise false alarms on split
    # exchange batches, see test_observe_feed_pending.py): it is pending - unusable, no resync yet -
    # and only becomes dirty + resynced when no later frame confirms it before the deadline.
    feed, store, connector, ft, _ = make_feed()
    run = await started(feed, connector, ["a"])
    unsub = {"operation": "unsubscribe", "assets_ids": ["a"]}
    try:
        conn = connector.conns[0]
        conn.feed(book("a", [("0.45", "1")], [("0.52", "3")]))
        await drain(conn)
        ft.now += 6
        conn.feed(pc(entry("a", "0.48", "5", "BUY", best_bid=best_bid, best_ask=best_ask)))
        await drain(conn)
        assert store.is_dirty("a") is (outcome != "ok")
        assert store.is_pending("a") is (outcome == "pending")
        assert (unsub in conn.json_sent()) is (outcome == "dirty")
        ft.now += 0.6  # past the pending deadline; any frame of the connection checks it
        conn.feed("PONG")
        await drain(conn)
        assert store.is_dirty("a") is (outcome != "ok") and not store.is_pending("a")
        assert (unsub in conn.json_sent()) is (outcome != "ok")
    finally:
        await run.__aexit__()


async def test_empty_side_sentinels_and_last_entry_wins():
    feed, store, connector, _, _ = make_feed()
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        conn.feed(book("a", [("0.45", "1")], [("0.52", "3")]))
        await drain(conn)
        # first entry's tops are stale relative to the batch; only the last one is checked
        conn.feed(pc(
            entry("a", "0.45", "0", "BUY", best_bid="0.45", best_ask="0.52"),
            entry("a", "0.52", "0", "SELL", best_bid="0", best_ask="1"),
        ))
        await drain(conn)
        b = store.get("a")
        assert b.bids == () and b.asks == () and not store.is_dirty("a")
    finally:
        await run.__aexit__()


async def test_delta_before_snapshot_is_skipped_and_counted():
    feed, store, connector, _, _ = make_feed()
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        conn.feed(pc(entry("a", "0.40", "5", "BUY")))
        await drain(conn)
        assert store.get("a") is None
        assert feed.stats()["deltas_without_snapshot"] == 1
    finally:
        await run.__aexit__()


async def test_events_for_unsubscribed_assets_are_ignored():
    feed, store, connector, _, events = make_feed()
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        conn.feed(book("zzz", [("0.4", "1")], []))
        conn.feed({"event_type": "last_trade_price", "asset_id": "zzz", "price": "0.4"})
        await drain(conn)
        assert "zzz" not in store.tokens() and events == []
    finally:
        await run.__aexit__()


async def test_tick_size_change_and_bad_tick():
    feed, store, connector, ft, _ = make_feed()
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        conn.feed(book("a", [("0.97", "1")], [], tick_size="0.01"))
        conn.feed({"event_type": "tick_size_change", "asset_id": "a", "market": "0x",
                   "old_tick_size": "0.01", "new_tick_size": "0.001", "timestamp": "1"})
        await drain(conn)
        assert store.get("a").tick_size == 0.001 and not store.is_dirty("a")
        conn.feed({"event_type": "tick_size_change", "asset_id": "a", "new_tick_size": ""})
        await drain(conn)
        assert store.is_dirty("a")
    finally:
        await run.__aexit__()


async def test_forwarded_events_and_dedup_across_shards():
    feed, _, connector, _, events = make_feed(max_assets_per_connection=1)
    run = await started(feed, connector, ["a", "b"], n_conns=2)
    try:
        c0, c1 = connector.conns
        resolved = {"event_type": "market_resolved", "id": "1", "market": "0xm", "assets_ids": ["a", "x"],
                    "winning_asset_id": "a", "timestamp": "5"}
        new_market = {"event_type": "new_market", "id": "2", "market": "0xn", "assets_ids": ["p", "q"],
                      "timestamp": "6"}
        for c in (c0, c1):
            c.feed([resolved, new_market])
        c0.feed({"event_type": "last_trade_price", "asset_id": "a", "price": "0.5", "market": "0xm"})
        c0.feed({"event_type": "best_bid_ask", "asset_id": "a", "best_bid": "0.4", "best_ask": "0.6"})
        c0.feed({"event_type": "something_new", "asset_id": "a"})
        await drain(c0)
        await drain(c1)
        types = [e["event_type"] for e in events]
        assert sorted(types) == ["best_bid_ask", "last_trade_price", "market_resolved", "new_market"]
    finally:
        await run.__aexit__()


async def test_bad_event_does_not_stop_later_frames(caplog):
    calls: list[dict] = []

    def explode(ev: dict) -> None:
        calls.append(ev)
        raise RuntimeError("boom")

    ft = FakeTime()
    store = OrderBookStore(clock=ft.clock)
    connector = FakeConnector()
    feed = MarketFeed("u", store, connect=connector, on_event=explode, clock=ft.clock, sleep=ft.sleep)
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        conn.feed("not json at all")
        conn.feed("NO NEW ASSETS")
        conn.feed([{"event_type": "book", "asset_id": "a", "bids": "nope", "asks": []},  # malformed
                   {"event_type": "price_change", "price_changes": ["x", 3, {"asset_id": "a"}]},
                   {"event_type": "last_trade_price", "asset_id": "a", "price": "0.5"},  # callback raises
                   {"event_type": "book", "asset_id": 123}])
        conn.feed(book("a", [("0.4", "1")], [("0.6", "2")]))
        await drain(conn)
        assert store.get("a") is not None and not store.is_dirty("a")
        assert len(calls) == 1
        assert feed.stats()["handler_errors"] >= 1
        assert not conn.closed and len(connector.conns) == 1
        assert feed.stats()["shards"][0]["frames"] == 4
    finally:
        await run.__aexit__()


async def test_handler_exception_inside_event_is_contained(monkeypatch):
    feed, store, connector, _, _ = make_feed()
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        original = store.apply_snapshot
        state = {"n": 0}

        def flaky(*a, **k):
            state["n"] += 1
            if state["n"] == 1:
                raise RuntimeError("store bug")
            return original(*a, **k)

        monkeypatch.setattr(store, "apply_snapshot", flaky)
        conn.feed([book("a", [("0.4", "1")], []), book("a", [("0.41", "1")], [])])
        await drain(conn)
        assert store.get("a").bids[0].price == 0.41
        assert feed.stats()["handler_errors"] == 1
    finally:
        await run.__aexit__()


async def test_frames_mark_feed_alive_and_stats():
    feed, store, connector, ft, _ = make_feed()
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        conn.feed(book("a", [("0.4", "1")], []))
        await drain(conn)
        ft.now += 2
        assert store.silence_ms("a") == pytest.approx(2000.0)
        conn.feed("PONG")
        await drain(conn)
        assert store.silence_ms("a") == 0.0
        ft.now += 1.5
        st = feed.stats()
        sh = st["shards"][0]
        assert sh["connected"] and sh["frames"] == 2 and sh["last_frame_age_s"] == pytest.approx(1.5)
        assert st["dirty"] == 0 and st["assets"] == 1
    finally:
        await run.__aexit__()


async def test_bytes_frames_and_send_failure_on_set_assets():
    feed, store, connector, _, _ = make_feed()
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        conn.queue.put_nowait(json.dumps(book("a", [("0.4", "1")], [])).encode())
        await drain(conn)
        assert store.get("a") is not None
        conn.fail_send = True
        await feed.set_assets(["a", "b"])  # must not raise
        assert feed.stats()["assets"] == 2
    finally:
        await run.__aexit__()


async def test_run_twice_rejected_and_cancel_marks_down():
    feed, store, connector, _, _ = make_feed()
    run = await started(feed, connector, ["a"])
    conn = connector.conns[0]
    conn.feed(book("a", [("0.4", "1")], []))
    await drain(conn)
    with pytest.raises(RuntimeError):
        await feed.run()
    await run.__aexit__()
    assert conn.closed and store.is_dirty("a")
    assert feed.stats()["connected"] == 0


def test_side_enum_values_match_wire():
    # the feed relies on Side values being the wire strings
    assert Side.BUY == "BUY" and Side.SELL == "SELL"


# every test above with the fake connection as it is and through the core's sockets (conftest)
pytestmark = pytest.mark.usefixtures("feed_sockets")
