"""Feed lag, clock offset and book usability (no network: frames are scripted, clocks are fake)."""

from __future__ import annotations

import asyncio
import json
import logging

import pytest

from apab.models import Side
from apab.polymarket.books import OrderBookStore
from apab.polymarket.feed_health import ClockOffset, sample_server_clock
from apab.polymarket.ws import MarketFeed


class Clocks:
    def __init__(self) -> None:
        self.mono = 1000.0
        self.wall = 1_700_000_000_000.0  # local wall clock (ms)

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.wall += seconds * 1000.0


def make(tokens=("Y", "N"), **kw):
    c = Clocks()
    store = OrderBookStore(clock=lambda: c.mono, wall_ms=lambda: int(c.wall))
    feed = MarketFeed("wss://test", store, clock=lambda: c.mono, wall_ms=lambda: c.wall, monitor_loop=False, **kw)
    asyncio.run(feed.set_assets(list(tokens)))
    shard = feed._shards[0]
    shard.connected = True
    store.set_group_up(shard, True)
    return c, store, feed, shard


def known_offset(feed: MarketFeed, offset_ms: float) -> None:
    """As if the HTTP estimate had settled the clock offset exactly."""
    off = feed.clock_offset
    off.http_ms, off.http_lo, off.http_hi, off.http_error_ms = offset_ms, offset_ms, offset_ms, 0.0
    feed._set_offset(offset_ms)


def book(token: str, ts: float) -> str:
    return json.dumps({"event_type": "book", "asset_id": token, "market": "m", "timestamp": str(int(ts)),
                       "bids": [{"price": "0.40", "size": "10"}], "asks": [{"price": "0.60", "size": "10"}]})


def change(token: str, ts: float, price: str = "0.41", size: str = "5", side: str = "BUY") -> str:
    return json.dumps({"event_type": "price_change", "market": "m", "timestamp": str(int(ts)), "price_changes": [
        {"asset_id": token, "price": price, "size": size, "side": side, "best_bid": price if side == "BUY" else "0.40",
         "best_ask": "0.60"}]})


def snapshots(c: Clocks, feed: MarketFeed, shard, tokens=("Y", "N")) -> None:
    for t in tokens:
        feed._process_frame(shard, book(t, c.wall - 3_600_000))  # a book's ts is its last change: hours old


def test_lag_window_max_and_median_and_book_timestamps_are_not_lag():
    c, store, feed, shard = make()
    known_offset(feed, 0.0)
    snapshots(c, feed, shard)
    assert not shard.lag_cur  # the hours-old `book` timestamps are not lag samples
    for lag in (100, 300, 200):
        feed._process_frame(shard, change("Y", c.wall - lag))
    feed._check_lag(shard, c.mono)
    assert shard.lag_ms == 300.0 and not shard.lagging
    s = feed.stats()["shards"][0]
    assert (s["lag_p50_ms"], s["lag_max_ms"], s["lag_ms"], s["state"]) == (200.0, 300.0, 300.0, "up")
    assert store.meta("Y").lag_ms == 300.0
    c.advance(4.0)  # the samples leave the 3 s window
    feed._check_lag(shard, c.mono)
    assert shard.lag_ms is None and feed.stats()["shards"][0]["lag_max_ms"] is None


def test_pong_round_trip_on_a_quiet_socket_and_an_unanswered_ping():
    c, store, feed, shard = make()
    known_offset(feed, 0.0)
    snapshots(c, feed, shard)
    shard.pings.append(c.mono)
    c.advance(0.4)
    feed._process_frame(shard, "PONG")
    assert shard.pong_rtt_ms == pytest.approx(400.0) and not shard.pings
    feed._check_lag(shard, c.mono)
    assert shard.lag_ms == pytest.approx(400.0) and store.usable("Y")
    shard.pings.append(c.mono)  # the next PING gets no answer: the socket is backed up
    c.advance(1.0)
    feed._check_lag(shard, c.mono)
    assert not shard.lagging and shard.lag_ms == pytest.approx(1000.0)
    c.advance(1.0)
    feed._check_lag(shard, c.mono)
    assert shard.lagging and shard.lag_ms == pytest.approx(2000.0)
    assert not store.usable("Y") and store.unusable_reason("N") == "lagging"
    c.advance(0.1)
    feed._process_frame(shard, "PONG")  # 2.1 s late
    assert shard.pong_rtt_ms == pytest.approx(2100.0) and shard.lagging


def test_lagging_socket_books_are_unusable_and_recover_only_after_the_hysteresis():
    c, store, feed, shard = make(lag_recover_s=5.0)
    known_offset(feed, 0.0)
    snapshots(c, feed, shard)
    store.drain_usability_changes()
    assert store.usable("Y") and store.meta("Y").state == "ok"
    feed._process_frame(shard, change("Y", c.wall - 20_000))  # 20 s late, like the live incident
    assert shard.lagging and feed.stats()["lag_episodes"] == 1
    assert store.get_fresh("Y", 3000) is None and store.get_fresh("N", 3000) is None  # the whole socket
    assert store.meta("N").state == "lagging" and store.unusable_reason("Y") == "lagging"
    assert store.drain_usability_changes() == {"Y", "N"}
    for _ in range(4):  # frames on time again; still lagging until 5 s without a late sample
        c.advance(1.0)
        feed._process_frame(shard, change("Y", c.wall - 50))
        feed._check_lag(shard, c.mono)
        assert shard.lagging and not store.usable("Y")
    c.advance(1.0)
    feed._process_frame(shard, change("Y", c.wall - 50))
    feed._check_lag(shard, c.mono)
    assert not shard.lagging and store.usable("Y") and store.usable("N")
    assert store.drain_usability_changes() >= {"Y", "N"}
    assert feed.stats()["sockets_by_state"] == {"up": 1, "lagging": 0, "down": 0}


async def test_a_socket_lagging_longer_than_the_recycle_limit_is_reconnected():
    c = Clocks()
    store = OrderBookStore(clock=lambda: c.mono)

    class Conn:
        def __init__(self):
            self.sent: list[str] = []
            self.closed = False
            self.gate = asyncio.Event()

        async def send(self, text):
            self.sent.append(text)

        async def close(self):
            self.closed = True

        def __aiter__(self):
            return self

        async def __anext__(self):
            await self.gate.wait()  # never delivers: no PONG either
            raise StopAsyncIteration

    conns: list[Conn] = []

    async def connect(url):
        conns.append(Conn())
        return conns[-1]

    async def sleep(s):  # the ping loop's second passes at once; the reconnect delay blocks
        if s == 1.0:
            c.advance(s)
            await asyncio.sleep(0)
        else:
            await asyncio.Event().wait()

    feed = MarketFeed("wss://test", store, connect=connect, clock=lambda: c.mono, wall_ms=lambda: c.wall, sleep=sleep,
                      ping_interval_s=1.0, pong_timeout_s=30.0, max_feed_lag_ms=1500, lag_recycle_s=20.0,
                      monitor_loop=False)
    await feed.set_assets(["Y", "N"])
    task = asyncio.create_task(feed.run())
    try:
        for _ in range(2000):
            if feed.stats()["reconnects_by_reason"].get("lag"):
                break
            await asyncio.sleep(0)
        stats = feed.stats()
        assert stats["reconnects_by_reason"] == {"lag": 1} and stats["lag_recycles"] == 1
        assert conns[0].closed  # closed after ~22 s of unanswered PINGs (lagging from 2 s), not at the 30 s timeout
        assert c.mono - 1000.0 < 25.0
        assert store.meta("Y").state == "feed_down"  # books wait for the reconnect's snapshots
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def test_clock_offset_of_plus_12_s_is_estimated_and_corrected(caplog):
    c, store, feed, shard = make()
    skew = 12_000.0  # the local clock runs 12 s ahead of the exchange

    def server_time_at(local_ms: float) -> float:  # /time: whole seconds of the exchange clock
        return (local_ms - skew) // 1000 * 1000

    samples = []
    for i in range(8):
        t0 = c.wall + i * 1125.0
        samples.append((t0, t0 + 80.0, server_time_at(t0 + 40.0)))
    off = feed.clock_offset
    off.add_http_batch(samples)
    assert off.http_lo <= skew <= off.http_hi and off.http_error_ms <= 125.0  # 8 phases: ~1/8 s wide at most
    feed._set_offset(off.offset_ms)
    snapshots(c, feed, shard)
    exchange_now = c.wall - skew
    feed._process_frame(shard, change("Y", exchange_now - 60))  # 60 ms on the wire
    assert not shard.lagging and store.usable("Y")
    assert shard.lag_cur[-1] == pytest.approx(60.0, abs=130.0)
    with caplog.at_level(logging.WARNING, logger="apab.polymarket.feed_health"):
        off.check_warning()
    assert "the local clock is +1" in caplog.text and "ms off the exchange clock" in caplog.text
    assert feed.stats()["clock"]["http_offset_ms"] == pytest.approx(skew, abs=125.0)


def test_without_any_estimate_the_fastest_frame_sets_the_offset_so_a_skewed_clock_is_not_lag():
    c, store, feed, shard = make()
    snapshots(c, feed, shard)
    feed._process_frame(shard, change("Y", c.wall - 12_050))  # 12 s skew + 50 ms
    assert not shard.lagging and feed.clock_offset.source == "provisional"
    c.advance(0.5)
    feed._process_frame(shard, change("Y", c.wall - 12_050 - 400))  # 400 ms behind the fastest
    assert shard.lag_cur[-1] == pytest.approx(400.0) and not shard.lagging
    c.advance(0.5)
    feed._process_frame(shard, change("Y", c.wall - 12_050 - 3000))
    assert shard.lagging


def test_feed_estimate_is_the_median_of_bucket_minima_clamped_into_the_http_interval():
    off = ClockOffset(min_buckets=3)
    for v in (52.0, 48.0, 5000.0, 50.0):  # one bucket of a market-wide backlog does not move the median
        off.add_bucket_min(v)
    assert off.feed_ms == pytest.approx(51.0) and off.offset_ms == pytest.approx(51.0) and off.source == "feed"
    off.add_http_batch([(1000.0, 1100.0, 1000.0)])  # offset in (-1000, 100]
    assert off.offset_ms == pytest.approx(51.0)  # inside: the feed estimate stands
    off.add_http_batch([(1300.0, 1310.0, 1000.0)])  # offset in (-700, 310] ...
    off.add_http_batch([(20.0, 30.0, 0.0), (2000.0, 2005.0, 2000.0)])  # (-980, 5]: the feed estimate is clamped
    assert off.offset_ms == pytest.approx(5.0) and off.source == "http+feed"


async def test_server_clock_sampling_skips_failures():
    calls = []

    async def server_time():
        calls.append(1)
        if len(calls) == 2:
            raise OSError("down")
        return 1_700_000_000_000

    now = [0.0]

    async def sleep(s):
        now[0] += s * 1000

    out = await sample_server_clock(server_time, lambda: now[0], sleep, n=3)
    assert len(out) == 2 and len(calls) == 3


async def test_server_clock_sampling_takes_unix_seconds_as_ms():
    """ClobClient.server_time returns unix seconds; the offset estimator works in ms."""
    async def server_time():
        return 1_795_419_666

    now = [1_795_419_666_400.0]

    async def sleep(s):
        now[0] += s * 1000

    out = await sample_server_clock(server_time, lambda: now[0], sleep, n=2)
    assert [s for _t0, _t1, s in out] == [1_795_419_666_000.0, 1_795_419_666_000.0]
    off = ClockOffset()
    off.add_http_batch(out)
    assert abs(off.http_ms) < 1000.0


def test_backwards_exchange_timestamps_are_counted_not_applied():
    c, store, feed, shard = make()
    known_offset(feed, 0.0)
    snapshots(c, feed, shard)
    feed._process_frame(shard, change("Y", c.wall - 10, price="0.41"))
    ts = store.meta("Y").exchange_ts_ms
    feed._process_frame(shard, change("Y", c.wall - 500, price="0.42", size="7"))  # older timestamp
    assert store.meta("Y").exchange_ts_ms == ts and store.ts_backwards == 1
    assert store.get("Y").bids[0].price == 0.42  # the book itself still changes as before
    assert feed.stats()["ts_backwards"] == 1
    store.apply_level("N", Side.SELL, 0.61, 3, exchange_ts_ms=1)
    assert store.ts_backwards == 2


def test_meta_states_and_ages():
    c, store, feed, shard = make()
    assert store.meta("Y").state == "awaiting_snapshot" and store.meta("nope") is None
    snapshots(c, feed, shard)
    c.advance(2.0)
    m = store.meta("Y")
    assert m.state == "ok" and m.snapshot_age_ms == pytest.approx(2000.0) and m.reconnect_age_ms == pytest.approx(2000.0)
    assert m.updated_ms == int(c.wall - 2000) and m.exchange_ts_ms is not None
    feed._on_disconnect(shard)
    assert store.meta("Y").state == "feed_down" and store.unusable_reason("Y") == "feed_down"
    store.set_group_up(shard, True)  # reconnected, the dump not here yet
    assert store.meta("Y").state == "awaiting_snapshot"
    snapshots(c, feed, shard)
    assert store.usable("Y")
    store.mark_dirty("Y", "test")
    assert store.meta("Y").state == "dirty" and store.unusable_reason("Y") == "dirty"
    c.advance(5.0)  # the connection went silent (no PONG): late
    assert store.meta("N").state == "lagging" and not store.usable("N")


def test_usability_changes_are_drained_once_including_a_silent_connection():
    c, store, feed, shard = make()
    assert store.drain_usability_changes() == {"Y", "N"}  # joined the connection
    assert store.drain_usability_changes() == set()
    snapshots(c, feed, shard)
    assert store.drain_usability_changes() == {"Y", "N"}
    feed._process_frame(shard, change("Y", c.wall))  # an ordinary update: no usability change
    assert store.drain_usability_changes() == set()
    c.advance(3.5)  # no frame for longer than the usable silence (3 s)
    assert store.drain_usability_changes() == {"Y", "N"}
    assert store.drain_usability_changes() == set()
    feed._process_frame(shard, "PONG")
    assert store.drain_usability_changes() == {"Y", "N"}  # alive again
    store.mark_dirty("N", "x")
    assert store.drain_usability_changes() == {"N"}


def test_last_trade_price_is_kept_per_token_and_is_a_lag_sample():
    c, store, feed, shard = make()
    known_offset(feed, 0.0)
    snapshots(c, feed, shard)
    seen = []
    feed._on_event = seen.append
    feed._process_frame(shard, json.dumps({"event_type": "last_trade_price", "asset_id": "Y", "market": "m",
                                           "price": "0.456", "side": "BUY", "size": "219.2",
                                           "timestamp": str(int(c.wall - 120))}))
    t = store.last_trade("Y")
    assert (t.price, t.size, t.side, t.exchange_ts_ms, t.received_ms) == (0.456, 219.2, "BUY", int(c.wall - 120),
                                                                          int(c.wall))
    assert shard.lag_cur == [pytest.approx(120.0)] and seen and store.last_trade("N") is None


# every test above with the fake connection as it is and through the core's sockets (conftest)
pytestmark = pytest.mark.usefixtures("feed_sockets")
