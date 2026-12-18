"""Per-token load accounting, socket hygiene (paced opens, set_assets at scale, compaction, pinned
websockets options, open-files limit), loop delay and the hot-path budget. No network."""

from __future__ import annotations

import asyncio
import json
import math
import random
import time

import pytest

from apab.polymarket import ws as ws_module
from apab.polymarket.books import OrderBookStore
from apab.polymarket.feed_health import LoopMonitor, MinuteStats, TokenBucket, raise_nofile_limit
from apab.polymarket.ws import MarketFeed


def make(tokens, **kw):
    now = [1000.0]
    store = OrderBookStore(clock=lambda: now[0], load_tau_s=60.0)
    feed = MarketFeed("wss://test", store, clock=lambda: now[0], monitor_loop=False, **kw)
    asyncio.run(feed.set_assets(list(tokens)))
    for s in feed._shards:
        s.connected = True
    return now, store, feed


def snap(token):
    return json.dumps({"event_type": "book", "asset_id": token, "market": "m", "timestamp": "1",
                       "bids": [{"price": "0.40", "size": "10"}, {"price": "0.39", "size": "1"}],
                       "asks": [{"price": "0.60", "size": "10"}]})


def test_frame_bytes_are_split_by_entries_and_rates_decay():
    now, store, feed = make(["A", "B"])
    shard = feed._shards[0]
    for t in ("A", "B"):
        feed._process_frame(shard, snap(t))
    store.roll_load()
    assert store.load_totals("A")[:2] == (1, 3)  # one book message with 3 levels
    frame = json.dumps({"event_type": "price_change", "market": "m", "timestamp": "2", "price_changes": [
        {"asset_id": "A", "price": "0.41", "size": "1", "side": "BUY", "best_bid": "0.41", "best_ask": "0.60"},
        {"asset_id": "A", "price": "0.42", "size": "1", "side": "BUY", "best_bid": "0.42", "best_ask": "0.60"},
        {"asset_id": "B", "price": "0.61", "size": "1", "side": "SELL", "best_bid": "0.40", "best_ask": "0.60"},
        {"asset_id": "zz", "price": "0.5", "size": "1", "side": "SELL", "best_bid": "", "best_ask": ""}]})
    a0, b0 = store.load_totals("A"), store.load_totals("B")
    feed._process_frame(shard, frame)
    store.roll_load()
    a1, b1 = store.load_totals("A"), store.load_totals("B")
    assert (a1[0] - a0[0], a1[1] - a0[1]) == (1, 2) and (b1[0] - b0[0], b1[1] - b0[1]) == (1, 1)
    assert a1[2] - a0[2] == pytest.approx(len(frame) * 2 / 4) and b1[2] - b0[2] == pytest.approx(len(frame) / 4)
    msgs, entries, nbytes = store.token_load("A")
    assert msgs == pytest.approx(2 / 60) and entries == pytest.approx(5 / 60)
    now[0] += 60.0  # one time constant later: e^-1 of it
    assert store.token_load("A")[0] == pytest.approx(2 / 60 / math.e)
    assert store.token_load("unknown") == (0.0, 0.0, 0.0)
    stats = feed.stats()
    assert stats["bytes"] == sum(s["bytes"] for s in stats["shards"]) > 0
    assert stats["shards"][0]["bytes_per_s"] > 0 and stats["bytes_per_s"] == stats["shards"][0]["bytes_per_s"]


def test_load_of_untracked_events_and_pongs_is_not_given_to_a_token():
    now, store, feed = make(["A"])
    shard = feed._shards[0]
    feed._process_frame(shard, "PONG")
    feed._process_frame(shard, json.dumps({"event_type": "new_market", "market": "x", "id": "1", "timestamp": "1"}))
    feed._process_frame(shard, json.dumps({"event_type": "best_bid_ask", "asset_id": "A", "best_bid": "0.4"}))
    store.roll_load()
    assert store.load_totals("A")[0] == 1 and feed.stats()["other_bytes"] > 4


async def test_connection_opens_are_paced_by_a_token_bucket():
    t = [0.0]
    slept: list[float] = []

    async def sleep(s):
        slept.append(s)
        t[0] += s

    bucket = TokenBucket(10.0, clock=lambda: t[0], sleep=sleep)
    for _ in range(25):
        await bucket.acquire()
    assert t[0] == pytest.approx(1.5)  # 10 at once, then 10 per second
    assert len(slept) == 15


async def test_feed_open_waits_for_the_bucket(monkeypatch):
    opened: list[float] = []
    t = [0.0]

    async def sleep(s):
        t[0] += s

    async def connect(url):
        opened.append(t[0])
        return object()

    feed = MarketFeed("wss://test", OrderBookStore(), connect=connect, clock=lambda: t[0], sleep=sleep,
                      opens_per_s=2.0, monitor_loop=False)
    for _ in range(4):
        await feed._open()
    assert opened == [0.0, 0.0, 0.5, 1.0]


async def test_set_assets_keeps_markets_together_and_scales_linearly():
    pairs = {f"y{i}": f"m{i}" for i in range(20_000)} | {f"n{i}": f"m{i}" for i in range(20_000)}
    feed = MarketFeed("wss://test", OrderBookStore(), max_assets_per_connection=500, market_key=pairs.get,
                      monitor_loop=False)
    order = [t for i in range(20_000) for t in (f"y{i}", f"n{i}")]
    t0 = time.perf_counter()
    await feed.set_assets(order)
    took = time.perf_counter() - t0
    assert len(feed._shards) == 80 and took < 5.0  # 40k tokens; a token x socket scan would take far longer
    assert all(feed._shard_of[f"y{i}"] is feed._shard_of[f"n{i}"] for i in range(20_000))
    # drop single tokens (odd room everywhere), then add whole markets: pairs still share a connection
    keep = [t for t in order if not (t.startswith("n") and int(t[1:]) % 7 == 0)]
    await feed.set_assets(keep)
    more = [t for i in range(20_000, 20_300) for t in (f"y{i}", f"n{i}")]
    pairs.update({t: f"m{t[1:]}" for t in more})
    t0 = time.perf_counter()
    await feed.set_assets(keep + more)
    assert time.perf_counter() - t0 < 5.0
    assert all(feed._shard_of[f"y{i}"] is feed._shard_of[f"n{i}"] for i in range(20_000, 20_300))
    assert all(len(s.assets) <= 500 for s in feed._shards)


async def test_compaction_moves_tokens_off_nearly_empty_connections():
    key = {f"y{i}": i for i in range(40)} | {f"n{i}": i for i in range(40)}
    store = OrderBookStore()
    feed = MarketFeed("wss://test", store, max_assets_per_connection=20, market_key=key.get, compact_below=0.5,
                      monitor_loop=False)
    order = [t for i in range(40) for t in (f"y{i}", f"n{i}")]
    await feed.set_assets(order)
    assert len(feed._shards) == 4
    for t in order:
        store.apply_snapshot(t, [(0.4, 1)], [(0.6, 1)])
    keep = order[:20] + order[20:24] + order[40:44] + order[60:72]  # connections 1 and 2 keep 4 tokens, 3 keeps 12
    await feed.set_assets(keep)
    assert len(feed._shards) == 2 and feed.stats()["compactions"] == 2  # 1 -> 2, then 2 (now 8) -> 3
    assert sorted(feed._shard_of) == sorted(keep)
    assert all(feed._shard_of[f"y{i}"] is feed._shard_of[f"n{i}"] for i in (10, 11, 20, 21))
    moved = order[20:24]
    assert all(store.is_dirty(t) for t in moved)  # unusable until the new connection's snapshot


async def test_compaction_is_off_by_default():
    feed = MarketFeed("wss://test", OrderBookStore(), max_assets_per_connection=4, monitor_loop=False)
    await feed.set_assets([str(i) for i in range(12)])
    await feed.set_assets(["0", "4", "8"])
    assert len(feed._shards) == 3 and feed.stats()["compactions"] == 0


def test_websockets_options_are_pinned(monkeypatch):
    import websockets

    seen = {}

    def fake_connect(url, **kw):
        seen.update(kw)
        return "conn"

    monkeypatch.setattr(websockets, "connect", fake_connect)
    assert ws_module._default_connect("wss://x") == "conn"
    assert seen == {"ping_interval": None, "max_size": None, "max_queue": 16, "open_timeout": 10,
                    "close_timeout": 10, "compression": None, "proxy": True}


def test_open_files_limit_is_raised_when_allowed():
    res = raise_nofile_limit()
    if res is not None:
        old, new = res
        assert new >= old


def test_loop_delay_and_backlog_per_minute():
    t = [0.0]
    mon = LoopMonitor(clock=lambda: t[0])
    for v in (1.0, 2.0, 3.0, 50.0):
        mon.add(v)
    assert mon.stats()["max"] == 50.0 and mon.stats()["n"] == 4  # the minute so far
    t[0] = 61.0
    mon.add(4.0)
    assert mon.stats() == {"p50": 3.0, "p95": 50.0, "max": 50.0, "n": 5}
    ms = MinuteStats(clock=lambda: t[0])
    assert ms.stats()["p50"] is None


async def test_feed_stats_report_the_loop_delay():
    feed = MarketFeed("wss://test", OrderBookStore(), monitor_loop=True)
    task = asyncio.create_task(feed.run())
    await asyncio.sleep(0.25)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert feed.stats()["loop_delay_ms"]["n"] >= 1


# ----------------------------------------------------------------------------------- hot path


def synthetic_stream(n_tokens=500, n_frames=20_000, seed=1):
    """Book dumps and price_change frames shaped like the live feed (1-2 assets per frame, the top
    of book unchanged), a PONG every 50 frames."""
    rng = random.Random(seed)
    toks = [str(10**20 + i * 7919) for i in range(n_tokens)]
    books = [json.dumps({"event_type": "book", "asset_id": t, "market": "0xm", "timestamp": "1700000000000",
                         "bids": [{"price": f"0.{40 + i:02d}", "size": "100"} for i in range(10)],
                         "asks": [{"price": f"0.{51 + i:02d}", "size": "100"} for i in range(10)], "hash": "h"})
             for t in toks]
    frames = []
    ts = int(time.time() * 1000)
    for k in range(n_frames):
        if k % 50 == 49:
            frames.append("PONG")
            continue
        m = rng.randrange(0, n_tokens // 2) * 2
        entries = []
        for t in (toks[m], toks[m + 1])[: rng.choice((1, 2))]:
            bid = rng.random() < 0.5
            p = f"0.{(40 if bid else 52) + rng.randrange(0, 8):02d}"
            entries.append({"asset_id": t, "price": p, "size": str(rng.randrange(1, 500)),
                            "side": "BUY" if bid else "SELL", "hash": "abc", "best_bid": "0.49", "best_ask": "0.51"})
        frames.append(json.dumps({"market": "0xm", "price_changes": entries, "timestamp": str(ts + k // 10),
                                  "event_type": "price_change"}))
    return toks, books, frames


def test_hot_path_micro_benchmark():
    """_process_frame + book update with lag, load and usability on: frames per second on a
    synthetic stream (a generous bound, so a slow test machine passes)."""
    toks, books, frames = synthetic_stream()
    store = OrderBookStore()
    store.add_listener(lambda t: None)
    feed = MarketFeed("wss://test", store, max_assets_per_connection=len(toks), max_feed_lag_ms=1e12,
                      monitor_loop=False)
    asyncio.run(feed.set_assets(toks))
    shard = feed._shards[0]
    shard.connected = True
    for b in books:
        feed._process_frame(shard, b)
    best = math.inf
    for _ in range(3):
        t0 = time.perf_counter()
        for f in frames:
            feed._process_frame(shard, f)
        best = min(best, time.perf_counter() - t0)
        shard.lag_cur = []
    per_frame_us = best / len(frames) * 1e6
    assert per_frame_us < 100.0, per_frame_us  # about 8-10 us on a typical development machine
    assert store.roll_load() == len(toks) and feed.stats()["handler_errors"] == 0


# every test above with the fake connection as it is and through the core's sockets (conftest)
pytestmark = pytest.mark.usefixtures("feed_sockets")
