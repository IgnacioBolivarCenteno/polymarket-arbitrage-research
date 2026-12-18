"""Paced lag recycles (``polymarket.feed_lag_recycle_min_gap_s``).

When most sockets of a process lag together (the line or the exchange is behind, not a socket),
closing them all within the same seconds cures nothing and asks for a snapshot of every book on a
line that is already late. With the gap set, one socket is recycled per gap, the one lagging
longest first; a socket that waits stays lagging (unusable) and is not recycled at all when it
recovers meanwhile. With 0 (the default) every socket is recycled at its own check.

No network: scripted connections on a virtual clock (every sleep of the feed waits on it).
"""

from __future__ import annotations

import asyncio
import heapq
import json

import pytest

from apab.polymarket.books import OrderBookStore
from apab.polymarket.ws import MarketFeed

T0 = 1000.0


class Sim:
    """Virtual time: ``sleep`` returns when ``run_until`` has moved the clock past its deadline."""

    def __init__(self) -> None:
        self.mono = T0
        self._heap: list[tuple[float, int, asyncio.Event]] = []
        self._seq = 0

    async def sleep(self, seconds: float) -> None:
        ev = asyncio.Event()
        self._seq += 1
        heapq.heappush(self._heap, (self.mono + max(0.0, seconds), self._seq, ev))
        await ev.wait()

    async def run_until(self, t: float) -> None:
        while self._heap and self._heap[0][0] <= t:
            due, _seq, ev = heapq.heappop(self._heap)
            self.mono = max(self.mono, due)
            ev.set()
            for _ in range(12):
                await asyncio.sleep(0)
        self.mono = max(self.mono, t)
        for _ in range(12):
            await asyncio.sleep(0)


class Conn:
    """Answers each PING at once unless its token is late now (``late``: token -> (from, until))."""

    def __init__(self, bed: Bed) -> None:
        self.bed = bed
        self.token: str | None = None
        self.queue: asyncio.Queue[str | None] = asyncio.Queue()
        self.owed = 0  # PINGs not answered while late

    async def send(self, text: str) -> None:
        if text != "PING":
            ids = json.loads(text).get("assets_ids") or []
            if self.token is None and ids:
                self.token = ids[0]
                self.bed.generation[self.token] = self.bed.generation.get(self.token, 0) + 1
                self.first = self.bed.generation[self.token] == 1
            return
        start, end = self.bed.late.get(self.token, (None, None)) if self.first else (None, None)
        now = self.bed.sim.mono
        if start is not None and start <= now and (end is None or now < end):
            self.owed += 1
            return
        for _ in range(self.owed + 1):  # the line is clear again: everything queued arrives, in order
            self.queue.put_nowait("PONG")
        self.owed = 0

    async def close(self) -> None:
        self.bed.closed.append((self.token, self.bed.sim.mono - T0))
        self.queue.put_nowait(None)

    def __aiter__(self) -> Conn:
        return self

    async def __anext__(self) -> str:
        msg = await self.queue.get()
        if msg is None:
            raise StopAsyncIteration
        return msg


class Bed:
    def __init__(self, n: int, late: dict[str, tuple[float, float | None]], **feed_kw) -> None:
        self.sim = Sim()
        self.late = {t: (T0 + a, None if b is None else T0 + b) for t, (a, b) in late.items()}
        self.generation: dict[str, int] = {}
        self.closed: list[tuple[str | None, float]] = []
        self.store = OrderBookStore(clock=lambda: self.sim.mono)
        self.feed = MarketFeed(
            "wss://test", self.store, connect=self._connect, clock=lambda: self.sim.mono,
            wall_ms=lambda: 1_700_000_000_000.0 + self.sim.mono * 1000.0, sleep=self.sim.sleep, rand=lambda: 0.0,
            max_assets_per_connection=1, ping_interval_s=1.0, pong_timeout_s=600.0, max_feed_lag_ms=1500,
            lag_recover_s=5.0, lag_recycle_s=20.0, opens_per_s=0, monitor_loop=False, **feed_kw)
        self.tokens = [f"t{i}" for i in range(n)]

    async def _connect(self, url: str) -> Conn:
        return Conn(self)

    async def run(self, seconds: float, during=None) -> dict:
        await self.feed.set_assets(self.tokens)
        task = asyncio.create_task(self.feed.run())
        try:
            for _ in range(50):
                await asyncio.sleep(0)
            if during is not None:
                await during(self)
            await self.sim.run_until(T0 + seconds)
            self._lag_closes = list(self.closed)  # (the cancel below closes the rest)
            self.lagging = [s.lagging for s in self.feed._shards]
            return self.feed.stats()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    def lag_closes(self) -> list[tuple[str | None, float]]:
        return self._lag_closes  # (only lag closes happen in these scripts before the end)


# five sockets going late at different moments: a PING unanswered for 2 checks makes the socket
# lagging 2 s after its line went quiet, and due for its recycle 20 s later
STAGGERED = {"t0": (6.5, None), "t1": (2.5, None), "t2": (4.5, None), "t3": (3.5, None), "t4": (5.5, None)}
BY_AGE = ["t1", "t3", "t2", "t4", "t0"]


async def test_without_the_gap_every_late_socket_is_recycled_at_its_own_check():
    bed = Bed(5, STAGGERED)
    stats = await bed.run(60.0)
    closes = bed.lag_closes()
    assert [t for t, _at in closes] == BY_AGE
    assert [at for _t, at in closes] == [25.0, 26.0, 27.0, 28.0, 29.0]  # each 20 s after it began to lag
    assert stats["lag_recycles"] == 5 and stats["reconnects_by_reason"] == {"lag": 5}
    assert stats["lag_recycles_postponed"] == 0 and stats["lag_recycles_spared"] == 0


async def test_of_sockets_late_together_one_goes_per_gap_the_oldest_first():
    bed = Bed(5, STAGGERED, lag_recycle_min_gap_s=5.0)
    stats = await bed.run(60.0)
    closes = bed.lag_closes()
    assert [t for t, _at in closes] == BY_AGE  # the one lagging longest first
    times = [at for _t, at in closes]
    assert times[0] == 25.0  # the first is recycled as without the gap
    assert times[1:] == [30.0, 35.0, 40.0, 45.0]  # then one per 5 s
    assert stats["lag_recycles"] == 5
    assert stats["lag_recycles_postponed"] == 4 and stats["lag_recycles_spared"] == 0


async def test_a_single_late_socket_among_healthy_ones_is_recycled_as_without_the_gap():
    at = {}
    for gap in (0.0, 2.0):
        bed = Bed(4, {"t2": (3.5, None)}, lag_recycle_min_gap_s=gap)
        stats = await bed.run(40.0)
        assert stats["lag_recycles"] == 1 and stats["lag_recycles_postponed"] == 0
        (at[gap],) = bed.lag_closes()
    assert at[0.0] == at[2.0] == ("t2", 26.0)


async def test_a_waiting_socket_that_recovers_is_not_recycled_and_is_counted():
    # t0 is recycled when due (25 s); t1 and t2 wait for the 30 s gap; t1's line clears at 30 s
    bed = Bed(3, {"t0": (2.5, None), "t1": (3.5, 30.0), "t2": (4.5, None)}, lag_recycle_min_gap_s=30.0)
    seen = {}

    async def during(b: Bed) -> None:
        await b.sim.run_until(T0 + 29.0)
        shards = {next(iter(s.assets)): s for s in b.feed._shards}
        seen["waiting"] = sorted(t for t, s in shards.items() if s.recycle_waiting)
        seen["unusable"] = [b.store.usable(t) for t in ("t1", "t2")]
        await b.sim.run_until(T0 + 40.0)
        seen["t1_lagging"] = shards["t1"].lagging

    stats = await bed.run(70.0, during)
    assert seen == {"waiting": ["t1", "t2"], "unusable": [False, False], "t1_lagging": False}
    assert bed.lag_closes() == [("t0", 25.0), ("t2", 55.0)]  # t1 never: it recovered while it waited
    assert stats["lag_recycles"] == 2
    assert stats["lag_recycles_postponed"] == 2 and stats["lag_recycles_spared"] == 1


async def test_the_hold_while_the_exchange_refuses_connections_comes_first():
    bed = Bed(3, {"t0": (2.5, None), "t1": (2.5, None), "t2": (2.5, None)}, lag_recycle_min_gap_s=5.0)

    async def during(b: Bed) -> None:
        b.feed._gate.refused(429, False)  # another connection was refused: nothing is closed to be reopened

    stats = await bed.run(40.0, during)
    assert bed.lag_closes() == [] and stats["lag_recycles"] == 0
    assert stats["refusal"]["recycles_held"] == 3
    assert stats["lag_recycles_postponed"] == 0  # the pacing was never asked
    assert bed.lagging == [True, True, True]  # late and kept: unusable as before


def test_a_waiting_socket_whose_checks_stopped_does_not_hold_the_others():
    store = OrderBookStore()
    feed = MarketFeed("wss://test", store, max_assets_per_connection=1, lag_recycle_min_gap_s=2.0, monitor_loop=False)
    asyncio.run(feed.set_assets(["a", "b"]))
    old, young = feed._shards
    for s, since in ((old, 100.0), (young, 101.0)):
        s.connected, s.lagging, s.lagging_since = True, True, since
    feed._last_lag_recycle = 120.0
    assert not feed._lag_turn(old, 121.0) and not feed._lag_turn(young, 121.0)  # within the gap: both wait
    assert feed._lag_turn(young, 122.5) is False  # the gap is over, but the older one is waiting too
    assert feed._lag_turn(old, 122.6) is True
    old.recycle_wait_at = 110.0  # ... unless its checks stopped (no check of it for 3 ping intervals)
    assert feed._lag_turn(young, 123.0) is True
    assert feed.stats()["lag_recycles_postponed"] == 2


def test_the_setting_is_off_by_default_and_reaches_the_feed():
    from apab.config import PolymarketSettings

    assert PolymarketSettings().feed_lag_recycle_min_gap_s == 0.0
    with pytest.raises(ValueError):
        PolymarketSettings(feed_lag_recycle_min_gap_s=-1.0)
    feed = MarketFeed("wss://test", OrderBookStore(), monitor_loop=False)
    assert feed._lag_min_gap_s == 0.0
