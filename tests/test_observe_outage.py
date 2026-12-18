"""The internet goes away (router off, line down) for 10 minutes or 3 hours while the
laptop runs on. The real ``MarketFeed`` on a virtual clock with fake connections: every connection
fails, every new attempt fails at once (no DNS), then the network returns. Required: no growth with
the length of the outage, a stated ceiling on the wait between attempts (30 s), paced opens, every
book usable again within that ceiling plus the pacing; the supervisor never takes "no frames" for a
hang (it reads only the heartbeat); the status says "no network since ..." in plain words. No
network, no real sleep."""

from __future__ import annotations

import asyncio
import heapq
import json
import time

import pytest

from apab.polymarket.books import OrderBookStore
from apab.polymarket.ws import DEFAULT_BACKOFF_CAP_S, MarketFeed

T0_MS = 1_800_000_000_000


class Virtual:
    """A virtual clock: ``sleep`` waits for :meth:`run_until` to reach its time."""

    def __init__(self) -> None:
        self.t = 0.0
        self._heap: list[tuple[float, int, asyncio.Future]] = []
        self._n = 0

    def clock(self) -> float:
        return self.t

    def wall_ms(self) -> float:
        return T0_MS + self.t * 1000.0

    async def sleep(self, seconds: float) -> None:
        fut = asyncio.get_running_loop().create_future()
        heapq.heappush(self._heap, (self.t + max(0.0, float(seconds)), self._n, fut))
        self._n += 1
        await fut

    async def run_until(self, end: float) -> None:
        while True:
            for _ in range(30):  # let every ready task run to its next sleep
                await asyncio.sleep(0)
            if not self._heap or self._heap[0][0] > end:
                self.t = max(self.t, end)
                return
            t, _n, fut = heapq.heappop(self._heap)
            self.t = max(self.t, t)
            if not fut.done():
                fut.set_result(None)


class Net:
    def __init__(self, v: Virtual) -> None:
        self.v = v
        self.up = True
        self.attempts: list[float] = []
        self.opened: list[float] = []


class FakeConn:
    """A market-channel connection: the books of what it subscribes, PONG for PING; it fails as
    soon as the network is down."""

    def __init__(self, net: Net) -> None:
        self.net = net
        self.queue: list[str] = []
        self.closed = False

    async def send(self, text: str) -> None:
        if not self.net.up:
            raise ConnectionError("network is unreachable")
        if text == "PING":
            self.queue.append("PONG")
            return
        msg = json.loads(text)
        ts = str(int(self.net.v.wall_ms()))
        self.queue.append(json.dumps([{"event_type": "book", "asset_id": a, "market": "m", "timestamp": ts,
                                       "bids": [{"price": "0.40", "size": "10"}],
                                       "asks": [{"price": "0.60", "size": "10"}]}
                                      for a in msg.get("assets_ids", [])]))

    async def close(self) -> None:
        self.closed = True

    def __aiter__(self):
        return self

    async def __anext__(self) -> str:
        while True:
            if not self.net.up or self.closed:
                raise ConnectionError("connection reset")
            if self.queue:
                return self.queue.pop(0)
            await self.net.v.sleep(0.5)


def build(connections: int):
    v = Virtual()
    net = Net(v)

    async def connect(url: str):
        net.attempts.append(v.t)
        if not net.up:
            raise OSError("[Errno 8] nodename nor servname provided, or not known")  # DNS fails at once
        net.opened.append(v.t)
        return FakeConn(net)

    store = OrderBookStore(clock=v.clock, wall_ms=lambda: int(v.wall_ms()))
    feed = MarketFeed("wss://test", store, max_assets_per_connection=2, connect=connect, clock=v.clock,
                      sleep=v.sleep, wall_ms=v.wall_ms, rand=lambda: 1.0, monitor_loop=False, opens_per_s=10.0)
    tokens = [f"t{i}" for i in range(2 * connections)]
    return v, net, store, feed, tokens


def sizes(feed: MarketFeed, store: OrderBookStore) -> dict:
    """Everything that could grow with the length of an outage."""
    return {"shards": len(feed._shards), "forwarded": len(feed._forwarded), "resync": len(feed._last_resync),
            "pending": sum(len(s.pending) for s in feed._shards), "pings": sum(len(s.pings) for s in feed._shards),
            "lag_hist": sum(len(s.lag_hist) for s in feed._shards), "wait_hist": len(feed._wait_hist),
            "reasons": len(feed._reconnect_reasons), "books": len(store.tokens()),
            "tasks": len([t for t in asyncio.all_tasks() if not t.done()])}


def test_the_reconnect_wait_has_a_ceiling_of_30_s():
    feed = MarketFeed("wss://test", OrderBookStore(), rand=lambda: 1.0, monitor_loop=False)
    assert DEFAULT_BACKOFF_CAP_S == 30.0
    assert max(feed._backoff_s(n) for n in range(200)) == 30.0  # (jitter: 15-30 s at the ceiling)


@pytest.mark.parametrize("outage_s", [600.0, 3 * 3600.0], ids=["10-minutes", "3-hours"])
def test_an_internet_outage_is_waited_out_flat_and_everything_is_usable_soon_after(outage_s):
    connections = 120

    async def scenario() -> dict:
        v, net, store, feed, tokens = build(connections)
        await feed.set_assets(tokens)
        task = asyncio.create_task(feed.run())
        await v.run_until(60.0)
        assert all(s.connected for s in feed._shards) and all(store.usable(t) for t in tokens)
        net.up = False  # the router goes off: every connection fails, every attempt fails
        down_at = v.t
        await v.run_until(down_at + 300.0)
        assert not any(s.connected for s in feed._shards) and not any(store.usable(t) for t in tokens)
        early = sizes(feed, store)
        early_attempts = len(net.attempts)
        await v.run_until(down_at + outage_s)
        late = sizes(feed, store)
        rate = (len(net.attempts) - early_attempts) / ((outage_s - 300.0) / 3600.0) / connections
        net.up = True
        back = v.t
        usable_at = None
        while usable_at is None and v.t < back + 300.0:
            await v.run_until(v.t + 1.0)
            if all(store.usable(t) for t in tokens):
                usable_at = v.t
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return {"early": early, "late": late, "rate_per_h": rate, "back_s": None if usable_at is None
                else usable_at - back, "opened_after": sorted(t - back for t in net.opened if t >= back)}

    r = asyncio.run(scenario())
    assert r["late"] == r["early"], (r["early"], r["late"])  # nothing grows with the outage's length
    assert r["rate_per_h"] <= 3600.0 / 15.0 + 1  # at the ceiling: one attempt per 15-30 s per connection
    # back within the ceiling (30 s) + the pacing of 120 opens at 10/s (11 s) + the books (a second)
    assert r["back_s"] is not None and r["back_s"] <= DEFAULT_BACKOFF_CAP_S + (connections - 10) / 10.0 + 3.0, r
    opened = r["opened_after"]
    assert len(opened) == connections
    assert all(b - a >= 0.099 for a, b in zip(opened[10:], opened[11:], strict=False))  # paced: 10 a second


def test_the_supervisor_never_takes_no_frames_for_a_hang(tmp_path):
    """The hang rule reads only the observer's status heartbeat (written by its status job,
    whatever the network does): a fresh heartbeat with every connection down is not a hang."""
    import sys

    from apab.observe.status import write_json_atomic
    from apab.observe.supervisor import Supervisor

    obs = tmp_path / "observe"
    sup = Supervisor([sys.executable, "-c", "import time; time.sleep(30)"], obs, hang_timeout_s=0.5, poll_s=0.02,
                     stop_timeout_s=2.0)
    sup.acquire()
    try:
        sup.step()
        assert sup.child is not None
        end = time.monotonic() + 1.5
        while time.monotonic() < end:
            write_json_atomic(obs / "status.json", {"state": "running", "process": {
                "pid": sup.child.pid, "heartbeat_ms": int(time.time() * 1000)},
                "feed": {"stats": {"connections": 120, "connected": 0, "frames": 0}},
                "gaps": {"open": {"feed_down": {"since_ms": int(time.time() * 1000) - 3_600_000}}}})
            sup.step()
            time.sleep(0.05)
        assert sup.restart_count == 0 and sup.child is not None and sup.child.poll() is None
    finally:
        pid = sup.child.pid if sup.child is not None else None
        sup.shutdown()
        assert pid is None or sup.child is None or sup.child.poll() is not None


def test_status_says_no_network_since_in_plain_words(tmp_path):
    from apab.observe.status import assess, render

    now = T0_MS + 3_600_000
    doc = {"state": "running", "process": {"pid": 42, "heartbeat_ms": now - 500, "status_every_s": 5},
           "feed": {"stats": {"connections": 120, "connected": 0}},
           "gaps": {"open": {"feed_down": {"since_ms": T0_MS, "detail": {"connections": 120, "down": 120}}}}}
    lines = render(doc, assess(doc, now_ms=now, alive=lambda p: True), None, tmp_path)
    net = [x for x in lines if x.startswith("network:")]
    when = time.strftime("%H:%M", time.gmtime(T0_MS / 1000))
    assert net and f"NONE since {when} UTC" in net[0] and "every connection down" in net[0], lines
    doc["feed"]["stats"]["connected"] = 119
    doc["gaps"]["open"]["feed_down"]["detail"]["down"] = 1
    assert not [x for x in render(doc, assess(doc, now_ms=now, alive=lambda p: True), None, tmp_path)
                if x.startswith("network:")]
