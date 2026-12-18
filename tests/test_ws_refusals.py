"""The exchange refuses connections (HTTP 429 to the WebSocket handshake).

The real ``MarketFeed`` on a virtual clock against fake servers that refuse: one with a ceiling on
SIMULTANEOUS connections (accepts N open at a time), one with a ceiling on opens per TIME WINDOW
(accepts N opens within W seconds). One process and K = 2 processes sharing the refusal file.
Every attempt over 30 simulated minutes is counted. No network, no real sleep."""

from __future__ import annotations

import asyncio
import heapq
import json
import logging
import time
from pathlib import Path

import pytest
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.http11 import Response

from apab.polymarket.books import OrderBookStore
from apab.polymarket.open_gate import OpenGate, refusal_status
from apab.polymarket.ws import MarketFeed
from apab.runtime.core import apply_rest_book

T0_MS = 1_800_000_000_000
SIM_S = 1800.0  # 30 minutes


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
                for _ in range(30):
                    await asyncio.sleep(0)
                return
            t, _n, fut = heapq.heappop(self._heap)
            self.t = max(self.t, t)
            if not fut.done():
                fut.set_result(None)


def http_429() -> InvalidStatus:
    """What ``websockets`` raises when the server answers the handshake with HTTP 429."""
    return InvalidStatus(Response(429, "Too Many Requests", Headers()))


class Server:
    """The exchange: ``kind`` "simultaneous" accepts while fewer than ``n`` connections are open;
    "window" accepts while fewer than ``n`` opens were accepted in the last ``window_s``."""

    def __init__(self, v: Virtual, kind: str, n: int, window_s: float = 60.0) -> None:
        self.v, self.kind, self.n, self.window_s = v, kind, n, window_s
        self.open = 0
        self.accepted: list[float] = []
        self.refused: list[float] = []
        self.attempts: list[float] = []

    def admit(self) -> bool:
        if self.kind == "simultaneous":
            return self.open < self.n
        return sum(1 for t in self.accepted if t > self.v.t - self.window_s) < self.n

    async def connect(self, url: str):
        self.attempts.append(self.v.t)
        if not self.admit():
            self.refused.append(self.v.t)
            raise http_429()
        self.accepted.append(self.v.t)
        self.open += 1
        return FakeConn(self)


class FakeConn:
    """A market-channel connection: a book per subscribed asset, PONG for PING; never drops."""

    def __init__(self, server: Server) -> None:
        self.server = server
        self.queue: list[str] = []
        self.closed = False
        self.ready = asyncio.Event()

    async def send(self, text: str) -> None:
        if text == "PING":
            self.queue.append("PONG")
        else:
            msg = json.loads(text)
            ts = str(int(self.server.v.wall_ms()))
            self.queue.append(json.dumps([{"event_type": "book", "asset_id": a, "market": "m", "timestamp": ts,
                                           "bids": [{"price": "0.40", "size": "10"}],
                                           "asks": [{"price": "0.60", "size": "10"}]}
                                          for a in msg.get("assets_ids", [])]))
        self.ready.set()

    async def close(self) -> None:
        if not self.closed:
            self.closed = True
            self.server.open -= 1
            self.ready.set()

    def __aiter__(self):
        return self

    async def __anext__(self) -> str:
        while True:
            if self.closed:
                raise ConnectionError("closed")
            if self.queue:
                return self.queue.pop(0)
            self.ready.clear()
            await self.ready.wait()


def make_feed(v: Virtual, server: Server, *, refusal_file: Path | None = None, slot=None, opens_per_s=10.0):
    store = OrderBookStore(clock=v.clock, wall_ms=lambda: int(v.wall_ms()))
    feed = MarketFeed("wss://test", store, max_assets_per_connection=2, connect=server.connect, clock=v.clock,
                      sleep=v.sleep, wall_ms=v.wall_ms, rand=lambda: 1.0, monitor_loop=False, opens_per_s=opens_per_s,
                      open_slot=slot, refusal_file=str(refusal_file) if refusal_file else None,
                      ping_interval_s=10.0, pong_timeout_s=60.0, max_feed_lag_ms=0)
    return store, feed


def simulate(kind: str, n: int, connections: int, k: int = 1, tmp: Path | None = None, sim_s: float = SIM_S,
             window_s: float = 60.0, inspect=None):
    """``k`` processes (feeds with open slots and one refusal file) carry ``connections`` in total."""

    async def scenario():
        v = Virtual()
        server = Server(v, kind, n, window_s)
        feeds = []
        for i in range(k):
            slot = (i, k) if k > 1 else None
            store, feed = make_feed(v, server, refusal_file=(tmp / "ws_refusal.json") if tmp else None, slot=slot,
                                    opens_per_s=10.0 / k)
            per = connections // k
            await feed.set_assets([f"w{i}t{j}" for j in range(2 * per)])
            feeds.append((store, feed))
        tasks = [asyncio.create_task(f.run()) for _s, f in feeds]
        await v.run_until(sim_s)
        out = {"server": server, "feeds": feeds, "stats": [f.stats() for _s, f in feeds],
               "connected": sum(f.stats()["connected"] for _s, f in feeds)}
        if inspect is not None:
            inspect(feeds)
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        return out

    return asyncio.run(scenario())


def tries_respect_the_waits(refused: list[float], first_wait: float = 60.0, cap: float = 900.0) -> None:
    """After the first refusal (and the opens already under way then), refused attempts are at
    least a wait apart: 60 s, doubling, at most 15 minutes."""
    tries = [t for t in refused if t > refused[0] + 1.0]
    gaps = [b - a for a, b in zip([refused[0], *tries], tries, strict=False)]
    expected = first_wait
    for g in gaps:
        assert g >= expected - 1e-6, (gaps, refused)
        expected = min(cap, expected * 2)


# ------------------------------------------------------------------------------------- classification


def test_a_refusal_is_told_from_a_network_failure():
    assert refusal_status(http_429()) == 429
    assert refusal_status(InvalidStatus(Response(503, "Service Unavailable", Headers()))) == 503
    assert refusal_status(Exception("server rejected WebSocket connection: HTTP 429")) == 429
    assert refusal_status(InvalidStatus(Response(301, "Moved", Headers()))) is None  # not a 4xx / 5xx answer
    for exc in (OSError("[Errno 8] nodename nor servname provided"), TimeoutError("timed out during opening handshake"),
                ConnectionResetError("reset"), ConnectionError("connection reset")):
        assert refusal_status(exc) is None


# ------------------------------------------------------------------------------------- one process


def test_simultaneous_ceiling_one_process_settles_at_one_try_per_15_minutes():
    r = simulate("simultaneous", n=80, connections=120)
    server = r["server"]
    assert r["connected"] == 80  # the connections that are up keep working
    assert len(server.refused) <= 6, server.refused  # (without the shared waits: thousands)
    tries_respect_the_waits(server.refused)
    late = [t for t in server.attempts if t > SIM_S - 900.0]
    assert len(late) <= 1  # at the ceiling: one attempt per 15 minutes
    st = r["stats"][0]
    assert st["refusal"]["state"] == "refused" and st["refusal"]["status"] == 429
    assert st["reconnects_by_reason"].get("refused") == len(server.refused)
    assert "connect_failed" not in st["reconnects_by_reason"]
    print(f"\n[F3] simultaneous, 1 process: {len(server.attempts)} attempts, {len(server.refused)} refused "
          f"in {SIM_S / 60:.0f} min; refused at {[round(t) for t in server.refused]}")


def test_window_ceiling_one_process_resumes_slower_and_opens_everything():
    r = simulate("window", n=40, connections=120, window_s=60.0)
    server = r["server"]
    assert r["connected"] == 120  # the first try succeeds, the slower pace stays under the window
    assert len(server.refused) <= 6, server.refused
    tries_respect_the_waits(server.refused)
    st = r["stats"][0]["refusal"]
    assert st["state"] in ("recovering", "open")
    print(f"\n[F3] window, 1 process: {len(server.attempts)} attempts, {len(server.refused)} refused; "
          f"refused at {[round(t) for t in server.refused]}; state {st['state']}")


def test_the_pace_recovers_after_the_stated_time_without_refusal():
    r = simulate("window", n=40, connections=60, window_s=60.0, sim_s=4 * 3600.0)
    assert r["connected"] == 60
    assert r["stats"][0]["refusal"]["state"] == "open"  # 10 -> 5 /s, then doubled back after 600 s each
    assert r["feeds"][0][1]._gate.phase() == ("open", 10.0)


# ------------------------------------------------------------------------------------- K = 2 processes


@pytest.mark.parametrize("kind,n", [("simultaneous", 80), ("window", 40)])
def test_two_processes_one_refusal_stops_both_and_they_try_once_per_wait_together(tmp_path, kind, n):
    r = simulate(kind, n=n, connections=120, k=2, tmp=tmp_path)
    server = r["server"]
    assert len(server.refused) <= 6, server.refused
    tries_respect_the_waits(server.refused)  # all processes together: one attempt per wait
    states = {s["refusal"]["state"] for s in r["stats"]}
    if kind == "simultaneous":
        assert r["connected"] == 80 and states == {"refused"}
        assert len([t for t in server.attempts if t > SIM_S - 900.0]) <= 1
    else:
        assert r["connected"] == 120 and states <= {"recovering", "open"}
    print(f"\n[F3] {kind}, K=2: {len(server.attempts)} attempts, {len(server.refused)} refused; "
          f"refused at {[round(t) for t in server.refused]}")


def test_a_process_started_while_refused_obeys_from_its_first_open(tmp_path):
    """Worker 1 restarts while worker 0's refusal holds: its first open waits for the try."""

    async def scenario():
        v = Virtual()
        server = Server(v, "simultaneous", 10)
        _s0, f0 = make_feed(v, server, refusal_file=tmp_path / "ws_refusal.json", slot=(0, 2), opens_per_s=5.0)
        await f0.set_assets([f"a{j}" for j in range(40)])  # 20 connections: 10 accepted, then refused
        t0 = asyncio.create_task(f0.run())
        await v.run_until(30.0)
        assert f0.stats()["refusal"]["state"] == "refused"
        n = len(server.attempts)
        _s1, f1 = make_feed(v, server, refusal_file=tmp_path / "ws_refusal.json", slot=(1, 2), opens_per_s=5.0)
        await f1.set_assets([f"b{j}" for j in range(10)])
        t1 = asyncio.create_task(f1.run())
        await v.run_until(55.0)  # before the first try (60 s after the refusal)
        assert len(server.attempts) == n  # the new process made no attempt
        assert f1.stats()["connected"] == 0 and f1.stats()["refusal"]["state"] == "refused"
        for t in (t0, t1):
            t.cancel()
        await asyncio.gather(t0, t1, return_exceptions=True)

    asyncio.run(scenario())


# ------------------------------------------------------------------------------------- what is claimed


def test_tokens_on_connections_never_opened_are_never_usable_even_with_a_rest_book():
    simulate("simultaneous", n=4, connections=10, sim_s=120.0, inspect=lambda feeds: check(*feeds[0]))


def check(store: OrderBookStore, feed: MarketFeed) -> None:
    up = [s for s in feed._shards if s.connected]
    down = [s for s in feed._shards if not s.connected]
    assert len(up) == 4 and len(down) == 6
    from apab.models import BookSnapshot, Level

    for s in down:
        for t in s.assets:
            assert store.get_fresh(t, 1e12) is None and not store.usable(t)
            apply_rest_book(store, BookSnapshot(token_id=t, bids=(Level(0.4, 10.0),), asks=(Level(0.6, 10.0),),
                                                exchange_ts_ms=T0_MS + 200_000))
            assert store.get_fresh(t, 1e12) is None and not store.usable(t)  # a REST copy is not observed
    assert all(store.usable(t) for s in up for t in s.assets)


# ------------------------------------------------------------------------------------- planned reconnects


async def test_a_lagging_connection_is_not_recycled_while_refused_and_stays_unusable():
    mono = [1000.0]

    class Conn:
        def __init__(self):
            self.closed = False

        async def send(self, text):
            pass

        async def close(self):
            self.closed = True

        def __aiter__(self):
            return self

        async def __anext__(self):
            await asyncio.Event().wait()  # never delivers: no PONG either (lagging from the 2nd second)
            raise StopAsyncIteration

    conns: list[Conn] = []

    async def connect(url):
        conns.append(Conn())
        return conns[-1]

    go = asyncio.Event()  # the clock stands until the refusal is in

    async def sleep(s):
        if s == 1.0:
            await go.wait()
            mono[0] += s
            await asyncio.sleep(0)
        else:
            await asyncio.Event().wait()

    store = OrderBookStore(clock=lambda: mono[0])
    feed = MarketFeed("wss://test", store, connect=connect, clock=lambda: mono[0], wall_ms=lambda: T0_MS + mono[0] * 1e3,
                      sleep=sleep, ping_interval_s=1.0, pong_timeout_s=30.0, max_feed_lag_ms=1500, lag_recycle_s=20.0,
                      monitor_loop=False)
    await feed.set_assets(["Y", "N"])
    task = asyncio.create_task(feed.run())
    try:
        for _ in range(50):
            await asyncio.sleep(0)
        assert conns and feed._shards[0].connected
        feed._gate.refused(429, False)  # another connection was refused
        go.set()
        for _ in range(3000):
            await asyncio.sleep(0)
            if mono[0] > 1000.0 + 27:
                break
        st = feed.stats()
        assert not conns[0].closed and st["lag_recycles"] == 0  # lagging > 20 s, kept
        assert st["refusal"]["recycles_held"] == 1
        assert feed._shards[0].lagging and not store.usable("Y")  # late: unusable as before
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def test_no_compaction_while_refused():
    async def scenario(refused: bool) -> int:
        store = OrderBookStore()
        feed = MarketFeed("wss://test", store, max_assets_per_connection=4, compact_below=0.5, monitor_loop=False)
        await feed.set_assets([f"t{i}" for i in range(12)])  # three connections of 4
        if refused:
            feed._gate.refused(429, False)
        await feed.set_assets(["t0", "t1", "t4", "t5", "t6", "t7", "t8"])  # the third keeps 1 of 4: below half
        return feed.stats()["compactions"]

    assert asyncio.run(scenario(False)) == 1
    assert asyncio.run(scenario(True)) == 0


# ------------------------------------------------------------------------------------- the gate itself


def test_one_log_line_per_change_of_state_not_per_attempt(caplog):
    caplog.set_level(logging.INFO, logger="apab.polymarket.ws")
    r = simulate("simultaneous", n=80, connections=120)
    lines = [x for x in caplog.records if x.name == "apab.polymarket.ws" and "refus" in x.getMessage()]
    events = [getattr(x, "event", None) for x in lines]
    refused = len(r["server"].refused)
    # the first refusal, then per try: "trying" + "still refuses"
    assert events.count("ws_refused") == 1 and events.count("ws_refusal_try") == refused - 1
    assert events.count("ws_refused_again") == refused - 1
    assert "40 of 120 connection(s)" not in " ".join(x.getMessage() for x in lines)  # counts are this process's
    assert any("80 of 120 connection(s) up here" in x.getMessage() for x in lines)
    per_attempt = [x for x in caplog.records if "connection failed" in x.getMessage()]
    assert per_attempt == []


def test_the_waits_are_wall_clock_time_through_a_sleep_or_a_reboot(tmp_path):
    """The shared record is in wall-clock time: a machine asleep (the monotonic clock stops) or
    rebooted (it restarts) waits the same real time; a clock set back makes the try due at once."""
    wall = [float(T0_MS)]
    g = OpenGate(10.0, path=tmp_path / "f.json", wall_ms=lambda: wall[0])
    g.refused(429, False)
    wall[0] += 30_000
    again = OpenGate(10.0, path=tmp_path / "f.json", wall_ms=lambda: wall[0])  # a new process (after a reboot)
    assert again.stops_opening() and again.snapshot()["next_try_ms"] == T0_MS + 60_000
    wall[0] -= 3_600_000  # the clock set back an hour: not a wait of an hour and more
    assert again._update(again._claim)


def test_the_shared_file_is_written_atomically_and_read_by_another_process(tmp_path):
    t = [0.0]
    a = OpenGate(10.0, path=tmp_path / "f.json", wall_ms=lambda: T0_MS + t[0] * 1e3)
    b = OpenGate(10.0, path=tmp_path / "f.json", wall_ms=lambda: T0_MS + t[0] * 1e3)
    a.refused(429, False)
    assert b.stops_opening() and b.snapshot()["next_try_ms"] == T0_MS + 60_000
    assert not list(tmp_path.glob(".*.tmp"))
    t[0] = 61.0
    assert b._update(b._claim) and not a._update(a._claim)  # one try per wait, whoever asks
    b.accepted(True)
    assert a.phase() == ("recovering", 5.0)
    t[0] = 61.0 + 600.0
    assert a.phase() == ("open", 10.0)


def test_status_words_are_plain():
    from apab.observe.status import assess, render

    now = T0_MS + 3_600_000
    doc = {"state": "running", "process": {"pid": 42, "heartbeat_ms": now - 500, "status_every_s": 5},
           "feed": {"stats": {"connections": 597, "connected": 458, "refusal": {
               "state": "refused", "since_ms": T0_MS, "next_try_ms": now + 240_000, "status": 429,
               "refusals": 7, "tries": 4, "wait_s": 480.0}}}}
    verdict = assess(doc, now_ms=now, alive=lambda p: True)
    assert verdict["exit_code"] == 0  # not a fault of the observer: it recovers by itself
    lines = render(doc, verdict, None, Path("."))
    ex = [x for x in lines if x.startswith("exchange:")]
    since = time.strftime("%H:%M", time.gmtime(T0_MS / 1000))
    nxt = time.strftime("%H:%M", time.gmtime((now + 240_000) / 1000))
    assert ex and (f"the exchange refuses new connections (HTTP 429) since {since} UTC; 458 of 597 connections up; "
                   f"next try {nxt} UTC") in ex[0], lines


def test_the_coordinator_shows_the_refusal_and_each_worker_its_share():
    from apab.observe.status import aggregate_workers, assess, render

    now = T0_MS + 3_600_000

    def doc(conns: int, up: int, here: int) -> dict:
        return {"state": "running", "process": {"pid": 7, "heartbeat_ms": now - 100},
                "feed": {"tokens_subscribed": 2 * conns, "tokens_usable": 2 * up, "stats": {
                    "connections": conns, "connected": up, "refusal": {
                        "state": "refused", "since_ms": T0_MS, "next_try_ms": now + 60_000, "status": 429,
                        "refusals": 3, "tries": 2, "wait_s": 240.0, "refused_here": here, "tries_here": 1,
                        "recycles_held": 0}}}}

    meta = {0: {"pid": 1, "alive": True, "state": "running", "restarts": 0},
            1: {"pid": 2, "alive": True, "state": "running", "restarts": 0}}
    agg = aggregate_workers({0: doc(150, 115, 2), 1: doc(150, 113, 1)}, meta, now_ms=now)
    ref = agg["feed"]["stats"]["refusal"]
    assert ref["state"] == "refused" and ref["refusals"] == 3 and ref["refused_here"] == 3 and ref["tries_here"] == 2
    assert agg["feed"]["stats"]["connected"] == 228 and agg["feed"]["stats"]["connections"] == 300
    assert [(w["refusal"], w["connected"], w["connections"]) for w in agg["workers"]] == [
        ("refused", 115, 150), ("refused", 113, 150)]
    status = {"state": "running", "process": {"pid": 9, "heartbeat_ms": now - 100, "status_every_s": 5}, **agg}
    for w in status["workers"]:
        w["heartbeat_age_s"] = 0.1
    lines = render(status, assess(status, now_ms=now, alive=lambda p: True), None, Path("."))
    assert any("228 of 300 connections up" in x for x in lines if x.startswith("exchange:"))
    (wl,) = [x for x in lines if x.startswith("workers:")]
    assert wl.count("REFUSED by the exchange") == 2 and "conn 115/150" in wl


# every test above with the fake connection as it is and through the core's sockets (conftest)
pytestmark = pytest.mark.usefixtures("feed_sockets")
