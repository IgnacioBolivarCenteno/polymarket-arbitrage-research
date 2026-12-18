"""Closed connections are freed; this process's own lateness recycles no socket; the archive
queue's size of a ``rest`` record; the memory guard's interval per worker.

No network: real sessions run against a WebSocket server on the loopback (tests/ws_loopback.py);
the lag policy runs on fake clocks.
"""

from __future__ import annotations

import asyncio
import errno
import gc
import json
import logging
import socket
import sys
import time
import weakref
from collections import Counter
from pathlib import Path

import pytest
from ws_loopback import Churn, LoopbackServer, client_side, describe

from apab.models import BookSnapshot, Level
from apab.polymarket import ws as ws_mod
from apab.polymarket.books import OrderBookStore
from apab.polymarket.ws import WS_CONNECT_OPTIONS, MarketFeed, PythonSockets

BOOK = json.dumps([{"event_type": "book", "asset_id": "t1", "market": "m", "timestamp": "1700000000000",
                    "bids": [{"price": "0.40", "size": "10"}], "asks": [{"price": "0.60", "size": "10"}],
                    "hash": "h"}])


# ------------------------------------------------------------------------------------- 1. the leak


async def test_the_receipt_hook_makes_no_cycle_and_is_removed_at_the_end():
    from websockets.asyncio.messages import Assembler

    class Transport:  # stands in for the SSL transport the Assembler pauses
        def __init__(self) -> None:
            self.buf = bytearray(256 * 1024)

        def pause_reading(self) -> None: ...

        def resume_reading(self) -> None: ...

    class Conn:
        pass

    def one() -> tuple[weakref.ref, weakref.ref, Conn]:
        t = Transport()
        c = Conn()
        c.recv_messages = Assembler(16, 4, pause=t.pause_reading, resume=t.resume_reading)
        stamps = ws_mod._stamp_receipts(c, time.time)
        assert stamps is not None and "put" in vars(c.recv_messages)
        assert ws_mod._stamp_receipts(c, time.time) is None  # hooked already: never a hook on a hook
        return weakref.ref(c.recv_messages), weakref.ref(t), c

    was = gc.isenabled()
    gc.disable()
    try:
        asm, transport, conn = one()
        del conn
        assert asm() is None and transport() is None  # freed by reference counting alone
        asm, transport, conn = one()
        ws_mod._release_conn(conn)
        assert "put" not in vars(conn.recv_messages)  # the Assembler's own put again
    finally:
        if was:
            gc.enable()


@pytest.fixture
def quiet_feed_log():
    """The feed's warnings not logged: pytest keeps every record it captures, and a record keeps
    its arguments (the exception that ended a session, its traceback and frames) alive."""
    lg = logging.getLogger("apab.polymarket")
    level = lg.level
    lg.setLevel(logging.ERROR)
    yield
    lg.setLevel(level)


_client_side = client_side  # (in ws_loopback: the diagnostic counts the same way)


@pytest.mark.parametrize("tls", [True, False], ids=["tls", "plain"])
async def test_every_closed_session_is_freed_without_a_full_collection(tmp_path: Path, monkeypatch, tls: bool,
                                                                       quiet_feed_log):
    """Sessions end three ways in turn: the server drops the connection (a lost connection, what a
    Wi-Fi wobble does), the server drops it during the handshake (a failed open), the feed closes
    it itself (silence past ``pong_timeout_s``, the same path as a lag recycle). Every other drop
    is a RESET (the peer's RST, ECONNRESET here; asyncio's transport is then aborted, not
    closed, and can keep a cycle of its own, as on macOS in the plain case, where the server's
    close with the request unread sends a RST). With the garbage collector off, every object of a
    closed session must be gone by reference counting alone.

    The objects are counted AT REST: the server then keeps one healthy session open (it
    answers the PINGs) and the feed makes no new one, and the count waits until the failed opens
    before it are released. Counted while the churn ran, the count also held whatever sessions were
    being made at that instant (an open in flight, a failed open of the last second): noise of a
    few objects, up to the bound on a loaded machine."""
    churn = Churn()  # (tests/ws_loopback.py: the diagnostic drives the same one)
    rest, resting = churn.rest, churn.resting

    srv = LoopbackServer(tmp_path, churn, tls=tls)
    ctx = srv.client_context() if tls else None
    opts = {k: v for k, v in WS_CONNECT_OPTIONS.items() if k != "proxy"}
    sessions: list[tuple[weakref.ref, ...]] = []
    stamps: list[weakref.ref] = []

    failed: Counter = Counter()  # each failed connect's error (a bare count would not say why)

    async def connect(url: str):
        import websockets

        try:
            conn = await websockets.connect(url, **opts, **({"ssl": ctx} if ctx is not None else {}))
        except Exception as exc:
            failed[describe(exc)] += 1
            raise
        refs = [weakref.ref(conn), weakref.ref(conn.protocol), weakref.ref(conn.recv_messages),
                weakref.ref(conn.transport)]
        ssl_proto = getattr(conn.transport, "_ssl_protocol", None)
        if ssl_proto is not None:
            refs.append(weakref.ref(ssl_proto))
            refs.append(weakref.ref(ssl_proto._transport))  # the TCP transport under the SSL layer
        sessions.append(tuple(refs))
        return conn

    real_stamp = ws_mod._stamp_receipts

    def stamp(conn, now):
        d = real_stamp(conn, now)
        if d is not None:
            stamps.append(weakref.ref(d))
        return d

    monkeypatch.setattr(ws_mod, "_stamp_receipts", stamp)
    feed = MarketFeed(srv.url, OrderBookStore(), sockets=PythonSockets(connect), monitor_loop=False,
                      rand=lambda: 0.0, backoff_base_s=0.0, backoff_cap_s=0.0, ping_interval_s=0.05,
                      pong_timeout_s=0.15, max_feed_lag_ms=100.0)
    await feed.set_assets(["t1"])
    task = asyncio.create_task(feed.run())
    gc.collect()
    was = gc.isenabled()
    gc.disable()
    counts: dict[int, Counter] = {}

    def why() -> str:
        return (f"reasons {feed.stats()['reconnects_by_reason']}; connects failed {dict(failed.most_common(5))};"
                f" server accepting {srv.accepting()}, events {dict(srv.events.most_common(8))}")

    try:
        deadline = time.monotonic() + 60
        for mark in (8, 32):
            while len(sessions) < mark + 1:
                assert time.monotonic() < deadline and not task.done(), why()
                await asyncio.sleep(0.005)
            rest.set()  # the churn comes to rest: one healthy session, no new one
            while not resting.is_set():
                assert time.monotonic() < deadline and not task.done(), why()
                await asyncio.sleep(0.005)
            n = len(sessions)
            await asyncio.sleep(ws_mod.RELEASE_FAILED_OPEN_S + 0.2)  # (a failed open is released 1 s after)
            counts[mark] = _client_side(gc.get_objects())
            assert len(sessions) == n and resting.is_set()  # (counted at rest)
            if mark == 8:
                rest.clear()
        closed = sessions[:-1]  # (the last one may still be open)
        alive = [sum(1 for s in closed if len(s) > i and s[i]() is not None) for i in range(6)]
        reasons = feed.stats()["reconnects_by_reason"]
        assert reasons.get("lost", 0) >= 5 and reasons.get("silent", 0) >= 5 and reasons.get("connect_failed", 0) >= 5
        # connection, protocol, Assembler, transport, SSL protocol, TCP transport under it: dead
        assert alive == [0, 0, 0, 0, 0, 0], alive
        assert len(stamps) >= 10 and sum(1 for r in stamps[:-1] if r() is not None) == 0  # shard.rx of each
        grew = counts[32].copy()
        grew.subtract(counts[8])
        grown = {k: v for k, v in grew.items() if v > 0}
        # 24 more sessions (8 failed opens): no type of the client's grows with them (a leak would
        # show as ClientProtocol, StreamReader, Assembler, transports, frames... one or more each);
        # at rest the two counts see the same live session: what differs is the ping timers'
        # handles of the instant (a few)
        assert sum(grown.values()) < 8, " ".join(f"{k}={v}" for k, v in sorted(grown.items()))
        # no transport left registered in the loop but the resting session's (on macOS a transport
        # whose constructor raised can stay there, and its fd then refuses every connect)
        live = [t for t in getattr(asyncio.get_running_loop(), "_transports", {}).values() if not t.is_closing()]
        assert len(live) <= 1, live
        assert srv.accepting() and not srv.errors, why()
    finally:
        if was:
            gc.enable()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        srv.close()


async def test_a_transport_whose_constructor_raised_leaves_no_trace(monkeypatch):
    """On macOS a server that RESETS right after the accept makes ``setsockopt(TCP_NODELAY)``
    raise EINVAL in the socket transport's constructor. Without the guard the half-made transport
    stays in ``loop._transports`` under its fd, held by its own cycle (no full collection), and
    once that fd is reused every connect fails with "File descriptor N is used by transport"
    (hundreds of failed connects in a row). Linux never raises there: the error is made here."""
    from asyncio import base_events

    MarketFeed("wss://test", OrderBookStore(), monitor_loop=False)  # (installs the guard)
    loop = asyncio.get_running_loop()
    ls = socket.socket()
    ls.bind(("127.0.0.1", 0))
    ls.listen(16)  # (no accept: the kernel completes the connects)
    port = ls.getsockname()[1]
    real = base_events._set_nodelay
    made: list[weakref.ref] = []
    socks: list[socket.socket] = []

    def nodelay(sock):
        mine = [t for t in list(loop._transports.values()) if getattr(t, "_sock", None) is sock]
        made.extend(weakref.ref(t) for t in mine)
        socks.append(sock)
        raise OSError(errno.EINVAL, "Invalid argument")

    was = gc.isenabled()
    gc.disable()
    try:
        monkeypatch.setattr(base_events, "_set_nodelay", nodelay)
        with pytest.raises(OSError) as err:
            await loop.create_connection(asyncio.Protocol, "127.0.0.1", port)
        assert err.value.errno == errno.EINVAL
        if not made:
            pytest.skip("this Python's socket transport sets TCP_NODELAY elsewhere")
        err.value.__traceback__ = None  # (the feed drops a failed open's tracebacks: _release_failed_open)
        del err
        assert made[0]() is None  # freed by reference counting alone (not kept by its cycle)
        assert socks[0].fileno() == -1  # its socket closed (not open until a full collection)
        assert all(getattr(t, "_sock", None) is not socks[0] for t in loop._transports.values())
        monkeypatch.setattr(base_events, "_set_nodelay", real)
        for _ in range(3):  # the fd is reused at once: the connects work (no RuntimeError, fd in use)
            transport, _ = await loop.create_connection(asyncio.Protocol, "127.0.0.1", port)
            transport.close()
            await asyncio.sleep(0)
    finally:
        if was:
            gc.enable()
        ls.close()


@pytest.mark.parametrize("tls", [True, False], ids=["tls", "plain"])
async def test_a_connect_whose_transport_could_not_be_made_keeps_nothing(tmp_path: Path, monkeypatch, tls: bool):
    """The same error made under ``websockets.connect`` (the feed's path): the connection it
    made for the transport (its protocol's parser holds it) and, over TLS, asyncio's SSL protocol
    and the transport it made for the application are freed by reference counting alone once
    the failed open is released (:func:`ws_mod._release_failed_open`)."""
    from asyncio import base_events

    import websockets

    MarketFeed("wss://test", OrderBookStore(), monitor_loop=False)  # (installs the guard)
    srv = LoopbackServer(tmp_path, lambda peer: None, tls=tls)
    opts = {k: v for k, v in WS_CONNECT_OPTIONS.items() if k != "proxy"}
    if tls:
        opts["ssl"] = srv.client_context()
    monkeypatch.setattr(ws_mod, "RELEASE_FAILED_OPEN_S", 0.0)
    calls = [0]

    def nodelay(sock):
        calls[0] += 1
        raise OSError(errno.EINVAL, "Invalid argument")

    async def fail_once() -> None:
        try:
            await websockets.connect(srv.url, **opts)
        except OSError as exc:
            assert exc.errno == errno.EINVAL
            ws_mod._release_failed_open(exc)
        else:  # pragma: no cover
            raise AssertionError("the connect did not fail")

    was = gc.isenabled()
    try:
        monkeypatch.setattr(base_events, "_set_nodelay", nodelay)
        await fail_once()  # (the first: whatever is made once per process)
        await asyncio.sleep(0.05)
        if not calls[0]:
            pytest.skip("this Python's socket transport sets TCP_NODELAY elsewhere")
        gc.collect()
        gc.disable()
        before = _client_side(gc.get_objects())
        for _ in range(6):
            await fail_once()
        await asyncio.sleep(0.05)
        grew = _client_side(gc.get_objects())
        grew.subtract(before)
        grown = {k: v for k, v in grew.items() if v > 0}
        assert calls[0] == 7
        assert sum(grown.values()) < 6, grown  # (not ClientProtocol, StreamReader... one each per open)
    finally:
        if was:
            gc.enable()
        srv.close()


async def test_a_failed_open_of_the_core_sockets_keeps_no_connection(monkeypatch, quiet_feed_log):
    from core_net_fake import fake_core_sockets

    from apab.polymarket import core_sockets as cs

    made: list[weakref.ref] = []
    orig = cs.CoreConnection.__init__

    def init(self, *a, **kw):
        orig(self, *a, **kw)
        made.append(weakref.ref(self))

    monkeypatch.setattr(cs.CoreConnection, "__init__", init)
    n = [0]

    class Conn:
        def __init__(self) -> None:
            self.left = 3

        async def send(self, text: str) -> None: ...

        async def close(self) -> None: ...

        def __aiter__(self):
            return self

        async def __anext__(self) -> str:
            await asyncio.sleep(0)
            if self.left == 0:
                raise ConnectionError("lost")
            self.left -= 1
            return BOOK

    async def connect(url: str):
        n[0] += 1
        if n[0] % 2 == 0:
            raise OSError("connect failed")
        return Conn()

    feed = MarketFeed("wss://test", OrderBookStore(), sockets=fake_core_sockets(connect), monitor_loop=False,
                      rand=lambda: 0.0, backoff_base_s=0.0, backoff_cap_s=0.0)
    await feed.set_assets(["t1"])
    task = asyncio.create_task(feed.run())
    gc.collect()
    was = gc.isenabled()
    gc.disable()
    try:
        deadline = time.monotonic() + 30
        while len(made) < 40:
            assert time.monotonic() < deadline and not task.done()
            await asyncio.sleep(0.002)
        await asyncio.sleep(0.05)
        assert sum(1 for r in made[:-2] if r() is not None) == 0  # (not every failed open's, 19 of 38)
    finally:
        if was:
            gc.enable()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


# ------------------------------------------------------------------- 2. local lateness, no recycle


class Clocks:
    def __init__(self) -> None:
        self.mono = 1000.0
        self.wall = 1_700_000_000_000.0

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.wall += seconds * 1000.0


def make(**kw):
    c = Clocks()
    store = OrderBookStore(clock=lambda: c.mono, wall_ms=lambda: int(c.wall))
    feed = MarketFeed("wss://test", store, clock=lambda: c.mono, wall_ms=lambda: c.wall, monitor_loop=False, **kw)
    asyncio.run(feed.set_assets(["Y", "N"]))
    shard = feed._shards[0]
    shard.connected = True
    store.set_group_up(shard, True)
    return c, store, feed, shard


def test_a_ping_overdue_timer_that_fired_late_marks_nothing_one_on_time_marks_as_before():
    c, store, feed, shard = make()
    sent = c.mono
    shard.pings.append(sent)
    c.advance(2.0)  # the loop was held 2 s: the timer (due 1.5 s after the PING) fires 0.5 s late
    feed._ping_overdue(shard, sent, time.monotonic() - 0.5)
    assert not shard.lagging and feed.stats()["ping_overdue_skipped"] == 1
    feed._ping_overdue(shard, sent, time.monotonic() - 0.2)  # within the margin (250 ms): on time
    assert shard.lagging and feed.stats()["ping_overdue_skipped"] == 1
    c2, _s, feed2, shard2 = make()
    shard2.pings.append(c2.mono)
    c2.advance(2.0)
    feed2._ping_overdue(shard2, shard2.pings[0])  # (no due: as before)
    assert shard2.lagging


async def test_the_drift_probe_sees_a_stall_of_the_loop():
    store = OrderBookStore()
    hold = asyncio.Event()

    async def connect(url: str):
        await hold.wait()  # never opens

    feed = MarketFeed("wss://test", store, connect=connect, max_feed_lag_ms=400.0)
    await feed.set_assets(["Y"])
    task = asyncio.create_task(feed.run())
    try:
        await asyncio.sleep(0.35)
        assert feed.stats()["loop_drift_ms"]["n"] >= 2 and feed.stats()["local_late_ms"] < 200.0
        time.sleep(0.5)  # the loop held half a second
        await asyncio.sleep(0.25)
        d = feed.stats()["loop_drift_ms"]
        assert d["max"] >= 400.0 and feed.stats()["local_late_ms"] >= 400.0
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert feed._drift_handle is None


class Silent:
    """A connection that never delivers anything (no PONG either): it lags from 1.5 s on."""

    def __init__(self) -> None:
        self.closed = False
        self.gate = asyncio.Event()

    async def send(self, text: str) -> None: ...

    async def close(self) -> None:
        self.closed = True
        self.gate.set()

    def __aiter__(self):
        return self

    async def __anext__(self):
        await self.gate.wait()
        raise StopAsyncIteration


async def _recycle_run(local_until: float | None, horizon: float) -> tuple[MarketFeed, float | None, bool]:
    """One silent socket; the loop late by 2 s (drift samples) every second until ``local_until``
    (seconds of the fake clock from the start; None: to the end). Returns the feed, when its first
    lag recycle happened (None: not within ``horizon``) and whether the socket lagged at the end."""
    c = Clocks()
    t0 = c.mono
    store = OrderBookStore(clock=lambda: c.mono)
    conns: list[Silent] = []
    feed: MarketFeed

    async def connect(url):
        conns.append(Silent())
        return conns[-1]

    async def sleep(s):  # the ping loop's second passes at once; the reconnect delay blocks
        if s == 1.0:
            c.advance(s)
            if local_until is None or c.mono - t0 < local_until:
                feed._note_drift(c.mono, 2000.0)
            else:
                feed._note_drift(c.mono, 3.0)
            await asyncio.sleep(0)
        else:
            await asyncio.Event().wait()

    feed = MarketFeed("wss://test", store, connect=connect, clock=lambda: c.mono, wall_ms=lambda: c.wall,
                      sleep=sleep, ping_interval_s=1.0, pong_timeout_s=1e9, max_feed_lag_ms=1500,
                      lag_recycle_s=20.0, lag_recover_s=5.0, monitor_loop=False)
    await feed.set_assets(["Y", "N"])
    task = asyncio.create_task(feed.run())
    at = None
    try:
        while c.mono - t0 < horizon:
            if conns and conns[0].closed:
                at = c.mono - t0
                break
            await asyncio.sleep(0)
        lagging = feed._shards[0].lagging and not feed.store.usable("Y")
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    return feed, at, lagging


async def test_while_this_process_is_late_a_lagging_socket_is_not_recycled():
    feed, at, lagging = await _recycle_run(local_until=None, horizon=60.0)
    st = feed.stats()
    assert at is None and st["lag_recycles"] == 0
    assert st["lag_recycles_local"] == 1  # counted once for the episode, not at every check
    assert lagging  # its books stay unusable: its samples are late


async def test_local_lateness_that_ends_with_the_socket_still_late_recycles_it_then():
    feed, at, _ = await _recycle_run(local_until=40.0, horizon=80.0)
    st = feed.stats()
    # due at ~22 s, kept while the loop was late, recycled once the loop was on time for 5 s
    assert at is not None and 45.0 <= at <= 47.5, at
    assert st["lag_recycles"] == 1 and st["lag_recycles_local"] == 1
    assert st["reconnects_by_reason"].get("lag") == 1


async def test_a_single_late_socket_with_the_loop_on_time_is_recycled_as_before():
    feed, at, _ = await _recycle_run(local_until=0.0, horizon=60.0)
    st = feed.stats()
    assert at is not None and 21.0 <= at <= 24.0, at  # lagging from ~2 s, + 20 s
    assert st["lag_recycles"] == 1 and st["lag_recycles_local"] == 0


# ------------------------------------------------------------------------- 3. archive, memory guard


def _deep_size(obj, seen: set[int]) -> int:
    if id(obj) in seen or obj is None or isinstance(obj, bool):
        return 0
    seen.add(id(obj))
    n = sys.getsizeof(obj)
    if isinstance(obj, tuple):
        n += sum(_deep_size(x, seen) for x in obj)
    elif isinstance(obj, (BookSnapshot, Level)):
        n += sum(_deep_size(getattr(obj, f), seen) for f in type(obj).__slots__ if hasattr(obj, f))
    return n


@pytest.mark.parametrize("levels", [0, 1, 10, 100])
def test_the_queue_counts_what_a_rest_record_really_holds(levels: int):
    from apab.observe.archive import _size_of

    def snap(seed: float) -> BookSnapshot:
        bids = tuple(Level(round(0.5 - i * 0.001 + seed, 6), 10.0 + i + seed) for i in range(levels))
        asks = tuple(Level(round(0.5 + i * 0.001 + seed, 6), 20.0 + i + seed) for i in range(levels))
        # (every field its own object, as a book parsed from a response: no constant shared by the two)
        return BookSnapshot(str(int(seed * 1e6)) + "1234567890" * 7, bids, asks, 1_700_000_000_123 + int(seed * 1e7),
                            12345.6 + seed, 0.001 + seed, 5.0 + seed, "a" * 40 + str(seed))

    payload = (snap(0.0), snap(0.0001), True)
    real = _deep_size(payload, set())
    counted = _size_of("rest", payload)
    assert 0.8 * real <= counted <= 1.25 * real, (counted, real)
    one = (snap(0.0), None, True)  # no book held before
    assert 0.8 * _deep_size(one, set()) <= _size_of("rest", one) <= 1.25 * _deep_size(one, set())
    assert counted > 2 * (160 + 32 * 2 * levels)  # the former count of one book, twice


def test_the_memory_guard_spaces_restarts_per_worker_with_a_short_gap_between_workers(caplog):
    from apab.observe.supervisor import RSS_RESTART_GAP_S, RssGuard

    g = RssGuard(500.0, 3600.0)
    assert RSS_RESTART_GAP_S == 300.0
    for hb in (1, 2, 3):
        g.observe(0, 900.0, 1000 * hb)
        g.observe(1, 900.0, 1000 * hb)
    assert g.due(0, 10.0) and g.due(1, 10.0)
    with caplog.at_level("WARNING", logger="apab.observe.supervisor"):
        g.restarted(1, 10.0, 3000, 900.0)
    assert g.last_over_s == 2.0 and "over the limit of 500 MB for 2 s" in caplog.text
    assert not g.due(0, 10.0 + 299.0)  # the other worker waits the gap ...
    assert g.due(0, 10.0 + 300.0)  # ... not an hour
    g.restarted(0, 310.0, 303000, 900.0)
    for hb in (4, 5, 6):  # worker 1's successor is fat again at once
        g.observe(1, 900.0, 1000 * hb)
    assert not g.due(1, 10.0 + 3599.0)  # not twice within its own interval
    assert g.due(1, 10.0 + 3600.0)
    sec = g.section()
    assert sec["gap_s"] == 300.0 and sec["min_interval_s"] == 3600.0 and sec["restarts"] == 2
    short = RssGuard(500.0, 60.0)  # an interval shorter than the gap: the gap is never longer
    for hb in (1, 2, 3):
        short.observe(0, 900.0, hb)
        short.observe(1, 900.0, hb)
    short.restarted(0, 0.0, 0, 900.0)
    assert short.due(1, 60.0) and short.section()["gap_s"] == 60.0
