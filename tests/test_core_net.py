"""The compiled core's connection actors (``apab_core.Net``) against a scripted loopback TLS
server (tests/ws_loopback.py): every behaviour of ws.py's sockets proven live,
the bounded queue, close codes and reasons, bursts, large and fragmented messages, invalid
UTF-8, a silent server, the open timeout, TLS verification, a panicking actor, and 200 opens and
closes without a leaked thread, socket or file descriptor. Skipped without the core."""

from __future__ import annotations

import contextlib
import os
import select
import threading
import time
from pathlib import Path

import pytest
from ws_loopback import LoopbackServer, Peer

apab_core = pytest.importorskip("apab_core")
if not hasattr(apab_core, "Net"):
    pytest.skip("apab_core without its sockets (0.2.0 or later)", allow_module_level=True)

CONNECTED, FRAME, REFUSED, FAILED, CLOSED, LOG = range(6)


@pytest.fixture
def serve(tmp_path: Path):
    servers: list[LoopbackServer] = []

    def make(handler, **kw) -> LoopbackServer:
        s = LoopbackServer(tmp_path, handler, **kw)
        servers.append(s)
        return s

    yield make
    for s in servers:
        s.close()
        assert not s.errors, s.errors


def make_net(server: LoopbackServer | None = None, **kw):
    return apab_core.Net(extra_root_der=server.ca_der if server else None, **kw)


def collect(net, until, timeout: float = 10.0, events: list | None = None) -> list:
    """Drain ``net`` (waiting on its wake socket) until ``until(events)`` or the timeout."""
    events = [] if events is None else events
    end = time.monotonic() + timeout
    fd = net.wake_fd()
    while not until(events):
        left = end - time.monotonic()
        if left <= 0:
            raise AssertionError(f"not reached; events: {[e[:2] + (str(e[2])[:60],) for e in events][-10:]}")
        select.select([fd], [], [], min(left, 0.2))
        events.extend(net.drain())
    return events


def kinds(events, cid=None) -> list[int]:
    return [e[0] for e in events if cid is None or e[1] == cid]


def frames(events, cid=None) -> list[str]:
    return [e[2] for e in events if e[0] == FRAME and (cid is None or e[1] == cid)]


def closed(events, cid):
    return next((e for e in events if e[0] == CLOSED and e[1] == cid), None)


def has(kind, cid=None):
    return lambda ev: any(e[0] == kind and (cid is None or e[1] == cid) for e in ev)


def echo_handler(peer: Peer) -> None:
    """Answers the subscription, then every PING with PONG; echoes other text; ends on close."""
    peer.handshake()
    while True:
        op, data = peer.recv()
        if op == 8:
            peer.send_raw(Peer.frame(8, data[:2]))
            return
        if op == 1:
            t = data.decode()
            peer.send_text("PONG" if t == "PING" else "echo:" + t)


def test_open_send_ping_pong_frames_and_receipt_stamps(serve):
    srv = serve(echo_handler)
    net = make_net(srv)
    try:
        cid = net.open(srv.url)
        ev = collect(net, has(CONNECTED, cid))
        t0 = time.time()
        assert net.send(cid, '{"type":"market","assets_ids":["a"],"custom_feature_enabled":true}')
        assert net.send(cid, "PING")
        ev = collect(net, lambda e: len(frames(e)) >= 2, events=ev)
        assert frames(ev) == ['echo:{"type":"market","assets_ids":["a"],"custom_feature_enabled":true}', "PONG"]
        rx = [e[3] for e in ev if e[0] == FRAME]
        assert all(t0 - 1 <= r <= time.time() + 0.01 for r in rx) and rx == sorted(rx)
        # no permessage-deflate (no extension offered) and the URL's host and path
        peer = srv.peers[0]
        assert "sec-websocket-extensions" not in peer.headers
        assert peer.request.split(b"\r\n")[0] == b"GET /ws/market HTTP/1.1"
        st = net.stats()
        assert st["frames_read"] == 2 and st["io_threads"] == 1 and st["open"] == 1
        assert net.close(cid, 1000, "")
        ev = collect(net, has(CLOSED, cid), events=ev)
        assert closed(ev, cid)[3] is None  # our closing handshake: a clean end
        assert not net.send(cid, "late")
    finally:
        net.shutdown()


def test_handshake_refused_with_a_status_is_a_refusal_not_a_failure(serve):
    srv = serve(lambda p: p.handshake(status=429))
    net = make_net(srv)
    try:
        net.open(srv.url)
        ev = collect(net, lambda e: any(x[0] in (REFUSED, FAILED) for x in e))
        assert [(e[0], e[2]) for e in ev] == [(REFUSED, 429)]
    finally:
        net.shutdown()


@pytest.mark.parametrize("code, reason, error", [
    (1000, "bye", None), (1001, "going away", None),
    (1011, "boom", "received 1011 (boom)"), (4000, "", "received 4000 ()"),
])
def test_close_codes_and_reasons_of_the_server(serve, code, reason, error):
    def handler(peer: Peer) -> None:
        peer.handshake()
        peer.send_text("one")
        peer.send_close(code, reason)
        with contextlib.suppress(ConnectionError):
            peer.recv()  # the client's answer

    srv = serve(handler)
    net = make_net(srv)
    try:
        cid = net.open(srv.url)
        ev = collect(net, has(CLOSED, cid))
        assert frames(ev) == ["one"]
        e = closed(ev, cid)
        assert e[2] == (code, reason) and e[3] == error
    finally:
        net.shutdown()


@pytest.mark.parametrize("how", ["no close frame", "in the middle of a frame"])
def test_a_server_that_drops_the_connection(serve, how):
    def handler(peer: Peer) -> None:
        peer.handshake()
        peer.send_text("before")
        if how == "in the middle of a frame":
            peer.send_raw(Peer.frame(1, b"x" * 1000)[:500])
        peer.drop()

    srv = serve(handler)
    net = make_net(srv)
    try:
        cid = net.open(srv.url)
        ev = collect(net, has(CLOSED, cid))
        assert frames(ev) == ["before"]
        assert closed(ev, cid)[3]  # lost (an error text), never a clean end
    finally:
        net.shutdown()


def test_bursts_large_fragmented_binary_and_invalid_utf8(serve):
    big = "{" + "y" * (2 * 1024 * 1024) + "}"
    bad = b"ok \xff\xfe and \xe2\x82 cut \xf0\x9f\x98"

    def handler(peer: Peer) -> None:
        peer.handshake()
        peer.recv_text()
        for i in range(10_000):
            peer.send_text(f"m{i}")
        peer.send_text(big)
        # a fragmented message with a protocol ping between its fragments
        peer.send_raw(Peer.frame(1, b"frag-", fin=False) + Peer.frame(9, b"p") + Peer.frame(0, b"ment", fin=False)
                      + Peer.frame(0, b"ed", fin=True))
        peer.send_binary(bad)
        peer.send_text("last")
        op, data = peer.recv()  # the protocol pong the library answered
        assert (op, data) == (10, b"p")
        peer.recv()

    srv = serve(handler)
    net = make_net(srv)
    try:
        cid = net.open(srv.url)
        collect(net, has(CONNECTED, cid))
        net.send(cid, "go")
        ev = collect(net, lambda e: "last" in frames(e), timeout=60)
        got = frames(ev)
        assert got[:10_000] == [f"m{i}" for i in range(10_000)]
        assert got[10_000] == big
        assert got[10_001] == "frag-mented"
        assert got[10_002] == bad.decode("utf-8", errors="replace")  # as ws.py decodes bytes frames
        assert got[10_003] == "last"
    finally:
        net.shutdown()


def test_invalid_utf8_in_a_text_frame_loses_the_connection(serve):
    def handler(peer: Peer) -> None:
        peer.handshake()
        peer.send_raw(Peer.frame(1, b"bad \xff"))
        with contextlib.suppress(ConnectionError):
            peer.recv()

    srv = serve(handler)
    net = make_net(srv)
    try:
        cid = net.open(srv.url)
        ev = collect(net, has(CLOSED, cid))
        assert frames(ev) == [] and closed(ev, cid)[3]
    finally:
        net.shutdown()


def test_a_silent_server_is_only_reported_never_timed_out_by_the_actor(serve):
    hold = threading.Event()

    def handler(peer: Peer) -> None:
        peer.handshake()
        hold.wait(10)

    srv = serve(handler)
    net = make_net(srv)
    try:
        cid = net.open(srv.url)
        ev = collect(net, has(CONNECTED, cid))
        time.sleep(1.5)
        ev += net.drain()
        assert kinds(ev) == [CONNECTED]  # the pong timeout is Python's policy
        assert net.stats()["open"] == 1
    finally:
        hold.set()
        net.shutdown()


def test_the_open_times_out_after_10_s_when_the_handshake_is_not_answered(serve):
    hold = threading.Event()
    srv = serve(lambda p: hold.wait(20))
    net = make_net(srv)
    try:
        t0 = time.monotonic()
        cid = net.open(srv.url)
        ev = collect(net, has(FAILED, cid), timeout=15)
        assert 9.5 <= time.monotonic() - t0 <= 12.0
        assert "timed out" in ev[-1][2]
    finally:
        hold.set()
        net.shutdown()


@pytest.mark.parametrize("which", ["unknown issuer", "wrong host name"])
def test_tls_verification_is_always_on(serve, which):
    srv = serve(echo_handler)
    net = make_net(None if which == "unknown issuer" else srv)
    url = srv.url if which == "unknown issuer" else srv.url.replace("127.0.0.1", "localhost")
    try:
        cid = net.open(url)
        ev = collect(net, lambda e: any(x[0] in (CONNECTED, FAILED, REFUSED) for x in e))
        assert ev[0][0] == FAILED and "TLS" in ev[0][2] or "certificate" in ev[0][2].lower()
        del cid
    finally:
        net.shutdown()


def test_backpressure_the_actor_stops_reading_when_its_queue_is_full(serve):
    sent = [0]
    done = threading.Event()

    def handler(peer: Peer) -> None:
        peer.handshake()
        peer.recv_text()
        msg = "z" * 1000
        for _ in range(5000):
            peer.send_text(msg)
            sent[0] += 1
        done.set()
        peer.recv()

    srv = serve(handler)
    net = make_net(srv, max_queue_frames=64, max_queue_bytes=1 << 20)
    try:
        cid = net.open(srv.url)
        collect(net, has(CONNECTED, cid))
        net.send(cid, "go")
        time.sleep(1.5)  # the loop "stalls": nothing drained
        st = net.stats()
        assert st["queued_frames"] <= 64 and st["queue_high_frames"] <= 64
        assert not done.is_set() and sent[0] < 5000  # TCP pushed back on the server
        ev = collect(net, lambda e: len(frames(e)) >= 5000, timeout=30)
        assert len(frames(ev)) == 5000
        assert net.stats()["queue_high_frames"] <= 64
    finally:
        net.shutdown()


def test_a_panicking_actor_reports_its_connection_closed_and_logs_once(serve):
    hold = threading.Event()

    def handler(peer: Peer) -> None:
        peer.handshake()
        hold.wait(10)

    srv = serve(handler)
    net = make_net(srv)
    try:
        cid = net.open(srv.url)
        collect(net, has(CONNECTED, cid))
        assert net._panic(cid)
        ev = collect(net, has(CLOSED, cid))
        logs = [e for e in ev if e[0] == LOG]
        assert len(logs) == 1 and "panicked" in logs[0][2] and logs[0][3] == 40
        assert closed(ev, cid)[3].startswith("panic: test panic requested")
        # the I/O runtime goes on: a new connection works
        cid2 = net.open(srv.url)
        collect(net, has(CONNECTED, cid2))
        assert net.stats()["panics"] == 1
    finally:
        hold.set()
        net.shutdown()


def _threads() -> int:
    return len(os.listdir("/proc/self/task")) if os.path.isdir("/proc/self/task") else threading.active_count()


def _fds() -> int:
    return len(os.listdir("/proc/self/fd" if os.path.isdir("/proc/self/fd") else "/dev/fd"))


def test_200_opens_and_closes_leak_no_thread_socket_or_descriptor(serve):
    srv = serve(echo_handler)
    net = make_net(srv)
    try:
        # warm up (the runtime's threads exist from the first open)
        cid = net.open(srv.url)
        collect(net, has(CONNECTED, cid))
        net.close(cid)
        collect(net, has(CLOSED, cid))
        time.sleep(0.3)
        threads0, fds0 = _threads(), _fds()
        for _ in range(200):
            cid = net.open(srv.url)
            ev = collect(net, has(CONNECTED, cid))
            net.send(cid, "PING")
            ev = collect(net, lambda e: "PONG" in frames(e), events=ev)
            net.close(cid)
            collect(net, has(CLOSED, cid), events=ev)
        time.sleep(0.5)
        assert net.stats()["open"] == 0
        assert _fds() <= fds0 + 2, (fds0, _fds())
        assert _threads() <= threads0 + 2, (threads0, _threads())
    finally:
        net.shutdown()
    time.sleep(0.2)


def test_shutdown_stops_the_io_threads_and_refuses_new_opens(serve):
    srv = serve(echo_handler)
    before = _threads()
    net = make_net(srv, io_threads=2)
    cid = net.open(srv.url)
    collect(net, has(CONNECTED, cid))
    assert _threads() >= before + 2
    net.shutdown()
    assert net.stats()["shut_down"]
    with pytest.raises(RuntimeError):
        net.open(srv.url)
    time.sleep(0.3)
    assert _threads() <= before + 1


@pytest.mark.parametrize("io_threads", [1, 2])
def test_many_connections_at_once_lose_nothing_and_keep_each_order(serve, io_threads):
    """(Found a lost wake by the identity test: the drain must never miss an event pushed while it runs.)"""
    def handler(peer: Peer) -> None:
        peer.handshake()
        name = peer.recv_text()
        for i in range(3000):
            peer.send_text(f"{name}:{i}")
        peer.recv()

    srv = serve(handler)
    net = make_net(srv, io_threads=io_threads, max_queue_frames=16)
    try:
        ids = [net.open(srv.url) for _ in range(20)]
        ev = collect(net, lambda e: sum(1 for x in e if x[0] == CONNECTED) == 20)
        for n, cid in enumerate(ids):
            net.send(cid, f"c{n}")
        ev = collect(net, lambda e: len(frames(e)) >= 20 * 3000, timeout=60, events=ev)
        for n, cid in enumerate(ids):
            assert frames(ev, cid) == [f"c{n}:{i}" for i in range(3000)]
        assert net.stats()["queue_high_frames"] <= 20 * 16
    finally:
        net.shutdown()
