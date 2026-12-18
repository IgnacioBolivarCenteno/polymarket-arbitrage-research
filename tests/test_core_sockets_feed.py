"""MarketFeed with the compiled core's sockets (CoreSockets over the real actors) against a
scripted loopback TLS server: the subscription frames, text PING every second and PONG
answering it (the round trip measured where the PONG is handled), books applied in the drain
with the actor's receipt stamps, a 429 handshake as a refusal for the gate, a close by the
server and a silent server (the pong timeout is Python's) both reconnected by Python's policy,
the drain's statistics, and the settings (observe.core_sockets). Skipped without the core."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from pathlib import Path

import pytest
from ws_loopback import LoopbackServer, Peer

from apab.polymarket.books import OrderBookStore
from apab.polymarket.core_sockets import CoreSockets, make_sockets
from apab.polymarket.ws import MarketFeed, PythonSockets

apab_core = pytest.importorskip("apab_core")
if not hasattr(apab_core, "Net"):
    pytest.skip("apab_core without its sockets (0.2.0 or later)", allow_module_level=True)


def book(token: str, ts: int = 1) -> str:
    return json.dumps({"event_type": "book", "asset_id": token, "market": "m", "timestamp": str(ts),
                       "bids": [{"price": "0.40", "size": "10"}], "asks": [{"price": "0.60", "size": "5"}]})


class Script:
    """The server side: records what each connection received; answers PING with PONG."""

    def __init__(self, *, refuse_first: int = 0, close_after_s: float | None = None, silent: bool = False):
        self.received: list[list[str]] = []
        self.refuse_first = refuse_first
        self.close_after_s = close_after_s
        self.silent = silent
        self.stop = threading.Event()
        self.lock = threading.Lock()

    def __call__(self, peer: Peer) -> None:
        with self.lock:
            if self.refuse_first > 0:
                self.refuse_first -= 1
                peer.handshake(status=429)
                return
            got: list[str] = []
            self.received.append(got)
        peer.handshake()
        first = json.loads(peer.recv_text())
        got.append(json.dumps(first))
        for t in first.get("assets_ids", []):
            peer.send_text(book(t))
        peer.sock.settimeout(0.05)
        t0 = time.monotonic()
        while not self.stop.is_set():
            if self.close_after_s is not None and time.monotonic() - t0 > self.close_after_s:
                peer.send_close(1000, "bye")
                return
            try:
                text = peer.recv_text()
            except TimeoutError:
                continue
            got.append(text)
            if text == "PING" and not self.silent:
                peer.send_text("PONG")
            elif text.startswith("{") and json.loads(text).get("operation") == "subscribe":
                for t in json.loads(text)["assets_ids"]:
                    peer.send_text(book(t, 2))


@pytest.fixture
def server(tmp_path: Path):
    made: list[tuple[LoopbackServer, Script]] = []

    def make(script: Script) -> LoopbackServer:
        srv = LoopbackServer(tmp_path, script)
        made.append((srv, script))
        return srv

    yield make
    for srv, script in made:
        script.stop.set()
        srv.close()


def make_feed(srv: LoopbackServer, tmp_path: Path, **kw) -> tuple[MarketFeed, OrderBookStore, CoreSockets]:
    store = OrderBookStore()
    sockets = CoreSockets(extra_root_der=srv.ca_der, on_fatal=lambda t: (_ for _ in ()).throw(AssertionError(t)))
    feed = MarketFeed(srv.url, store, sockets=sockets, monitor_loop=False, rand=lambda: 0.0,
                      refusal_file=str(tmp_path / "refusal.json"), **kw)
    return feed, store, sockets


async def wait_for(cond, timeout: float = 10.0) -> None:
    end = time.monotonic() + timeout
    while not cond():
        if time.monotonic() > end:
            raise AssertionError("condition not reached")
        await asyncio.sleep(0.01)


async def test_subscription_ping_pong_books_and_receipts(server, tmp_path):
    script = Script()
    srv = server(script)
    feed, store, sockets = make_feed(srv, tmp_path)
    await feed.set_assets(["a", "b"])
    task = asyncio.create_task(feed.run())
    try:
        await wait_for(lambda: store.has_snapshot("a") and store.has_snapshot("b"))
        first = json.loads(script.received[0][0])
        assert first == {"type": "market", "assets_ids": ["a", "b"], "custom_feature_enabled": True}
        await feed.set_assets(["a", "b", "c"])
        await wait_for(lambda: store.has_snapshot("c"))
        assert {"operation": "subscribe", "assets_ids": ["c"], "custom_feature_enabled": True} in [
            json.loads(t) for t in script.received[0][1:] if t.startswith("{")]
        t0 = time.monotonic()
        await wait_for(lambda: script.received[0].count("PING") >= 2, timeout=5)
        assert 1.5 <= time.monotonic() - t0 + 1.0 <= 4.0  # one PING a second
        await wait_for(lambda: feed._shards[0].pong_rtt_ms is not None)
        assert 0 <= feed._shards[0].pong_rtt_ms < 1000
        st = feed.stats()
        assert st["connected"] == 1 and st["frames"] >= 4
        assert len(feed._wait_cur) + sum(h[3] for h in feed._wait_hist) >= 3  # the actor's stamps
        info = sockets.info()
        assert info["kind"] == "rust" and info["frames_read"] >= 4 and info["frames_handled"] >= 4
        assert info["drains"] >= 1 and info["drain_ms"]["max"] is not None
        assert info["pong_rtt_net_ms"]["max"] is not None
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert sockets._net is None  # the run's end stopped the actors


async def test_a_429_handshake_is_a_refusal_for_the_gate(server, tmp_path):
    srv = server(Script(refuse_first=1))
    feed, store, _ = make_feed(srv, tmp_path, refusal_wait_s=0.2, refusal_wait_max_s=0.2)
    await feed.set_assets(["a"])
    task = asyncio.create_task(feed.run())
    try:
        await wait_for(lambda: feed.stats()["reconnects_by_reason"].get("refused", 0) >= 1)
        assert feed.stats()["refusal"]["refused_here"] >= 1
        await wait_for(lambda: store.has_snapshot("a"), timeout=15)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_a_close_by_the_server_and_a_silent_server_are_reconnected_by_python(server, tmp_path):
    srv = server(Script(close_after_s=0.3))
    feed, store, _ = make_feed(srv, tmp_path, backoff_base_s=0.05)
    await feed.set_assets(["a"])
    task = asyncio.create_task(feed.run())
    try:
        await wait_for(lambda: feed.stats()["reconnects_by_reason"].get("closed", 0) >= 1)
        await wait_for(lambda: feed.stats()["reconnects"] >= 1)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    srv2 = server(Script(silent=True))
    feed, store, _ = make_feed(srv2, tmp_path, pong_timeout_s=1.2, ping_interval_s=0.3)
    await feed.set_assets(["a"])
    task = asyncio.create_task(feed.run())
    try:
        await wait_for(lambda: feed.stats()["reconnects_by_reason"].get("silent", 0) >= 1, timeout=10)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def test_the_setting(monkeypatch):
    from apab.polymarket import core_sockets
    from apab.polymarket.books_core import CoreBookStore, core_available

    monkeypatch.setattr(core_sockets, "FORCE", None)
    url = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    assert isinstance(make_sockets("python", store=OrderBookStore(), url=url), PythonSockets)
    with pytest.raises(RuntimeError, match="does not resolve to the compiled core"):
        make_sockets("rust", store=OrderBookStore(), url=url)
    assert isinstance(make_sockets("auto", store=OrderBookStore(), url=url), PythonSockets)
    with pytest.raises(ValueError):
        make_sockets("fast", store=OrderBookStore(), url=url)
    if not core_available():
        return
    monkeypatch.setattr(core_sockets, "proxy_for", lambda u: None)
    s = make_sockets("rust", store=CoreBookStore(), url=url, io_threads=2)
    assert isinstance(s, CoreSockets) and s.io_threads == 2 and s._net is None  # (no thread before the run)
    monkeypatch.setattr(core_sockets, "proxy_for", lambda u: "http://proxy.invalid:3128")
    with pytest.raises(RuntimeError, match="proxy"):
        make_sockets("rust", store=CoreBookStore(), url=url)
    assert isinstance(make_sockets("auto", store=CoreBookStore(), url=url), PythonSockets)


async def test_the_io_runtime_gone_is_fatal(server, tmp_path):
    srv = server(Script())
    seen: list[str] = []
    sockets = CoreSockets(extra_root_der=srv.ca_der, on_fatal=seen.append)
    net = sockets._ensure()
    net.shutdown()
    with pytest.raises(RuntimeError):
        await sockets.connect(srv.url)
    assert seen and "cannot open" in seen[0]
    await sockets.aclose()


async def test_an_io_runtime_that_never_answers_an_open_is_fatal(monkeypatch):
    from apab.polymarket import core_sockets

    class Stuck:
        def __init__(self, **kw):
            import socket

            self.r, self.w = socket.socketpair()

        def wake_fd(self):
            return self.r.fileno()

        def open(self, url):
            return 1

        def close(self, *a):
            return True

        def drain(self, max=0):  # noqa: A002
            return []

        def stats(self):
            return {}

        blocking_shutdown = False

        def shutdown(self):
            self.r.close()
            self.w.close()

    monkeypatch.setattr(core_sockets, "OPEN_ANSWER_S", 0.2)
    seen: list[str] = []
    sockets = CoreSockets(net_factory=Stuck, on_fatal=seen.append)
    with pytest.raises(core_sockets.CoreOpenFailed):
        await sockets.connect("wss://example.invalid/ws")
    assert seen and "did not answer" in seen[0]
    await sockets.aclose()


@pytest.mark.parametrize("answer", ["connected", "refused"])
async def test_an_open_answered_while_the_loop_was_held_is_not_fatal(monkeypatch, answer):
    """The answer limit runs on the loop's clock: a loop held longer than the limit reaches it with
    the actor's answer waiting in the queue (no wake handled yet). The queue is taken first."""
    import socket

    from apab.polymarket import core_sockets

    class Late:
        blocking_shutdown = False

        def __init__(self, **kw):
            self.r, self.w = socket.socketpair()
            self.events = [(core_sockets.EV_CONNECTED, 1, None, None) if answer == "connected"
                           else (core_sockets.EV_REFUSED, 1, 429, None)]

        def wake_fd(self):
            return self.r.fileno()

        def open(self, url):
            return 1  # (the answer is queued, the wake byte is never written: the loop "was held")

        def close(self, *a):
            return True

        def drain(self, max=0):  # noqa: A002
            out, self.events = self.events, []
            return out

        def stats(self):
            return {}

        def shutdown(self):
            self.r.close()
            self.w.close()

    monkeypatch.setattr(core_sockets, "OPEN_ANSWER_S", 0.2)
    seen: list[str] = []
    sockets = CoreSockets(net_factory=Late, on_fatal=seen.append)
    if answer == "connected":
        conn = await sockets.connect("wss://example.invalid/ws")
        assert conn.id == 1 and sockets._conns[1] is conn
    else:
        with pytest.raises(core_sockets.CoreRefused) as err:
            await sockets.connect("wss://example.invalid/ws")
        assert err.value.status_code == 429 and 1 not in sockets._conns
    assert seen == []
    await sockets.aclose()
