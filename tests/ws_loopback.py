"""A scripted WebSocket server on the loopback, with TLS, for the tests of the core's connection
actors: one thread per accepted connection runs ``handler(peer)``, and ``peer`` writes the
protocol by hand (so a test can send fragmented messages, binary frames, invalid UTF-8, drop in
the middle of a frame, refuse the handshake with a status, or say nothing at all). No network
beyond 127.0.0.1."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import errno
import hashlib
import json
import socket
import ssl
import struct
import threading
import time
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

from apab.observe.feed_bench import make_ca_cert, pem_to_der

_GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class Peer:
    def __init__(self, sock: Any):
        self.sock = sock
        self.request = b""
        self.headers: dict[str, str] = {}
        self._buf = b""

    def _read_exact(self, n: int) -> bytes:
        while len(self._buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("eof")
            self._buf += chunk
        out, self._buf = self._buf[:n], self._buf[n:]
        return out

    def handshake(self, status: int = 101) -> None:
        while b"\r\n\r\n" not in self._buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("eof in handshake")
            self._buf += chunk
        head, self._buf = self._buf.split(b"\r\n\r\n", 1)
        self.request = head
        for line in head.split(b"\r\n")[1:]:
            k, _, v = line.decode().partition(":")
            self.headers[k.strip().lower()] = v.strip()
        if status != 101:
            self.sock.sendall(f"HTTP/1.1 {status} Refused\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".encode())
            return
        key = self.headers["sec-websocket-key"].encode()
        accept = base64.b64encode(hashlib.sha1(key + _GUID).digest()).decode()
        self.sock.sendall(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                           f"Sec-WebSocket-Accept: {accept}\r\n\r\n").encode())

    @staticmethod
    def frame(opcode: int, payload: bytes, fin: bool = True) -> bytes:
        b0 = (0x80 if fin else 0) | opcode
        n = len(payload)
        if n < 126:
            head = struct.pack("!BB", b0, n)
        elif n < 65536:
            head = struct.pack("!BBH", b0, 126, n)
        else:
            head = struct.pack("!BBQ", b0, 127, n)
        return head + payload

    def send_raw(self, data: bytes) -> None:
        self.sock.sendall(data)

    def send_text(self, text: str) -> None:
        self.sock.sendall(self.frame(1, text.encode()))

    def send_binary(self, data: bytes) -> None:
        self.sock.sendall(self.frame(2, data))

    def send_close(self, code: int, reason: str = "") -> None:
        self.sock.sendall(self.frame(8, struct.pack("!H", code) + reason.encode()))

    def recv(self) -> tuple[int, bytes]:
        """One client frame (unmasked payload): (opcode, payload)."""
        b0, b1 = self._read_exact(2)
        n = b1 & 0x7F
        if n == 126:
            (n,) = struct.unpack("!H", self._read_exact(2))
        elif n == 127:
            (n,) = struct.unpack("!Q", self._read_exact(8))
        mask = self._read_exact(4) if b1 & 0x80 else b"\0\0\0\0"
        data = bytearray(self._read_exact(n))
        for i in range(n):
            data[i] ^= mask[i % 4]
        return b0 & 0x0F, bytes(data)

    def recv_text(self) -> str:
        while True:
            op, data = self.recv()
            if op == 1:
                return data.decode()
            if op == 8:
                raise ConnectionError(f"close {data[:2].hex()}")

    def drop(self) -> None:
        """A FIN. Every error of a peer that has gone is swallowed (macOS: ``shutdown`` raises
        ENOTCONN once the peer has reset)."""
        with contextlib.suppress(OSError):
            self.sock.shutdown(socket.SHUT_RDWR)
        with contextlib.suppress(OSError):
            self.sock.close()

    def reset(self) -> None:
        """A RST (``SO_LINGER`` 0, then close). macOS's ``setsockopt`` raises EINVAL on a socket
        whose peer has gone: swallowed (the close then ends it as it can)."""
        with contextlib.suppress(OSError):
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        with contextlib.suppress(OSError):
            self.sock.close()

    def end(self, reset: bool) -> None:
        if reset:
            self.reset()
        else:
            self.drop()


def describe(exc: BaseException) -> str:
    """``Type[errno]: text`` (no traceback kept: a kept exception keeps its frames)."""
    no = getattr(exc, "errno", None)
    name = errno.errorcode.get(no, str(no)) if isinstance(no, int) else None
    return f"{type(exc).__name__}{f'[{name}]' if name else ''}: {exc}"


class LoopbackServer:
    """``handler(peer)`` per connection (in its thread); ``url``; ``ca_der`` (the extra root).

    No socket error kills the accept loop or leaves a handler thread half-way: every error of
    a server thread is counted in ``events`` (``where: Type[errno]: text``; ``where`` is
    ``accept``, ``thread``, ``tls``, ``handler`` or ``close``); ``errors`` keeps a handler's errors
    that are not of the network (a broken test handler)."""

    def __init__(self, directory: Path, handler: Callable[[Peer], None], *, tls: bool = True):
        self.handler = handler
        self.tls = tls
        self.ca, cert, key = make_ca_cert(directory)
        self.ca_der = pem_to_der(self.ca)
        self.ctx = None
        if tls:
            self.ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            self.ctx.load_cert_chain(str(cert), str(key))
        self.lsock = socket.socket()
        self.lsock.bind(("127.0.0.1", 0))
        self.lsock.listen(512)
        self.port = self.lsock.getsockname()[1]
        self.url = f"{'wss' if tls else 'ws'}://127.0.0.1:{self.port}/ws/market"
        self.errors: list[BaseException] = []
        self.events: Counter = Counter()
        self.accepted = 0
        self.peers: list[Peer] = []
        self._threads: list[threading.Thread] = []
        self._stop = False
        self._lock = threading.Lock()
        self._t = threading.Thread(target=self._accept, daemon=True)
        self._t.start()

    def client_context(self) -> ssl.SSLContext:
        return ssl.create_default_context(cafile=str(self.ca))

    def _event(self, where: str, exc: BaseException) -> None:
        with self._lock:
            self.events[f"{where}: {describe(exc)}"] += 1

    def accepting(self) -> bool:
        return self._t.is_alive()

    def _accept(self) -> None:
        while not self._stop:
            try:
                s, _ = self.lsock.accept()
            except OSError as exc:
                if self._stop or self.lsock.fileno() < 0:
                    return  # (closed: the end)
                self._event("accept", exc)  # ECONNABORTED (a peer reset before the accept), EMFILE...: go on
                time.sleep(0.01)
                continue
            self.accepted += 1
            try:
                t = threading.Thread(target=self._one, args=(s,), daemon=True)
                t.start()
            except BaseException as exc:  # (no thread: that connection is dropped, the loop goes on)
                self._event("thread", exc)
                with contextlib.suppress(OSError):
                    s.close()
                continue
            self._threads.append(t)

    def _one(self, s: Any) -> None:
        try:
            if self.ctx is not None:
                s = self.ctx.wrap_socket(s, server_side=True)
        except (OSError, ssl.SSLError) as exc:
            self._event("tls", exc)  # (a client that refused our certificate, or one that has gone)
            with contextlib.suppress(OSError):
                s.close()
            return
        peer = Peer(s)
        self.peers.append(peer)
        try:
            self.handler(peer)
        except (ConnectionError, OSError, ssl.SSLError) as exc:
            self._event("handler", exc)  # (the peer has gone: what a drop means)
        except BaseException as exc:  # pragma: no cover - a broken test handler
            self._event("handler", exc)
            self.errors.append(exc)
        finally:
            try:
                s.close()
            except OSError as exc:
                self._event("close", exc)

    def close(self) -> None:
        self._stop = True
        with contextlib.suppress(OSError):
            self.lsock.close()
        for p in list(self.peers):
            with contextlib.suppress(OSError):
                p.sock.close()
        for t in self._threads:
            t.join(5)


# --------------------------------------------- the churn of the leak test (tests/test_feed_l2.py)

BOOK = json.dumps([{"event_type": "book", "asset_id": "t1", "market": "m", "timestamp": "1700000000000",
                    "bids": [{"price": "0.40", "size": "10"}], "asks": [{"price": "0.60", "size": "10"}],
                    "hash": "h"}])


class Churn:
    """The leak test's handler (kept here so that any diagnostic script can drive the same
    server): sessions end three ways in turn - lost (the server drops it
    after three books), a failed open (dropped before the handshake), silent (the feed closes
    it) - and every other drop is a RST. While ``rest`` is set the next session is a healthy
    one, answering PINGs (``resting`` set), until ``rest`` is cleared."""

    def __init__(self) -> None:
        self.served = 0
        self.rest = threading.Event()
        self.resting = threading.Event()

    def __call__(self, peer: Peer) -> None:
        if self.rest.is_set():
            peer.handshake()
            peer.recv_text()  # the subscription
            while self.rest.is_set():
                if peer.recv_text() == "PING":
                    peer.send_text("PONG")
                    self.resting.set()
            self.resting.clear()
            peer.drop()  # lost (a FIN): the churn goes on
            return
        self.served += 1
        kind = self.served % 3
        reset = (self.served // 3) % 2 == 1
        if kind == 2:
            peer.end(reset)  # in the handshake: the open fails
            return
        peer.handshake()
        peer.recv_text()  # the subscription
        for _ in range(3):
            peer.send_text(BOOK)
        if kind == 1:
            peer.end(reset)  # lost: no close frame
            return
        while True:  # silent: the feed closes it (its close frame ends recv_text)
            peer.recv_text()


def client_side(objs: list) -> Counter:
    """Tracked objects of the client's libraries (the loopback server's threads and sockets live
    in this process too: left out). Cancelled timers are left out too: a cancelled timer holds
    nothing, but stays in the loop's heap until it falls due (websockets' 10 s open and close
    timeouts): their number is the churn of the last seconds, not a leak."""
    out: Counter = Counter()
    for o in objs:
        if type(o) is asyncio.TimerHandle and o.cancelled():  # (type(): a dead weak proxy raises on isinstance)
            continue  # (holds nothing: asyncio clears its callback; the loop's heap drops it when due)
        mod = getattr(type(o), "__module__", None)
        if isinstance(mod, str) and mod.startswith(("websockets", "asyncio", "_asyncio", "apab")):
            out[type(o).__qualname__] += 1
    return out
