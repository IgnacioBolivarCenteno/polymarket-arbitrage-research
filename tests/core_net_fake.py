"""A Python fake of the compiled core's connection actors (``apab_core.Net``) for the feed's
policy tests: it drives the tests' websockets-like fake connections (``async for`` frames,
``send``, ``close``) and reports what they do as the actors' scripted events, through a real
wake socket pair, so :class:`apab.polymarket.core_sockets.CoreSockets` (its drain, its dispatch,
its connections) runs exactly as with the real actors.

``wrap_feeds(monkeypatch)``: from then on every ``MarketFeed`` built with ``connect=`` (a fake)
gets ``CoreSockets`` over a ``FakeNet`` of that connect instead (tests/conftest.py uses it for the
``feed_sockets`` parameter and for ``APAB_TEST_CORE_SOCKETS=rust``).
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import socket
import time
from collections import deque
from typing import Any

from apab.polymarket import ws as ws_mod
from apab.polymarket.core_sockets import (
    EV_CLOSED,
    EV_CONNECTED,
    EV_FAILED,
    EV_FRAME,
    EV_LOG,
    EV_REFUSED,
    CoreSockets,
)
from apab.polymarket.open_gate import refusal_status


def _eager(coro: Any) -> asyncio.Future[Any]:
    """Run ``coro`` at once up to its first suspension (as the actors take a command at once)."""
    loop = asyncio.get_running_loop()
    try:
        return asyncio.Task(coro, loop=loop, eager_start=True)  # type: ignore[call-arg]
    except TypeError:  # Python < 3.12
        return asyncio.ensure_future(coro)


class FakeNet:
    blocking_shutdown = False

    def __init__(self, connect: Any, **_kw: Any):
        self._connect = connect
        self._r, self._w = socket.socketpair()
        self._r.setblocking(False)
        self._w.setblocking(False)
        self._queue: deque[tuple[Any, ...]] = deque()
        self._signalled = False
        self._actors: dict[int, asyncio.Task[None]] = {}
        self._conns: dict[int, Any] = {}
        self._next = 1
        self.frames_read = 0
        self.shut = False
        self.opened = 0

    def wake_fd(self) -> int:
        return self._r.fileno()

    def _push(self, ev: tuple[Any, ...]) -> None:
        self._queue.append(ev)
        if not self._signalled:
            self._signalled = True
            with contextlib.suppress(OSError):
                self._w.send(b"x")

    def open(self, url: str) -> int:
        if self.shut:
            raise RuntimeError("the I/O runtime is shut down")
        cid = self._next
        self._next += 1
        self.opened += 1
        self._actors[cid] = asyncio.ensure_future(self._actor(cid, url))
        return cid

    async def _actor(self, cid: int, url: str) -> None:
        try:
            c = self._connect(url)
            if inspect.isawaitable(c):
                c = await c
        except asyncio.CancelledError:
            self._push((EV_FAILED, cid, "closed while opening", None))
            raise
        except Exception as exc:
            st = refusal_status(exc)
            self._actors.pop(cid, None)
            self._push((EV_REFUSED, cid, st, None) if st is not None else (EV_FAILED, cid, str(exc), None))
            return
        self._conns[cid] = c
        self._push((EV_CONNECTED, cid, None, None))
        err: str | None = None
        try:
            async for raw in c:
                text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes | bytearray) else str(raw)
                self.frames_read += 1
                self._push((EV_FRAME, cid, text, time.time()))
        except asyncio.CancelledError:  # closed by the feed
            self._push((EV_CLOSED, cid, (1000, ""), None))
            raise
        except Exception as exc:
            err = str(exc)
        self._actors.pop(cid, None)
        self._conns.pop(cid, None)
        self._push((EV_CLOSED, cid, (1000 if err is None else None, ""), err))

    def send(self, cid: int, text: str) -> bool:
        c = self._conns.get(cid)
        if c is None:
            return False
        t = _eager(c.send(text))
        return not (t.done() and t.exception() is not None)

    def close(self, cid: int, code: int = 1000, reason: str = "") -> bool:
        actor = self._actors.pop(cid, None)
        c = self._conns.pop(cid, None)
        if c is not None:
            t = _eager(c.close())
            if t.done():
                t.exception()
        if actor is not None:
            actor.cancel()
        return actor is not None

    def _panic(self, cid: int) -> bool:
        actor = self._actors.pop(cid, None)
        if actor is None:
            return False
        self._conns.pop(cid, None)
        actor.cancel()
        self._push((EV_LOG, 0, f"core sockets: the actor of connection {cid} panicked: test panic requested", 40))
        self._push((EV_CLOSED, cid, (None, ""), "panic: test panic requested"))
        return True

    def drain(self, max: int = 1 << 20) -> list[tuple[Any, ...]]:  # noqa: A002 - Net's own name
        self._signalled = False
        try:
            while self._r.recv(256):
                pass
        except (BlockingIOError, OSError):
            pass
        out = []
        while self._queue and len(out) < max:
            out.append(self._queue.popleft())
        if self._queue:
            self._signalled = True
            self._w.send(b"x")
        return out

    def stats(self) -> dict[str, Any]:
        return {"io_threads": 1, "frames_read": self.frames_read, "bytes_read": 0, "queued_frames": len(self._queue),
                "queued_bytes": 0, "queue_high_frames": 0, "queue_high_bytes": 0, "panics": 0,
                "open": len(self._actors), "opened": self.opened, "ended": 0, "shut_down": self.shut}

    def shutdown(self) -> None:
        self.shut = True
        for t in self._actors.values():
            t.cancel()
        self._actors.clear()
        self._conns.clear()
        self._r.close()
        self._w.close()


def fake_core_sockets(connect: Any) -> CoreSockets:
    def fatal(text: str) -> None:
        raise AssertionError(text)

    # (no coalescing: the policy tests step the loop with sleep(0), not with real time)
    return CoreSockets(net_factory=lambda **kw: FakeNet(connect, **kw), on_fatal=fatal, setting="rust",
                       coalesce_ms=0.0)


def wrap_feeds(monkeypatch: Any) -> None:
    orig = ws_mod.MarketFeed.__init__

    def init(self: Any, url: str, store: Any, *a: Any, connect: Any = None, sockets: Any = None, **kw: Any) -> None:
        if sockets is None and connect is not None:
            sockets, connect = fake_core_sockets(connect), None
        orig(self, url, store, *a, connect=connect, sockets=sockets, **kw)

    monkeypatch.setattr(ws_mod.MarketFeed, "__init__", init)
