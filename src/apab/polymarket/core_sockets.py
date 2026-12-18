"""The feed's sockets in the compiled core: ``CoreSockets``, the second implementation
of the seam :class:`apab.polymarket.ws.PythonSockets` describes.

The core's connection actors (``apab_core.Net``, ``rust/apab_core/src/net.rs``) do TLS, the
WebSocket protocol, the read and the receipt stamp on their own thread(s), without the
interpreter lock. Python keeps every decision of :class:`~apab.polymarket.ws.MarketFeed` (what
to open, the PING / PONG policy, lag, backoff, refusals, resyncs): the actors only report.

The drain. The loop watches the core's wake socket (``loop.add_reader``); one call
(:meth:`CoreSockets._drain`) takes everything the actors queued and handles it in queue order:
a message goes through ``MarketFeed._process_frame`` exactly as a message read by ``websockets``
does (the core's decoding and book update included), with the actor's receipt stamp. So, as seen
from the loop thread, the books change ONLY inside the drain (never while an evaluation, a tick
or any other Python code runs), per connection in the order of its socket and across
connections in the order the actors completed their messages (the queue's order). The
resyncs the drain's messages ask for are requested once at its end (one task).

Time and trust (``docs/observe_status.md`` lists the fields): the lag samples and the PONG
round trip are taken where the message is HANDLED (``_process_frame`` reads the wall clock and
the monotonic clock there), so with these sockets they include the loop's delay exactly as with
``websockets``; the frame wait (receipt -> handled) shows that delay directly (the receipt is
the actor's, prompt). In addition, the network part alone, exchange time -> actor receipt
(``net_lag_ms``) and PING sent -> PONG read by the actor (``pong_rtt_net_ms``), shown in the
status beside the handled-time figures, never in place of a recorded value.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
from collections import deque
from collections.abc import Callable
from typing import Any

log = logging.getLogger("apab.polymarket.ws")

SOCKETS_SETTINGS = ("python", "rust", "auto")
# The test setup only (tests/conftest.py, APAB_TEST_CORE_SOCKETS): what every setting means for the suite.
FORCE: str | None = None
MAX_QUEUE_FRAMES = 64  # per connection, between its actor and the loop (then the actor stops reading)
MAX_QUEUE_BYTES = 1 << 20  # ... and by bytes (a larger single message is still taken: any size)
# After a drain that handled something the next may wait this long (0: a drain per wake).
# Measured (feed_bench): 1 ms cut the process's CPU per frame by 10% at 3,971
# relationships but not at 9,405 (within the noise), added ~1 ms of frame wait at the median, and
# with a CPU-bound thread beside the loop (the convoy) raised the frame wait p99 from 11 ms to
# 666 ms (re-arming the reader needs the interpreter lock once more): off by default.
DRAIN_COALESCE_MS = 0.0
DRAIN_MAX = 50_000  # events per drain call (the rest at the next one, at once)
STATS_KEEP = 4096  # drains / network-lag samples kept for the status figures
FATAL_EXIT_CODE = 70
# An actor answers an open within its own 10 s limit (connected, refused or failed): no answer at
# all for this long means the I/O runtime is stuck, which is fatal (the process is restarted)
OPEN_ANSWER_S = 20.0  # the I/O runtime cannot go on: the process exits (the supervisor restarts it)

EV_CONNECTED, EV_FRAME, EV_REFUSED, EV_FAILED, EV_CLOSED, EV_LOG = range(6)

try:  # the compiled core is optional (and the connection actors need its version 0.2.0 or later)
    from apab_core import Net as _Net  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - depends on the build
    _Net = None


def core_sockets_available() -> bool:
    return _Net is not None


class CoreRefused(Exception):
    """The server answered the handshake with an HTTP status (``status_code``, as ``websockets``'
    ``InvalidStatus.response.status_code``: :func:`apab.polymarket.open_gate.refusal_status` reads it)."""

    def __init__(self, status: int):
        super().__init__(f"server rejected WebSocket connection: HTTP {status}")
        self.status_code = int(status)


class CoreOpenFailed(OSError):
    """The open failed before the connection was up (DNS, TCP, TLS, timeout, protocol)."""


class CoreConnectionLost(ConnectionError):
    """The connection ended other than by a clean close (the text says how)."""


def proxy_for(url: str) -> str | None:
    """The proxy ``websockets`` would use for ``url`` (from the environment / the system), or
    None. The core's sockets never use one: with a proxy they are not used (``auto``) or the
    start fails (``rust``)."""
    try:
        from websockets.proxy import get_proxy  # noqa: PLC0415
        from websockets.uri import parse_uri  # noqa: PLC0415

        return get_proxy(parse_uri(url))
    except Exception:
        return None


def _q(vals: list[float], p: float) -> float | None:
    return round(vals[min(len(vals) - 1, int(p * (len(vals) - 1) + 0.5))], 2) if vals else None


class CoreConnection:
    """One connection of the core's sockets, as ``MarketFeed`` sees it: ``send``, ``close``,
    ``receipts`` (the actor's receipt stamps, in the feed's wall units) and ``pump(feed, shard)``
    (register as the reader; returns when the connection ends cleanly, raises when it is lost)."""

    def __init__(self, owner: CoreSockets, cid: int, loop: asyncio.AbstractEventLoop):
        self.owner = owner
        self.id = cid
        self.receipts: deque[float | None] = deque()
        self.closed = False
        self._opened: asyncio.Future[None] = loop.create_future()
        self._done: asyncio.Future[tuple[Any, ...]] = loop.create_future()
        self._feed: Any = None
        self._shard: Any = None
        self._scale = 1.0
        self._backlog: list[tuple[str, float]] = []

    async def send(self, text: str) -> None:
        if self.closed or self._done.done():
            raise CoreConnectionLost("the connection is closed")
        if not self.owner._net.send(self.id, text):
            raise CoreConnectionLost("the connection has ended")

    async def close(self) -> None:
        """Start the closing handshake (code 1000); the actor completes it (at most 10 s) by itself."""
        if not self.closed:
            self.closed = True
            self._feed = self._shard = None
            self._backlog.clear()
            net = self.owner._net
            if net is not None:
                net.close(self.id, 1000, "")

    def _end(self, end: tuple[Any, ...]) -> None:
        if not self._done.done():
            self._done.set_result(end)

    async def pump(self, feed: Any, shard: Any) -> None:
        self._feed, self._shard = feed, shard
        self._scale = 1000.0 / float(getattr(feed, "_wall_scale", 1000.0) or 1000.0)
        try:
            while self._backlog:  # messages drained before the reader was registered
                backlog, self._backlog = self._backlog, []
                self.owner._offsets.clear()
                resync: set[str] = set()
                for text, rx in backlog:
                    r = self.owner._deliver(self, feed, shard, text, rx)
                    if r:
                        resync |= r
                if resync:
                    await feed._request_resync(resync)
            if not self._done.done():
                await self._done
            code_reason, error, exc = self._done.result()
            if exc is not None:
                raise exc
            if error is not None:
                raise CoreConnectionLost(error)
        finally:
            self._feed = self._shard = None


class CoreSockets:
    """The compiled core's connection actors for one process (``observe.core_sockets``).
    ``net_factory`` (tests): builds the ``Net``-like object (default ``apab_core.Net``);
    ``on_fatal(text)``: the I/O runtime cannot go on (default: log and exit the process with
    :data:`FATAL_EXIT_CODE`, so the supervisor restarts the worker)."""

    kind = "rust"

    def __init__(self, *, io_threads: int = 1, extra_root_der: bytes | None = None,
                 max_queue_frames: int = MAX_QUEUE_FRAMES, max_queue_bytes: int = MAX_QUEUE_BYTES,
                 net_factory: Callable[..., Any] | None = None, on_fatal: Callable[[str], None] | None = None,
                 setting: str | None = None, coalesce_ms: float = DRAIN_COALESCE_MS):
        if net_factory is None and _Net is None:
            raise RuntimeError("the compiled core's sockets need apab_core 0.2.0 or later (docs/core_build.md)")
        self.io_threads = max(1, min(4, int(io_threads)))
        self._extra_root = extra_root_der
        self._max_frames = int(max_queue_frames)
        self._max_bytes = int(max_queue_bytes)
        self._factory = net_factory or _Net
        self._on_fatal = on_fatal or _exit_fatal
        self.setting = setting
        # after a drain that handled something, wait this long before the next (0: at once): fewer,
        # larger drains under load, at the price of that much more frame wait
        self.coalesce_s = max(0.0, float(coalesce_ms)) / 1000.0
        self._paused = False
        self._net: Any = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._fd: int | None = None
        self._conns: dict[int, CoreConnection] = {}
        self._tasks: set[asyncio.Task[Any]] = set()
        self._drains: deque[tuple[int, float]] = deque(maxlen=STATS_KEEP)  # (events, ms)
        self._drain_max_ms = 0.0
        self._net_lag: deque[float] = deque(maxlen=STATS_KEEP)
        self._pong_net: dict[int, float] = {}
        self.frames_handled = 0
        # the feed's wall clock against the real one, read once per drain (a feed may run on its
        # own clock: tests, benches; with time.time the offset is ~0)
        self._offsets: dict[Any, float] = {}
        self.frames_dropped = 0  # messages of a connection already closed by the feed (not handled)
        from apab.observe.cpu_ledger import LEDGER  # noqa: PLC0415 - (apab.observe imports the feed)

        self._ledger = LEDGER  # each drain's whole time is the CPU ledger's ``frames`` section

    # ------------------------------------------------------------------ the seam
    def _ensure(self) -> Any:
        if self._net is None:
            loop = asyncio.get_running_loop()
            self._net = self._factory(io_threads=self.io_threads, extra_root_der=self._extra_root,
                                      max_queue_frames=self._max_frames, max_queue_bytes=self._max_bytes)
            self._loop = loop
            self._fd = int(self._net.wake_fd())
            loop.add_reader(self._fd, self._drain)
        return self._net

    async def connect(self, url: str) -> CoreConnection:
        net = self._ensure()
        assert self._loop is not None
        try:
            cid = int(net.open(url))
        except RuntimeError as exc:  # the I/O runtime is gone: this process cannot read the feed
            self._on_fatal(f"core sockets: cannot open a connection: {exc}")
            raise
        conn = CoreConnection(self, cid, self._loop)
        self._conns[cid] = conn
        try:  # (outer: a failed open must not leave this frame holding conn, below)
            try:
                await asyncio.wait_for(asyncio.shield(conn._opened), OPEN_ANSWER_S)
            except TimeoutError:
                # The limit ran on the LOOP's clock: a loop held that long (a stall at the start, a
                # reload) reaches it although the actor answered in time and its answer waits in the
                # queue. Take the queue first; only an open still unanswered after that is fatal.
                self._drain()
                if not conn._opened.done():
                    self._conns.pop(cid, None)
                    self._on_fatal(f"core sockets: the I/O runtime did not answer an open within {OPEN_ANSWER_S:g} s")
                    raise CoreOpenFailed("no answer from the I/O runtime") from None
                conn._opened.result()  # (raises the refusal / the failure the actor reported)
            except asyncio.CancelledError:
                self._conns.pop(cid, None)
                net.close(cid, 1000, "")
                raise
            except BaseException:
                self._conns.pop(cid, None)
                raise
        except BaseException:
            # The exception's traceback holds this frame, and the refusal / failure is also kept by
            # ``conn._opened``: conn -> future -> exception -> traceback -> this frame -> conn, a
            # cycle that kept every failed open's connection (the observer runs without full
            # garbage collections, apab.observe.stall). The frame lets go of conn.
            del conn
            raise
        return conn

    def info(self) -> dict[str, Any]:
        """The status's ``feed.core.sockets``."""
        out: dict[str, Any] = {"kind": self.kind, "io_threads": self.io_threads, "setting": self.setting}
        if self._net is not None:
            try:
                st = dict(self._net.stats())
            except Exception:
                st = {}
            for k in ("frames_read", "bytes_read", "queue_high_frames", "queue_high_bytes", "queued_frames",
                      "panics", "open"):
                out[k] = st.get(k)
        out["frames_handled"] = self.frames_handled
        out["frames_dropped"] = self.frames_dropped
        d = list(self._drains)
        n = sorted(x for x, _ in d)
        ms = sorted(y for _, y in d)
        out["drains"] = len(d)
        out["events_per_drain"] = {"p50": _q(n, 0.5), "p99": _q(n, 0.99)}
        out["drain_ms"] = {"p50": _q(ms, 0.5), "p99": _q(ms, 0.99), "max": round(self._drain_max_ms, 2)}
        lag = sorted(self._net_lag)
        out["net_lag_ms"] = {"p50": _q(lag, 0.5), "p99": _q(lag, 0.99), "max": _q(lag, 1.0), "n": len(lag)}
        pong = sorted(self._pong_net.values())
        out["pong_rtt_net_ms"] = {"median": _q(pong, 0.5), "max": _q(pong, 1.0)}
        return out

    async def aclose(self) -> None:
        """Stop the actors and the I/O threads (the feed's run has ended)."""
        net, self._net = self._net, None
        if net is None:
            return
        if self._loop is not None and self._fd is not None:
            with contextlib.suppress(Exception):
                self._loop.remove_reader(self._fd)
        for conn in list(self._conns.values()):
            conn.closed = True
            conn._end(((None, ""), "stopped", None))
            if not conn._opened.done():
                conn._opened.set_exception(CoreOpenFailed("stopped"))
                conn._opened.exception()  # (retrieved: nobody may await it any more)
        self._conns.clear()
        if getattr(net, "blocking_shutdown", True):  # (the real actors: joins the I/O threads, off the loop)
            await asyncio.to_thread(net.shutdown)
        else:
            net.shutdown()

    # ------------------------------------------------------------------ the drain
    def _drain(self) -> None:
        net = self._net
        if net is None:
            return
        t0 = time.perf_counter()
        handled0 = self.frames_handled
        try:
            events = net.drain(DRAIN_MAX)
        except Exception:
            log.exception("core sockets: the drain failed")
            return
        conns = self._conns
        resync: dict[Any, set[str]] = {}
        self._offsets.clear()
        for kind, cid, a, b in events:
            if kind == EV_FRAME:
                conn = conns.get(cid)
                if conn is None or conn.closed:
                    self.frames_dropped += 1
                    continue
                feed = conn._feed
                if feed is None:
                    conn._backlog.append((a, b))
                    continue
                r = self._deliver(conn, feed, conn._shard, a, b)
                if r:
                    got = resync.get(feed)
                    if got is None:
                        resync[feed] = set(r)
                    else:
                        got |= r
            elif kind == EV_CONNECTED:
                conn = conns.get(cid)
                if conn is not None and not conn._opened.done():
                    conn._opened.set_result(None)
            elif kind in (EV_REFUSED, EV_FAILED):
                conn = conns.pop(cid, None)
                if conn is not None and not conn._opened.done():
                    conn._opened.set_exception(CoreRefused(int(a)) if kind == EV_REFUSED else CoreOpenFailed(str(a)))
            elif kind == EV_CLOSED:
                conn = conns.pop(cid, None)
                if conn is None:
                    continue
                if not conn._opened.done():  # (an actor that panicked while it opened)
                    conn._opened.set_exception(CoreOpenFailed(str(b or "closed while opening")))
                conn._end((a, b, None))
            elif kind == EV_LOG:
                log.log(int(b or logging.WARNING), "%s", a)
        for feed, tokens in resync.items():
            task = asyncio.ensure_future(feed._request_resync(tokens))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
        spent = time.perf_counter() - t0
        self._ledger.add("frames", spent, self.frames_handled - handled0)
        ms = spent * 1000.0
        if events and self.coalesce_s > 0 and self._loop is not None and self._fd is not None and not self._paused:
            self._paused = True
            self._loop.remove_reader(self._fd)
            self._loop.call_later(self.coalesce_s, self._resume)
        if events:
            self._drains.append((len(events), ms))
            if ms > self._drain_max_ms:
                self._drain_max_ms = ms

    def _resume(self) -> None:
        self._paused = False
        if self._net is not None and self._loop is not None and self._fd is not None:
            self._loop.add_reader(self._fd, self._drain)

    def _deliver(self, conn: CoreConnection, feed: Any, shard: Any, text: str, rx_s: float) -> set[str] | None:
        """One message, handled as ``MarketFeed._read_loop`` handles one (the resyncs are returned)."""
        stamped = shard.rx is conn.receipts
        if stamped:  # the actor's wall-clock stamp in the feed's own wall units and clock
            off = self._offsets.get(feed)
            if off is None:
                off = self._offsets[feed] = feed._wall_fn() - time.time() * conn._scale
            conn.receipts.append(rx_s * conn._scale + off)
        lag = shard.lag_cur
        n0 = len(lag)
        pong = text == "PONG" and bool(shard.pings)
        try:
            r = feed._process_frame(shard, text)
        except Exception as exc:  # as an exception in the websockets read loop: the connection is lost
            conn._end(((None, ""), str(exc), exc))
            conn.closed = True
            self._conns.pop(conn.id, None)
            if self._net is not None:
                self._net.close(conn.id, 1011, "")
            return None
        self.frames_handled += 1
        if stamped:  # the network part alone (new information: the status, never a recorded value)
            cur = feed._wait_cur
            wait = cur[-1] if cur else 0.0
            if len(lag) > n0:
                put = self._net_lag.append
                for i in range(n0, len(lag)):
                    put(lag[i] - wait)
            if pong and shard.pong_rtt_ms is not None:
                self._pong_net[shard.index] = shard.pong_rtt_ms - wait
        return r


def _exit_fatal(text: str) -> None:  # pragma: no cover - ends the process
    log.critical("%s - the process exits (code %d) so that it is restarted", text, FATAL_EXIT_CODE)
    for h in logging.getLogger().handlers:
        with contextlib.suppress(Exception):
            h.flush()
    os._exit(FATAL_EXIT_CODE)


def make_sockets(setting: str, *, store: Any, url: str, io_threads: int = 1) -> Any:
    """The sockets ``observe.core_sockets`` asks for: ``"python"`` websockets on the loop (the
    default); ``"rust"`` the core's actors (RuntimeError when the store is not the compiled core,
    the core has no sockets or a proxy is configured for ``url``); ``"auto"`` the core's when all
    of that holds, else Python's with one log line saying why."""
    from apab.polymarket.ws import PythonSockets  # noqa: PLC0415

    choice = str(setting or "python").lower()
    if choice not in SOCKETS_SETTINGS:
        raise ValueError(f"observe.core_sockets must be one of {', '.join(SOCKETS_SETTINGS)}, not {setting!r}")
    forced = FORCE is not None and choice != FORCE
    if forced:  # (the test setup: the forced kind where it can run, else Python's, without failing)
        choice = "auto" if FORCE == "rust" else str(FORCE)
    if choice == "python":
        return PythonSockets()
    why = None
    if getattr(store, "process_frame", None) is None:
        why = "observe.core does not resolve to the compiled core (the book store is Python's)"
    elif _Net is None:
        why = "the compiled core has no sockets (apab_core 0.2.0 or later is needed)"
    else:
        proxy = proxy_for(url)
        if proxy is not None:
            why = f"a proxy is configured for {url} ({proxy}); the core's sockets never use one"
    if why is not None:
        if choice == "rust":
            raise RuntimeError(f"observe.core_sockets = \"rust\" but {why}; set observe.core_sockets = \"python\"")
        log.info("observe.core_sockets = auto: using Python's sockets: %s", why)
        return PythonSockets()
    return CoreSockets(io_threads=io_threads, setting=str(setting))


def sockets_info(feed: Any) -> dict[str, Any] | None:
    """``feed.core.sockets`` of the status (None without a feed)."""
    sockets = getattr(feed, "sockets", None)
    if sockets is None:
        return None
    try:
        return dict(sockets.info())
    except Exception:
        return {"kind": getattr(sockets, "kind", None)}
