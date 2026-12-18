"""Polymarket CLOB WebSocket market-channel client (``wss://.../ws/market``).

``MarketFeed`` keeps an :class:`~apab.polymarket.books.OrderBookStore` current:

* Assets are sharded over several sockets (at most ``max_assets_per_connection`` each).
* Each socket sends ``{"type":"market","assets_ids":[...],"custom_feature_enabled":true}`` first,
  then ``{"operation":"subscribe"|"unsubscribe","assets_ids":[...]}`` for dynamic changes.
* Keepalive is the TEXT frame ``PING`` (server answers ``PONG``); a socket that shows no frame at
  all for ``pong_timeout_s`` is closed and reconnected with exponential backoff + jitter.
* Every frame, ``PONG`` included, marks all books of its socket alive in the store (in O(1): the
  socket's assets form a feed group of the store). On a quiet connection the PING/PONG round
  trip is therefore what keeps its books fresh, so the PING interval must stay well below the
  strategy's ``max_book_age_ms`` (default 1 s vs 3 s; the settings enforce
  ``ws_ping_interval_s * 1000 < max_book_age_ms``).
* ``book`` frames REPLACE a book; ``price_change`` entries set the NEW TOTAL size of one level and
  are routed by their own ``asset_id``. Anything that cannot be applied safely marks the book
  dirty (never guessed) and triggers a rate-limited unsubscribe+subscribe to get a fresh dump.
* Top-of-book check: each ``price_change`` frame carries every asset's ``best_bid``/``best_ask``.
  Polymarket splits one exchange event into several frames with the same timestamp, and each of
  them carries the top of book as it stands after the WHOLE batch, so a book can disagree with
  them until the batch's last frame. A book that disagrees therefore becomes *pending*
  (``OrderBookStore.mark_pending``: not fresh for anyone, like dirty, but no resync yet) and gets
  a deadline (``pending_timeout_s``). A later frame of that asset whose own values match clears
  it (and wakes its readers like a book update), a snapshot clears it, and the deadline passing
  without a match marks it dirty + resync. Deadlines are checked after each frame of the asset's
  connection, after the frame's own entries (a PONG arrives at least every ping interval); a book
  that is already dirty is marked again at once.
* On disconnect every token of that socket is marked down (dirty) in the store; the initial
  dump after reconnecting re-snapshots them.
* Lag (how late a socket's frames arrive): for every ``price_change`` and ``last_trade_price``
  (their ``timestamp`` is the send time; a ``book`` dump's is the book's last change, hours old),
  lag = receive wall ms - timestamp - clock offset (:mod:`apab.polymarket.feed_health`). A quiet
  socket shows no data frames, so the PING -> PONG round trip and the age of the oldest PING not
  answered yet count too: socket lag = max(data lag over ``lag_window_s``, last round trip, oldest
  unanswered PING). Above ``max_feed_lag_ms`` the socket is *lagging* at once (its books are not
  usable: ``OrderBookStore.set_group_lag``); it is usable again once no sample exceeded the limit
  for ``lag_recover_s``; lagging for ``lag_recycle_s`` closes and reopens it (fresh snapshots).
  With ``lag_recycle_min_gap_s`` > 0 those lag recycles are paced per feed (one per gap, the socket
  lagging longest first; one that recovers while it waits is not recycled): :meth:`MarketFeed._lag_turn`.
  The per-frame cost is a subtraction, a compare and a deque append; the window is evaluated in
  the ping loop (once a second per socket).
* Local lateness (L2): lag is measured where a frame is HANDLED, so a stall of this process's
  event loop makes every socket of it look late although the network is fine. The feed measures
  its own lateness: a timer every :data:`DRIFT_PERIOD_S` records how late it fires (the drift
  probe, ``loop_drift_ms``), and the frame wait below. When the worst of the two over the last
  ``lag_recover_s`` is at least half of ``max_feed_lag_ms`` the lateness is local
  (:meth:`MarketFeed._local_late_ms`): a socket due for a lag recycle is NOT recycled (counted once
  per episode, ``lag_recycles_local``) - reopening it cures nothing and re-snapshots its books -
  and it is recycled at a later check if it still lags once the loop has been on time
  for ``lag_recover_s`` (its late samples are then the network's). Its books stay unusable while
  its samples are late. A PING-overdue timer that itself fired more than a sixth of
  ``max_feed_lag_ms`` late proves nothing about the socket (its PONG may be waiting, unhandled,
  in this process): it marks nothing (``ping_overdue_skipped``); the next check decides.
* Frame wait (what THIS process adds, not the network): the receive time of every message is
  stamped where ``websockets`` takes it off the socket (:func:`_stamp_receipts`, its frame queue's
  ``put``, called from ``data_received``); wait = handled time - receive time. Lag above includes
  it (a book is as late as its frame is when applied); the load controller reads only the wait
  (:meth:`MarketFeed.frame_wait_ms`): a late network is not load. A connection without that queue
  (tests' fakes) has no stamps: no wait samples.
* Load: messages, entries and bytes per token (a frame's bytes split over its events, an event's
  over its entries) go to ``OrderBookStore.load_acc``; per socket frames and bytes. Rates are
  exponentially decayed, folded about once a second (:meth:`MarketFeed._roll`).
* Hygiene: connection opens are paced (token bucket, ``opens_per_s``), the soft open-files limit is
  raised at start, the ``websockets`` options we rely on are pinned (:func:`_default_connect`).
* Refusals: a handshake the server answers with an HTTP status (429 seen: too many connections from
  one address) is not a network failure. It stops the opening of every connection of every process
  of this machine (:mod:`apab.polymarket.open_gate`): no connection retries by itself, one try per
  wait (60 s doubling to 15 min), the pace halved once accepted again. While refused, nothing closes
  a working connection in order to reopen it (lag recycle, compaction); the connections that are
  up keep working, the others stay down (their books unusable, as for any connection down).

Facts and open questions: ``docs/research/websocket-feed.md``. The market channel is public;
no credentials pass through this module.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import itertools
import json
import logging
import math
import random
import time
import weakref
from collections import OrderedDict, deque
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Any

from apab.models import Side
from apab.polymarket.books import OrderBookStore
from apab.polymarket.feed_health import (
    FEED_BUCKET_S,
    ClockOffset,
    LoopMonitor,
    TokenBucket,
    raise_nofile_limit,
    sample_server_clock,
)
from apab.polymarket.open_gate import (
    DEFAULT_REFUSAL_RECOVER_S,
    DEFAULT_REFUSAL_WAIT_MAX_S,
    DEFAULT_REFUSAL_WAIT_S,
    OpenGate,
    refusal_status,
)

log = logging.getLogger(__name__)

SleepFn = Callable[[float], Awaitable[None]]

PING_TEXT = "PING"
PONG_REPLY = "PONG"  # the server's keepalive answer (not archived)
_BENIGN_TEXT = frozenset({PONG_REPLY, "NO NEW ASSETS"})
_TOP_TOLERANCE = 1e-9
_INF = math.inf
_isfinite = math.isfinite
_FORWARD_ANY = frozenset({"new_market", "market_resolved"})  # not tied to one subscribed asset
_FORWARD_PER_ASSET = frozenset({"last_trade_price", "best_bid_ask"})
_SIDES: dict[Any, Side] = {"BUY": Side.BUY, "SELL": Side.SELL}
_DEDUP_CAPACITY = 2048

DEFAULT_RESYNC_INTERVAL_S = 5.0
# How long a book whose top of book disagreed with a frame may wait for the rest of its exchange
# batch before it is marked dirty and resynced. In a 60 s capture of 1,322 assets (67,241
# frames), 10,856 of 92,428 asset batches (same asset, same exchange timestamp) were split over
# 2-9 frames; the receive-time gap from a batch's first to its last frame was 0 ms (median),
# 10 ms (p99), 74 ms (p99.9) and 159 ms (max). 0.5 s covers the maximum 3x over, leaving room for
# network jitter and event-loop stalls on a slower machine; a real gap costs only 0.5 s more
# before the resync, and the book is unusable meanwhile either way.
DEFAULT_PENDING_TIMEOUT_S = 0.5
# The docs suggest a PING every 10 s and the SDKs use 5-10 s, but those only keep the socket
# open; here each PONG also renews the books of a quiet connection, which must happen well
# within max_book_age_ms (default 3 s). VERIFY-LIVE: the server tolerates a PING per second.
DEFAULT_PING_INTERVAL_S = 1.0
DEFAULT_PONG_TIMEOUT_S = 30.0
DEFAULT_BACKOFF_BASE_S = 1.0
DEFAULT_BACKOFF_CAP_S = 30.0
DEFAULT_MAX_FEED_LAG_MS = 1500.0
DEFAULT_LAG_RECOVER_S = 5.0
DEFAULT_LAG_RECYCLE_S = 20.0
DEFAULT_LAG_WINDOW_S = 3.0
DEFAULT_OPENS_PER_S = 10.0
DEFAULT_CLOCK_INTERVAL_S = 600.0
ROLL_S = 1.0  # load folding / rates / clock buckets, at most this often
WAIT_WINDOW_S = 60.0  # per-second frame-wait figures kept this long (stats)
WAIT_SIGNAL_S = 5.0  # the controller's frame wait: median of the per-second p95 over this long
DRIFT_PERIOD_S = 0.1  # the loop-drift probe: a timer this often, how late it fires (MarketFeed._drift_tick)


# ---------------------------------------------------------------------------------------------
# Parsing helpers (pure)
# ---------------------------------------------------------------------------------------------


def parse_frame(text: str) -> list[dict]:
    """Decode one WebSocket text frame into a list of event objects.

    A JSON object gives ``[obj]``; a JSON array gives its dict elements; plain text such as
    ``PONG`` / ``NO NEW ASSETS`` or anything that is not JSON gives ``[]`` (the caller still
    counts the frame as a sign of life).
    """
    if not isinstance(text, str):
        return []
    s = text if text[:1] in ("[", "{") else text.strip()  # frames rarely start with blanks: no copy
    if not s or s[0] not in "[{":
        return []
    try:
        data = json.loads(s)
    except ValueError:
        return []
    if isinstance(data, dict):
        return [data]
    if isinstance(data, list):
        return [e for e in data if isinstance(e, dict)]
    return []


def _num(value: Any) -> float | None:
    """Parse a numeric string/number (``"0.48"``, ``".48"``, ``5``) to a finite float, else None.

    Blank strings, booleans and non-finite values are None - never 0. A string ``float`` accepts
    gives exactly ``float(Decimal(s))`` (both are the correctly rounded value of its digits), so
    it is parsed by ``float`` directly (the feed's hot path); the few spellings only ``Decimal``
    accepts (e.g. ``"1__0"``) still go through ``Decimal``.
    """
    if type(value) is str:
        try:
            f = float(value)  # surrounding blanks are ignored, as Decimal(value.strip()) did
        except ValueError:
            pass  # not float syntax: Decimal decides, below
        else:
            return f if _isfinite(f) else None
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        f = float(value)
        return f if math.isfinite(f) else None
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        f = float(Decimal(value.strip()))
    except (InvalidOperation, ValueError):
        return None
    return f if math.isfinite(f) else None


def _ms(value: Any) -> int | None:
    """Epoch-millisecond timestamp (sent as a string) or None."""
    f = _num(value)
    if f is None or f < 0:
        return None
    return int(f)


def _levels(raw: Any) -> list[tuple[float, float]] | None:
    """Parse a snapshot side ``[{"price": "0.48", "size": "30"}, ...]``; None if malformed.

    Zero sizes are kept here (the store drops them); a level with a missing/invalid price or size
    makes the whole side malformed so the snapshot is not half-applied.
    """
    if not isinstance(raw, list):
        return None
    out: list[tuple[float, float]] = []
    for lv in raw:
        if isinstance(lv, dict):
            price, size = _num(lv.get("price")), _num(lv.get("size"))
        elif isinstance(lv, list | tuple) and len(lv) == 2:
            price, size = _num(lv[0]), _num(lv[1])
        else:
            return None
        if price is None or size is None or size < 0:
            return None
        out.append((price, size))
    return out


def _positive(value: Any) -> float | None:
    f = _num(value)
    return f if f is not None and f > 0 else None


def _top_mismatch(local: float | None, raw: Any, *, bid: bool) -> str | None:
    """Compare the server's ``best_bid``/``best_ask`` with the local top of book (``local``: the
    best bid / ask price, None for an empty side).

    Returns a reason string on mismatch, None when consistent or when no value was given.
    """
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return None  # absent values are serialised as "" - nothing to check
    name = "best_bid" if bid else "best_ask"
    server = _num(raw)
    if server is None:
        return f"unparseable {name} {raw!r}"
    # VERIFY-LIVE: an empty side has been observed as best_bid "0" / best_ask "1".
    server_empty = server <= 0 if bid else server >= 1
    if server_empty:
        return None if local is None else f"{name} says empty side, local top {local}"
    if local is None:
        return f"{name} {server} but local side is empty"
    if abs(local - server) > _TOP_TOLERANCE:
        return f"{name} {server} != local {local}"
    return None


def _end_reason(read: asyncio.Task[None], ping: asyncio.Task[None], pong_timeout_s: float) -> str:
    """Why a connection's session ended (the raw-feed archive's ``close`` record)."""
    if read.done() and not read.cancelled():
        exc = read.exception()
        return f"lost: {exc}" if exc is not None else "closed by the server"
    if ping.done() and not ping.cancelled():
        exc = ping.exception()
        return f"ping failed: {exc}" if exc is not None else f"no frame/PONG for more than {pong_timeout_s:g}s"
    return "stopped"


def _now_ms() -> float:
    return time.time() * 1000.0


# The websockets options this feed relies on, pinned so a library upgrade cannot change them:
# no library pings (text PING/PONG above), frames of any size, the default receive queue of 16
# frames (TCP pushes back beyond it: the backlog then shows as lag), 10 s to open, no
# permessage-deflate (the server declines it anyway), the proxy from the environment.
WS_CONNECT_OPTIONS: dict[str, Any] = {"ping_interval": None, "max_size": None, "max_queue": 16,
                                      "open_timeout": 10, "close_timeout": 10, "compression": None,
                                      "proxy": True}


def _default_connect(url: str) -> Any:
    import websockets  # local import: tests never need the real library

    try:
        return websockets.connect(url, **WS_CONNECT_OPTIONS)
    except TypeError:  # websockets < 15 has no proxy option (and never used one)
        opts = {k: v for k, v in WS_CONNECT_OPTIONS.items() if k != "proxy"}
        return websockets.connect(url, **opts)


def _stamp_receipts(conn: Any, now: Callable[[], float]) -> deque[float | None] | None:
    """The receive time (``now()``) of every complete message of ``conn``, oldest first, stamped
    where ``websockets`` (asyncio implementation) queues a frame read off the socket: its
    ``recv_messages.put`` runs inside ``data_received``, i.e. when this process took the bytes from
    the kernel. One stamp per message (a frame with ``fin``); the reader pops one per message it
    handles. None when the connection has no such queue (another library, tests' fakes).

    A connection that stamps its messages itself (the compiled core's sockets,
    :mod:`apab.polymarket.core_sockets`: the actor's receipt time) gives its own deque as
    ``receipts``; it is used as it is."""
    own = getattr(conn, "receipts", None)
    if isinstance(own, deque):
        return own
    asm = getattr(conn, "recv_messages", None)
    put = getattr(asm, "put", None)
    if not callable(put):
        return None
    # The hook is stored ON the Assembler, so it must not hold the Assembler: a bound ``asm.put``
    # in its closure made a reference cycle (Assembler -> hook -> bound method -> Assembler) that
    # kept every closed connection's Assembler, transport and SSL buffers alive, because the
    # observer runs without full garbage collections (apab.observe.stall). The class's function
    # and a weak reference instead; :func:`_release_conn` also removes the hook at the end.
    cls_put = getattr(type(asm), "put", None)
    if not callable(cls_put) or "put" in getattr(asm, "__dict__", {}):
        return None  # (no class method to call, or hooked already: no stamps rather than a cycle)
    try:
        ref = weakref.ref(asm)
    except TypeError:
        return None
    # messages queued before the hook (none in practice: the server sends after our subscription)
    # have no stamp: a None each, so every later stamp still belongs to its own message
    queued = getattr(getattr(asm, "frames", None), "queue", None) or ()
    stamps: deque[float | None] = deque(None for f in list(queued) if getattr(f, "fin", True))
    append = stamps.append

    def put_stamped(frame: Any) -> None:
        if getattr(frame, "fin", True):
            append(now())
        target = ref()
        if target is not None:
            cls_put(target, frame)

    put_stamped._apab_stamp = True  # type: ignore[attr-defined]
    try:
        asm.put = put_stamped  # type: ignore[union-attr]
    except Exception:
        return None
    return stamps


def _drop_tracebacks(exc: Any) -> None:
    """An error a connection keeps, and its causes, lose their tracebacks (found once the leak
    test counted at rest and reset every other connection):

    * a failed open's ``protocol.handshake_exc``: :func:`_release_failed_open` drops its traceback
      as the error is raised, but the error goes on propagating (the feed re-raises it from
      ``_session`` to ``_shard_loop``) and gains a new one: frames of the feed, and with them the
      error's own causes' (the parser's) again reachable - a cycle through the protocol;
    * ``connection.connection_exc``: a write to a socket the peer has RESET (ECONNRESET in
      ``transport.write``, from ``Connection.send_data``) is kept with its traceback, whose frames'
      ``self`` is the connection: a cycle on every such connection, failed open or session."""
    seen: set[int] = set()
    while isinstance(exc, BaseException) and id(exc) not in seen and len(seen) < 16:
        seen.add(id(exc))
        with contextlib.suppress(Exception):
            exc.__traceback__ = None
        exc = exc.__cause__ or exc.__context__


def _release_conn(conn: Any) -> None:
    """A session has ended and ``conn`` is closed: leave no reference cycle on it, since the
    observer runs without full garbage collections (:mod:`apab.observe.stall`) and a cycle is
    freed only by one.

    * :func:`_stamp_receipts`' hook is removed (the Assembler's own ``put`` again).
    * ``websockets`` keeps the error that ended its parser (an abnormal close: every lost
      connection, ``EOFError``) as ``protocol.parser_exc``; that exception's traceback holds the
      parser's frame, whose ``self`` is the protocol: a cycle that kept the protocol, its stream
      reader and the last frame of every lost connection. The traceback is dropped (the
      exception, its type and message stay).
    * ``websockets``' protocol keeps its parser, a generator suspended in its own method
      (``protocol.parser``: its frame holds the protocol): a cycle on every connection. Once the
      connection is lost (state CLOSED and the reader at its end, after which ``websockets``
      never steps the parser again: ``receive_data`` raises and ``receive_eof`` returns first)
      the generator is closed, which clears its frame. So is that of a connection that never had a
      transport (its transport could not be made), which nothing will ever step."""
    asm = getattr(conn, "recv_messages", None)
    d = getattr(asm, "__dict__", None)
    if d is not None and getattr(d.get("put"), "_apab_stamp", False):
        with contextlib.suppress(Exception):
            del d["put"]
    proto = getattr(conn, "protocol", None)
    exc = getattr(proto, "parser_exc", None)
    if isinstance(exc, BaseException):
        with contextlib.suppress(Exception):
            exc.__traceback__ = None
    _drop_tracebacks(getattr(proto, "handshake_exc", None))
    _drop_tracebacks(getattr(conn, "connection_exc", None))
    parser = getattr(proto, "parser", None)
    unborn = "transport" not in getattr(conn, "__dict__", {"transport": None})  # (never connected)
    if inspect.isgenerator(parser) and (unborn or (
            getattr(getattr(proto, "state", None), "name", None) == "CLOSED"
            and getattr(getattr(proto, "reader", None), "eof", False) is True)):
        with contextlib.suppress(Exception):
            parser.close()


RELEASE_FAILED_OPEN_S = 1.0  # a failed open's connection is released this long after (its transport closed)


def _release_failed_open(exc: BaseException) -> None:
    """A connect that failed after ``websockets`` had made its connection object (the HTTP upgrade
    refused or cut: it raises from inside its handshake, a refusal included) left a cycle that kept
    that connection, its protocol and its transport with the SSL buffers (~300 KB each, measured):
    the protocol keeps the error (``handshake_exc``), whose traceback holds the handshake's frame,
    whose ``self`` is the connection. The connection objects are found as the ``self`` of the
    frames in the error chain's tracebacks; the tracebacks are dropped at once (the errors, their
    types and messages stay: only those are logged), and each connection is released as a closed
    session's (:func:`_release_conn`) once its transport has closed (it is aborted as the error is
    raised and closes at the loop's next turns)."""
    conns: list[Any] = []
    seen: set[int] = set()
    chain: list[BaseException] = []
    e: Any = exc
    while isinstance(e, BaseException) and id(e) not in seen and len(chain) < 16:
        seen.add(id(e))
        chain.append(e)
        tb = e.__traceback__
        while tb is not None:
            with contextlib.suppress(Exception):
                f_locals = tb.tb_frame.f_locals
                # ``self`` of websockets' handshake; ``protocol``: the connection asyncio's
                # create_connection made for a transport it could not make (macOS's EINVAL)
                # (its recv_messages is made at connection_made: an unborn one has none)
                for obj, unborn in ((f_locals.get("self"), False), (f_locals.get("protocol"), True)):
                    if (obj is not None and hasattr(obj, "protocol")
                            and (inspect.isgenerator(getattr(obj.protocol, "parser", None)) if unborn
                                 else hasattr(obj, "recv_messages"))
                            and not any(obj is c for c in conns)):
                        conns.append(obj)
            tb = tb.tb_next
        e = e.__cause__ or e.__context__
    for conn in conns:
        for name in ("handshake_exc", "parser_exc"):
            held = getattr(getattr(conn, "protocol", None), name, None)
            if isinstance(held, BaseException):
                with contextlib.suppress(Exception):
                    held.__traceback__ = None
    for e in chain:
        with contextlib.suppress(Exception):
            e.__traceback__ = None
    if not conns:
        return
    try:
        asyncio.get_running_loop().call_later(RELEASE_FAILED_OPEN_S, _release_conns, conns)
    except RuntimeError:  # (no loop: nothing more will happen to them)
        _release_conns(conns)


def _release_conns(conns: list[Any]) -> None:
    for conn in conns:
        with contextlib.suppress(Exception):
            _release_conn(conn)


class PythonSockets:
    """The feed's sockets as they always were: the ``websockets`` library on the event loop
    (``connect(url)`` -> a connection read with ``async for``). The other implementation of the
    same seam is :class:`apab.polymarket.core_sockets.CoreSockets` (the compiled core's actors);
    ``MarketFeed`` uses either through ``connect``, ``info`` and ``aclose`` only, and a
    connection through ``send``, ``close``, ``receipts`` / ``recv_messages`` (the receipt stamps)
    and either ``async for`` (this one, tests' fakes) or ``pump(feed, shard)`` (the core's: its
    frames are handled in the drain, the call returns when the connection ends)."""

    kind = "python"

    def __init__(self, connect: Callable[..., Any] | None = None):
        self.connect = connect or _default_connect

    def info(self) -> dict[str, Any]:
        return {"kind": self.kind}

    async def aclose(self) -> None:
        return None


def _r1(v: float | None) -> float | None:
    return None if v is None else round(v, 1)


def _reason_key(reason: str) -> str:
    """Short key of a session's end reason (``reconnects_by_reason``)."""
    for prefix, key in (("lost", "lost"), ("closed", "closed"), ("no frame", "silent"), ("lag", "lag"),
                        ("ping failed", "ping_failed"), ("error", "error"), ("connect", "connect_failed")):
        if reason.startswith(prefix):
            return key
    return "other"


# ---------------------------------------------------------------------------------------------
# Feed
# ---------------------------------------------------------------------------------------------


_ASSET_GENS = itertools.count(1)


class AssetSet(dict):
    """A connection's assets (an ordered set: token -> None) that numbers its versions: every
    change gives it a new ``gen``, so the compiled core (:meth:`CoreBookStore.process_frame`)
    reads the set again only when it changed. Membership tests are the dict's own."""

    __slots__ = ("gen",)

    def __init__(self, *args: Any, **kw: Any):
        super().__init__(*args, **kw)
        self.gen = next(_ASSET_GENS)

    def _changed(self) -> None:
        self.gen = next(_ASSET_GENS)

    def __setitem__(self, key: Any, value: Any) -> None:
        super().__setitem__(key, value)
        self._changed()

    def __delitem__(self, key: Any) -> None:
        super().__delitem__(key)
        self._changed()

    def pop(self, *args: Any) -> Any:
        self._changed()
        return super().pop(*args)

    def popitem(self) -> Any:
        self._changed()
        return super().popitem()

    def clear(self) -> None:
        super().clear()
        self._changed()

    def update(self, *args: Any, **kw: Any) -> None:
        super().update(*args, **kw)
        self._changed()

    def setdefault(self, key: Any, default: Any = None) -> Any:
        self._changed()
        return super().setdefault(key, default)

    def __ior__(self, other: Any) -> AssetSet:
        self.update(other)
        return self


class _Refused(Exception):
    """The server answered a connection's handshake with an HTTP status (``status``)."""

    def __init__(self, status: int):
        super().__init__(f"refused by the server: HTTP {status}")
        self.status = status


@dataclass(eq=False)
class _Shard:
    """One WebSocket connection and the assets it carries."""

    index: int
    assets: AssetSet = field(default_factory=AssetSet)  # ordered set
    conn: Any = None
    connected: bool = False
    reconnects: int = 0
    frames: int = 0
    session_frames: int = 0
    last_frame_mono: float | None = None
    task: asyncio.Task[None] | None = None
    # pending books of this connection -> (deadline, mismatch); ordered by deadline (insertion)
    pending: dict[str, tuple[float, str]] = field(default_factory=dict)
    bytes: int = 0
    # lag (ms) of the data frames since the last ping-loop check, then per check (clock, max, samples)
    lag_cur: list[float] = field(default_factory=list)
    lag_hist: deque[tuple[float, float, list[float]]] = field(default_factory=deque)
    # clock of each PING not answered yet
    pings: deque[float] = field(default_factory=deque)
    pong_rtt_ms: float | None = None
    lag_ms: float | None = None
    lagging: bool = False
    lagging_since: float = 0.0  # clock
    last_over: float = 0.0  # clock of the last sample above the limit
    end_reason: str | None = None  # set by the ping loop when it ends the session itself
    connected_at: float | None = None  # clock
    # decayed rates (frames/s, bytes/s) and the counters at the last roll
    frames_rate: float = 0.0
    bytes_rate: float = 0.0
    rolled: tuple[int, int] = (0, 0)
    rx: deque[float | None] | None = None  # receive stamps of the messages not handled yet (_stamp_receipts)
    recycle_held: bool = False  # due for a lag recycle while the exchange refuses connections: kept
    recycle_waiting: bool = False  # due for a lag recycle, postponed by the pacing (lag_recycle_min_gap_s)
    recycle_wait_at: float = 0.0  # clock of the check that last postponed it
    recycle_local: bool = False  # due for a lag recycle while this process was late itself: kept (counted once)


def _transport_lost_frees_itself() -> None:
    """asyncio's socket transport (``selector_events._SelectorSocketTransport``) keeps
    ``_read_ready_cb``, a bound method of itself: a reference cycle. Its ``close()`` breaks it; its
    ``abort()`` / ``_force_close()`` does not (CPython 3.13; a failure of the plain leak test on
    macOS with 3.15 has the same signature): a connection RESET by the peer (ECONNRESET: a Wi-Fi
    wobble, a server that closes with our request unread), a websockets handshake that failed
    (it aborts the transport), a close that timed out. Each such transport then stays, with its
    socket object, until a full garbage collection, which the observer does not make
    (:mod:`apab.observe.stall`); over TLS it is the TCP transport under the SSL layer, out of reach
    from the connection by then. So the cycle is broken where every transport ends, whatever ended
    it: ``_call_connection_lost`` (its reader is removed by then: the callback is never called
    again). Idempotent; nothing if asyncio has no such class or attribute.

    The transport's constructor is guarded too (:func:`_transport_init_undoes_itself`)."""
    try:
        from asyncio import selector_events  # noqa: PLC0415
    except ImportError:
        return
    cls = getattr(selector_events, "_SelectorSocketTransport", None)
    if cls is None:
        return
    _transport_init_undoes_itself(cls)
    lost = getattr(cls, "_call_connection_lost", None)
    if lost is None or getattr(lost, "_apab_frees", False):
        return

    def _call_connection_lost(self: Any, *args: Any, **kwargs: Any) -> None:  # (whatever asyncio passes)
        try:
            lost(self, *args, **kwargs)
        finally:
            with contextlib.suppress(Exception):
                if "_read_ready_cb" in getattr(self, "__dict__", {}):
                    self._read_ready_cb = None

    _call_connection_lost._apab_frees = True  # type: ignore[attr-defined]
    cls._call_connection_lost = _call_connection_lost  # type: ignore[method-assign]


HALF_MADE_TRANSPORTS = [0]  # transports whose constructor raised, undone: the diagnostic reads it


def _undo_half_made_transport(self: Any, loop: Any, sock: Any) -> None:
    """What a socket transport's constructor did before it raised, undone: it is marked closing,
    loses its cycles (its own bound methods it keeps: ``_read_ready_cb``, ``_write_ready``), leaves ``loop._transports`` and closes its socket (no one
    else will: the error goes up through ``create_connection``)."""
    HALF_MADE_TRANSPORTS[0] += 1
    d = getattr(self, "__dict__", {})
    with contextlib.suppress(Exception):
        self._closing = True
    with contextlib.suppress(Exception):  # its own bound methods (_read_ready_cb, _write_ready): its cycles
        for name, value in list(d.items()):
            if getattr(value, "__self__", None) is self:
                d[name] = None
    with contextlib.suppress(Exception):
        transports = getattr(loop, "_transports", None)
        fd = d.get("_sock_fd")
        if transports is not None and fd is not None and transports.get(fd) is self:
            del transports[fd]
    with contextlib.suppress(Exception):
        sock.close()
    with contextlib.suppress(Exception):
        self._sock = None  # (closed: its __del__ has nothing left to warn about)
    # over TLS its protocol is asyncio's SSL protocol, in a cycle with the transport it made for the
    # application (``_app_transport._ssl_protocol``): broken (that transport is never handed out)
    proto = d.get("_protocol")
    app = getattr(proto, "_app_transport", None)
    if app is not None and getattr(app, "_ssl_protocol", None) is proto:
        with contextlib.suppress(Exception):
            proto._app_transport = None
        with contextlib.suppress(Exception):
            app._ssl_protocol = None


def _transport_init_undoes_itself(cls: Any) -> None:
    """A failure of the plain leak test on macOS: a peer that RESETS the connection right after
    accepting it (before the client's transport is made) makes the constructor's
    ``setsockopt(TCP_NODELAY)`` raise ``OSError(EINVAL)`` on macOS (Linux accepts it). By then
    the half-made transport has registered itself in ``loop._transports`` under its socket's fd
    and holds its ``_read_ready_cb`` cycle; nothing closes it. Without full garbage collections
    (the observer's, and the leak test's) it stays, and once its fd number is reused (lowest free
    fd: the very next socket, if the socket was closed), every later connect on that fd fails at
    once with ``RuntimeError('File descriptor N is used by transport ...')``: a feed shard that
    never reconnects. The constructor is wrapped so that a failure undoes what it did, and the
    error goes on (the connect fails once, the back-off retries). Idempotent."""
    init = cls.__init__
    if getattr(init, "_apab_undoes", False):
        return

    def __init__(self: Any, loop: Any, sock: Any, *args: Any, **kwargs: Any) -> None:  # noqa: N807
        try:
            init(self, loop, sock, *args, **kwargs)
        except BaseException:
            _undo_half_made_transport(self, loop, sock)
            raise

    __init__._apab_undoes = True  # type: ignore[attr-defined]
    __init__._apab_original = init  # type: ignore[attr-defined]  (the diagnostic's contrast)
    cls.__init__ = __init__  # type: ignore[method-assign]


class MarketFeed:
    """Sharded, self-healing market-channel subscription feeding an ``OrderBookStore``.

    ``connect(url)`` must return a connection, or an awaitable resolving to one, that supports
    ``async for frame in conn``, ``await conn.send(str)`` and ``await conn.close()``. ``on_event``
    receives ``last_trade_price``, ``best_bid_ask`` (for subscribed assets), ``new_market`` and
    ``market_resolved`` events (de-duplicated across shards).
    """

    def __init__(
        self,
        url: str,
        store: OrderBookStore,
        *,
        max_assets_per_connection: int = 200,
        ping_interval_s: float = DEFAULT_PING_INTERVAL_S,
        pong_timeout_s: float = DEFAULT_PONG_TIMEOUT_S,
        connect: Callable[..., Any] | None = None,
        on_event: Callable[[dict], None] | None = None,
        custom_feature_enabled: bool = True,
        resync_interval_s: float = DEFAULT_RESYNC_INTERVAL_S,
        pending_timeout_s: float = DEFAULT_PENDING_TIMEOUT_S,
        backoff_base_s: float = DEFAULT_BACKOFF_BASE_S,
        backoff_cap_s: float = DEFAULT_BACKOFF_CAP_S,
        clock: Callable[[], float] = time.monotonic,
        sleep: SleepFn = asyncio.sleep,
        rand: Callable[[], float] = random.random,
        wall_ms: Callable[[], float] | None = None,
        max_feed_lag_ms: float = DEFAULT_MAX_FEED_LAG_MS,
        lag_recover_s: float = DEFAULT_LAG_RECOVER_S,
        lag_recycle_s: float = DEFAULT_LAG_RECYCLE_S,
        lag_recycle_min_gap_s: float = 0.0,
        lag_window_s: float = DEFAULT_LAG_WINDOW_S,
        server_time: Callable[[], Awaitable[int]] | None = None,
        clock_interval_s: float = DEFAULT_CLOCK_INTERVAL_S,
        opens_per_s: float = DEFAULT_OPENS_PER_S,
        open_slot: tuple[int, int] | None = None,
        market_key: Callable[[str], Any] | None = None,
        compact_below: float = 0.0,
        monitor_loop: bool = True,
        refusal_file: str | None = None,
        refusal_wait_s: float = DEFAULT_REFUSAL_WAIT_S,
        refusal_wait_max_s: float = DEFAULT_REFUSAL_WAIT_MAX_S,
        refusal_recover_s: float = DEFAULT_REFUSAL_RECOVER_S,
        forward_kinds: Iterable[str] | None = None,
        sockets: Any = None,
    ):
        if max_assets_per_connection < 1:
            raise ValueError("max_assets_per_connection must be >= 1")
        if not pending_timeout_s >= 0:
            raise ValueError("pending_timeout_s must be >= 0")
        self.url = url
        self.store = store
        self.max_assets_per_connection = int(max_assets_per_connection)
        self.ping_interval_s = float(ping_interval_s)
        self.pong_timeout_s = float(pong_timeout_s)
        if sockets is not None and connect is not None:
            raise ValueError("give connect or sockets, not both")
        # the sockets (PythonSockets: websockets on the loop; CoreSockets: the compiled core's actors)
        self.sockets = sockets if sockets is not None else PythonSockets(connect)
        _transport_lost_frees_itself()
        self._connect = self.sockets.connect
        self._on_event = on_event
        # the event types on_event wants (None: all): the others are not handed over (nor decoded by the core)
        self.forward_kinds: frozenset[str] | None = None if forward_kinds is None else frozenset(forward_kinds)
        self._custom = bool(custom_feature_enabled)
        self._resync_interval_s = float(resync_interval_s)
        self._pending_timeout_s = float(pending_timeout_s)
        self._backoff_base_s = float(backoff_base_s)
        self._backoff_cap_s = float(backoff_cap_s)
        self._clock = clock
        self._sleep = sleep
        # worker i of K (open_slot): its reconnect jitter from a source seeded by its index, not shared
        self._rand = random.Random(1_000_003 * (int(open_slot[0]) + 1)).random if open_slot and rand is random.random \
            else rand

        self._shards: list[_Shard] = []
        self._shard_of: dict[str, _Shard] = {}
        self._next_index = 0
        self._last_resync: dict[str, float] = {}
        self._forwarded: OrderedDict[tuple, None] = OrderedDict()
        self._lock = asyncio.Lock()
        self._running = False
        self._resync_requests = 0
        self._dirty_marks = 0  # books marked dirty by the feed (any reason, repeats included)
        self._top_dirty = 0  # ... of which by a failed top-of-book check (at once or at the deadline)
        self._pending_set = 0  # books that became pending (top of book not confirmed yet)
        self._pending_cleared = 0  # ... confirmed by a later frame
        self._pending_snapshot = 0  # ... replaced by the feed's snapshot first
        self._pending_expired = 0  # ... not confirmed in time: marked dirty + resync
        self._deltas_without_snapshot = 0
        self._handler_errors = 0
        self._tee: Callable[[str, int, Any], None] | None = None
        self._tee_errors = 0

        # lag (see the module docstring); every limit may be inf (off)
        # receive time: time.time() * 1000 on the hot path (no Python-level call); tests pass wall_ms
        self._wall_ms = wall_ms or _now_ms
        self._wall_fn, self._wall_scale = (wall_ms, 1.0) if wall_ms is not None else (time.time, 1000.0)
        self._max_lag_ms = float(max_feed_lag_ms) if max_feed_lag_ms and max_feed_lag_ms > 0 else math.inf
        self._lag_recover_s = max(0.0, float(lag_recover_s))
        self._lag_recycle_s = float(lag_recycle_s) if lag_recycle_s and lag_recycle_s > 0 else math.inf
        self._lag_window_s = max(0.1, float(lag_window_s))
        self._lag_base = 0.0  # receive wall ms - clock offset, of the frame being handled
        self._event_bytes = 0.0  # its bytes per event
        self.clock_offset = ClockOffset()
        self._offset_ms = 0.0
        self._lag_floor = math.inf  # lowest lag in the current clock bucket (raw = lag + offset)
        self._bucket_at = clock()
        self._server_time = server_time
        self._clock_interval_s = float(clock_interval_s)
        self._lag_episodes = 0
        self._lag_recycles = 0
        # pacing of the lag recycles (0: none, every due socket is recycled at its own check)
        self._lag_min_gap_s = max(0.0, float(lag_recycle_min_gap_s or 0.0))
        self._last_lag_recycle: float | None = None  # clock of this feed's last lag recycle
        self._lag_recycles_postponed = 0  # sockets whose due recycle waited for the pacing (once a wait)
        self._lag_recycles_spared = 0  # ... of them, recovered before their turn: never recycled
        # local lateness (L2): the drift probe's samples (clock, ms late), kept for the decision's window
        self._drift: deque[tuple[float, float]] = deque()
        self._drift_keep_s = self._lag_recover_s + 2.0 * max(self.ping_interval_s, DRIFT_PERIOD_S)
        self._drift_handle: asyncio.TimerHandle | None = None
        self._local_ms = self._max_lag_ms / 2.0  # this process this late (drift or frame wait): local lateness
        self._overdue_margin_s = self._max_lag_ms / 6000.0  # a PING-overdue timer later than this proves nothing
        self._lag_recycles_local = 0  # due lag recycles not made: the lateness was local (once per episode)
        self._overdue_skipped = 0  # PING-overdue timers that marked nothing: they fired late themselves
        # frame wait in this process (ms): this second's samples, then per second (clock, p95, max, n)
        self._wait_cur: list[float] = []
        self._wait_hist: deque[tuple[float, float, float, int]] = deque()
        self._reconnect_reasons: dict[str, int] = {}
        # load
        acc = getattr(store, "load_acc", None)
        # (the compiled core's store keeps its counts itself: its load_acc is a view of them)
        self._core = getattr(store, "process_frame", None)
        self._load_acc = acc if isinstance(acc, dict) or (acc is not None and self._core is not None) else {}
        self._other_bytes = 0  # bytes of frames not tied to a subscribed token (new_market, PONG, ...)
        self._rolled_at = clock()
        self._rates_at = self._rolled_at
        # hygiene
        self._opens = TokenBucket(opens_per_s, clock=clock, sleep=sleep, slot=open_slot)
        # refusals: one gate for every process of this machine (``refusal_file``), paced for all of them
        procs = max(1, int(open_slot[1])) if open_slot else 1
        self._procs = procs
        self._gate = OpenGate(
            float(opens_per_s) * procs if opens_per_s and opens_per_s > 0 else math.inf, path=refusal_file,
            wall_ms=self._wall_ms, sleep=sleep, wait_s=refusal_wait_s, wait_max_s=refusal_wait_max_s,
            recover_s=refusal_recover_s, who=f"worker {open_slot[0]}" if open_slot else "",
            set_pace=self._set_pace, counts=lambda: (sum(1 for x in self._shards if x.connected), len(self._shards)))
        self._market_key = market_key
        self._compact_below = max(0.0, min(1.0, float(compact_below)))
        self._compactions = 0
        self.loop_monitor = LoopMonitor() if monitor_loop else None
        self.nofile: tuple[int, int] | None = None

    # ------------------------------------------------------------------ public API
    def set_tee(self, tee: Callable[[str, int, Any], None] | None) -> None:
        """Copy the raw feed to ``tee(kind, connection index, payload)`` (observe mode's raw-feed
        archive; None stops it): ``"ws"`` every received text frame except ``PONG`` (the text as
        received, before parsing), ``"sub"`` / ``"unsub"`` ``{"assets": [...]}`` assets joining /
        leaving a connection (``"resync": True``: an unsubscribe + subscribe asking for a fresh
        book, membership unchanged), ``"open"`` ``{"assets": [...]}`` when a connection is up and
        ``"close"`` ``{"reason": ...}`` when it ends. ``tee`` must be O(1); its errors are counted
        and logged, never raised into the feed."""
        self._tee = tee

    def _emit(self, kind: str, conn: int, payload: Any) -> None:
        tee = self._tee
        if tee is None:
            return
        try:
            tee(kind, conn, payload)
        except Exception:
            self._tee_failed()

    def _tee_failed(self) -> None:
        self._tee_errors += 1
        if self._tee_errors <= 3 or self._tee_errors % 10000 == 0:
            log.exception("ws: the raw-feed tee failed (%d time(s))", self._tee_errors)

    async def run(self) -> None:
        """Run every shard (connect, subscribe, read, ping, reconnect) until cancelled."""
        if self._running:
            raise RuntimeError("MarketFeed.run() is already running")
        self._running = True
        if self.nofile is None:
            self.nofile = raise_nofile_limit()
            if self.nofile is not None and self.nofile[1] != self.nofile[0]:
                log.info("ws: open-files soft limit raised %d -> %d", *self.nofile)
        helpers: list[asyncio.Task[None]] = []
        if self.loop_monitor is not None:
            helpers.append(asyncio.create_task(self.loop_monitor.run(), name="apab-ws-loop-delay"))
        if self._server_time is not None:
            helpers.append(asyncio.create_task(self._clock_loop(), name="apab-ws-clock"))
        if self.loop_monitor is not None:  # the drift probe (local lateness): with the loop monitor
            self._drift_handle = asyncio.get_running_loop().call_later(
                DRIFT_PERIOD_S, self._drift_tick, time.monotonic() + DRIFT_PERIOD_S)
        try:
            for shard in list(self._shards):
                self._start(shard)
            await asyncio.Event().wait()  # until cancelled
        finally:
            self._running = False
            if self._drift_handle is not None:
                self._drift_handle.cancel()
                self._drift_handle = None
            tasks = [s.task for s in self._shards if s.task is not None] + helpers
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            for s in self._shards:
                s.task = None
            with contextlib.suppress(Exception):
                await self.sockets.aclose()

    async def set_assets(self, token_ids: Iterable[str]) -> None:
        """Make the subscribed set exactly ``token_ids`` (adds/removes on open connections).

        Removed tokens are unsubscribed on their shard and forgotten in the store. Added tokens
        fill shards with free room first, then new shards. Empty shards are closed.
        """
        desired = list(dict.fromkeys(str(t) for t in token_ids if str(t)))
        desired_set = set(desired)
        async with self._lock:
            removed = [t for t in self._shard_of if t not in desired_set]
            added = [t for t in desired if t not in self._shard_of]
            await self._remove(removed)
            if removed and self._compact_below > 0 and not self._gate.stops_opening():
                await self._compact()  # (never while refused: it would move books off working connections)
            await self._add(added)
            await self._drop_empty_shards()

    def stats(self) -> dict[str, Any]:
        """Health counters: per-shard assets/connected/reconnects/frames/last frame age, unusable
        (``dirty``, pending included) and ``pending`` books now, and running totals: resync
        requests, dirty marks (``top_dirty_marks``: by the top-of-book check) and books that
        became pending, then were confirmed (``pending_cleared``), replaced by a snapshot
        (``pending_snapshot``) or marked dirty at the deadline (``pending_expired``).

        Lag and load: per shard ``lag_ms`` (current socket lag), ``lag_p50_ms`` / ``lag_max_ms``
        (data frames in the window), ``pong_rtt_ms``, ``state`` (up / lagging / down),
        ``frames_per_s`` / ``bytes_per_s`` (decayed); in total ``mbit_s``, ``bytes``,
        ``sockets_by_state``, ``reconnects_by_reason``, ``lag_episodes`` / ``lag_recycles``,
        ``clock`` (offset estimates), ``ts_backwards``, ``loop_delay_ms`` (p50 / p95 / max)."""
        self._roll(force=True)
        now = self._clock()
        shards = []
        by_state = {"up": 0, "lagging": 0, "down": 0}
        for s in self._shards:
            lags = sorted([*(v for _, _, b in s.lag_hist for v in b), *s.lag_cur])
            state = "down" if not s.connected else ("lagging" if s.lagging else "up")
            by_state[state] += 1
            shards.append({
                "index": s.index,
                "assets": len(s.assets),
                "connected": s.connected,
                "reconnects": s.reconnects,
                "frames": s.frames,
                "last_frame_age_s": None if s.last_frame_mono is None else max(0.0, now - s.last_frame_mono),
                "bytes": s.bytes,
                "frames_per_s": round(s.frames_rate, 2),
                "bytes_per_s": round(s.bytes_rate, 1),
                "state": state,
                "lagging": state == "lagging",
                "lag_ms": _r1(s.lag_ms),
                "lag_p50_ms": _r1(lags[len(lags) // 2]) if lags else None,
                "lag_max_ms": _r1(lags[-1]) if lags else None,
                "pong_rtt_ms": _r1(s.pong_rtt_ms),
            })
        bytes_rate = sum(s.bytes_rate for s in self._shards)
        monitor = self.loop_monitor
        count = getattr(self.store, "count_unusable", None)
        if callable(count):  # one pass over every token (two method calls per token were most of the status)
            dirty, pending = count(self._shard_of)
        else:
            dirty = sum(1 for t in self._shard_of if self.store.is_dirty(t))
            pending = sum(1 for t in self._shard_of if self.store.is_pending(t))
        return {
            "shards": shards,
            "connections": len(self._shards),
            "connected": sum(1 for s in self._shards if s.connected),
            "assets": len(self._shard_of),
            "frames": sum(s.frames for s in self._shards),
            "reconnects": sum(s.reconnects for s in self._shards),
            "dirty": dirty,  # pending ones included
            "pending": pending,
            "resync_requests": self._resync_requests,
            "dirty_marks": self._dirty_marks,
            "top_dirty_marks": self._top_dirty,
            "pending_set": self._pending_set,
            "pending_cleared": self._pending_cleared,
            "pending_snapshot": self._pending_snapshot,
            "pending_expired": self._pending_expired,
            "deltas_without_snapshot": self._deltas_without_snapshot,
            "handler_errors": self._handler_errors,
            "bytes": sum(s.bytes for s in self._shards),
            "other_bytes": self._other_bytes,
            "frames_per_s": round(sum(s.frames_rate for s in self._shards), 1),
            "bytes_per_s": round(bytes_rate, 1),
            "mbit_s": round(bytes_rate * 8 / 1e6, 3),
            "sockets_by_state": by_state,
            "lagging": by_state["lagging"],
            "reconnects_by_reason": dict(self._reconnect_reasons),
            "lag_episodes": self._lag_episodes,
            "lag_recycles": self._lag_recycles,
            "lag_recycles_postponed": self._lag_recycles_postponed,
            "lag_recycles_spared": self._lag_recycles_spared,
            "lag_recycles_local": self._lag_recycles_local,
            "ping_overdue_skipped": self._overdue_skipped,
            "loop_drift_ms": self.drift_stats(now),
            "local_late_ms": _r1(self._local_late_ms(now)),
            "max_feed_lag_ms": self._max_lag_ms if math.isfinite(self._max_lag_ms) else None,
            "clock": self.clock_offset.stats(),
            "ts_backwards": int(getattr(self.store, "ts_backwards", 0)),
            "loop_delay_ms": monitor.stats() if monitor is not None else None,
            "compactions": self._compactions,
            "open_wait_s": round(self._opens.waited_s, 3),
            "refusal": self._gate.snapshot(),
            "frame_wait_ms": self.frame_wait_stats(),
        }

    def drift_stats(self, now: float | None = None) -> dict[str, Any]:
        """The drift probe over the last ``lag_recover_s`` (the window of the local-lateness
        decision): how late its timer fired, ms (p95 / max / samples)."""
        since = (self._clock() if now is None else now) - self._lag_recover_s
        vals = sorted(ms for at, ms in self._drift if at >= since)
        if not vals:
            return {"p95": None, "max": None, "n": 0, "window_s": self._lag_recover_s}
        return {"p95": _r1(vals[int(0.95 * (len(vals) - 1))]), "max": _r1(vals[-1]), "n": len(vals),
                "window_s": self._lag_recover_s}

    def frame_wait_ms(self, window_s: float = WAIT_SIGNAL_S) -> float | None:
        """How long frames waited in THIS process between their receipt and their handling, as
        the median of the per-second p95 over the last ``window_s`` (a sustained wait, not one
        second's catch-up burst); None without samples (no stamps, or nothing received)."""
        now = self._clock()
        vals = [p95 for t, p95, _m, _n in self._wait_hist if t > now - window_s]
        if not vals:
            return None
        vals.sort()
        return vals[len(vals) // 2] if len(vals) % 2 else 0.5 * (vals[len(vals) // 2 - 1] + vals[len(vals) // 2])

    def frame_wait_stats(self) -> dict[str, Any] | None:
        """The frame wait over the last ``WAIT_WINDOW_S``: the median and the highest per-second
        p95, the highest single wait, the samples; None without samples."""
        hist = list(self._wait_hist)
        if not hist:
            return None
        p95s = sorted(p for _t, p, _m, _n in hist)
        return {"p95_median": _r1(p95s[len(p95s) // 2]), "p95_max": _r1(p95s[-1]),
                "max": _r1(max(m for _t, _p, m, _n in hist)), "n": sum(n for *_x, n in hist),
                "signal": _r1(self.frame_wait_ms())}

    def health(self) -> dict[str, Any]:
        """The connection part of :meth:`stats` (``connections``, ``connected`` and per-shard
        ``index`` / ``assets`` / ``connected`` / ``lagging`` / ``lag_ms``), without per-asset
        work: cheap enough to poll every second."""
        return {
            "connections": len(self._shards),
            "connected": sum(1 for s in self._shards if s.connected),
            "shards": [{"index": s.index, "assets": len(s.assets), "connected": s.connected,
                        "lagging": s.lagging and s.connected, "lag_ms": _r1(s.lag_ms)} for s in self._shards],
        }

    def shard_assets(self, index: int) -> list[str]:
        """The tokens connection ``index`` carries now (empty when there is no such connection)."""
        for s in self._shards:
            if s.index == index:
                return list(s.assets)
        return []

    # ------------------------------------------------------------------ subscription management
    def _sub_frame(self, assets: list[str], operation: str | None = None) -> str:
        if operation is None:
            msg: dict[str, Any] = {"type": "market", "assets_ids": assets, "custom_feature_enabled": self._custom}
        elif operation == "subscribe":
            msg = {"operation": "subscribe", "assets_ids": assets, "custom_feature_enabled": self._custom}
        else:
            msg = {"operation": operation, "assets_ids": assets}
        return json.dumps(msg, separators=(",", ":"))

    async def _send(self, shard: _Shard, text: str) -> bool:
        """Send on a connected shard; failures are logged (the reader will notice the drop)."""
        conn = shard.conn
        if not shard.connected or conn is None:
            return False
        try:
            await conn.send(text)
            return True
        except Exception as exc:
            log.warning("ws shard %d: send failed: %s", shard.index, exc)
            return False

    async def _remove(self, tokens: list[str]) -> None:
        by_shard: dict[_Shard, list[str]] = {}
        for t in tokens:
            shard = self._shard_of.pop(t)
            shard.assets.pop(t, None)
            shard.pending.pop(t, None)
            self._last_resync.pop(t, None)
            by_shard.setdefault(shard, []).append(t)
        for shard, ts in by_shard.items():
            self._emit("unsub", shard.index, {"assets": ts})
            await self._send(shard, self._sub_frame(ts, "unsubscribe"))
        if tokens:
            self.store.forget(tokens)
            log.info("ws: unsubscribed %d assets", len(tokens))

    def _groups(self, tokens: list[str]) -> list[list[str]]:
        """``tokens`` in order, in groups of at most two that must share a connection (a
        market's two tokens, by ``market_key``); without ``market_key`` every token alone."""
        key = self._market_key
        if key is None:
            return [[t] for t in tokens]
        groups: list[list[str]] = []
        open_: dict[Any, list[str]] = {}
        for t in tokens:
            try:
                k = key(t)
            except Exception:
                k = None
            if k is None:
                groups.append([t])
                continue
            g = open_.get(k)
            if g is None or len(g) >= 2:
                g = open_[k] = [t]
                groups.append(g)
            else:
                g.append(t)
        return groups

    async def _add(self, tokens: list[str], exclude: _Shard | None = None) -> None:
        """Place ``tokens`` on connections with room (in connection order), a market's two
        tokens on the same one, opening new connections when needed: O(tokens + connections).
        ``exclude``: a connection being emptied (compaction) that takes nothing."""
        by_shard: dict[_Shard, list[str]] = {}
        new_shards: list[_Shard] = []
        now = self._clock()
        limit = self.max_assets_per_connection
        roomy: deque[_Shard] = deque(s for s in self._shards if s is not exclude and limit - len(s.assets) >= 2)
        single: deque[_Shard] = deque(s for s in self._shards if s is not exclude and limit - len(s.assets) == 1)
        for group in self._groups(tokens):
            pieces = [group] if len(group) <= limit else [[t] for t in group]
            for piece in pieces:
                n = len(piece)
                while roomy and limit - len(roomy[0].assets) < 2:
                    full = roomy.popleft()
                    if limit - len(full.assets) == 1:
                        single.appendleft(full)  # (it precedes the ones still roomy)
                while single and len(single[0].assets) >= limit:
                    single.popleft()
                shard = None
                if n == 1 and single and (not roomy or single[0].index < roomy[0].index):
                    shard = single[0]
                elif roomy:
                    shard = roomy[0]
                if shard is None:
                    shard = _Shard(index=self._next_index)
                    self._next_index += 1
                    self._shards.append(shard)
                    new_shards.append(shard)
                    if limit >= 2:
                        roomy.append(shard)
                    else:
                        single.append(shard)
                for t in piece:
                    shard.assets[t] = None
                    self._shard_of[t] = shard
                    self._last_resync[t] = now  # the subscribe itself yields a dump; don't resync at once
                    by_shard.setdefault(shard, []).append(t)
        for shard, ts in by_shard.items():
            self.store.join_feed_group(ts, shard)  # the shard's frames vouch for these books from now on
            self._emit("sub", shard.index, {"assets": ts})
        for shard, ts in by_shard.items():
            if shard not in new_shards:
                await self._send(shard, self._sub_frame(ts, "subscribe"))
        for shard in new_shards:
            if self._running:
                self._start(shard)
        if tokens:
            log.info("ws: subscribed %d assets (%d connections)", len(tokens), len(self._shards))

    async def _compact(self) -> None:
        """Move the tokens of connections filled below ``compact_below`` x the limit onto other
        connections with room, sparsest first (the emptied ones are then closed). A moved book is
        unusable until the new connection's dump of it (as after a reconnect)."""
        limit = self.max_assets_per_connection
        threshold = self._compact_below * limit
        for shard in sorted((s for s in self._shards if 0 < len(s.assets) < threshold), key=lambda s: len(s.assets)):
            if not shard.assets or len(shard.assets) >= threshold:
                continue
            free = sum(limit - len(s.assets) for s in self._shards if s is not shard and s.assets)
            if free < len(shard.assets):
                continue
            tokens = list(shard.assets)
            for t in tokens:
                shard.assets.pop(t, None)
                shard.pending.pop(t, None)
                self._shard_of.pop(t, None)
            self._emit("unsub", shard.index, {"assets": tokens, "compact": True})
            await self._send(shard, self._sub_frame(tokens, "unsubscribe"))
            self.store.mark_feed_down(tokens)
            await self._add(tokens, exclude=shard)
            await self._drop_empty_shards()  # (before the next move could refill it)
            self._compactions += 1
            log.info("ws shard %d: compacted (%d assets moved)", shard.index, len(tokens))

    async def _drop_empty_shards(self) -> None:
        for shard in [s for s in self._shards if not s.assets]:
            self._shards.remove(shard)
            self.store.forget_feed_group(shard)
            if shard.task is not None:
                shard.task.cancel()
                await asyncio.gather(shard.task, return_exceptions=True)
                shard.task = None
            log.info("ws shard %d: closed (no assets left)", shard.index)

    # ------------------------------------------------------------------ connection lifecycle
    def _start(self, shard: _Shard) -> None:
        if shard.task is None or shard.task.done():
            shard.task = asyncio.create_task(self._shard_loop(shard), name=f"apab-ws-shard-{shard.index}")

    def _backoff_s(self, failures: int) -> float:
        """Exponential backoff (base doubling, capped) with jitter in [50%, 100%]."""
        delay = min(self._backoff_cap_s, self._backoff_base_s * (2 ** min(failures, 32)))
        return delay * (0.5 + 0.5 * self._rand())

    async def _shard_loop(self, shard: _Shard) -> None:
        failures = 0
        while True:
            healthy = False
            refused = False
            try:
                healthy = await self._session(shard)
            except asyncio.CancelledError:
                raise
            except _Refused:
                refused = True  # (the gate logged it: one line per change of state, not per attempt)
            except Exception as exc:
                log.warning("ws shard %d: connection failed: %s", shard.index, exc)
            finally:
                self._on_disconnect(shard)
            if refused and self._gate.stops_opening():
                shard.reconnects += 1
                continue  # no retry of its own: the next open waits at the gate (one try per wait for all)
            failures = 0 if healthy else failures + 1
            delay = self._backoff_s(failures)
            log.info("ws shard %d: reconnecting in %.1fs", shard.index, delay)
            await self._sleep(delay)
            shard.reconnects += 1

    def _on_disconnect(self, shard: _Shard) -> None:
        shard.connected = False
        shard.conn = None
        shard.pending.clear()  # mark_feed_down below supersedes them
        shard.lagging = False
        shard.recycle_waiting = False
        shard.recycle_local = False
        shard.pings.clear()
        self.store.set_group_up(shard, False)
        if shard.assets:
            self.store.mark_feed_down(list(shard.assets))

    def _set_pace(self, pace: float) -> None:
        """The gate's pace of all processes together: this process's share."""
        self._opens.set_rate(pace / self._procs if math.isfinite(pace) else 0.0)

    async def _open(self) -> Any:
        while True:
            trying = await self._gate.admit()  # waits while the exchange refuses connections
            if trying:
                break  # (the try is not paced: one per wait)
            await self._opens.acquire()  # paced: a mass reconnect is spread out
            if not self._gate.stops_opening():  # refused while it waited for its slot: back to the gate
                break
        try:
            conn = self._connect(self.url)
            if inspect.isawaitable(conn):
                conn = await conn
        except Exception as exc:
            status = refusal_status(exc)
            _release_failed_open(exc)
            if status is None:
                raise  # a network failure: the usual back-off
            self._gate.refused(status, trying)
            raise _Refused(status) from exc
        self._gate.accepted(trying)
        return conn

    async def _session(self, shard: _Shard) -> bool:
        """One connection's lifetime. Returns True if at least one frame was received."""
        try:
            conn = await self._open()
        except Exception as exc:
            key = "refused" if isinstance(exc, _Refused) else "connect_failed"
            self._reconnect_reasons[key] = self._reconnect_reasons.get(key, 0) + 1
            raise
        shard.conn = conn
        shard.session_frames = 0
        shard.rx = _stamp_receipts(conn, self._wall_fn)
        tasks: list[asyncio.Task[None]] = []
        opened = False
        reason = "stopped"
        try:
            shard.last_frame_mono = self._clock()  # the pong watchdog starts at connect time
            self._reset_lag(shard)
            sent = list(shard.assets)
            await conn.send(self._sub_frame(sent))
            now = self._clock()
            for t in sent:
                self._last_resync[t] = now
            shard.connected = True
            shard.connected_at = self._clock()
            self.store.set_group_up(shard, True)
            log.info("ws shard %d: connected, %d assets", shard.index, len(sent))
            if self._tee is not None:  # every asset the connection carries once _reconcile has run
                opened = True
                self._emit("open", shard.index, {"assets": list(shard.assets)})
            await self._reconcile(shard, sent)
            tasks = [
                asyncio.create_task(self._read_loop(shard, conn)),
                asyncio.create_task(self._ping_loop(shard, conn)),
            ]
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for t in done:
                if not t.cancelled() and t.exception() is not None:
                    log.warning("ws shard %d: connection lost: %s", shard.index, t.exception())
            reason = shard.end_reason or _end_reason(tasks[0], tasks[1], self.pong_timeout_s)
            return shard.session_frames > 0
        except Exception as exc:
            reason = f"error: {exc}"
            raise
        finally:
            for t in tasks:
                t.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            shard.connected = False
            if reason != "stopped":
                key = _reason_key(reason)
                self._reconnect_reasons[key] = self._reconnect_reasons.get(key, 0) + 1
            if opened:
                self._emit("close", shard.index, {"reason": reason})
            try:
                with contextlib.suppress(Exception):
                    await conn.close()
            finally:  # nothing of this session stays reachable from the closed connection or the shard
                _release_conn(conn)
                if shard.conn is conn:
                    shard.conn = None
                shard.rx = None

    async def _reconcile(self, shard: _Shard, sent: list[str]) -> None:
        """Fix up assets added/removed while the initial frame was in flight."""
        sent_set = set(sent)
        added = [t for t in shard.assets if t not in sent_set]
        removed = [t for t in sent if t not in shard.assets]
        if removed:
            await self._send(shard, self._sub_frame(removed, "unsubscribe"))
        if added:
            await self._send(shard, self._sub_frame(added, "subscribe"))

    async def _ping_loop(self, shard: _Shard, conn: Any) -> None:
        """Send text PING every interval; check the socket's lag; return (ending the session)
        when the socket is silent or has been lagging for ``lag_recycle_s``."""
        while True:
            await self._sleep(self.ping_interval_s)
            now = self._clock()
            last = shard.last_frame_mono if shard.last_frame_mono is not None else now
            silence = now - last
            if silence > self.pong_timeout_s:
                log.warning("ws shard %d: no frame/PONG for %.1fs, reconnecting", shard.index, silence)
                return
            recycle = self._check_lag(shard, now)
            if not shard.lagging:
                shard.recycle_local = False
            if recycle and self._local_late(shard, now):  # this process is late, not the socket: kept
                recycle = False
            if shard.recycle_waiting and not shard.lagging:  # recovered while it waited its turn: no recycle
                shard.recycle_waiting = False
                self._lag_recycles_spared += 1
            if recycle and self._gate.stops_opening():  # refused: it stays (unusable while late), not closed
                recycle = False  # to be reopened; recycled once the opening resumes
                if not shard.recycle_held:
                    shard.recycle_held = True
                    self._gate.recycles_held += 1
                    log.warning("ws shard %d: lagging for %.0fs, kept: the exchange refuses new connections",
                                shard.index, now - shard.lagging_since)
            if recycle and self._lag_min_gap_s > 0.0 and not self._lag_turn(shard, now):
                recycle = False  # its turn has not come: it stays (unusable while late)
            if recycle:
                self._lag_recycles += 1
                self._last_lag_recycle = now
                shard.end_reason = f"lag: lagging for {now - shard.lagging_since:.1f}s (lag {shard.lag_ms or 0:.0f} ms)"
                log.warning("ws shard %d: %s - reconnecting for fresh snapshots", shard.index, shard.end_reason)
                return
            self._roll()
            sent = self._clock()
            shard.pings.append(sent)
            if math.isfinite(self._max_lag_ms):  # unanswered past the limit: lagging at that moment, not
                with contextlib.suppress(RuntimeError):  # at the next check (up to a ping interval later)
                    delay = self._max_lag_ms / 1000.0 + 0.001
                    asyncio.get_running_loop().call_later(delay, self._ping_overdue, shard, sent,
                                                          time.monotonic() + delay)
            await conn.send(PING_TEXT)

    # ------------------------------------------------------------------ lag
    def _reset_lag(self, shard: _Shard) -> None:
        shard.lag_cur = []
        shard.lag_hist.clear()
        shard.pings.clear()
        shard.pong_rtt_ms = shard.lag_ms = None
        shard.lagging = False
        shard.end_reason = None
        shard.recycle_held = False
        shard.recycle_waiting = False
        shard.recycle_local = False
        self.store.set_group_lag(shard, None, False)

    def _lag_turn(self, shard: _Shard, now: float) -> bool:
        """The pacing of the lag recycles (``lag_recycle_min_gap_s`` > 0), asked at the check of a
        socket that is due: True when it may be closed now. When most sockets lag together the
        cause is the line or the exchange, not a socket: reopening them all in the same seconds
        cures nothing and asks for a snapshot of every book on a line that is already behind. So
        after one lag recycle of this feed the next waits at least the gap, and of the sockets
        waiting the one lagging longest goes first. A socket that waits stays lagging (its books
        unusable) and is not recycled at all if it recovers meanwhile. A single late socket is
        recycled as without the pacing (no recycle within the gap, nobody waiting before it)."""
        last = self._last_lag_recycle
        turn = last is None or now - last >= self._lag_min_gap_s
        if turn:
            mine = (shard.lagging_since, shard.index)
            fresh = now - 3.0 * self.ping_interval_s  # (a socket whose checks stopped does not hold the others)
            turn = not any(o is not shard and o.recycle_waiting and o.connected and o.lagging
                           and o.recycle_wait_at >= fresh and (o.lagging_since, o.index) < mine for o in self._shards)
        if turn:
            return True
        if not shard.recycle_waiting:
            shard.recycle_waiting = True
            self._lag_recycles_postponed += 1
            log.info("ws shard %d: lagging for %.0fs, its reconnect waits its turn (one lag reconnect per %gs)",
                     shard.index, now - shard.lagging_since, self._lag_min_gap_s)
        shard.recycle_wait_at = now
        return False

    def _lag_over(self, shard: _Shard, lag_ms: float, now: float | None = None) -> None:
        """A lag sample above the limit (taken at ``now``, default: the frame being handled):
        the socket is lagging from now on (books unusable)."""
        if now is None:
            now = shard.last_frame_mono if shard.last_frame_mono is not None else self._clock()
        shard.last_over = now
        if not shard.lagging:
            shard.lagging = True
            shard.lagging_since = now
            shard.lag_ms = lag_ms
            self._lag_episodes += 1
            self.store.set_group_lag(shard, lag_ms, True)
            log.warning("ws shard %d: lagging (%.0f ms behind the exchange, limit %.0f ms): its %d books are not"
                        " usable", shard.index, lag_ms, self._max_lag_ms, len(shard.assets))

    def _ping_overdue(self, shard: _Shard, sent: float, due: float | None = None) -> None:
        """Timer, ``max_feed_lag_ms`` after a PING: still unanswered (its PONG queues behind every
        frame the server sent before it), the connection is behind by more than the limit: its
        books are unusable from now (``OrderBookStore.set_group_lag``), not from the next check.

        Unless the timer proves nothing (``due``: when it should have fired, ``time.monotonic``):
        fired late by more than a sixth of the limit, the loop was held and the PONG may be
        waiting unhandled in this process. Then nothing is marked; the next check decides."""
        if not shard.connected or not shard.pings or shard.pings[0] != sent:
            return
        now = self._clock()
        waiting = (now - sent) * 1000.0
        if waiting > self._max_lag_ms:
            if due is not None and time.monotonic() - due > self._overdue_margin_s:
                self._overdue_skipped += 1
                return
            self._lag_over(shard, waiting, now)

    def _drift_tick(self, due: float) -> None:
        """The drift probe: how late this timer fired (``due``: ``time.monotonic``), then the next."""
        t = time.monotonic()
        self._note_drift(self._clock(), max(0.0, (t - due) * 1000.0))
        if self._running:
            with contextlib.suppress(RuntimeError):
                self._drift_handle = asyncio.get_running_loop().call_later(
                    DRIFT_PERIOD_S, self._drift_tick, t + DRIFT_PERIOD_S)

    def _note_drift(self, at: float, late_ms: float) -> None:
        drift = self._drift
        drift.append((at, late_ms))
        cutoff = at - self._drift_keep_s
        while drift and drift[0][0] < cutoff:
            drift.popleft()

    def _local_late_ms(self, now: float) -> float:
        """How late THIS process has been over the last ``lag_recover_s``: the worst of the drift
        probe (a timer's lateness: the loop held) and the frame wait (the p95 of each second:
        messages received and not handled yet: the loop busy). Neither depends on the network."""
        since = now - self._lag_recover_s
        worst = 0.0
        for at, ms in reversed(self._drift):
            if at < since:
                break
            if ms > worst:
                worst = ms
        for at, p95, _mx, _n in reversed(self._wait_hist):
            if at < since:
                break
            if p95 > worst:
                worst = p95
        cur = self._wait_cur
        if cur:
            vals = sorted(cur)
            worst = max(worst, vals[int(0.95 * (len(vals) - 1))])
        return worst

    def _local_late(self, shard: _Shard, now: float) -> bool:
        """A socket due for a lag recycle while this process was late itself (local lateness at
        least half of ``max_feed_lag_ms`` within ``lag_recover_s``): its lag says nothing certain
        about the socket and reopening it cures nothing. Kept (counted once per episode); while
        it stays lagging it is asked again at every check, so it is recycled once the
        loop has been on time for ``lag_recover_s`` - by then its lag samples above the limit
        were all taken with the loop on time."""
        late = self._local_late_ms(now)
        if late < self._local_ms:
            return False
        if not shard.recycle_local:
            shard.recycle_local = True
            self._lag_recycles_local += 1
            log.info("ws shard %d: lagging for %.0fs but this process is %.0f ms late itself: not reconnected",
                     shard.index, now - shard.lagging_since, late)
        return True

    def _check_lag(self, shard: _Shard, now: float) -> bool:
        """Once per ping interval: the socket's lag over the window, the unanswered PING, the
        recovery (no sample above the limit for ``lag_recover_s``); True when the socket has been
        lagging for ``lag_recycle_s`` (recycle it)."""
        hist = shard.lag_hist
        if shard.lag_cur:
            cur, shard.lag_cur = shard.lag_cur, []
            hist.append((now, max(cur), cur))
        cutoff = now - self._lag_window_s
        while hist and hist[0][0] <= cutoff:
            hist.popleft()
        lag = max(m for _, m, _ in hist) if hist else None
        if shard.pong_rtt_ms is not None and (lag is None or shard.pong_rtt_ms > lag):
            lag = shard.pong_rtt_ms
        if shard.pings:
            waiting = (now - shard.pings[0]) * 1000.0
            if lag is None or waiting > lag:
                lag = waiting
            if waiting > self._max_lag_ms:
                self._lag_over(shard, waiting, now)
        shard.lag_ms = lag
        if shard.lagging and now - shard.last_over >= self._lag_recover_s:
            shard.lagging = False
            log.info("ws shard %d: no longer lagging (lag %s ms for %.0fs)", shard.index,
                     "?" if lag is None else f"{lag:.0f}", now - shard.lagging_since)
        self.store.set_group_lag(shard, lag, shard.lagging)
        return shard.lagging and now - shard.lagging_since >= self._lag_recycle_s

    def _roll(self, force: bool = False) -> None:
        """At most once per ``ROLL_S`` (or ``force``): fold the load counts into the store's
        decayed rates, update the sockets' frames/s and bytes/s, close a clock-offset bucket."""
        now = self._clock()
        dt = now - self._rolled_at
        if dt < ROLL_S and not force:
            return
        self._rolled_at = now
        roll = getattr(self.store, "roll_load", None)
        if callable(roll):
            roll()
        tau = float(getattr(self.store, "load_tau_s", 60.0) or 60.0)
        span = now - self._rates_at
        if span > 0:
            self._rates_at = now
            k = math.exp(-span / tau)
            for s in self._shards:
                f0, b0 = s.rolled
                s.frames_rate = s.frames_rate * k + (s.frames - f0) / tau
                s.bytes_rate = s.bytes_rate * k + (s.bytes - b0) / tau
                s.rolled = (s.frames, s.bytes)
        cur = self._wait_cur
        if cur:
            self._wait_cur = []
            cur.sort()
            self._wait_hist.append((now, cur[int(0.95 * (len(cur) - 1))], cur[-1], len(cur)))
        hist = self._wait_hist
        while hist and hist[0][0] <= now - WAIT_WINDOW_S:
            hist.popleft()
        if now - self._bucket_at >= FEED_BUCKET_S:
            self._bucket_at = now
            if math.isfinite(self._lag_floor):
                self.clock_offset.add_bucket_min(self._lag_floor + self._offset_ms)
            self._lag_floor = math.inf
            self._set_offset(self.clock_offset.offset_ms)
            self.clock_offset.check_warning()

    def _set_offset(self, offset_ms: float) -> None:
        """Apply a new clock offset (the current bucket's lowest lag keeps its raw value)."""
        if math.isfinite(self._lag_floor):
            self._lag_floor += self._offset_ms - offset_ms
        self._lag_base += self._offset_ms - offset_ms
        self._offset_ms = offset_ms

    async def _clock_loop(self) -> None:
        """Sample the CLOB server time at start and every ``clock_interval_s`` (clock offset)."""
        assert self._server_time is not None
        while True:
            try:
                samples = await sample_server_clock(self._server_time, self._wall_ms, self._sleep)
                if samples:
                    self.clock_offset.add_http_batch(samples, at_ms=self._wall_ms())
                    self._set_offset(self.clock_offset.offset_ms)
                    self.clock_offset.check_warning()
                    log.info("feed: clock offset %+.0f ms (HTTP %+.0f +- %.0f ms from %d samples; feed %s)",
                             self._offset_ms, self.clock_offset.http_ms or 0.0, self.clock_offset.http_error_ms or 0.0,
                             len(samples), self.clock_offset.feed_ms)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("feed: clock offset sampling failed")
            if not (self._clock_interval_s > 0 and math.isfinite(self._clock_interval_s)):
                return
            await self._sleep(self._clock_interval_s)

    async def _read_loop(self, shard: _Shard, conn: Any) -> None:
        pump = getattr(conn, "pump", None)
        if pump is not None and callable(pump):  # the core's sockets: frames handled in its drain
            await pump(self, shard)
            return
        # the CPU ledger's ``frames`` section: every frame timed (decode + _process_frame; about
        # 0.15 us a frame against ~70 us of CPU: measured)
        from apab.observe.cpu_ledger import LEDGER  # noqa: PLC0415 - (apab.observe imports this module)

        perf = time.perf_counter
        async for raw in conn:
            t0 = perf()
            text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes | bytearray) else str(raw)
            resync = self._process_frame(shard, text)
            LEDGER.frames_s += perf() - t0
            LEDGER.frames += 1
            if resync:
                await self._request_resync(resync)

    # ------------------------------------------------------------------ frame handling
    def _process_frame(self, shard: _Shard, text: str) -> set[str]:
        """Apply one frame to the store. Returns tokens whose book needs a fresh snapshot.

        Any frame - also a bare ``PONG`` or ``NO NEW ASSETS`` - proves the connection is
        delivering, so it marks every book of the shard alive (quiet books stay fresh). A
        ``PONG`` answers the oldest PING: its round trip is a lag sample."""
        wall = self._wall_fn()
        self._lag_base = wall * self._wall_scale - self._offset_ms
        rx = shard.rx
        if rx:
            got = rx.popleft()
            if got is not None:
                self._wait_cur.append((wall - got) * self._wall_scale)
        store = self.store
        now = shard.last_frame_mono = self._clock()
        shard.frames += 1
        shard.session_frames += 1
        size = len(text)
        shard.bytes += size
        if text == PONG_REPLY:
            self._other_bytes += size
            pings = shard.pings
            if pings:
                rtt = (now - pings.popleft()) * 1000.0
                shard.pong_rtt_ms = rtt
                if rtt > self._max_lag_ms:
                    self._lag_over(shard, rtt)
        else:
            tee = self._tee
            if tee is not None:
                try:
                    tee("ws", shard.index, text)
                except Exception:
                    self._tee_failed()
        if shard.assets:
            store.mark_group_alive(shard)  # every book of the shard: alive
        core = self._core
        if core is not None and text[:1] in ("[", "{") and type(shard.assets) is AssetSet:
            done = core(text, shard, shard.assets, shard.pending, self._wanted())
            if done is not None:  # decoded and applied by the compiled core (else: refused, the Python path below)
                return self._core_done(shard, done)
        events = parse_frame(text)
        if not events:
            stripped = text.strip()
            if stripped and stripped not in _BENIGN_TEXT and stripped[0] not in "[{":
                log.info("ws shard %d: text frame %r", shard.index, stripped[:200])
            if text != PONG_REPLY:
                self._other_bytes += size
            if not shard.pending:
                return set()
            resync: set[str] = set()
        else:
            resync = set()
            self._event_bytes = size / len(events)
            for ev in events:
                try:
                    self._handle_event(shard, ev, resync)
                except Exception:
                    self._handler_errors += 1
                    log.exception("ws shard %d: failed to handle %r event", shard.index, ev.get("event_type"))
        if shard.pending:
            self._expire_pending(shard, resync)
        return resync

    def _wanted(self) -> frozenset[str] | None:
        """The event types to hand to on_event (None: all)."""
        if self._on_event is None:
            return frozenset()
        return self.forward_kinds

    def _core_done(self, shard: _Shard, done: tuple) -> set[str]:
        """What the core's batch leaves to the feed, in the order the Python path does it: the
        lag samples, the connection's pending books, the counters, the other bytes, the
        forwarded events, then the pending deadlines."""
        resync_l, (lag, usab), pops, counters, other, fwd = done
        resync = set(resync_l)
        # the lag samples where the Python path takes them: after the usability changes before them
        extend = self.store.usab_extend
        at = 0
        for ts, pos in lag:
            if pos > at:
                extend(usab[at:pos])
                at = pos
            self._lag_sample(shard, ts)
        if at < len(usab):
            extend(usab[at:])
        if pops:
            pending = shard.pending
            now = shard.last_frame_mono if shard.last_frame_mono is not None else self._clock()
            timeout = self._pending_timeout_s
            for op, token, reason in pops:
                if op == 0:
                    pending.pop(token, None)
                elif op == 1:  # became pending: a new deadline (at the end of the order)
                    pending.pop(token, None)
                    pending[token] = (now + timeout, reason)
                else:  # still pending: keep its deadline
                    entry = pending.get(token)
                    pending[token] = (now + timeout, reason) if entry is None else (entry[0], reason)
        dm, td, ps, pc, psn, dws, eb = counters
        self._event_bytes = eb
        self._dirty_marks += dm
        self._top_dirty += td
        self._pending_set += ps
        self._pending_cleared += pc
        self._pending_snapshot += psn
        self._deltas_without_snapshot += dws
        n_other, unknown = other
        for _ in range(n_other):  # (one addition per event, as the Python path)
            self._other_bytes += eb
        for etype in unknown:
            log.debug("ws: ignoring event_type %r", etype)
        for kind, key, raw in fwd:
            if key is not None:
                k = (kind, *key)
                if k in self._forwarded:
                    continue  # the same broadcast arrives on every shard
                self._forwarded[k] = None
                while len(self._forwarded) > _DEDUP_CAPACITY:
                    self._forwarded.popitem(last=False)
            if raw is not None:
                self._forward(json.loads(raw))
        if shard.pending:
            self._expire_pending(shard, resync)
        return resync

    def _count(self, token: str, msgs: int, entries: int, nbytes: float) -> None:
        """Load of one token (not on the price_change path, which inlines it)."""
        acc = self._load_acc
        rec = acc.get(token)
        if rec is None:
            acc[token] = [msgs, entries, nbytes]
        else:
            rec[0] += msgs
            rec[1] += entries
            rec[2] += nbytes

    def _lag_sample(self, shard: _Shard, ts: int) -> None:
        """A message whose exchange timestamp is its send time (price_change, last_trade_price;
        the price_change path inlines this)."""
        lag = self._lag_base - ts
        if lag < self._lag_floor:
            lag = self._new_low(lag)
        shard.lag_cur.append(lag)
        if lag > self._max_lag_ms:
            self._lag_over(shard, lag)

    def _new_low(self, lag: float) -> float:
        """The lowest lag of the clock bucket so far (rare). Without any offset estimate yet, the
        fastest frame so far defines the offset (its lag is 0). Returns the sample's lag."""
        raw = lag + self._offset_ms
        off = self.clock_offset
        if off.provisional is None or raw < off.provisional:
            off.provisional = raw
            if off.feed_ms is None and off.http_ms is None:
                self._set_offset(raw)
                lag = 0.0
        self._lag_floor = lag
        return lag

    def _expire_pending(self, shard: _Shard, resync: set[str]) -> None:
        """Books of this connection still pending at their deadline: dirty + resync. Runs after
        the frame's own entries, so a frame that was queued behind a stalled event loop still
        gets to confirm its book first."""
        pending = shard.pending
        now = shard.last_frame_mono if shard.last_frame_mono is not None else self._clock()
        store = self.store
        while pending:
            token, (deadline, reason) = next(iter(pending.items()))
            if deadline > now:
                return  # ordered by deadline
            del pending[token]
            if store.is_pending(token):  # else a snapshot or a dirty mark came first
                self._pending_expired += 1
                self._top_dirty += 1
                self._dirty(token, f"top-of-book check failed: {reason} (not confirmed within "
                                   f"{self._pending_timeout_s:g}s)", resync)

    def _handle_event(self, shard: _Shard, ev: dict, resync: set[str]) -> None:
        etype = ev.get("event_type")
        if etype == "book":
            self._on_book(shard, ev, resync)
        elif etype == "price_change":
            self._on_price_change(shard, ev, resync)
        elif etype == "tick_size_change":
            self._on_tick_size_change(shard, ev, resync)
        elif etype in _FORWARD_PER_ASSET:
            token = str(ev.get("asset_id", ""))
            if token in shard.assets:
                self._count(token, 1, 0, self._event_bytes)
                if etype == "last_trade_price":
                    self._on_last_trade(shard, token, ev)
                self._forward(ev)
            else:
                self._other_bytes += self._event_bytes
        elif etype in _FORWARD_ANY:
            self._other_bytes += self._event_bytes
            key = (etype, str(ev.get("market", "")), str(ev.get("id", "")), str(ev.get("timestamp", "")))
            if key in self._forwarded:
                return  # the same broadcast arrives on every shard
            self._forwarded[key] = None
            while len(self._forwarded) > _DEDUP_CAPACITY:
                self._forwarded.popitem(last=False)
            self._forward(ev)
        else:
            self._other_bytes += self._event_bytes
            log.debug("ws: ignoring event_type %r", etype)

    def _forward(self, ev: dict) -> None:
        if self._on_event is None:
            return
        kinds = self.forward_kinds
        if kinds is not None and ev.get("event_type") not in kinds:
            return
        try:
            self._on_event(ev)
        except Exception:
            self._handler_errors += 1
            log.exception("ws: on_event callback failed for %r", ev.get("event_type"))

    def _dirty(self, token: str, reason: str, resync: set[str]) -> None:
        self._dirty_marks += 1
        self.store.mark_dirty(token, reason)
        resync.add(token)

    def _on_book(self, shard: _Shard, ev: dict, resync: set[str]) -> None:
        token = str(ev.get("asset_id", ""))
        if token not in shard.assets:
            return
        bids, asks = _levels(ev.get("bids")), _levels(ev.get("asks"))
        if bids is None or asks is None:
            self._dirty(token, "malformed book snapshot", resync)
            return
        self._count(token, 1, len(bids) + len(asks), self._event_bytes)
        book_hash = ev.get("hash")
        if shard.pending and shard.pending.pop(token, None) is not None and self.store.is_pending(token):
            self._pending_snapshot += 1  # apply_snapshot below clears it
        # Array order is unreliable (docs disagree); the store sorts levels itself.
        self.store.apply_snapshot(
            token,
            bids,
            asks,
            exchange_ts_ms=_ms(ev.get("timestamp")),
            tick_size=_positive(ev.get("tick_size")),
            min_order_size=_positive(ev.get("min_order_size")),
            book_hash=str(book_hash) if book_hash not in (None, "") else None,
        )

    def _on_price_change(self, shard: _Shard, ev: dict, resync: set[str]) -> None:
        entries = ev.get("price_changes")
        if not isinstance(entries, list):
            # Pre-2025-09-15 schema (root asset_id + changes[]) is gone; never guess.
            token = str(ev.get("asset_id", ""))
            if token in shard.assets:
                self._dirty(token, "price_change without price_changes[]", resync)
            return
        ts = _ms(ev.get("timestamp"))
        if ts is not None:  # (inlined _lag_sample: the hot path)
            lag = self._lag_base - ts
            if lag < self._lag_floor:
                lag = self._new_low(lag)
            shard.lag_cur.append(lag)
            if lag > self._max_lag_ms:
                self._lag_over(shard, lag)
        last_top: dict[str, dict] = {}  # token -> its last applied entry
        broken: set[str] = set()
        store = self.store
        assets = shard.assets
        acc = self._load_acc
        per_entry = self._event_bytes / len(entries) if entries else 0.0
        has_snapshot = store.has_snapshot
        apply_level = store.apply_level
        sides = _SIDES
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            token = entry.get("asset_id", "")
            if type(token) is not str:
                token = str(token)
            if token not in assets:
                continue
            rec = acc.get(token)
            if rec is None:
                acc[token] = [0, 1, per_entry]
            else:
                rec[1] += 1
                rec[2] += per_entry
            if token in broken:
                continue
            if not has_snapshot(token):
                # No snapshot yet (initial dump pending): the delta cannot be applied.
                self._deltas_without_snapshot += 1
                resync.add(token)
                broken.add(token)
                continue
            # The usual entry ("BUY"/"SELL", price and size as plain decimal strings) is applied
            # here; anything else goes through _apply_entry, which decides (and marks dirty).
            side = entry.get("side")
            side = sides.get(side) if type(side) is str else None
            price, size = entry.get("price"), entry.get("size")
            if side is not None and type(price) is str and type(size) is str:
                try:
                    p, q = float(price), float(size)
                except ValueError:
                    p = q = -1.0
                if 0.0 < p < 1.0 and 0.0 <= q < _INF:
                    apply_level(token, side, p, q, ts)
                    last_top[token] = entry
                    continue
            if not self._apply_entry(token, entry, ts, resync):
                broken.add(token)
                continue
            last_top[token] = entry
        # best_bid/best_ask are the asset's top after the whole exchange batch, which Polymarket
        # may split over several frames: checking the last entry of each asset after the whole
        # message is right, and a mismatch only makes the book pending until a later frame of the
        # batch confirms it (see the module docstring).
        pending = shard.pending
        for token, last in last_top.items():
            acc[token][0] += 1  # one message for each token it changed
            if token in broken:
                continue
            top = store.top(token)  # the book's best prices, without building a snapshot
            if top is None:
                continue
            reason = (_top_mismatch(top[0], last.get("best_bid"), bid=True)
                      or _top_mismatch(top[1], last.get("best_ask"), bid=False))
            if reason is None:
                # (the feed alone makes books pending, each with a deadline here: no deadline, not pending)
                if pending and pending.pop(token, None) is not None and store.clear_pending(token):
                    self._pending_cleared += 1  # confirmed: usable again, readers woken
                continue
            if reason.startswith("unparseable"):  # not a split batch: a value we cannot read
                self._top_dirty += 1
                self._dirty(token, f"top-of-book check failed: {reason}", resync)
            elif store.mark_pending(token, reason):  # a consistent book: wait for the rest of its batch
                pending.pop(token, None)
                now = shard.last_frame_mono if shard.last_frame_mono is not None else self._clock()
                pending[token] = (now + self._pending_timeout_s, reason)
                self._pending_set += 1
            elif store.is_pending(token):  # still pending: keep its deadline
                entry = pending.get(token)
                if entry is None:  # (a deadline lost by a disconnect race): start one
                    now = shard.last_frame_mono if shard.last_frame_mono is not None else self._clock()
                    pending[token] = (now + self._pending_timeout_s, reason)
                else:
                    pending[token] = (entry[0], reason)
            else:  # already dirty (or waiting for the feed's snapshot): ask again
                self._top_dirty += 1
                self._dirty(token, f"top-of-book check failed: {reason}", resync)

    def _apply_entry(self, token: str, entry: dict, ts: int | None, resync: set[str]) -> bool:
        """Apply one price_change entry; mark dirty (and return False) if it is unusable."""
        side_raw = entry.get("side", "")
        side = _SIDES.get(side_raw) if type(side_raw) is str else None  # the usual exact "BUY" / "SELL"
        if side is None:
            side_raw = str(side_raw).strip().upper()
            side = Side(side_raw) if side_raw in (Side.BUY, Side.SELL) else None
        price, size = _num(entry.get("price")), _num(entry.get("size"))
        if side is None:
            self._dirty(token, f"price_change with bad side {entry.get('side')!r}", resync)
            return False
        if price is None or not 0 < price < 1:
            self._dirty(token, f"price_change with bad price {entry.get('price')!r}", resync)
            return False
        if size is None or size < 0:
            # A missing size is NOT zero: the level's state is unknown.
            self._dirty(token, f"price_change with bad size {entry.get('size')!r}", resync)
            return False
        # VERIFY-LIVE: size is the new absolute level size in every case (incl. trades).
        self.store.apply_level(token, side, price, size, ts)
        return True

    def _on_last_trade(self, shard: _Shard, token: str, ev: dict) -> None:
        """``last_trade_price``: kept per token in the store; its timestamp is a lag sample."""
        ts = _ms(ev.get("timestamp"))
        if ts is not None:
            self._lag_sample(shard, ts)
        price = _num(ev.get("price"))
        if price is None:
            return
        setter = getattr(self.store, "set_last_trade", None)
        if setter is not None:
            side = ev.get("side")
            setter(token, price, _num(ev.get("size")), str(side) if side not in (None, "") else None, ts,
                   int(self._lag_base + self._offset_ms))

    def _on_tick_size_change(self, shard: _Shard, ev: dict, resync: set[str]) -> None:
        token = str(ev.get("asset_id", ""))
        if token not in shard.assets:
            return
        self._count(token, 1, 0, self._event_bytes)
        tick = _num(ev.get("new_tick_size"))
        if tick is None or not 0 < tick < 1:
            self._dirty(token, f"bad new_tick_size {ev.get('new_tick_size')!r}", resync)
            return
        self.store.set_tick_size(token, tick)

    # ------------------------------------------------------------------ resync
    async def _request_resync(self, tokens: Iterable[str]) -> None:
        """unsubscribe + subscribe dirty assets (at most once per ``resync_interval_s`` each)."""
        now = self._clock()
        by_shard: dict[_Shard, list[str]] = {}
        for t in sorted(tokens):
            shard = self._shard_of.get(t)
            if shard is None or not shard.connected:
                continue  # unsubscribed meanwhile, or the reconnect dump will cover it
            last = self._last_resync.get(t)
            if last is not None and now - last < self._resync_interval_s:
                continue
            self._last_resync[t] = now
            by_shard.setdefault(shard, []).append(t)
        for shard, ts in by_shard.items():
            self._resync_requests += len(ts)
            log.info("ws shard %d: resubscribing %d dirty assets", shard.index, len(ts))
            # VERIFY-LIVE: unsubscribe followed by subscribe yields a fresh "book" dump.
            if await self._send(shard, self._sub_frame(ts, "unsubscribe")):
                self._emit("unsub", shard.index, {"assets": ts, "resync": True})
                if await self._send(shard, self._sub_frame(ts, "subscribe")):
                    self._emit("sub", shard.index, {"assets": ts, "resync": True})
