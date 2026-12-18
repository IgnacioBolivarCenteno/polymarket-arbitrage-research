"""Local copies of Polymarket order books, kept current by the WebSocket feed.

Freshness model: a book is usable when (1) we hold a full snapshot for it, (2) no
inconsistency has been detected since (``dirty``), and (3) the feed connection carrying it
has shown signs of life recently (any frame or PONG). A quiet book on a live feed is valid -
it simply has not changed. Only the WebSocket feed vouches for liveness: a REST snapshot is
applied with ``mark_alive=False`` and becomes usable once its feed connection is alive.

A book whose feed connection dropped (:meth:`OrderBookStore.mark_feed_down`) is usable again
only after the feed's own snapshot of it (``apply_snapshot`` with ``mark_alive=True``). A REST
snapshot taken meanwhile replaces its levels but cannot clear that state: otherwise the
reconnected connection's first frame - another asset's book, a PONG - would vouch for a REST
copy the feed never confirmed. Other dirty reasons (a gap, a failed mirror check) are healed by
any snapshot, REST included.

A book can also be *pending* (:meth:`OrderBookStore.mark_pending`): the feed's top-of-book check
did not match yet, typically because Polymarket splits one exchange event into several frames
and each carries the top of book as it stands after the whole batch. A pending book is not
fresh for anyone (:meth:`OrderBookStore.get_fresh` returns None, :meth:`OrderBookStore.is_dirty`
is True), exactly like a dirty one, but no resync is asked for yet: a later frame that matches
clears it (:meth:`OrderBookStore.clear_pending`, which wakes the listeners like a book update), as
does any snapshot; the feed marks it dirty if no match comes in time. ``mark_dirty`` and
``mark_feed_down`` supersede the pending state.

Each book also remembers when its *own* data last confirmed it (a snapshot, a delta, or a
matching REST audit via :meth:`OrderBookStore.mark_validated`): :meth:`OrderBookStore.update_age_ms`.
That age is informational only (status and diagnostics), never a freshness gate: Polymarket's
market channel sends an asset's updates only when its book changes, so a healthy quiet book
ages without bound while its connection keeps answering.

Hot path: the :class:`~apab.models.BookSnapshot` of a book is built (levels sorted) once and
reused until the book changes, so reading an unchanged book again is O(1); snapshots are
immutable by convention and shared by every reader, and a change of one side keeps the other
side's sorted levels. :meth:`OrderBookStore.has_snapshot` and :meth:`OrderBookStore.top` answer
the feed's checks without building one. A feed connection's books join a *feed group*
(:meth:`OrderBookStore.join_feed_group`): one :meth:`OrderBookStore.mark_group_alive` per frame
then does what :meth:`OrderBookStore.mark_feed_alive` of all of them did, in O(1).

Usability (:meth:`OrderBookStore.usable`, :meth:`OrderBookStore.meta`): on top of the rules above,
a book is unusable while its feed connection is *lagging* (the feed measures how late its frames
arrive against their exchange timestamps and calls :meth:`OrderBookStore.set_group_lag`), so "the
socket shows life" does not vouch for a socket that delivers 20 s old frames.
:meth:`OrderBookStore.drain_usability_changes` hands out the tokens whose usability may have
changed (book states, lag flips, a connection going silent) for the runtime's consumers.

Load (:meth:`OrderBookStore.token_load`): the feed counts messages, entries and bytes per token
into :attr:`OrderBookStore.load_acc` (plain list increments on the hot path) and
:meth:`OrderBookStore.roll_load` folds them about once a second into exponentially decayed rates
(time constant :attr:`OrderBookStore.load_tau_s`), touching only the tokens that had traffic.

Mirrors (``polymarket.single_token_per_market``): a market's NO book can be derived from its YES
book (a YES bid at p for s shares is a NO ask at 1 - p for s). :meth:`OrderBookStore.set_mirrors`
names the derived tokens; every read of one (book, freshness, usability, meta, load, last trade)
answers from its source, and its listeners are called whenever the source changes.
"""

from __future__ import annotations

import logging
import math
import time
from bisect import bisect_left
from collections.abc import Callable, Hashable, Iterable
from dataclasses import dataclass, field
from itertools import starmap
from typing import Any

from apab.models import BookSnapshot, Level, Side

log = logging.getLogger(__name__)

_PRICE_DECIMALS = 6
DEFAULT_USABLE_SILENCE_MS = 3000.0  # strategy.max_book_age_ms's default; the runtime sets the real one
DEFAULT_LOAD_TAU_S = 60.0
BOOK_STATES = ("ok", "lagging", "feed_down", "awaiting_snapshot", "dirty", "unknown")


def _wall_ms() -> int:
    return int(time.time() * 1000)


@dataclass(frozen=True, slots=True)
class BookMeta:
    """How current one book is (see INTERFACES.md): ``state`` is "ok" exactly when
    :meth:`OrderBookStore.usable` is True."""

    token_id: str
    exchange_ts_ms: int | None  # exchange timestamp of the last message that changed this book
    updated_ms: int | None  # local wall-clock ms when that message was received
    lag_ms: float | None  # current lag of the book's socket, None = unknown yet
    reconnect_age_ms: float | None  # ms since this book's socket last (re)connected
    snapshot_age_ms: float | None  # ms since this book's last full snapshot (WS `book` or REST)
    state: str  # "ok" | "lagging" | "feed_down" | "awaiting_snapshot" | "dirty" | "unknown"


@dataclass(frozen=True, slots=True)
class LastTrade:
    """The last ``last_trade_price`` message of a token."""

    price: float
    size: float | None
    side: str | None  # "BUY" / "SELL" as sent (the taker's side), None when absent
    exchange_ts_ms: int | None
    received_ms: int | None


@dataclass
class _Book:
    bids: dict[float, float] = field(default_factory=dict)  # price -> size
    asks: dict[float, float] = field(default_factory=dict)
    exchange_ts_ms: int | None = None
    changed_mono: float | None = None  # clock when the last change was applied (= received: inline)
    snapshot_mono: float | None = None  # clock of the last full snapshot
    validated_mono: float = 0.0
    tick_size: float | None = None
    min_order_size: float | None = None
    book_hash: str | None = None
    has_snapshot: bool = False
    dirty: str | None = None  # reason, when the book must not be used
    # Its feed connection dropped: unusable (``dirty`` stays set) until the feed's own snapshot.
    awaiting_feed_snapshot: bool = False
    # The feed's top-of-book check failed and awaits a confirming frame (reason): unusable meanwhile
    pending: str | None = None
    # The snapshot of the current levels (None: build it at the next read); reset by every change
    snap: BookSnapshot | None = None
    # Sorted levels of each side (None: sort again at the next read); reset by a change of that side
    bid_levels: tuple[Level, ...] | None = None
    ask_levels: tuple[Level, ...] | None = None
    # The same sorted levels as lists kept up to date level by level once a side has been read
    # (None: not read since the last full snapshot), so that a read after a delta copies a list
    # instead of sorting the side and building every Level again
    bid_list: list[Level] | None = None
    ask_list: list[Level] | None = None


class OrderBookStore:
    def __init__(self, clock: Callable[[], float] = time.monotonic, *, wall_ms: Callable[[], int] | None = None,
                 usable_silence_ms: float = DEFAULT_USABLE_SILENCE_MS, load_tau_s: float = DEFAULT_LOAD_TAU_S):
        self._clock = clock
        self._wall_ms = wall_ms or _wall_ms
        # usable(): the feed must have shown life within this (the runtime sets strategy.max_book_age_ms)
        self.usable_silence_ms = float(usable_silence_ms)
        self.load_tau_s = float(load_tau_s)
        self.ts_backwards = 0  # messages whose exchange timestamp was older than the book's (not applied)
        self._books: dict[str, _Book] = {}
        self._group_members: dict[Hashable, set[str]] = {}
        self._group_lag: dict[Hashable, float] = {}  # group -> its current lag (ms)
        self._lagging: set[Hashable] = set()  # groups whose books are unusable for lag
        self._group_up: dict[Hashable, float | None] = {}  # group -> clock when it (re)connected, None: down
        self._alive_reported: dict[Hashable, bool] = {}  # group -> alive at the last drain
        self._usab: set[str] = set()  # tokens whose usability may have changed since the last drain
        # load: token -> [messages, entries, bytes] not folded yet (the feed increments these)
        self.load_acc: dict[str, list[float]] = {}
        # token -> [msg rate, entry rate, byte rate, clock of the rates, msgs total, entries total, bytes total]
        self._load: dict[str, list[float]] = {}
        self._trades: dict[str, LastTrade] = {}
        self._mirror_src: dict[str, str] = {}  # derived token -> source token
        self._mirrors_of: dict[str, tuple[str, ...]] = {}  # source token -> derived tokens
        self._mirror_snap: dict[str, tuple[BookSnapshot, BookSnapshot]] = {}  # derived -> (source snap, derived)
        self._feed_alive: dict[str, float] = {}  # token -> its own last sign of life
        # Feed groups (one per WebSocket connection): a sign of life of the group counts for a
        # token once it is later than the token's joining (or its last mark_feed_down).
        self._seq = 0  # orders group signs of life and joinings
        self._group_of: dict[str, tuple[Hashable, int]] = {}  # token -> (group, seq when it joined)
        self._group_alive: dict[Hashable, tuple[float, int]] = {}  # group -> (clock, seq) of its last sign of life
        self._listeners: list[Callable[[str], None]] = []
        # Change tracking for readers that cache what they read (apab.observe.gap): every change of
        # a book that can change what get_fresh returns for it, other than time passing, gives the
        # token (and its mirrored tokens) a new number in ``versions``; a change of a feed group or
        # of the mirrors bumps ``epoch`` (everything may have changed).
        self.versions: dict[str, int] = {}
        self.epoch = 0
        self._version = 0
        # ``top_versions``: the same numbers, but left unchanged by a change BELOW the top of the
        # book (see :meth:`apply_level`): a reader of the top of book only (the observer's gap)
        # whose tokens kept their entries and the epoch reads the same top.
        self.top_versions: dict[str, int] = {}

    # ------------------------------------------------------------------ change tracking
    def _bump(self, token_id: str, top: bool = True) -> None:
        self._version += 1
        v = self._version
        self.versions[token_id] = v
        if top:
            self.top_versions[token_id] = v
        if self._mirrors_of:
            for d in self._mirrors_of.get(token_id, ()):
                self.versions[d] = v
                if top:
                    self.top_versions[d] = v

    def now(self) -> float:
        """The store's clock (monotonic seconds)."""
        return self._clock()

    # ------------------------------------------------------------------ updates
    def apply_snapshot(
        self,
        token_id: str,
        bids: Iterable[tuple[float, float]],
        asks: Iterable[tuple[float, float]],
        exchange_ts_ms: int | None = None,
        tick_size: float | None = None,
        min_order_size: float | None = None,
        book_hash: str | None = None,
        mark_alive: bool = True,
    ) -> None:
        """Replace the whole book (levels not listed are gone) and clear any dirty or pending flag.

        ``mark_alive`` (the WebSocket feed's snapshots) also counts as a sign of life of the
        book's feed; a REST snapshot passes False: it does not prove the feed is delivering
        updates, so the book is fresh only while its feed connection is alive. A REST snapshot
        of a book whose feed connection dropped (:meth:`mark_feed_down`) replaces the levels but
        leaves the book dirty until the feed's own snapshot arrives. A derived (mirrored) token
        holds no book of its own: a snapshot of it is ignored."""
        if self._mirror_src and token_id in self._mirror_src:
            return
        b = self._books.get(token_id) or _Book()
        if not b.has_snapshot or b.dirty is not None or b.awaiting_feed_snapshot or b.pending is not None:
            self._usab.add(token_id)
        b.bids = {}
        b.asks = {}
        b.snap = b.bid_levels = b.ask_levels = b.bid_list = b.ask_list = None
        isfinite = math.isfinite
        for side_map, levels in ((b.bids, bids), (b.asks, asks)):
            for price, size in levels:
                p, s = float(price), float(size)
                if not (isfinite(p) and isfinite(s)) or s <= 0 or p <= 0 or p >= 1:
                    continue
                k = round(p, _PRICE_DECIMALS)
                side_map[k] = side_map.get(k, 0.0) + s
        old_ts = b.exchange_ts_ms
        if old_ts is None or exchange_ts_ms is None or exchange_ts_ms >= old_ts:
            b.exchange_ts_ms = exchange_ts_ms if exchange_ts_ms is not None else old_ts
        else:
            self.ts_backwards += 1  # the book's timestamp stays monotonic; the levels are replaced
        b.validated_mono = b.snapshot_mono = b.changed_mono = self._clock()
        if tick_size is not None:
            b.tick_size = float(tick_size)
        if min_order_size is not None:
            b.min_order_size = float(min_order_size)
        b.book_hash = book_hash
        b.has_snapshot = True
        b.pending = None  # a whole book: nothing left to confirm
        if mark_alive:
            b.awaiting_feed_snapshot = False
        if not b.awaiting_feed_snapshot:
            b.dirty = None
        self._books[token_id] = b
        if mark_alive:
            self._feed_alive[token_id] = b.validated_mono
        self._bump(token_id)
        self._notify(token_id)

    def apply_level(
        self, token_id: str, side: Side, price: float, size: float, exchange_ts_ms: int | None = None
    ) -> None:
        """Set the TOTAL size resting at ``price`` (0 removes the level)."""
        b = self._books.get(token_id)
        if b is None or not b.has_snapshot:
            if self._mirror_src and token_id in self._mirror_src:
                return  # a derived book follows its source only
            # A delta without a snapshot cannot be applied safely.
            self.mark_dirty(token_id, "delta before snapshot")
            return
        p, s = float(price), float(size)
        if not (math.isfinite(p) and math.isfinite(s)) or s < 0:
            self.mark_dirty(token_id, f"invalid level {price!r}/{size!r}")
            return
        if side is not Side.BUY and side is not Side.SELL:
            side = Side(side)  # a plain string (ValueError for anything but BUY / SELL)
        if side is Side.BUY:
            side_map = b.bids
            b.bid_levels = None
            levels, key, x = b.bid_list, _neg_price, -round(p, _PRICE_DECIMALS)
        else:
            side_map = b.asks
            b.ask_levels = None
            levels, key, x = b.ask_list, _price, round(p, _PRICE_DECIMALS)
        k = round(p, _PRICE_DECIMALS)
        if s == 0:
            side_map.pop(k, None)
        else:
            side_map[k] = s
        if levels is not None:  # the sorted list follows the dict (prices are unique keys)
            i = bisect_left(levels, x, key=key)
            found = i < len(levels) and levels[i].price == k
            if s == 0:
                if found:
                    del levels[i]
            elif found:
                levels[i] = Level(k, s)
            else:
                levels.insert(i, Level(k, s))
        b.snap = None
        if exchange_ts_ms is not None:
            old_ts = b.exchange_ts_ms
            if old_ts is None or exchange_ts_ms >= old_ts:
                b.exchange_ts_ms = exchange_ts_ms
            else:
                self.ts_backwards += 1  # counted, not applied: the book's timestamp stays monotonic
        b.validated_mono = b.changed_mono = self._clock()
        self._feed_alive[token_id] = b.validated_mono
        self._bump(token_id, _better_level(levels, side_map, k, side is Side.BUY) is None)
        self._notify(token_id)

    def set_tick_size(self, token_id: str, tick_size: float) -> None:
        b = self._books.get(token_id)
        if b is not None:
            b.tick_size = float(tick_size)
            b.snap = None
            self._bump(token_id)
            self._notify(token_id)

    def mark_dirty(self, token_id: str, reason: str) -> None:
        if self._mirror_src:
            token_id = self._mirror_src.get(token_id, token_id)  # a derived book is its source's
        self._usab.add(token_id)
        b = self._books.setdefault(token_id, _Book())
        if b.dirty is None:
            log.info("book %s marked dirty: %s", token_id, reason)
        b.dirty = reason
        b.pending = None  # superseded: unusable until a snapshot
        self._bump(token_id)
        self._notify(token_id)

    def mark_pending(self, token_id: str, reason: str) -> bool:
        """The feed's top-of-book check of this book failed and awaits confirmation by a later
        frame: unusable (not fresh, :meth:`is_dirty` True) until :meth:`clear_pending`, a
        snapshot or :meth:`mark_dirty`. Only a held, consistent book can become pending (a dirty
        one stays dirty). Returns True if the book became pending now (``reason`` is updated
        either way). No listener is called: the frame's own levels already notified them."""
        b = self._books.get(token_id)
        if b is None or not b.has_snapshot or b.dirty is not None or b.awaiting_feed_snapshot:
            return False
        newly = b.pending is None
        b.pending = reason
        if newly:
            self._usab.add(token_id)
            self._bump(token_id)
        return newly

    def clear_pending(self, token_id: str) -> bool:
        """A later frame confirmed the pending book: usable again; the listeners are called like
        for a book update (so its relationships are evaluated again). Returns whether it was
        pending."""
        b = self._books.get(token_id)
        if b is None or b.pending is None:
            return False
        b.pending = None
        self._usab.add(token_id)
        self._bump(token_id)
        self._notify(token_id)
        return True

    def is_pending(self, token_id: str) -> bool:
        """Whether the book awaits the confirmation of its top of book (see :meth:`mark_pending`)."""
        b = self._books.get(token_id)
        return b is not None and b.pending is not None

    def mark_feed_alive(self, token_ids: Iterable[str]) -> None:
        self._feed_alive.update(dict.fromkeys(token_ids, self._clock()))

    def join_feed_group(self, token_ids: Iterable[str], group: Hashable) -> None:
        """These tokens are carried by the feed connection ``group``: from now on each
        :meth:`mark_group_alive` of it counts as :meth:`mark_feed_alive` of every one of them
        (earlier signs of life of the group do not). A token is in one group at a time;
        :meth:`forget` takes it out."""
        self._seq += 1
        joined = (group, self._seq)
        members = self._group_members.setdefault(group, set())
        for t in token_ids:
            alive = self._group_sign(t)  # the old group's last sign of life still counts for it
            if alive is not None and alive > self._feed_alive.get(t, -math.inf):
                self._feed_alive[t] = alive
            old = self._group_of.get(t)
            if old is not None and old[0] != group:
                old_members = self._group_members.get(old[0])
                if old_members is not None:
                    old_members.discard(t)
            self._group_of[t] = joined
            members.add(t)
            self._usab.add(t)
        self.epoch += 1

    def mark_group_alive(self, group: Hashable) -> None:
        """A sign of life of feed connection ``group`` (any frame): :meth:`mark_feed_alive` of
        all its tokens, in O(1)."""
        self._seq += 1
        self._group_alive[group] = (self._clock(), self._seq)

    def forget_feed_group(self, group: Hashable) -> None:
        """The connection ``group`` is gone (its tokens left it, see :meth:`forget`)."""
        self._group_alive.pop(group, None)
        self._group_lag.pop(group, None)
        self._lagging.discard(group)
        self._group_up.pop(group, None)
        self._alive_reported.pop(group, None)
        members = self._group_members.pop(group, None)
        if members:
            self._usab.update(members)
        self.epoch += 1

    def mark_validated(self, token_ids: Iterable[str]) -> None:
        """Record that these books were just confirmed by their own data (e.g. a REST audit that
        matched them) - resets :meth:`update_age_ms`, never the feed's liveness."""
        now = self._clock()
        src = self._mirror_src
        for t in token_ids:
            if src:
                t = src.get(t, t)
            b = self._books.get(t)
            if b is not None and b.has_snapshot:
                b.validated_mono = now
                b.snap = None
                self._bump(t)

    def mark_feed_down(self, token_ids: Iterable[str]) -> None:
        """The feed connection carrying these tokens dropped (or never connected): each book is
        unusable until the feed's own snapshot of it arrives - also one that has no book yet, so
        a REST copy fetched during the outage cannot be vouched for by the reconnected
        connection either."""
        newly: list[str] = []
        for t in token_ids:
            self._feed_alive.pop(t, None)
            joined = self._group_of.get(t)
            if joined is not None:  # the group's signs of life so far no longer count for it
                self._seq += 1
                self._group_of[t] = (joined[0], self._seq)
            self._usab.add(t)
            b = self._books.setdefault(t, _Book())
            b.awaiting_feed_snapshot = True
            b.pending = None
            if b.dirty is None:
                newly.append(t)
            b.dirty = "feed disconnected"  # as mark_dirty, logged once for the whole connection
            self._bump(t)
            self._notify(t)
        if newly:
            log.info("%d book(s) marked dirty: feed disconnected (%s%s)", len(newly), newly[0],
                     ", ..." if len(newly) > 1 else "")

    def forget(self, token_ids: Iterable[str]) -> None:
        for t in token_ids:
            self._books.pop(t, None)
            self._feed_alive.pop(t, None)
            joined = self._group_of.pop(t, None)
            if joined is not None:
                members = self._group_members.get(joined[0])
                if members is not None:
                    members.discard(t)
            self._load.pop(t, None)
            self.load_acc.pop(t, None)
            self._trades.pop(t, None)
            self._usab.add(t)
            self.versions.pop(t, None)  # (a reader holding its old number re-reads: None never matches)
            self.top_versions.pop(t, None)
        self.epoch += 1

    # ------------------------------------------------------------------ reads
    def _snapshot(self, token_id: str, b: _Book) -> BookSnapshot:
        """The book's snapshot: built once (bids best first, asks best first; prices are unique
        keys) and reused until the book changes."""
        snap = b.snap
        if snap is None:
            bids = b.bid_levels
            if bids is None:
                if b.bid_list is None:
                    b.bid_list = list(starmap(Level, sorted(b.bids.items(), reverse=True)))
                bids = b.bid_levels = tuple(b.bid_list)
            asks = b.ask_levels
            if asks is None:
                if b.ask_list is None:
                    b.ask_list = list(starmap(Level, sorted(b.asks.items())))
                asks = b.ask_levels = tuple(b.ask_list)
            snap = b.snap = BookSnapshot(
                token_id=token_id, bids=bids, asks=asks, exchange_ts_ms=b.exchange_ts_ms,
                received_mono=b.validated_mono, tick_size=b.tick_size, min_order_size=b.min_order_size,
                book_hash=b.book_hash,
            )
        return snap

    def get(self, token_id: str) -> BookSnapshot | None:
        """Current book regardless of freshness (None if we never had a snapshot)."""
        if self._mirror_src and token_id in self._mirror_src:
            return self._mirrored(token_id, self.get(self._mirror_src[token_id]))
        b = self._books.get(token_id)
        if b is None or not b.has_snapshot:
            return None
        return self._snapshot(token_id, b)

    def get_fresh(self, token_id: str, max_silence_ms: float) -> BookSnapshot | None:
        """The book only if it is consistent (not dirty, not pending, not waiting for the feed's
        snapshot after a disconnect), its feed connection is not lagging and was alive within
        ``max_silence_ms``. How long ago the book itself changed does not matter (see
        :meth:`update_age_ms`)."""
        if self._mirror_src and token_id in self._mirror_src:
            return self._mirrored(token_id, self.get_fresh(self._mirror_src[token_id], max_silence_ms))
        found = self._fresh_alive(token_id, max_silence_ms)
        return None if found is None else self._snapshot(token_id, found[0])

    def _fresh_book(self, token_id: str, max_silence_ms: float) -> _Book | None:
        """:meth:`get_fresh`'s rule without building the snapshot."""
        found = self._fresh_alive(token_id, max_silence_ms)
        return None if found is None else found[0]

    def _fresh_alive(self, token_id: str, max_silence_ms: float) -> tuple[_Book, float] | None:
        """The fresh book and the sign of life it was judged fresh by (None: not fresh)."""
        b = self._books.get(token_id)
        if (b is None or not b.has_snapshot or b.dirty is not None or b.awaiting_feed_snapshot
                or b.pending is not None):
            return None
        # hot path (every token of every evaluation): silence_ms inlined (a mirrored token holds
        # no book of its own, so token_id is its own source here)
        joined = self._group_of.get(token_id)
        alive = self._feed_alive.get(token_id)
        if joined is not None:
            if self._lagging and joined[0] in self._lagging:
                return None
            group = self._group_alive.get(joined[0])
            if group is not None and group[1] > joined[1] and (alive is None or group[0] > alive):
                alive = group[0]
        if alive is None or max(0.0, (self._clock() - alive) * 1000.0) > max_silence_ms:
            return None
        return b, alive

    def fresh_entry(self, token_id: str, max_silence_ms: float) -> tuple[BookSnapshot | None, float]:
        """(:meth:`get_fresh`, the sign of life it was judged by). While the token's ``versions``
        entry and :attr:`epoch` stay the same the book stays the same and its sign of life can only
        get later: it stays fresh at least while ``(now - that) * 1000 <= max_silence_ms``."""
        if self._mirror_src and token_id in self._mirror_src:
            snap, alive = self.fresh_entry(self._mirror_src[token_id], max_silence_ms)
            return self._mirrored(token_id, snap), alive
        found = self._fresh_alive(token_id, max_silence_ms)
        if found is None:
            return None, -math.inf
        return self._snapshot(token_id, found[0]), found[1]

    def has_snapshot(self, token_id: str) -> bool:
        """Whether a snapshot is held (as :meth:`get` would return a book), without building one."""
        if self._mirror_src:
            token_id = self._mirror_src.get(token_id, token_id)
        b = self._books.get(token_id)
        return b is not None and b.has_snapshot

    def top(self, token_id: str) -> tuple[float | None, float | None] | None:
        """(best bid price, best ask price) of the book whatever its freshness (None for an empty
        side), or None without a snapshot - what :meth:`get` would show, without building it."""
        if self._mirror_src and token_id in self._mirror_src:
            top = self.top(self._mirror_src[token_id])
            if top is None:
                return None
            bid, ask = top
            return (None if ask is None else _flip(ask), None if bid is None else _flip(bid))
        b = self._books.get(token_id)
        if b is None or not b.has_snapshot:
            return None
        bids = b.bid_levels if b.bid_levels is not None else b.bid_list
        asks = b.ask_levels if b.ask_levels is not None else b.ask_list
        return (
            (bids[0].price if bids else None) if bids is not None else (max(b.bids) if b.bids else None),
            (asks[0].price if asks else None) if asks is not None else (min(b.asks) if b.asks else None),
        )

    def _group_sign(self, token_id: str) -> float | None:
        """When the token's feed group last showed life after the token joined it (or None)."""
        joined = self._group_of.get(token_id)
        if joined is None:
            return None
        group = self._group_alive.get(joined[0])
        return group[0] if group is not None and group[1] > joined[1] else None

    def silence_ms(self, token_id: str) -> float | None:
        if self._mirror_src:
            token_id = self._mirror_src.get(token_id, token_id)
        alive = self._feed_alive.get(token_id)
        if token_id in self._group_of:
            sign = self._group_sign(token_id)
            if sign is not None and (alive is None or sign > alive):
                alive = sign
        if alive is None:
            return None
        return max(0.0, (self._clock() - alive) * 1000.0)

    def update_age_ms(self, token_id: str) -> float | None:
        """Milliseconds since the book's own data (snapshot, delta, matching REST audit) last
        confirmed it, whatever the connection did meanwhile; None without a snapshot.

        Informational only (status, diagnostics), never a freshness gate: the market channel
        sends nothing for a book that does not change, so a large age on a live connection
        usually means a quiet book, not a stalled one."""
        if self._mirror_src:
            token_id = self._mirror_src.get(token_id, token_id)
        b = self._books.get(token_id)
        if b is None or not b.has_snapshot:
            return None
        return max(0.0, (self._clock() - b.validated_mono) * 1000.0)

    def is_dirty(self, token_id: str) -> bool:
        """Whether the book must not be used: no snapshot, dirty, waiting for the feed's snapshot
        after a disconnect, or pending (:meth:`mark_pending`)."""
        if self._mirror_src:
            token_id = self._mirror_src.get(token_id, token_id)
        b = self._books.get(token_id)
        return (b is None or not b.has_snapshot or b.dirty is not None or b.awaiting_feed_snapshot
                or b.pending is not None)

    def count_unusable(self, token_ids: Iterable[str]) -> tuple[int, int]:
        """(how many of ``token_ids`` :meth:`is_dirty`, how many :meth:`is_pending`) in one pass:
        the same answers as the two methods token by token, without two calls per token (the
        status counts every subscribed token every few seconds, on the event loop)."""
        books, src = self._books, self._mirror_src
        dirty = pending = 0
        for t in token_ids:
            b = books.get(t)
            if b is not None and b.pending is not None:
                pending += 1
            if src:
                b = books.get(src.get(t, t))
            if b is None or not b.has_snapshot or b.dirty is not None or b.awaiting_feed_snapshot or b.pending is not None:
                dirty += 1
        return dirty, pending

    def tokens(self) -> set[str]:
        return set(self._books)

    # ------------------------------------------------------------------ usability (INTERFACES.md)
    def _state(self, token_id: str) -> str | None:
        """BookMeta.state of a (source) token; None when the store knows nothing of it."""
        b = self._books.get(token_id)
        joined = self._group_of.get(token_id)
        group = joined[0] if joined is not None else None
        down = group is not None and group in self._group_up and self._group_up[group] is None
        up = group is not None and self._group_up.get(group) is not None
        if b is None or not b.has_snapshot:
            if b is None and group is None:
                return None
            if down or (b is not None and b.awaiting_feed_snapshot and not up):
                return "feed_down"
            return "awaiting_snapshot" if group is not None else "unknown"
        if b.awaiting_feed_snapshot:
            return "awaiting_snapshot" if up else "feed_down"
        if b.dirty is not None or b.pending is not None:
            return "dirty"
        if group is not None and group in self._lagging:
            return "lagging"
        silence = self.silence_ms(token_id)
        if silence is None or silence > self.usable_silence_ms:
            if down:
                return "feed_down"
            return "lagging" if group is not None else "unknown"  # a silent connection is a late one
        return "ok"

    def usable(self, token_id: str) -> bool:
        """The book is present and consistent, its socket alive (within :attr:`usable_silence_ms`)
        and not lagging: ``meta(token).state == "ok"``."""
        if self._mirror_src:
            token_id = self._mirror_src.get(token_id, token_id)
        return self._fresh_book(token_id, self.usable_silence_ms) is not None

    def unusable_reason(self, token_id: str) -> str | None:
        """None when :meth:`usable`, else the book's state ("lagging", "feed_down",
        "awaiting_snapshot", "dirty", "unknown")."""
        if self._mirror_src:
            token_id = self._mirror_src.get(token_id, token_id)
        if self.usable(token_id):
            return None
        state = self._state(token_id)
        return "unknown" if state is None or state == "ok" else state

    def meta(self, token_id: str) -> BookMeta | None:
        """How current the book is (None when the store knows nothing of the token). A derived
        token answers with its source's figures."""
        name = token_id
        if self._mirror_src:
            token_id = self._mirror_src.get(token_id, token_id)
        state = self._state(token_id)
        if state is None:
            return None
        if state == "ok" and not self.usable(token_id):
            state = "unknown"  # (cannot happen: the same rules; kept so "ok" always means usable)
        b = self._books.get(token_id)
        joined = self._group_of.get(token_id)
        group = joined[0] if joined is not None else None
        now = self._clock()
        up = self._group_up.get(group) if group is not None else None
        snap = b.snapshot_mono if b is not None and b.has_snapshot else None
        return BookMeta(
            token_id=name,
            exchange_ts_ms=b.exchange_ts_ms if b is not None else None,
            updated_ms=(None if b is None or b.changed_mono is None
                        else int(self._wall_ms() - (now - b.changed_mono) * 1000.0)),
            lag_ms=self._group_lag.get(group) if group is not None else None,
            reconnect_age_ms=None if up is None else max(0.0, (now - up) * 1000.0),
            snapshot_age_ms=None if snap is None else max(0.0, (now - snap) * 1000.0),
            state=state,
        )

    def drain_usability_changes(self) -> set[str]:
        """Tokens whose :meth:`usable` may have changed since the last call (single consumer:
        the runtime fans the set out). Also notices connections that went silent or came back
        (O(connections))."""
        changed, self._usab = self._usab, set()
        now = self._clock()
        limit_s = self.usable_silence_ms / 1000.0
        reported = self._alive_reported
        for group, (at, _seq) in self._group_alive.items():
            alive = now - at <= limit_s
            if reported.get(group) is not alive:
                if group in reported:
                    changed.update(self._group_members.get(group, ()))
                reported[group] = alive
        if self._mirrors_of and changed:
            for t in [t for t in changed if t in self._mirrors_of]:
                changed.update(self._mirrors_of[t])
        return changed

    # ------------------------------------------------------------------ feed groups: lag, connection
    def set_group_lag(self, group: Hashable, lag_ms: float | None, lagging: bool | None = None) -> None:
        """The feed's current lag of connection ``group`` (ms; None: unknown) and, when given,
        whether its books are unusable for lag. A flip reports every book of the group as a
        usability change."""
        if lag_ms is None:
            self._group_lag.pop(group, None)
        else:
            self._group_lag[group] = float(lag_ms)
        if lagging is None or lagging == (group in self._lagging):
            return
        if lagging:
            self._lagging.add(group)
        else:
            self._lagging.discard(group)
        self._usab.update(self._group_members.get(group, ()))
        self.epoch += 1

    def set_group_up(self, group: Hashable, up: bool) -> None:
        """Connection ``group`` (re)connected (``reconnect_age_ms`` counts from now) or went down."""
        self._group_up[group] = self._clock() if up else None
        if not up:
            self._lagging.discard(group)
            self._group_lag.pop(group, None)
        self.epoch += 1

    def is_group_lagging(self, group: Hashable) -> bool:
        return group in self._lagging

    # ------------------------------------------------------------------ load
    def roll_load(self) -> int:
        """Fold the feed's pending counts (:attr:`load_acc`) into the decayed rates; returns how
        many tokens had traffic. Rate r decays as exp(-dt / tau); n new events add n / tau, which
        makes r the events per second of an exponentially weighted window of length tau."""
        acc = self.load_acc
        if not acc:
            return 0
        now = self._clock()
        tau = self.load_tau_s if self.load_tau_s > 0 else 1.0
        load = self._load
        exp = math.exp
        for t, (m, e, by) in acc.items():
            rec = load.get(t)
            if rec is None:
                load[t] = [m / tau, e / tau, by / tau, now, m, e, by]
                continue
            k = exp(-(now - rec[3]) / tau) if now > rec[3] else 1.0
            rec[0] = rec[0] * k + m / tau
            rec[1] = rec[1] * k + e / tau
            rec[2] = rec[2] * k + by / tau
            rec[3] = now
            rec[4] += m
            rec[5] += e
            rec[6] += by
        n = len(acc)
        acc.clear()
        return n

    def token_load(self, token_id: str) -> tuple[float, float, float]:
        """Decayed (messages/s, entries/s, bytes/s) of the token (a derived token: its source's;
        the load is counted once, on the subscribed token). Counts not folded yet are included."""
        if self._mirror_src:
            token_id = self._mirror_src.get(token_id, token_id)
        rec = self._load.get(token_id)
        pend = self.load_acc.get(token_id)
        tau = self.load_tau_s if self.load_tau_s > 0 else 1.0
        if rec is None:
            if pend is None:
                return (0.0, 0.0, 0.0)
            return (pend[0] / tau, pend[1] / tau, pend[2] / tau)
        dt = self._clock() - rec[3]
        k = math.exp(-dt / tau) if dt > 0 else 1.0
        out = [rec[0] * k, rec[1] * k, rec[2] * k]
        if pend is not None:
            out = [out[i] + pend[i] / tau for i in range(3)]
        return (out[0], out[1], out[2])

    def load_totals(self, token_id: str) -> tuple[float, float, float]:
        """Lifetime (messages, entries, bytes) counted for the token (folded counts only)."""
        if self._mirror_src:
            token_id = self._mirror_src.get(token_id, token_id)
        rec = self._load.get(token_id)
        return (0.0, 0.0, 0.0) if rec is None else (rec[4], rec[5], rec[6])

    # ------------------------------------------------------------------ last trade
    def set_last_trade(self, token_id: str, price: float, size: float | None, side: str | None,
                       exchange_ts_ms: int | None, received_ms: int | None = None) -> None:
        """Keep the token's latest ``last_trade_price`` (an older exchange timestamp is ignored)."""
        old = self._trades.get(token_id)
        if old is not None and exchange_ts_ms is not None and old.exchange_ts_ms is not None \
                and exchange_ts_ms < old.exchange_ts_ms:
            return
        if received_ms is None:
            received_ms = self._wall_ms()
        self._trades[token_id] = LastTrade(float(price), size, side, exchange_ts_ms, int(received_ms))

    def last_trade(self, token_id: str) -> LastTrade | None:
        """The token's last trade print (a derived token: its source's, seen from its side)."""
        src = self._mirror_src.get(token_id) if self._mirror_src else None
        if src is None:
            return self._trades.get(token_id)
        t = self._trades.get(src)
        if t is None:
            return None
        side = {"BUY": "SELL", "SELL": "BUY"}.get(str(t.side).upper(), t.side) if t.side else t.side
        return LastTrade(_flip(t.price), t.size, side, t.exchange_ts_ms, t.received_ms)

    # ------------------------------------------------------------------ mirrors
    def set_mirrors(self, mirrors: dict[str, str] | Any) -> None:
        """Derived token -> source token (``polymarket.single_token_per_market``): the derived
        book is the source's seen from the other outcome (bid p, size s -> ask 1 - p, size s).
        Replaces the previous mapping; a derived token's own book, if any, is dropped."""
        new = {str(d): str(s) for d, s in dict(mirrors).items() if str(d) != str(s)}
        changed = set(self._mirror_src) ^ set(new)
        changed.update(d for d in new if self._mirror_src.get(d) != new[d])
        self._mirror_src = new
        by_src: dict[str, list[str]] = {}
        for d, src in new.items():
            by_src.setdefault(src, []).append(d)
            self._books.pop(d, None)
        self._mirrors_of = {src: tuple(ds) for src, ds in by_src.items()}
        self._mirror_snap = {d: v for d, v in self._mirror_snap.items() if d in new}
        self._usab.update(changed)
        self.epoch += 1

    def mirrors(self) -> dict[str, str]:
        return dict(self._mirror_src)

    def _mirrored(self, token_id: str, src: BookSnapshot | None) -> BookSnapshot | None:
        """The derived snapshot of ``src`` (cached while the source snapshot is the same object)."""
        if src is None:
            return None
        cached = self._mirror_snap.get(token_id)
        if cached is not None and cached[0] is src:
            return cached[1]
        snap = BookSnapshot(
            token_id=token_id,
            bids=tuple(Level(_flip(lv.price), lv.size) for lv in src.asks),  # asks ascending -> bids descending
            asks=tuple(Level(_flip(lv.price), lv.size) for lv in src.bids),
            exchange_ts_ms=src.exchange_ts_ms, received_mono=src.received_mono, tick_size=src.tick_size,
            min_order_size=src.min_order_size, book_hash=None,
        )
        self._mirror_snap[token_id] = (src, snap)
        return snap

    # ------------------------------------------------------------------ listeners
    def add_listener(self, fn: Callable[[str], None]) -> None:
        self._listeners.append(fn)

    def _notify(self, token_id: str) -> None:
        for fn in self._listeners:
            try:
                fn(token_id)
            except Exception:  # a listener must never break the feed
                log.exception("order book listener failed for %s", token_id)
        if self._mirrors_of:
            derived = self._mirrors_of.get(token_id)
            if derived:
                for d in derived:
                    for fn in self._listeners:
                        try:
                            fn(d)
                        except Exception:
                            log.exception("order book listener failed for %s", d)


def _better_level(levels: list[Level] | None, side_map: dict[float, float], price: float, bids: bool
                  ) -> float | None:
    """A valid price (0 < p < 1; the store holds only positive finite sizes) strictly better
    than ``price`` on that side (a higher bid, a lower ask), None when there is none: then a
    change at ``price`` may have changed the side's best valid level or its size, which is what
    ``top_versions`` follows. ``levels``: the side's sorted list when it is kept (best first)."""
    if levels is not None:
        for lv in levels:
            p = lv.price
            if (p <= price) if bids else (p >= price):
                return None
            if 0.0 < p < 1.0:
                return p
        return None
    if bids:
        return next((p for p in side_map if price < p < 1.0), None)
    return next((p for p in side_map if 0.0 < p < price), None)


def _price(level: Level) -> float:
    return level.price


def _neg_price(level: Level) -> float:
    return -level.price


def _flip(price: float) -> float:
    """The other outcome's price: 1 - p, rounded to the store's price grid (1 - 0.47 is
    0.53000000000000003 in floats; rounding to 6 decimals gives the tick price back for every tick
    size down to 1e-6)."""
    return round(1.0 - price, _PRICE_DECIMALS)
