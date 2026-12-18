"""The order-book store on the compiled core (``apab_core``, built from ``rust/apab_core``).

:class:`CoreBookStore` has the interface and the results of :class:`~apab.polymarket.books.OrderBookStore`
(that module's docstring is the specification; the pure-Python store stays as the fallback and
the oracle of the parity tests). The books, feed groups, usability, versions, mirrors and load
counts live in the core; Python keeps the listeners, the log lines and the last trades.

The feed path: :meth:`CoreBookStore.process_frame` hands one raw message to the core, which
decodes and applies it WITHOUT the interpreter lock and returns one batch (see ``rust/apab_core/src/frame.rs``);
the listeners are then called once per changed token with the number of changes (a listener
registered with ``counted=`` gets ``(token, n)`` in one call, any other is called ``n`` times, so
every count a listener keeps is the same as with the Python store). A message the core does
not reproduce bit for bit is refused and the feed runs its Python path on this same store.

Choice of store (``observe.core``): :func:`make_store`.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Hashable, Iterable, Iterator
from typing import Any

from apab.models import BookSnapshot, Level, Side
from apab.polymarket.books import (
    DEFAULT_LOAD_TAU_S,
    DEFAULT_USABLE_SILENCE_MS,
    BookMeta,
    LastTrade,
    OrderBookStore,
)

log = logging.getLogger("apab.polymarket.books")  # (the same logger as the Python store's lines)

CORE_SETTINGS = ("python", "rust", "auto")
# The test setup only (tests/conftest.py, APAB_TEST_CORE): what "auto" means for the whole suite.
FORCE_AUTO: str | None = None
LAST_SETTING: str | None = None  # observe.core of the last make_store (status)
RELEASE_GIL_ABOVE = 16_384  # characters (see CoreBookStore.release_gil_above)

try:  # the compiled core is optional
    import apab_core as _core  # type: ignore[import-not-found]
except ImportError as exc:  # pragma: no cover - depends on the build
    _core = None
    _IMPORT_ERROR: str | None = f"{type(exc).__name__}: {exc}"
else:
    _IMPORT_ERROR = None


def core_available() -> bool:
    return _core is not None


def core_version() -> str | None:
    return None if _core is None else str(_core.__version__)


def core_import_error() -> str | None:
    return _IMPORT_ERROR


def _wall_ms() -> int:
    return int(time.time() * 1000)


class _Versions:
    """``store.versions`` / ``store.top_versions`` (read-only mapping: token -> change number)."""

    __slots__ = ("_c", "_top")

    def __init__(self, c: Any, top: bool):
        self._c = c
        self._top = top

    def get(self, token_id: str, default: Any = None) -> Any:
        v = self._c.version_of(token_id, self._top)
        return default if v is None else v

    def __getitem__(self, token_id: str) -> int:
        v = self._c.version_of(token_id, self._top)
        if v is None:
            raise KeyError(token_id)
        return v

    def __contains__(self, token_id: object) -> bool:
        return isinstance(token_id, str) and self._c.version_of(token_id, self._top) is not None

    def __len__(self) -> int:
        return int(self._c.versions_len(self._top))


class _AccRec:
    """One token's pending load counts ``[messages, entries, bytes]`` (writes go to the core)."""

    __slots__ = ("_c", "_t")

    def __init__(self, c: Any, token: str):
        self._c = c
        self._t = token

    def _vals(self) -> list[Any]:
        v = self._c.acc_get(self._t)
        return [0, 0, 0.0] if v is None else list(v)

    def __getitem__(self, i: int) -> Any:
        return self._vals()[i]

    def __setitem__(self, i: int, value: Any) -> None:
        v = self._vals()
        v[i] = value
        self._c.acc_put(self._t, int(v[0]), int(v[1]), float(v[2]))

    def __iter__(self) -> Iterator[Any]:
        return iter(self._vals())

    def __len__(self) -> int:
        return 3

    def __eq__(self, other: object) -> bool:
        return list(self._vals()) == list(other) if isinstance(other, list | tuple | _AccRec) else NotImplemented

    def __repr__(self) -> str:
        return repr(self._vals())


class _LoadAcc:
    """``store.load_acc`` as the feed's Python path uses it (``get``, ``[]``, ``[] =``, ``in``)."""

    __slots__ = ("_c",)

    def __init__(self, c: Any):
        self._c = c

    def get(self, token: str, default: Any = None) -> Any:
        return _AccRec(self._c, token) if self._c.acc_get(token) is not None else default

    def __getitem__(self, token: str) -> _AccRec:
        if self._c.acc_get(token) is None:
            raise KeyError(token)
        return _AccRec(self._c, token)

    def __setitem__(self, token: str, value: Any) -> None:
        m, e, b = value
        self._c.acc_put(token, int(m), int(e), float(b))

    def __contains__(self, token: object) -> bool:
        return isinstance(token, str) and self._c.acc_get(token) is not None

    def __len__(self) -> int:
        return int(self._c.acc_len())

    def __bool__(self) -> bool:
        return self._c.acc_len() > 0

    def __iter__(self) -> Iterator[str]:
        return iter(self._c.acc_keys())

    def items(self) -> list[tuple[str, list[Any]]]:
        return [(t, list(self._c.acc_get(t))) for t in self._c.acc_keys()]

    def pop(self, token: str, *default: Any) -> Any:
        v = self._c.acc_pop(token)
        if v is None:
            if default:
                return default[0]
            raise KeyError(token)
        return list(v)

    def clear(self) -> None:
        self._c.acc_clear()


class CoreBookStore:
    """:class:`~apab.polymarket.books.OrderBookStore` on the compiled core (same methods, same
    results; see the module docstring)."""

    counted_listeners = True  # add_listener(fn, counted=fn_n): fn_n(token, n) for n changes at once
    plain_reads = True  # its readers are OrderBookStore's (apab.observe.gap reads it as a plain store)

    def __init__(self, clock: Callable[[], float] = time.monotonic, *, wall_ms: Callable[[], int] | None = None,
                 usable_silence_ms: float = DEFAULT_USABLE_SILENCE_MS, load_tau_s: float = DEFAULT_LOAD_TAU_S):
        if _core is None:
            raise RuntimeError(f"the compiled core apab_core is not installed ({_IMPORT_ERROR})")
        self._clock = clock
        self._wall_ms = wall_ms or _wall_ms
        c = self._c = _core.Core(clock, self._wall_ms, float(usable_silence_ms), float(load_tau_s), Level, BookSnapshot,
                                 BookMeta, Side)
        self.core_version = str(_core.__version__)
        self.versions = _Versions(c, False)
        self.top_versions = _Versions(c, True)
        self.load_acc = _LoadAcc(c)
        self._listeners: list[Callable[[str], None]] = []
        self._counted: list[Callable[[str, int], None] | None] = []
        self._trades: dict[str, LastTrade] = {}
        # messages at least this long are decoded and applied WITHOUT the interpreter lock; shorter
        # ones holding it (taking the lock back after each message costs more than it frees when
        # another thread is busy: the convoy case of the feed benchmark). 0: every message without the lock.
        self.release_gil_above = RELEASE_GIL_ABOVE
        self.frames_core = 0  # messages decoded and applied by the core
        self.frames_refused = 0  # ... left to the feed's Python path
        self._mirror_src: dict[str, str] = {}
        self._mirrors_of: dict[str, tuple[str, ...]] = {}
        # Usability changes: Python's own sets, fed in Python's order (the iteration order of the
        # drained set decides the order the coverage tracker writes its rows in): the core logs
        # its additions (take_usab), the group membership is kept here as OrderBookStore keeps it.
        self._usab: set[str] = set()
        self._group_members: dict[Hashable, set[str]] = {}
        self._group_of: dict[str, Hashable] = {}
        self._group_alive: dict[Hashable, None] = {}  # the groups with a sign of life, in their dict order
        # the readers, straight into the core (no Python frame in between)
        self.get = c.get
        self.get_fresh = c.get_fresh
        self.fresh_entry = c.fresh_entry
        self.fresh_entries = c.fresh_entries
        self.has_snapshot = c.has_snapshot
        self.top = c.top
        self.tops = c.tops
        self.silence_ms = c.silence_ms
        self.update_age_ms = c.update_age_ms
        self.is_dirty = c.is_dirty
        self.is_pending = c.is_pending
        self.count_unusable = c.count_unusable
        self.tokens = c.tokens
        self.usable = c.usable
        self.unusable_reason = c.unusable_reason
        self.meta = c.meta
        self.is_group_lagging = c.is_group_lagging
        self.roll_load = c.roll_load
        self.token_load = c.token_load
        self.load_totals = c.load_totals
        self.mark_pending = c.mark_pending
        self.mark_feed_alive = c.mark_feed_alive
        self.mark_validated = c.mark_validated
        self.set_group_up = c.set_group_up

    # ------------------------------------------------------------------ settings and counters
    @property
    def usable_silence_ms(self) -> float:
        return float(self._c.usable_silence_ms)

    @usable_silence_ms.setter
    def usable_silence_ms(self, v: float) -> None:
        self._c.usable_silence_ms = float(v)

    @property
    def load_tau_s(self) -> float:
        return float(self._c.load_tau_s)

    @load_tau_s.setter
    def load_tau_s(self, v: float) -> None:
        self._c.load_tau_s = float(v)

    @property
    def ts_backwards(self) -> int:
        return int(self._c.ts_backwards)

    @ts_backwards.setter
    def ts_backwards(self, v: int) -> None:
        self._c.ts_backwards = int(v)

    @property
    def epoch(self) -> int:
        return int(self._c.epoch)

    @epoch.setter
    def epoch(self, v: int) -> None:
        self._c.epoch = int(v)

    def now(self) -> float:
        return self._clock()

    # ------------------------------------------------------------------ updates
    def apply_snapshot(self, token_id: str, bids: Iterable[tuple[float, float]], asks: Iterable[tuple[float, float]],
                       exchange_ts_ms: int | None = None, tick_size: float | None = None,
                       min_order_size: float | None = None, book_hash: str | None = None, mark_alive: bool = True) -> None:
        if self._c.apply_snapshot(token_id, bids, asks, exchange_ts_ms, tick_size, min_order_size, book_hash, mark_alive):
            self._notify(token_id)

    def apply_level(self, token_id: str, side: Side, price: float, size: float, exchange_ts_ms: int | None = None) -> None:
        r = self._c.apply_level(token_id, side, price, size, exchange_ts_ms)
        if r is not None:
            tok, reason = r
            if reason is not None:
                log.info("book %s marked dirty: %s", tok, reason)
            self._notify(tok)

    def set_tick_size(self, token_id: str, tick_size: float) -> None:
        if self._c.set_tick_size(token_id, tick_size):
            self._notify(token_id)

    def mark_dirty(self, token_id: str, reason: str) -> None:
        tok, newly = self._c.mark_dirty(token_id, reason)
        if newly:
            log.info("book %s marked dirty: %s", tok, reason)
        self._notify(tok)

    def clear_pending(self, token_id: str) -> bool:
        if not self._c.clear_pending(token_id):
            return False
        self._notify(token_id)
        return True

    def mark_feed_down(self, token_ids: Iterable[str]) -> None:
        notified, n_newly, first = self._c.mark_feed_down([str(t) for t in token_ids])
        if n_newly:
            log.info("%d book(s) marked dirty: feed disconnected (%s%s)", n_newly, first, ", ..." if n_newly > 1 else "")
        for t in notified:
            self._notify(t)

    def forget(self, token_ids: Iterable[str]) -> None:
        ts = list(token_ids)
        self._c.forget(ts)
        self._flush_usab()
        for t in ts:
            group = self._group_of.pop(t, None)
            if group is not None:
                members = self._group_members.get(group)
                if members is not None:
                    members.discard(t)
            self._trades.pop(t, None)
            self._usab.add(t)

    # ------------------------------------------------------------------ feed groups, usability
    def _flush_usab(self) -> None:
        added = self._c.take_usab()
        if added:
            self._usab.update(added)

    def join_feed_group(self, token_ids: Iterable[str], group: Hashable) -> None:
        ts = list(token_ids)
        self._c.join_feed_group(ts, group)
        self._flush_usab()
        members = self._group_members.setdefault(group, set())
        for t in ts:
            old = self._group_of.get(t)
            if old is not None and old != group:
                old_members = self._group_members.get(old)
                if old_members is not None:
                    old_members.discard(t)
            self._group_of[t] = group
            members.add(t)
            self._usab.add(t)

    def mark_group_alive(self, group: Hashable) -> None:
        self._c.mark_group_alive(group)
        if group not in self._group_alive:
            self._group_alive[group] = None

    def forget_feed_group(self, group: Hashable) -> None:
        self._c.forget_feed_group(group)
        self._flush_usab()
        self._group_alive.pop(group, None)
        members = self._group_members.pop(group, None)
        if members:
            self._usab.update(members)

    def set_group_lag(self, group: Hashable, lag_ms: float | None, lagging: bool | None = None) -> None:
        if self._c.set_group_lag(group, lag_ms, lagging):
            self._flush_usab()
            self._usab.update(self._group_members.get(group, ()))

    def usab_extend(self, tokens: Iterable[str]) -> None:
        """Tokens whose usability may have changed (the frame path's log, in its order)."""
        self._usab.update(tokens)

    def drain_usability_changes(self) -> set[str]:
        self._flush_usab()
        changed, self._usab = self._usab, set()
        flips = self._c.drain_flips()
        if flips:
            flipped = set(flips)
            for group in self._group_alive:
                if group in flipped:
                    changed.update(self._group_members.get(group, ()))
        if self._mirrors_of and changed:
            for t in [t for t in changed if t in self._mirrors_of]:
                changed.update(self._mirrors_of[t])
        return changed

    # ------------------------------------------------------------------ last trade (kept in Python)
    def set_last_trade(self, token_id: str, price: float, size: float | None, side: str | None,
                       exchange_ts_ms: int | None, received_ms: int | None = None) -> None:
        old = self._trades.get(token_id)
        if old is not None and exchange_ts_ms is not None and old.exchange_ts_ms is not None \
                and exchange_ts_ms < old.exchange_ts_ms:
            return
        if received_ms is None:
            received_ms = self._wall_ms()
        self._trades[token_id] = LastTrade(float(price), size, side, exchange_ts_ms, int(received_ms))

    def last_trade(self, token_id: str) -> LastTrade | None:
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
        pairs = [(str(d), str(s)) for d, s in dict(mirrors).items()]
        new = {d: s for d, s in pairs if d != s}
        changed = set(self._mirror_src) ^ set(new)
        changed.update(d for d in new if self._mirror_src.get(d) != new[d])
        by_src: dict[str, list[str]] = {}
        for d, src in new.items():
            by_src.setdefault(src, []).append(d)
        self._c.set_mirrors(pairs)
        self._flush_usab()
        self._mirror_src = new
        self._mirrors_of = {src: tuple(ds) for src, ds in by_src.items()}
        self._usab.update(changed)

    def mirrors(self) -> dict[str, str]:
        return dict(self._mirror_src)

    # ------------------------------------------------------------------ listeners
    def add_listener(self, fn: Callable[[str], None], counted: Callable[[str, int], None] | None = None) -> None:
        """``fn(token)`` after each change of a book; ``counted(token, n)``, when given, is called
        instead for ``n`` changes of one frame at once (it must do what ``n`` calls of ``fn`` do)."""
        self._listeners.append(fn)
        self._counted.append(counted)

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

    def _notify_n(self, token_id: str, n: int) -> None:
        for fn, counted in zip(self._listeners, self._counted, strict=True):
            if counted is not None:
                try:
                    counted(token_id, n)
                except Exception:
                    log.exception("order book listener failed for %s", token_id)
                continue
            for _ in range(n):
                try:
                    fn(token_id)
                except Exception:  # (each call by itself, as n calls of _notify)
                    log.exception("order book listener failed for %s", token_id)

    # ------------------------------------------------------------------ the frame path
    def process_frame(self, text: str, group: Hashable, assets: Any, pending: Any,
                      wanted: Any = None) -> tuple | None:
        """Decode and apply one message of feed connection ``group`` (``assets``: its tokens, an
        :class:`apab.polymarket.ws.AssetSet`; ``pending``: its pending books, a dict) in the core
        and call the listeners. None: refused (nothing changed; run the Python path). Otherwise
        (resync tokens, lag timestamps, pending ops, counters, dirty logs, other events,
        forwards) for the feed."""
        n = len(text)
        r = self._c.process(text, float(n), group, assets, assets.gen, list(pending) if pending else None,
                            None if wanted is None else list(wanted), n >= self.release_gil_above)
        if r is None:
            self.frames_refused += 1
            return None
        self.frames_core += 1
        notes, resync, lag, pops, counters, logs, other, fwd = r
        for tok, reason in logs:
            log.info("book %s marked dirty: %s", tok, reason)
        if notes:
            notify = self._notify_n
            for tok, n in notes:
                notify(tok, n)
        return resync, lag, pops, counters, other, fwd


def _flip(price: float) -> float:
    return round(1.0 - price, 6)


def make_store(core: str = "auto", clock: Callable[[], float] = time.monotonic, *,
               wall_ms: Callable[[], int] | None = None) -> OrderBookStore | CoreBookStore:
    """The book store ``observe.core`` asks for: ``"python"`` the pure-Python store; ``"rust"``
    the compiled core (RuntimeError when it does not import); ``"auto"`` the core when it imports,
    else the Python store with one log line saying so."""
    global LAST_SETTING
    LAST_SETTING = str(core)
    choice = str(core or "auto").lower()
    if choice not in CORE_SETTINGS:
        raise ValueError(f"observe.core must be one of {', '.join(CORE_SETTINGS)}, not {core!r}")
    if choice == "auto" and FORCE_AUTO is not None:
        choice = FORCE_AUTO
    if choice == "python":
        return OrderBookStore(clock=clock, wall_ms=wall_ms)
    if _core is None:
        if choice == "rust":
            raise RuntimeError(f"observe.core = \"rust\" but the compiled core does not import ({_IMPORT_ERROR}); "
                               "build it (docs/core_build.md) or set observe.core = \"python\"")
        log.info("observe.core = auto: the compiled core is not installed (%s); using the Python book store",
                 _IMPORT_ERROR)
        return OrderBookStore(clock=clock, wall_ms=wall_ms)
    return CoreBookStore(clock=clock, wall_ms=wall_ms)


def core_info(store: Any) -> dict[str, Any]:
    """The status's ``feed.core``: which store runs (``kind``), the core's version, the frames the
    core decoded and those it left to the Python path, and ``setting`` (observe.core)."""
    out: dict[str, Any] = {"kind": store_kind(store), "version": core_version(), "setting": LAST_SETTING}
    if isinstance(store, CoreBookStore):
        out["frames_core"] = store.frames_core
        out["frames_refused"] = store.frames_refused
    elif _IMPORT_ERROR is not None:
        out["import_error"] = _IMPORT_ERROR
    return out


def store_kind(store: Any) -> str:
    """``"rust"`` or ``"python"`` (status, doctor)."""
    return "rust" if isinstance(store, CoreBookStore) else "python"


__all__ = ["CoreBookStore", "core_available", "core_import_error", "core_version", "make_store", "store_kind"]
