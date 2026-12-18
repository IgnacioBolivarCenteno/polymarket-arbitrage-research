"""The trading-free runtime both ``apab monitor`` and ``apab observe`` are built on.

:class:`RuntimeCore` holds what the trading :class:`~apab.monitor.Monitor` and the observation
:class:`~apab.observe.runtime.ObserveRuntime` share: the market feed and its local order books,
the debounced evaluation loop, the reload and resolution loops, the periodic jobs, their
supervision and graceful shutdown (:meth:`RuntimeCore._drain`), the data directory's
single-instance lock (:class:`MonitorLock`), the counters (:class:`MonitorStats`), the CLOB
record cache (:class:`MarketInfoCache`) and the REST ``/books`` resync.

Nothing here trades: this module imports no order gateway, executor, risk or position manager,
execution journal or kill switch (nothing from :mod:`apab.execution`, nor :mod:`apab.monitor`),
so a runtime derived from it cannot reach them. What each runtime does with an evaluation is its
own (hook methods below raise ``NotImplementedError``).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import os
import signal
import time
from collections.abc import Awaitable, Callable, Collection, Coroutine, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol, TypeVar

import httpx

try:
    import fcntl
except ImportError:  # pragma: no cover - not on Windows: the single-instance lock is skipped there
    fcntl = None  # type: ignore[assignment]

from apab.arb.detector import RelationshipError, RelationshipEvaluator
from apab.config import Settings
from apab.models import BookSnapshot, Market, Relationship
from apab.polymarket.books import OrderBookStore
from apab.polymarket.clob import ClobMarketInfo
from apab.polymarket.feed_health import MinuteStats
from apab.polymarket.http import ApiError
from apab.polymarket.open_gate import WS_REFUSAL_FILENAME
from apab.polymarket.reconcile import MarketInfoResult
from apab.polymarket.ws import MarketFeed
from apab.storage.db import Database

# The runtime's log lines keep the logger name they had before the split (log filters, tests).
log = logging.getLogger("apab.monitor")

RELOAD_INTERVAL_S = 300.0
RESOLUTION_INTERVAL_S = 600.0
STATUS_INTERVAL_S = 60.0
DEBOUNCE_S = 0.05
WINDOW_RECHECK_S = 1.0  # re-evaluate relationships with open windows even without book changes
DRAIN_TIMEOUT_S = 60.0  # shutdown waits this long for an execution / review / resolution in flight
DRAIN_CANCEL_GRACE_S = 10.0  # ...then cancels it and waits this long for it to record what it did
# Restarted jobs (RuntimeCore.RESTART_JOBS): the delay after a crash starts here and doubles up to
# the maximum; a job that ran this long before crashing starts over at the first delay.
JOB_BACKOFF_START_S = 1.0
JOB_BACKOFF_MAX_S = 300.0
JOB_HEALTHY_S = 600.0
# CLOB cross-check of the watched markets (apab.polymarket.reconcile): a record is fetched again
# once it is older than MARKET_INFO_TTL_S, a failed fetch is retried after MARKET_INFO_RETRY_S, and
# a record older than MARKET_INFO_MAX_AGE_S (every refresh failed) is no longer trusted. A (re)load
# waits at most RECONCILE_WAIT_S for missing records; the rest arrive in the background.
MARKET_INFO_TTL_S = 600.0
MARKET_INFO_RETRY_S = 60.0
MARKET_INFO_MAX_AGE_S = 3600.0
RECONCILE_WAIT_S = 10.0
_LEVEL_DECIMALS = 6

SleepFn = Callable[[float], Awaitable[None]]
T = TypeVar("T")


class Feed(Protocol):
    """What the monitor needs from a market feed (``MarketFeed`` or a test double)."""

    async def run(self) -> None: ...

    async def set_assets(self, token_ids: Iterable[str]) -> None: ...

    def stats(self) -> dict[str, Any]: ...


FeedFactory = Callable[[OrderBookStore, Callable[[dict], None]], Feed]


class BookSource(Protocol):
    """What the monitor / scan need from the CLOB REST client."""

    async def get_books(self, token_ids: list[str]) -> dict[str, BookSnapshot]: ...

    async def get_market_info(self, condition_id: str) -> ClobMarketInfo | None: ...


def default_feed_factory(
    settings: Settings,
    *,
    server_time: Callable[[], Awaitable[int]] | None = None,
    market_key: Callable[[str], Any] | None = None,
) -> FeedFactory:
    """A factory building the real WebSocket ``MarketFeed`` from ``settings.polymarket``.

    The per-connection asset limit is rounded down to an even number: the monitor subscribes
    each market's YES and NO tokens next to each other, so with an even limit both books of a
    market always share one connection (books on two connections can be out of step);
    ``market_key`` (token -> its market) keeps them together also after removals.
    ``server_time`` (the CLOB ``/time``) feeds the clock-offset estimate of the lag measurement."""
    pm = settings.polymarket
    per_connection = max(2, int(pm.ws_max_assets_per_connection) // 2 * 2)
    # one refusal state for every process of this machine (one address): next to the status files
    refusal_file = str(Path(settings.general.data_dir) / "observe" / WS_REFUSAL_FILENAME)

    def factory(store: OrderBookStore, on_event: Callable[[dict], None]) -> Feed:
        from apab.polymarket.core_sockets import make_sockets  # noqa: PLC0415

        obs = getattr(settings, "observe", None)
        # observe.core_sockets: websockets on the loop, or the compiled core's actors
        sockets = make_sockets(getattr(obs, "core_sockets", "python"), store=store, url=pm.ws_market_url,
                               io_threads=getattr(obs, "core_io_threads", 1))
        return MarketFeed(
            pm.ws_market_url,
            store,
            max_assets_per_connection=per_connection,
            ping_interval_s=pm.ws_ping_interval_s,
            pong_timeout_s=pm.ws_pong_timeout_s,
            on_event=on_event,
            max_feed_lag_ms=pm.max_feed_lag_ms,
            lag_recover_s=pm.feed_lag_recover_s,
            lag_recycle_s=pm.feed_lag_recycle_s,
            lag_recycle_min_gap_s=getattr(pm, "feed_lag_recycle_min_gap_s", 0.0),
            lag_window_s=pm.feed_lag_window_s,
            server_time=server_time,
            clock_interval_s=pm.clock_offset_interval_s,
            opens_per_s=pm.ws_opens_per_s,
            open_slot=tuple(pm.ws_open_slot) if pm.ws_open_slot else None,
            market_key=market_key,
            compact_below=pm.ws_compact_below,
            refusal_file=refusal_file,
            refusal_wait_s=pm.ws_refusal_wait_s,
            refusal_wait_max_s=pm.ws_refusal_wait_max_s,
            refusal_recover_s=pm.ws_refusal_recover_s,
            sockets=sockets,
        )

    return factory


# ------------------------------------------------------------------------------------- helpers


def load_evaluators(
    db: Database,
    settings: Settings,
    relationships: Iterable[Relationship],
    *,
    closed_markets: Collection[str] = (),
    markets: Mapping[str, Market] | None = None,
    previous: Mapping[str, RelationshipEvaluator] | None = None,
) -> tuple[dict[str, RelationshipEvaluator], dict[str, str]]:
    """Evaluators for ``relationships``; returns (evaluators, invalid relationship id -> reason).
    Invalid relationships are logged and skipped, never raised.

    Markets come from ``markets`` (condition id -> Market; the objects are shared by every
    evaluator, e.g. after a CLOB cross-check) or, without it, from ``db``. Markets whose condition
    id is in ``closed_markets`` (e.g. reported resolved by the feed) are closed whatever the
    database says, so their tokens are neither traded nor subscribed. ``previous`` (the
    evaluators of the last load): a relationship whose aliases and constraints did not change
    keeps its enumerated worlds (the expensive part of a reload)."""
    evaluators: dict[str, RelationshipEvaluator] = {}
    invalid: dict[str, str] = {}
    for rel in relationships:
        if markets is None:
            rel_markets = db.get_markets(rm.condition_id for rm in rel.markets)
        else:
            rel_markets = {rm.condition_id: markets[rm.condition_id] for rm in rel.markets
                           if rm.condition_id in markets}
        for m in rel_markets.values():
            if m.condition_id in closed_markets:
                m.closed = True
        old = previous.get(rel.id) if previous else None
        space = (old.space if old is not None and old.rel.aliases() == rel.aliases()
                 and list(old.rel.constraints) == list(rel.constraints)
                 and old.settings.strategy.max_states == settings.strategy.max_states else None)
        try:
            evaluators[rel.id] = RelationshipEvaluator(rel, rel_markets, settings, space=space)
        except RelationshipError as exc:
            invalid[rel.id] = str(exc)
            log.warning("skipping relationship %s: %s", rel.id, exc)
        except Exception as exc:  # never let one bad row stop the monitor
            invalid[rel.id] = f"{type(exc).__name__}: {exc}"
            log.exception("skipping relationship %s", rel.id)
    return evaluators, invalid


def _levels_key(book: BookSnapshot) -> tuple:
    def side(levels: Iterable[Any]) -> tuple:
        return tuple((round(lv.price, _LEVEL_DECIMALS), round(lv.size, _LEVEL_DECIMALS)) for lv in levels)

    return side(book.bids), side(book.asks)


def apply_rest_book(store: OrderBookStore, book: BookSnapshot) -> bool:
    """Apply a REST snapshot unless the local book is newer; True when it was applied.

    A local book with a strictly newer exchange timestamp is kept, also when it is dirty (the
    REST response raced with WebSocket deltas, or the feed is down - an older snapshot must
    never revive it). Identical consistent books are left untouched (their own data confirmed
    them, see ``OrderBookStore.mark_validated``). REST data never marks a book's feed alive -
    only WebSocket traffic does - so a REST-healed book becomes usable once its feed
    connection is alive; a book whose connection dropped stays unusable until the feed's own
    snapshot of it arrives (``OrderBookStore.mark_feed_down``), whatever REST says meanwhile.
    """
    # VERIFY-LIVE: REST `timestamp` and WS `book`/`price_change` timestamps are the same clock
    # (epoch ms), so "newer" comparisons between them are meaningful.
    token = book.token_id
    current = store.get(token)
    if current is not None:
        if (
            current.exchange_ts_ms is not None
            and book.exchange_ts_ms is not None
            and book.exchange_ts_ms < current.exchange_ts_ms
        ):
            return False
        if not store.is_dirty(token) and _levels_key(current) == _levels_key(book):
            store.mark_validated([token])  # confirmed by the exchange just now
            return False
    store.apply_snapshot(
        token,
        [(lv.price, lv.size) for lv in book.bids],
        [(lv.price, lv.size) for lv in book.asks],
        exchange_ts_ms=book.exchange_ts_ms,
        tick_size=book.tick_size,
        min_order_size=book.min_order_size,
        book_hash=book.book_hash,
        mark_alive=False,
    )
    return True


def is_network_error(exc: BaseException) -> bool:
    """True for errors meaning "Polymarket could not be reached" (DNS, refused, blocked, timeout)."""
    if isinstance(exc, ApiError):
        return exc.status is None or exc.status in (403, 407, 451, 502, 503, 504)
    return isinstance(exc, httpx.TransportError | OSError | TimeoutError)


# ------------------------------------------------------------------------- single instance

MONITOR_LOCK_FILENAME = "monitor.lock"  # in general.data_dir


class MonitorAlreadyRunning(RuntimeError):
    """Another monitor holds the data directory's lock (:class:`MonitorLock`)."""


class MonitorLock:
    """Exclusive ``flock`` on ``<data_dir>/monitor.lock`` held while a monitor runs: two monitors
    on one data directory (its journal, kill switch and, by default, database) would each trade
    the same opportunity, past the exposure limit. The kernel releases the lock when its process
    ends - a crash or ``kill -9`` included - so it never goes stale. The file keeps the holder's
    pid (for the message) and is never deleted (deleting it would race with a new holder)."""

    def __init__(self, path: str | os.PathLike[str]):
        self.path = Path(path)
        self._fd: int | None = None

    def acquire(self) -> None:
        """Take the lock without waiting. Raises :class:`MonitorAlreadyRunning` while another
        holder (a process, or a monitor of this process) has it, OSError when it cannot be taken."""
        if fcntl is None:
            raise OSError("file locks (fcntl) are not available on this platform")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            holder = os.read(fd, 32).decode("ascii", "replace").strip() or "unknown"
            os.close(fd)
            raise MonitorAlreadyRunning(
                f"another apab monitor (pid {holder}) is already running on {self.path.parent} (it holds"
                f" {self.path}): stop it first - only one monitor may trade a data directory at a time"
            ) from None
        except BaseException:
            os.close(fd)
            raise
        with contextlib.suppress(OSError):  # the pid only names the holder in the message
            os.ftruncate(fd, 0)
            os.write(fd, f"{os.getpid()}\n".encode())
        self._fd = fd

    def release(self) -> None:
        if self._fd is not None:
            fd, self._fd = self._fd, None
            os.close(fd)  # releases the lock

    def held(self) -> bool:
        """False once the lock file was deleted or replaced after it was taken: a second process
        could then lock the new file and run on the same data directory."""
        if self._fd is None:
            return False
        try:
            path, held = os.stat(self.path), os.fstat(self._fd)
        except OSError:
            return False
        return (path.st_dev, path.st_ino) == (held.st_dev, held.st_ino)


# ------------------------------------------------------------------------- jobs


class FatalRuntimeError(RuntimeError):
    """Ends the run even where crashed jobs are restarted (:attr:`RuntimeCore.RESTART_JOBS`): the
    single-instance lock was lost, the database cannot be written. A stop is the other way out."""


@dataclass
class JobState:
    """One job of :meth:`RuntimeCore._run_jobs`, for the status: ``state`` is running, restarting
    (waiting for its backoff), degraded (restarted less than ``JOB_HEALTHY_S`` ago) or ended."""

    name: str
    state: str = "running"
    started_mono: float | None = None
    started_ms: int | None = None
    restarts: int = 0
    backoff_s: float = 0.0
    last_crash_mono: float | None = None
    last_error: str | None = None
    last_error_ms: int | None = None
    last_run_ms: int | None = None  # periodic jobs: when the last run ended
    last_duration_s: float | None = None

    def started(self, now_mono: float, now_ms: int) -> None:
        self.started_mono, self.started_ms = now_mono, now_ms
        self.state = "running" if self.last_crash_mono is None else "degraded"

    def crashed(self, exc: BaseException, now_mono: float, now_ms: int) -> float:
        """Count a crash; returns how long to wait before the restart."""
        if self.started_mono is not None and now_mono - self.started_mono >= JOB_HEALTHY_S:
            self.backoff_s = 0.0
        self.backoff_s = JOB_BACKOFF_START_S if self.backoff_s <= 0 else min(self.backoff_s * 2, JOB_BACKOFF_MAX_S)
        self.last_crash_mono = now_mono
        self.last_error, self.last_error_ms = f"{type(exc).__name__}: {exc}"[:500], now_ms
        self.restarts += 1
        self.state = "restarting"
        return self.backoff_s

    def snapshot(self, now_mono: float) -> dict[str, Any]:
        state = self.state
        if state == "degraded" and self.last_crash_mono is not None and now_mono - self.last_crash_mono >= JOB_HEALTHY_S:
            state = "running"
        return {"state": state, "started_ms": self.started_ms, "last_run_ms": self.last_run_ms,
                "last_duration_s": self.last_duration_s, "last_error": self.last_error,
                "last_error_ms": self.last_error_ms, "restarts": self.restarts, "backoff_s": self.backoff_s}


@dataclass
class MonitorStats:
    """Counters exposed by :meth:`Monitor.status` (and the periodic status line)."""

    evaluations: int = 0
    eval_errors: int = 0
    opportunities: int = 0
    windows_opened: int = 0
    windows_closed: int = 0
    executions: int = 0
    execution_errors: int = 0
    risk_refusals: int = 0
    cooldown_skips: int = 0
    resyncs: int = 0
    resync_applied: int = 0
    resync_errors: int = 0
    reloads: int = 0
    invalid_relationships: int = 0
    rules_suspended: int = 0  # relationships suspended at a (re)load because their rules changed
    rules_check_failures: int = 0  # (re)loads whose rules check could not be saved (failed closed)
    # markets whose clarifications a (re)load could not refresh: their relationships were not entered
    clarification_failures: int = 0
    status_changes: int = 0  # entries refused: the relationship's stored status was no longer ACTIVE
    market_info_errors: int = 0  # failed CLOB record refreshes
    position_messages: int = 0
    resolution_checks: int = 0
    db_errors: int = 0  # non-critical writes given up because the database was busy
    record_failures: int = 0  # executions the database did not fully take (kill switch tripped)
    reasons: dict[str, int] = field(default_factory=dict)


class MarketInfoCache:
    """CLOB ``/clob-markets`` records by condition id, kept across reloads.

    :func:`~apab.polymarket.reconcile.reconcile_markets` fetches through it
    (:meth:`get_market_info`): every answer is kept with its time, and a failed fetch keeps the
    last good record. :meth:`snapshot` hands the records to
    :func:`~apab.polymarket.reconcile.apply_market_infos` whenever markets are (re)loaded from
    the database, so a reload re-applies the CLOB checks and fee schedules without requests.
    """

    def __init__(self, clob: Any, clock: Callable[[], float] = time.monotonic):
        self._clob = clob
        self._clock = clock
        self._records: dict[str, tuple[float, ClobMarketInfo | None]] = {}
        self._errors: dict[str, tuple[float, BaseException]] = {}
        self.answers = 0  # answers received (a record or "none")
        self.failures = 0  # fetches that raised

    async def get_market_info(self, condition_id: str) -> ClobMarketInfo | None:
        """Fetch one record from the CLOB and keep it (errors are kept and re-raised)."""
        try:
            info = await self._clob.get_market_info(condition_id)
        except Exception as exc:
            self._errors[condition_id] = (self._clock(), exc)
            self.failures += 1
            raise
        self._records[condition_id] = (self._clock(), info)
        self._errors.pop(condition_id, None)
        self.answers += 1
        return info

    def due(
        self,
        condition_ids: Iterable[str],
        *,
        ttl_s: float = MARKET_INFO_TTL_S,
        retry_s: float = MARKET_INFO_RETRY_S,
    ) -> list[str]:
        """The condition ids to fetch now: no record younger than ``ttl_s`` and no failed fetch
        within the last ``retry_s``."""
        now = self._clock()
        out: list[str] = []
        for cid in sorted(set(condition_ids)):
            record = self._records.get(cid)
            if record is not None and now - record[0] < ttl_s:
                continue
            error = self._errors.get(cid)
            if error is not None and now - error[0] < retry_s:
                continue
            out.append(cid)
        return out

    def snapshot(self, max_age_s: float = MARKET_INFO_MAX_AGE_S) -> dict[str, MarketInfoResult]:
        """What ``apply_market_infos`` needs: every record younger than ``max_age_s``, else the
        last fetch error of that condition id (neither: the market was never checked)."""
        now = self._clock()
        out: dict[str, MarketInfoResult] = {
            cid: info for cid, (at, info) in self._records.items() if now - at <= max_age_s
        }
        for cid, (_, exc) in self._errors.items():
            out.setdefault(cid, exc)
        return out


# ------------------------------------------------------------------------------------- runtime


class RuntimeCore:
    """Feed, books, evaluation loop, reloads, periodic jobs, lock and shutdown; nothing that
    trades. Subclasses implement the hooks (:meth:`_run`, :meth:`_shutdown`, :meth:`_mark_dirty`,
    :meth:`process_relationship`, :meth:`reload`, :meth:`check_resolutions`, :meth:`status_line`)."""

    # A job that crashes ends the run (fail closed: the trading monitor) unless this is set: it is
    # then logged, counted and restarted with a backoff (JobState); FatalRuntimeError still ends it.
    RESTART_JOBS = False
    STOP_SIGNALS: tuple[str, ...] = ("SIGINT", "SIGTERM")  # names: a platform may lack one

    def __init__(
        self,
        settings: Settings,
        db: Database,
        *,
        gamma: Any,
        clob: Any,
        feed_factory: FeedFactory | None = None,
        store: OrderBookStore | None = None,
        clock: Callable[[], float] = time.monotonic,
        wall_ms: Callable[[], int] | None = None,
        sleep: SleepFn = asyncio.sleep,
        debounce_s: float = DEBOUNCE_S,
        reload_interval_s: float = RELOAD_INTERVAL_S,
        resolution_interval_s: float = RESOLUTION_INTERVAL_S,
        status_interval_s: float = STATUS_INTERVAL_S,
        window_recheck_s: float = WINDOW_RECHECK_S,
        install_signal_handlers: bool = False,
        drain_timeout_s: float = DRAIN_TIMEOUT_S,
    ):
        self.settings = settings
        self.db = db
        self.gamma = gamma
        self.clob = clob
        self.mode = settings.execution.mode
        self._wall_ms = wall_ms or (lambda: int(time.time() * 1000))
        self.store = store or OrderBookStore(clock=clock, wall_ms=self._wall_ms)
        # usable(): the feed alive within strategy.max_book_age_ms; load rates' time constant
        if hasattr(self.store, "usable_silence_ms"):
            self.store.usable_silence_ms = float(settings.strategy.max_book_age_ms)
            self.store.load_tau_s = float(settings.polymarket.feed_load_tau_s)
        server_time = getattr(clob, "server_time", None)
        self._feed_factory = feed_factory or default_feed_factory(
            settings, server_time=server_time if callable(server_time) else None, market_key=self._market_of)
        self._clock = clock
        self._sleep = sleep
        self.debounce_s = max(0.0, float(debounce_s))
        self.reload_interval_s = float(reload_interval_s)
        self.resolution_interval_s = float(resolution_interval_s)
        self.status_interval_s = float(status_interval_s)
        self.window_recheck_s = float(window_recheck_s)
        self.drain_timeout_s = max(0.0, float(drain_timeout_s))
        self._install_signals = install_signal_handlers
        self.market_info = MarketInfoCache(clob, clock)
        self.market_problems: dict[str, str] = {}  # condition id -> why it is not traded (CLOB check)
        self._market_info_task: asyncio.Task[int] | None = None
        self._reload_wake = asyncio.Event()

        self.feed: Feed | None = None
        self.evaluators: dict[str, RelationshipEvaluator] = {}
        self.invalid: dict[str, str] = {}
        self.markets_by_token: dict[str, Market] = {}  # shared with the gateways (updated in place)
        self.subscribed: set[str] = set()
        self._token_rels: dict[str, set[str]] = {}
        self._dirty: set[str] = set()
        self._resolved: set[str] = set()  # condition ids the feed reported resolved (kept across reloads)
        self._unsaved_resolved: set[str] = set()  # ...not marked closed in the database yet
        self._wake = asyncio.Event()
        self._resolution_wake = asyncio.Event()
        self._stop = asyncio.Event()
        self._force_stop = asyncio.Event()
        self._critical: set[asyncio.Task[Any]] = set()  # executions / reviews / resolutions in flight
        self._draining = False  # shutting down: nothing new starts
        self._lock_error: str | None = None  # why the single-instance lock could not be taken
        self._timers: set[asyncio.TimerHandle] = set()
        self.stats = MonitorStats()
        self.jobs: dict[str, JobState] = {}  # the jobs of the current run (status)
        self._job_factories: dict[str, Callable[[], Awaitable[Any]]] = {}
        self._lock: MonitorLock | None = None
        self._status_providers: dict[str, tuple[Callable[[], Any], bool]] = {}
        self._status_errors: dict[str, int] = {}
        self.eval_backlog = MinuteStats()  # relationships queued at each evaluation pass
        # (the compiled core's store: n changes in one call, when the class that defines the
        # listener also defines its counted form)
        counted = getattr(self, "_on_book_changes", None)
        owner = [next((k for k in type(self).__mro__ if n in k.__dict__), None)
                 for n in ("_on_book_change", "_on_book_changes")]
        if counted is not None and owner[0] is owner[1] and getattr(self.store, "counted_listeners", False):
            self.store.add_listener(self._on_book_change, counted=counted)
        else:
            self.store.add_listener(self._on_book_change)

    # ------------------------------------------------------------------ lifecycle
    def stop(self) -> None:
        """Ask :meth:`run` to shut down gracefully (safe to call from a signal handler). Called
        again while the shutdown waits for work in flight, it stops waiting: that work is
        cancelled and records what it has done so far."""
        if self._draining:
            self._force_stop.set()
        self._stop.set()

    async def run(self, duration_s: float | None = None) -> None:
        """Run until ``duration_s`` elapses, :meth:`stop` is called, the task is cancelled or a
        core task crashes (re-raised after the graceful shutdown described in :meth:`_drain`).

        Raises :class:`MonitorAlreadyRunning`, before anything else, while another monitor runs on
        the same data directory (:class:`MonitorLock`, held until this returns); then runs
        :meth:`_run`. The trading :class:`~apab.monitor.Monitor` trips the kill switch there,
        before trading, when an earlier run left executions that are not confirmed in the database
        (see :class:`~apab.storage.journal.ExecutionJournal`).
        """
        lock = self._lock = self._take_lock()
        try:
            await self._run(duration_s)
        finally:
            self._lock = None
            if lock is not None:
                lock.release()

    def _take_lock(self) -> MonitorLock | None:
        """The data directory's single-instance lock. Raises :class:`MonitorAlreadyRunning`. None
        when it cannot be taken for another reason (:attr:`_lock_error`): the run goes on with a
        warning."""
        self._lock_error = None
        lock = MonitorLock(self.settings.data_path / MONITOR_LOCK_FILENAME)
        try:
            lock.acquire()
        except MonitorAlreadyRunning:
            raise
        except OSError as exc:
            self._lock_error = f"the single-instance lock {lock.path} cannot be taken ({type(exc).__name__}: {exc})"
            log.warning("%s: nothing stops a second monitor on this data directory", self._lock_error)
            return None
        return lock

    async def _run(self, duration_s: float | None) -> None:
        """Hook: :meth:`run` once the single-instance lock is held (start, then :meth:`_run_jobs`)."""
        raise NotImplementedError

    async def _run_jobs(self, jobs: Mapping[str, Awaitable[Any] | Callable[[], Awaitable[Any]]],
                        duration_s: float | None) -> None:
        """Run ``jobs`` (name -> coroutine, or a function making one: restartable; "feed" is
        stopped last) until ``duration_s`` elapses, :meth:`stop` is called, the task is cancelled
        or a job crashes (see :attr:`RESTART_JOBS`), then drain and shut down."""
        self.jobs = {}
        self._job_factories = {name: job for name, job in jobs.items() if callable(job)}
        tasks = {self._start_job(name, job() if callable(job) else job): name for name, job in jobs.items()}
        stop_task = asyncio.create_task(self._stop.wait(), name="apab-monitor-stop")
        loop = asyncio.get_running_loop()
        installed = self._add_signal_handlers(loop)
        deadline = None if duration_s is None else loop.time() + max(0.0, float(duration_s))
        try:
            await self._supervise(tasks, stop_task, deadline)
        finally:
            try:
                await self._drain({**tasks, stop_task: "stop"})
            finally:
                for sig in installed:  # kept during the drain: a second signal stops waiting
                    with contextlib.suppress(Exception):
                        loop.remove_signal_handler(sig)
                await self._shutdown()

    def _start_job(self, name: str, coro: Awaitable[Any]) -> asyncio.Task[Any]:
        self.jobs.setdefault(name, JobState(name)).started(self._clock(), self._wall_ms())
        if asyncio.iscoroutine(coro):
            return asyncio.create_task(coro, name=f"apab-monitor-{name}")
        return asyncio.ensure_future(coro)

    async def _restart_job(self, name: str, factory: Callable[[], Awaitable[Any]], delay_s: float) -> Any:
        await self._sleep(delay_s)
        self.jobs[name].started(self._clock(), self._wall_ms())
        log.warning("monitor job %s restarted", name, extra={"event": "job_restarted", "job": name})
        return await factory()

    def _job_crashed(self, name: str, exc: BaseException) -> asyncio.Task[Any] | None:
        """Under :attr:`RESTART_JOBS`: count the crash and return the job's restart task (after its
        backoff); None when the run must end (not restartable, or a fatal error)."""
        factory = self._job_factories.get(name)
        if not self.RESTART_JOBS or factory is None or not isinstance(exc, Exception) \
                or isinstance(exc, FatalRuntimeError):
            return None
        st = self.jobs.setdefault(name, JobState(name))
        delay = st.crashed(exc, self._clock(), self._wall_ms())
        log.error("monitor job %s crashed (%d time(s)): restarting in %.0fs", name, st.restarts, delay,
                  exc_info=exc, extra={"event": "job_crashed", "job": name, "restarts": st.restarts, "delay_s": delay})
        return asyncio.create_task(self._restart_job(name, factory, delay), name=f"apab-monitor-{name}")

    async def _supervise(self, tasks: dict[asyncio.Task, str], stop_task: asyncio.Task,
                         deadline: float | None) -> None:
        """Wait for the deadline, a stop or a job's end; a crashed job ends the run unless
        :meth:`_job_crashed` restarts it (``tasks`` is updated in place for the drain)."""
        loop = asyncio.get_running_loop()
        pending = set(tasks) | {stop_task}
        while True:
            timeout = None if deadline is None else max(0.0, deadline - loop.time())
            done, pending = await asyncio.wait(pending, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
            if not done:
                log.info("monitor: duration elapsed")
                return
            if stop_task in done:
                log.info("monitor: stop requested")
                return
            for t in done:
                name = tasks.get(t, "?")
                exc = t.exception() if not t.cancelled() else None
                if exc is not None:
                    again = self._job_crashed(name, exc)
                    if again is not None:
                        del tasks[t]
                        tasks[again] = name
                        pending.add(again)
                        continue
                    # A crashed core loop means we can no longer trade safely: stop (fail closed).
                    log.error("monitor task %s crashed: %r - shutting down", name, exc,
                              extra={"event": "fatal_job_error", "job": name})
                    raise exc
                if name in self.jobs:
                    self.jobs[name].state = "ended"
                log.warning("monitor task %s ended", name)

    async def _drain(self, tasks: dict[asyncio.Task[Any], str]) -> None:
        """Graceful shutdown (stop, signal, duration, cancellation or a crashed task).

        Nothing new starts (no execution, exit review, resolution booking or reload) and every
        job except the feed is cancelled at once. Work already in flight runs on in its shielded
        task (see :meth:`_run_critical`) and gets ``drain_timeout_s`` to finish while the feed
        keeps the books fresh - an execution may still have to complete or unwind its basket.
        Then the feed stops, and work still running (all of it after a second :meth:`stop`) is
        cancelled: an interrupted execution records the fills it made before it ends."""
        self._draining = True
        for task, name in tasks.items():
            if name != "feed":
                task.cancel()
        inflight = [t for t in self._critical if not t.done()]
        try:
            if inflight:
                log.warning("monitor stopping: waiting up to %.0fs for %d execution/review/resolution task(s)"
                            " in flight (stop again to cancel them)", self.drain_timeout_s, len(inflight))
                late = await self._wait_inflight(inflight)
                if late:
                    log.critical("monitor stopping: cancelling %d task(s) still in flight; what they filled"
                                 " is recorded", len(late))
                    for t in late:
                        t.cancel()
                    await asyncio.wait(late, timeout=DRAIN_CANCEL_GRACE_S)
        finally:
            for t in inflight:
                t.cancel()  # no-op once done; matters only if this wait was itself cancelled
            for task in tasks:
                task.cancel()
            unfinished = [t for t in inflight if not t.done()]
            if unfinished:  # let them record what they did (bounded: never hang the shutdown)
                await asyncio.wait(unfinished, timeout=DRAIN_CANCEL_GRACE_S)
            await asyncio.gather(*tasks, return_exceptions=True)
            for t in inflight:
                if not t.done():
                    log.critical("monitor task %s did not stop; what it did may be unrecorded - reconcile",
                                 t.get_name())
                elif not t.cancelled() and t.exception() is not None:
                    log.error("monitor task %s failed while stopping: %r", t.get_name(), t.exception())
            await self._cancel_market_info()

    async def _wait_inflight(self, inflight: list[asyncio.Task[Any]]) -> set[asyncio.Task[Any]]:
        """Wait until ``inflight`` is done, ``drain_timeout_s`` passed or :meth:`stop` was called
        again; returns the tasks still running."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.drain_timeout_s
        pending = set(inflight)
        force = asyncio.ensure_future(self._force_stop.wait())
        try:
            while pending and not force.done():
                remaining = deadline - loop.time()
                if remaining <= 0:
                    break
                done, _ = await asyncio.wait({*pending, force}, timeout=remaining,
                                             return_when=asyncio.FIRST_COMPLETED)
                pending -= done
        finally:
            force.cancel()
        return pending

    def _add_signal_handlers(self, loop: asyncio.AbstractEventLoop) -> list[int]:
        if not self._install_signals:
            return []
        installed = []
        for sig in [s for n in self.STOP_SIGNALS if (s := getattr(signal, n, None)) is not None]:
            try:
                loop.add_signal_handler(sig, self.stop)
                installed.append(sig)
            except (NotImplementedError, RuntimeError, ValueError):  # e.g. Windows / non-main thread
                pass
        return installed

    async def _shutdown(self) -> None:
        """Hook: the last step of :meth:`_run_jobs`, after the drain."""
        raise NotImplementedError

    # ------------------------------------------------------------------ relationships
    async def reload(self) -> None:
        """Hook: the "reload" job (:meth:`_reload_loop`)."""
        raise NotImplementedError

    reload_offset_s = 0.0  # a worker's phase: worker i of K reloads i/(2K) of a period after worker 0
    reload_wake_delay_s = 0.0  # ... and a woken reload (the coordinator's message) waits this first

    async def _reload_loop(self) -> None:
        """Reload every ``reload_interval_s``, and as soon as CLOB records that a (re)load did not
        wait for have arrived. With :attr:`reload_offset_s` (worker processes) the first
        period is that much longer and a wake waits that much first, so the workers of one
        machine do not all reload in the same second; a wake waits :attr:`reload_wake_delay_s`."""
        interval = self.reload_interval_s
        timeout = interval if interval > 0 and math.isfinite(interval) else None
        offset = max(0.0, float(self.reload_offset_s))
        wake_delay = max(0.0, float(self.reload_wake_delay_s))
        first = True
        while True:
            woken = False
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._reload_wake.wait(),
                                       timeout=None if timeout is None else timeout + (offset if first else 0.0))
                woken = True
            first = False
            if woken and wake_delay > 0:
                await self._sleep(wake_delay)
            self._reload_wake.clear()
            try:
                await self.reload()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("monitor job reload failed")

    def _market_of(self, token: str) -> str | None:
        """The condition id of the market a token belongs to (the feed keeps a market's tokens on
        one connection), None when unknown."""
        m = self.markets_by_token.get(token)
        return m.condition_id if m is not None else None

    def _feed_tokens(self, tokens: Iterable[str]) -> list[str]:
        """What to subscribe for ``tokens``, in :meth:`_subscription_order`. With
        ``polymarket.single_token_per_market`` only a market's YES token when both of its tokens
        are wanted: the store derives the NO book as its mirror (``OrderBookStore.set_mirrors``),
        so every reader still sees both books."""
        wanted = set(tokens)
        set_mirrors = getattr(self.store, "set_mirrors", None)
        if not self.settings.polymarket.single_token_per_market or not callable(set_mirrors):
            return self._subscription_order(wanted)
        mirrors: dict[str, str] = {}
        for t in wanted:
            m = self.markets_by_token.get(t)
            if (m is not None and t == m.no_token_id and m.yes_token_id in wanted
                    and m.yes_token_id != m.no_token_id):
                mirrors[t] = m.yes_token_id
        set_mirrors(mirrors)
        return self._subscription_order(wanted - mirrors.keys())

    def _subscription_order(self, tokens: Iterable[str]) -> list[str]:
        """``tokens`` grouped by market, YES then NO: with the feed filling connections in this
        order (and an even per-connection limit) both books of a market share one connection."""

        def key(token: str) -> tuple[int, str, int]:
            m = self.markets_by_token.get(token)
            if m is None:
                return (1, token, 0)
            return (0, m.condition_id, 0 if token == m.yes_token_id else 1)

        return sorted(tokens, key=key)

    # ------------------------------------------------------------------ CLOB cross-check
    def _market_info_done(self, task: asyncio.Task[int]) -> None:
        if not task.cancelled() and task.exception() is not None:
            log.error("CLOB check of the watched markets failed: %r", task.exception())

    def _wake_reload_if_answered(self, task: asyncio.Task[int]) -> None:
        if task.cancelled() or task.exception() is not None or self._draining:
            return
        if task.result() > 0:
            self._reload_wake.set()

    async def _cancel_market_info(self) -> None:
        task = self._market_info_task
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    # ------------------------------------------------------------------ book events
    def _on_book_change(self, token_id: str) -> None:
        rels = self._token_rels.get(token_id)
        if rels:
            self._mark_dirty(rels)

    def _mark_dirty(self, rel_ids: Iterable[str]) -> None:
        """Hook: queue ``rel_ids`` for the evaluation loop (those this runtime evaluates)."""
        raise NotImplementedError

    def _on_feed_event(self, event: dict) -> None:
        kind = event.get("event_type")
        if kind == "market_resolved":
            log.info("feed: market resolved (%s); checking resolutions", event.get("market"))
            self._stop_trading_market(str(event.get("market") or ""), event.get("assets_ids"))
            self._resolution_wake.set()

    def _stop_trading_market(self, condition_id: str, asset_ids: Any) -> None:
        """Close a market the feed reports resolved so no new basket touches it: in memory, kept
        across reloads (which rebuild the markets from the database), and in the database, for
        restarts and other processes (until a catalog sync says otherwise)."""
        # VERIFY-LIVE: market_resolved.market is the condition id and assets_ids its two tokens.
        self._stop_trading_markets([(condition_id, asset_ids)])

    def _stop_trading_markets(self, items: Iterable[tuple[str, Any]]) -> None:
        """:meth:`_stop_trading_market` for several (condition id, asset ids) at once: ONE pass
        over the evaluators and the token map, one save, one log line (a resolution check
        that found many markets resolved walked every relationship once per market, and logged a
        line each: 1.4-2.0 s on a worker's loop)."""
        cids: set[str] = set()
        tokens: set[str] = set()
        n = 0
        for condition_id, asset_ids in items:
            n += 1
            if condition_id:
                cids.add(condition_id)
            if isinstance(asset_ids, list):
                tokens.update(str(a) for a in asset_ids)
        if not n:
            return
        resolved = set(cids)
        affected: set[str] = set()
        for rid, ev in self.evaluators.items():
            for m in ev.markets.values():
                if m.condition_id in cids or m.yes_token_id in tokens or m.no_token_id in tokens:
                    resolved.add(m.condition_id)
                    affected.add(rid)
        for t, m in self.markets_by_token.items():
            if m.condition_id in cids or t in tokens:
                resolved.add(m.condition_id)
        self._unsaved_resolved |= resolved - self._resolved
        self._resolved |= resolved
        for m in [*(m for ev in self.evaluators.values() for m in ev.markets.values()),
                  *self.markets_by_token.values()]:
            if m.condition_id in self._resolved:
                m.closed = True
        self._save_resolved()
        if affected:
            if n == 1:
                log.info("market %s resolved: no new entries on %d relationships", next(iter(cids), "?"), len(affected))
            else:
                log.info("%d markets resolved: no new entries on %d relationships (%s%s)", n, len(affected),
                         ", ".join(sorted(cids)[:5]), ", ..." if len(cids) > 5 else "")
            self._mark_dirty(affected)

    def _save_resolved(self) -> None:
        """Hook: persist the markets the feed reported resolved (:attr:`_unsaved_resolved`). The
        core never writes the catalog database, so they are only dropped here; the trading
        :class:`~apab.monitor.Monitor` marks them closed there."""
        self._unsaved_resolved.clear()

    # ------------------------------------------------------------------ evaluation
    async def _eval_loop(self) -> None:
        while True:
            await self._wake.wait()
            if self.debounce_s > 0:
                await self._sleep(self.debounce_s)
            self._wake.clear()
            dirty, self._dirty = self._dirty, set()
            self.eval_backlog.add(len(dirty))
            for rid in sorted(dirty):
                await self.process_relationship(rid)
                await asyncio.sleep(0)

    async def process_relationship(self, rid: str) -> None:
        """Hook: evaluate one dirty relationship (called by :meth:`_eval_loop`)."""
        raise NotImplementedError

    async def _run_critical(self, coro: Coroutine[Any, Any, T], name: str) -> T:
        """Run ``coro`` - an execution and its recording, an exit review, a resolution booking -
        in a task of its own that cancelling the caller cannot interrupt: a cancellation landing
        between a fill and its database write would lose the fill. :meth:`_drain` waits for it."""
        task = asyncio.create_task(coro, name=f"apab-monitor-{name}")
        self._critical.add(task)
        task.add_done_callback(self._critical.discard)
        return await asyncio.shield(task)

    # ------------------------------------------------------------------ periodic jobs
    async def _periodic(self, name: str, interval_s: float, job: Callable[[], Awaitable[Any]]) -> None:
        if not (interval_s > 0 and math.isfinite(interval_s)):
            log.info("monitor job %s disabled (interval %r)", name, interval_s)
            return
        while True:
            await self._sleep(interval_s)
            started = self._clock()
            stall = getattr(self, "stall", None)  # the observer's stall recorder (apab.observe.stall)
            try:
                if stall is None:
                    await job()
                else:  # how long the job held the loop (its steps between awaits): job_slow when long
                    from apab.observe.stall import TimedJob  # noqa: PLC0415

                    timed = TimedJob(job())
                    try:
                        await timed
                    finally:
                        stall.job_held(name, timed.held_s, timed.wall_s)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self.RESTART_JOBS or isinstance(exc, FatalRuntimeError):
                    raise  # restarted with a backoff by _supervise (or the run ends)
                log.exception("monitor job %s failed", name)
            st = self.jobs.get(name)
            if st is not None:
                st.last_run_ms, st.last_duration_s = self._wall_ms(), self._clock() - started

    def _rest_tokens(self) -> list[str]:
        """The subscribed tokens whose books REST can resync (a mirrored book has none)."""
        mirrors = getattr(self.store, "mirrors", None)
        derived = mirrors() if callable(mirrors) else {}
        return sorted(t for t in self.subscribed if t not in derived)

    async def resync_books(self) -> int:
        """Re-snapshot every subscribed token over REST; returns how many books were replaced."""
        tokens = self._rest_tokens()
        if not tokens:
            return 0
        self.stats.resyncs += 1
        try:
            books = await self.clob.get_books(tokens)
        except Exception as exc:
            self.stats.resync_errors += 1
            if is_network_error(exc):
                log.warning("REST resync failed (network): %s", exc)
            else:
                log.exception("REST resync failed")
            return 0
        applied = 0
        for token, book in books.items():
            if token in self.subscribed and apply_rest_book(self.store, book):
                applied += 1
        self.stats.resync_applied += applied
        if applied:
            log.info("REST resync replaced %d of %d books", applied, len(books))
        return applied

    async def check_resolutions(self) -> list[str]:
        """Hook: the "resolutions" job (:meth:`_resolution_loop`)."""
        raise NotImplementedError

    async def _resolution_loop(self) -> None:
        interval = self.resolution_interval_s
        while True:
            if interval > 0 and math.isfinite(interval):
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._resolution_wake.wait(), timeout=interval)
            else:
                await self._resolution_wake.wait()
            self._resolution_wake.clear()
            try:
                await self.check_resolutions()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("resolution check failed")

    # ------------------------------------------------------------------ status
    def status_line(self) -> str:
        """Hook: the one-line status logged by the "status" job."""
        raise NotImplementedError

    async def _log_status(self) -> None:
        log.info("status: %s", self.status_line())

    def register_status(self, name: str, fn: Callable[[], Any], *, thread: bool = False) -> None:
        """Add a section ``name`` to the status file, made by ``fn`` (a JSON-serialisable value).
        ``thread``: ``fn`` does blocking I/O and runs in the writer's worker thread; otherwise it
        runs on the event loop and must be quick and return fresh objects (they are serialised
        in that thread)."""
        self._status_providers[name] = (fn, thread)

    def collect_status(self, *, thread: bool = False) -> dict[str, Any]:
        """The sections of the providers registered with this ``thread`` flag; a provider that
        raises gives ``{"error": ...}`` for its section."""
        out: dict[str, Any] = {}
        for name, (fn, in_thread) in list(self._status_providers.items()):
            if in_thread != thread:
                continue
            try:
                out[name] = fn()
            except Exception as exc:
                out[name] = {"error": f"{type(exc).__name__}: {exc}"[:500]}
                n = self._status_errors[name] = self._status_errors.get(name, 0) + 1
                if n == 1 or n % 1000 == 0:
                    log.warning("status section %s failed (%d time(s))", name, n, exc_info=True,
                                extra={"event": "status_section_failed", "section": name})
        return out

    def jobs_status(self) -> dict[str, Any]:
        now = self._clock()
        return {name: st.snapshot(now) for name, st in list(self.jobs.items())}


def summarize_mapping(m: Mapping[str, int]) -> str:
    """'a=1, b=2' (sorted by key) for compact table cells."""
    return ", ".join(f"{k}={v}" for k, v in sorted(m.items())) or "-"
