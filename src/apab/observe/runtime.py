"""``apab observe``: the observation runtime (:class:`ObserveRuntime`) and its helpers.

It derives from the trading-free :class:`~apab.runtime.core.RuntimeCore`, so it cannot reach an
order gateway, executor, risk or position manager, execution journal or kill switch: neither
this module nor the core imports :mod:`apab.execution` or :mod:`apab.monitor` (pinned by
``tests/test_observe_isolation.py``).
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import functools
import inspect
import json
import logging
import math
import os
import random
import sys
import threading
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from apab.arb.detector import RelationshipEvaluator
from apab.config import Settings
from apab.models import Market
from apab.observe.cpu_ledger import LEDGER
from apab.observe.eval_sched import PassStats, eval_order, run_pass
from apab.observe.memlog import MemoryLog
from apab.observe.stall import GcFreeze, StallRecorder, in_thread
from apab.observe.startup import StartupBooks
from apab.observe.status import (
    PAUSE_REASON,
    STATUS_FILENAME,
    StatusPublisher,
    memory_mb,
    observe_dir,
    pause_requested,
    register_observe_status,
)
from apab.polymarket.books import OrderBookStore
from apab.polymarket.clob import ClobMarketInfo
from apab.polymarket.reconcile import DEFAULT_CONCURRENCY, MarketInfoResult, apply_market_infos
from apab.runtime.core import (
    DEBOUNCE_S,
    DRAIN_TIMEOUT_S,
    MARKET_INFO_RETRY_S,
    RELOAD_INTERVAL_S,
    RESOLUTION_INTERVAL_S,
    STATUS_INTERVAL_S,
    WINDOW_RECHECK_S,
    FatalRuntimeError,
    FeedFactory,
    RuntimeCore,
    SleepFn,
    apply_rest_book,
    is_network_error,
    load_evaluators,
)
from apab.runtime.resolution import resolved_prices
from apab.storage.db import Database

if TYPE_CHECKING:
    from apab.observe.universe import Universe

# The runtime's log lines keep the logger name they had before the split (log filters, tests).
log = logging.getLogger("apab.monitor")

OBSERVE_DB_FILENAME = "observe.db"  # in general.data_dir
OBSERVE_TICK_S = 1.0  # observer.tick() and the observation store's flush, about every second
def stall_gap_ms(settings: Any) -> float:
    """``observe.stall_gap_ms``, or ``polymarket.max_feed_lag_ms`` when it is 0."""
    own = float(getattr(settings.observe, "stall_gap_ms", 0.0) or 0.0)
    return own if own > 0 else float(getattr(settings.polymarket, "max_feed_lag_ms", 0.0) or 0.0)


SLEEP_GAP_S = 10.0  # a wall-clock jump this much longer than a tick between two ticks: a "sleep" gap
STARTUP_BOOKS_SHARE = 0.99  # the start-up ends once this share of the subscribed tokens holds a book...
STARTUP_MAX_S = 300.0  # ... or after this long (the "startup" gap then says how far it got)
OVERLOAD_LAG_S = 1.0  # a minute whose loop-lag p95 is above this is overloaded ("overload" gap)
LOAD_WINDOW_S = 60.0  # loop-lag percentiles are taken per minute
FEED_EVENT_KINDS = frozenset({"market_resolved"})  # the feed events _on_feed_event reads (the others: not handed over)
FEED_STARTUP_GRACE_S = 30.0  # no "feed_down" gap before the feed first connected or this passed
ARCHIVE_GUARD_S = 60.0  # the archive's disk guard checks the drive about this often
LAG_SAMPLES_MAX = 20_000  # loop-lag samples kept per minute (a uniform reservoir beyond)
RESYNC_RATE_SHARE = 0.5  # the REST /books resync may use at most this share of the request rate
GB = 1_000_000_000
RESYNC_SLICE = 250  # REST resync: books applied between two yields to the event loop (about 10 ms of work)
DELAY_POLL_S = 0.02  # how often the delay-profile re-evaluations (observer.due_rechecks) are looked for
HEALTH_CHECK_S = 5.0  # the "health" job: the fatal conditions (lock lost, observe.db unwritable)
DB_UNWRITABLE_S = 300.0  # observe.db flushes failing this long without one success end the run (fatal)
EXIT_STOP_TIMEOUT = 1  # exit code when a stop did not finish within observe.stop_timeout_s


def observe_db_path(settings: Settings) -> Path:
    """Where ``apab observe`` records: ``<general.data_dir>/observe.db``."""
    return settings.data_path / OBSERVE_DB_FILENAME


def _num(value: Any) -> float | None:
    """A finite float, else None (stored records stay plain JSON)."""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def market_info_to_dict(info: ClobMarketInfo) -> dict[str, Any]:
    """A CLOB record as plain JSON data for the observe cache (``raw`` is not kept: nothing
    reads it). A non-finite number becomes None, which :func:`market_info_from_dict` rejects."""
    return {
        "condition_id": info.condition_id,
        "tick_size": _num(info.tick_size),
        "min_order_size": _num(info.min_order_size),
        "neg_risk": bool(info.neg_risk),
        "fee_rate": _num(info.fee_rate),
        "fee_exponent": _num(info.fee_exponent),
        "fee_taker_only": bool(info.fee_taker_only),
        "accepting_orders": bool(info.accepting_orders),
        "tokens": {str(label): str(token) for label, token in info.tokens.items()},
    }


def market_info_from_dict(data: Any) -> ClobMarketInfo | None:
    """The record :func:`market_info_to_dict` stored, or None when it is malformed (never raises)."""
    if not isinstance(data, Mapping):
        return None
    tokens = data.get("tokens")
    if not isinstance(tokens, Mapping) or not tokens:
        return None
    flags = [data.get(k) for k in ("neg_risk", "fee_taker_only", "accepting_orders")]
    numbers = [_num(data.get(k)) for k in ("tick_size", "min_order_size", "fee_rate", "fee_exponent")]
    cid = data.get("condition_id")
    if not isinstance(cid, str) or not all(isinstance(f, bool) for f in flags) or None in numbers:
        return None
    tick, min_size, rate, exponent = (float(x) for x in numbers if x is not None)
    return ClobMarketInfo(condition_id=cid, tick_size=tick, min_order_size=min_size, neg_risk=flags[0],
                          fee_rate=rate, fee_exponent=exponent, fee_taker_only=flags[1],
                          accepting_orders=flags[2],
                          tokens={str(k).strip().upper(): str(v) for k, v in tokens.items()})


class PersistentMarketInfoCache:
    """CLOB ``/clob-markets`` records for observe mode, saved in ``observe.db`` across restarts.

    Unlike the trading :class:`MarketInfoCache`, a record is never distrusted by age: the newest
    one is applied whatever its age (``fetched_ms`` says how old), and records older than
    ``ttl_s`` are refreshed in the background (:meth:`due`). A failed fetch keeps the last record
    (it is saved only for a market that has none). ``save`` is the store's ``save_market_info``."""

    def __init__(self, clob: Any, *, wall_ms: Callable[[], int], ttl_s: float,
                 retry_s: float = MARKET_INFO_RETRY_S,
                 save: Callable[[str, int, dict | None, str | None], Any] | None = None):
        self._clob = clob
        self._wall_ms = wall_ms
        self.ttl_ms = max(0.0, float(ttl_s)) * 1000.0
        self.retry_ms = max(0.0, float(retry_s)) * 1000.0
        self.save = save
        self._records: dict[str, tuple[int, ClobMarketInfo | None]] = {}
        self._errors: dict[str, tuple[int, str]] = {}
        self.answers = 0  # answers received (a record or "none")
        self.failures = 0  # fetches that raised
        self.loaded = 0  # records read from the store at startup
        self.unreadable = 0  # stored rows that could not be read back (fetched again)
        self.save_errors = 0

    @staticmethod
    def parse(rows: Mapping[str, Any]) -> tuple[dict[str, tuple[int, ClobMarketInfo | None]],
                                                 dict[str, tuple[int, str]], int]:
        """Rows of ``store.load_market_infos()`` (cid -> (fetched_ms, payload, error)) as
        (records, errors, unreadable rows)."""
        records: dict[str, tuple[int, ClobMarketInfo | None]] = {}
        errors: dict[str, tuple[int, str]] = {}
        unreadable = 0
        for cid, row in rows.items():
            try:
                fetched_ms, payload, error = row
                fetched_ms = int(fetched_ms)
            except (TypeError, ValueError):
                unreadable += 1
                continue
            if payload is not None:
                info = market_info_from_dict(payload)
                if info is None:
                    unreadable += 1
                    continue
                records[str(cid)] = (fetched_ms, info)
            elif error is None:
                records[str(cid)] = (fetched_ms, None)  # the CLOB had no usable record
            else:
                errors[str(cid)] = (fetched_ms, str(error))
        return records, errors, unreadable

    def load(self, rows: Mapping[str, Any], *, startup: bool = True) -> None:
        """Take the rows of ``store.load_market_infos()``: cid -> (fetched_ms, payload, error).
        Not at the start (records read back for markets returning to the universe, see
        :meth:`retain`): what is held already is kept when it is not older."""
        records, errors, unreadable = self.parse(rows)
        self.unreadable += unreadable
        for target, new in ((self._records, records), (self._errors, errors)):
            for cid, value in new.items():
                held = target.get(cid)
                if startup or held is None or held[0] < value[0]:
                    target[cid] = value
        if startup:
            self.loaded = len(self._records)

    def retain(self, condition_ids: Iterable[str]) -> int:
        """Keep the records (and errors) of these markets only - the universe's: the others stay
        in the store and are read back if their market returns (:meth:`load`), so memory follows
        the universe, not every market ever observed. Returns how many were dropped."""
        keep = set(condition_ids)
        dropped = 0
        for d in (self._records, self._errors):
            gone = [cid for cid in d if cid not in keep]
            for cid in gone:
                del d[cid]
            dropped += len(gone)
        return dropped

    async def get_market_info(self, condition_id: str) -> ClobMarketInfo | None:
        """Fetch one record, keep it and save it (errors are kept and re-raised)."""
        try:
            info = await self._clob.get_market_info(condition_id)
        except Exception as exc:
            now = int(self._wall_ms())
            error = f"{type(exc).__name__}: {exc}"
            self._errors[condition_id] = (now, error)
            self.failures += 1
            if condition_id not in self._records:
                self._save(condition_id, now, None, error)
            raise
        now = int(self._wall_ms())
        # kept as a restart reads it back: without ``raw`` (the whole CLOB answer; nothing reads it)
        self._records[condition_id] = (now, info if info is None or not info.raw else dataclasses.replace(info, raw={}))
        self._errors.pop(condition_id, None)
        self.answers += 1
        self._save(condition_id, now, None if info is None else market_info_to_dict(info), None)
        return info

    def _save(self, condition_id: str, fetched_ms: int, payload: dict | None, error: str | None) -> None:
        if self.save is None:
            return
        try:
            self.save(condition_id, fetched_ms, payload, error)
        except Exception:
            self.save_errors += 1
            if self.save_errors <= 3:
                log.exception("could not save the CLOB record of %s (it is fetched again after a restart)",
                              condition_id)

    def due(self, order: Iterable[str]) -> list[str]:
        """The condition ids to fetch now: the ones never checked, in ``order`` (the caller sorts
        them by event liquidity, descending), then those whose record is older than the TTL,
        oldest first. A fetch that failed within ``retry_s`` is not retried yet."""
        now = int(self._wall_ms())
        never: list[str] = []
        stale: list[tuple[int, str]] = []
        for cid in dict.fromkeys(order):
            error = self._errors.get(cid)
            if error is not None and now - error[0] < self.retry_ms:
                continue
            record = self._records.get(cid)
            if record is None:
                never.append(cid)
            elif now - record[0] >= self.ttl_ms:
                stale.append((record[0], cid))
        return never + [cid for _, cid in sorted(stale)]

    def records(self) -> dict[str, tuple[int, ClobMarketInfo | None]]:
        """Every record whatever its age: condition id -> (fetched_ms, record or None)."""
        return dict(self._records)

    def record(self, condition_id: str) -> tuple[int, ClobMarketInfo | None] | None:
        """One market's record (fetched_ms, record or None), None if it has none."""
        return self._records.get(condition_id)

    def __len__(self) -> int:
        return len(self._records)


def apply_observed_market_infos(
    markets: Mapping[str, Market],
    records: Mapping[str, tuple[int, MarketInfoResult]],
) -> tuple[dict[str, str], dict[str, int | None]]:
    """Observe mode's CLOB cross-check of freshly loaded ``markets`` (condition id -> Market).

    A tradeable market with a record gets it applied by ``apply_market_infos`` (fee schedule
    merged in place, or a problem: no usable record, or one that contradicts the catalog - the
    market is then not tradeable, in memory, as in trading). A market never checked keeps
    Gamma's fee data and is observed all the same. Returns (problems, checks): ``checks`` maps
    every tradeable market left to the ``fetched_ms`` of the record applied, None if unchecked."""
    tradeable = {cid: m for cid, m in markets.items() if m.tradeable}
    with_record = {cid: m for cid, m in tradeable.items() if cid in records}
    problems = apply_market_infos(with_record, {cid: records[cid][1] for cid in with_record})
    for cid in problems:
        markets[cid].accepting_orders = False
    checks = {cid: (records[cid][0] if cid in with_record else None)
              for cid in tradeable if cid not in problems}
    return problems, checks


def _percentile(sorted_values: Sequence[float], q: float) -> float | None:
    """Nearest-rank percentile of ascending ``sorted_values`` (None when empty)."""
    if not sorted_values:
        return None
    rank = max(1, math.ceil(q * len(sorted_values)))
    return sorted_values[min(rank, len(sorted_values)) - 1]


class LoadMeter:
    """Load and coverage figures of the observe runtime: evaluation time, evaluations per second,
    loop lag (book change -> its evaluation; p50 / p95 per minute), CPU share and feed frames per
    second (both since the previous :meth:`interval`)."""

    def __init__(self, *, now_mono: float, process_time: float, seed: int = 0):
        self.evaluations = 0
        self.eval_s = 0.0
        self.book_changes = 0
        self._rng = random.Random(seed)
        self._lag: list[float] = []
        self._lag_seen = 0
        self.minute_lag: tuple[float | None, float | None, int] = (None, None, 0)  # p50 s, p95 s, samples
        self._base = (now_mono, process_time, self.evaluations, self.eval_s, None)
        self.last: dict[str, float | None] = {}

    def evaluated(self, seconds: float) -> None:
        self.evaluations += 1
        self.eval_s += seconds

    def lag(self, seconds: float) -> None:
        self._lag_seen += 1
        if len(self._lag) < LAG_SAMPLES_MAX:
            self._lag.append(seconds)
        else:
            j = self._rng.randrange(self._lag_seen)
            if j < LAG_SAMPLES_MAX:
                self._lag[j] = seconds

    def current_lag(self) -> tuple[float | None, float | None, int]:
        """(p50 s, p95 s, samples) of the minute in progress."""
        values = sorted(self._lag)
        return _percentile(values, 0.5), _percentile(values, 0.95), self._lag_seen

    def roll_minute(self) -> tuple[float | None, float | None, int]:
        """Close the current minute: (p50 s, p95 s, samples) of its loop lag."""
        values = sorted(self._lag)
        result = (_percentile(values, 0.5), _percentile(values, 0.95), self._lag_seen)
        self._lag, self._lag_seen = [], 0
        self.minute_lag = result
        return result

    def interval(self, now_mono: float, process_time: float, frames: Any = None) -> dict[str, float | None]:
        """Rates since the previous call (the first one: since construction)."""
        t0, cpu0, evals0, eval_s0, frames0 = self._base
        dt = now_mono - t0
        evals = self.evaluations - evals0
        frames_n = frames if isinstance(frames, (int, float)) and not isinstance(frames, bool) else None
        out: dict[str, float | None] = {
            "evals_per_s": evals / dt if dt > 0 else None,
            "eval_ms": (self.eval_s - eval_s0) / evals * 1000.0 if evals else None,
            "cpu_pct": (process_time - cpu0) / dt * 100.0 if dt > 0 else None,
            "frames_per_s": ((frames_n - frames0) / dt if dt > 0 and frames_n is not None and frames0 is not None
                             and frames_n >= frames0 else None),
        }
        self._base = (now_mono, process_time, self.evaluations, self.eval_s, frames_n)
        self.last = out
        return out


@dataclass
class _Prepared:
    """A universe loaded off the event loop, ready to be installed."""

    universe: Universe
    evaluators: dict[str, RelationshipEvaluator]
    invalid: dict[str, str]
    problems: dict[str, str]  # condition id -> why it is not observed (CLOB check)
    checks: dict[str, int | None]  # tradeable condition id -> fetched_ms of its CLOB record (None: unchecked)
    meta: Any = None  # the raw-feed archive's meta snapshot (observe.archive), built off the loop too
    restored: dict[str, Any] = field(default_factory=dict)  # stored CLOB records of returning markets (store rows)


def _default_store_factory(path: Path, *, max_db_bytes: int | None, **kw: Any) -> Any:
    from apab.observe.store import ObservationStore  # noqa: PLC0415 - imported only when observing

    return ObservationStore(path, max_db_bytes=max_db_bytes, **kw)  # kw: a worker process's (WorkerRole.store_kwargs)


def _default_observer_factory(settings: Settings, db: Database, store: Any, *, session_id: int) -> Any:
    from apab.observe.recorder import Observer  # noqa: PLC0415 - imported only when observing

    return Observer(settings, db, store, session_id=session_id)


RESOLUTION_SLICE = 50  # resolution records handled between two turns of the loop
RELOAD_WAKE_SPREAD_S = 5.0  # a woken reload of worker i waits i x this (at most its offset)


def reload_offset_s(index: int, count: int, interval_s: float) -> float:
    """Worker ``index`` of ``count`` reloads this long after worker 0 (``index / (2 count)``
    of a period): the 5-minute reloads of the four workers fell in the same second."""
    if count <= 1 or not (interval_s > 0 and math.isfinite(interval_s)):
        return 0.0
    return max(0, int(index)) * float(interval_s) / (2 * int(count))


def release_free_memory() -> None:
    """Give the C heap's free pages back to the system after a universe (re)load: the new universe
    is built while the old one still lives, and without this the resident memory keeps the high
    water mark of every reload (glibc ``malloc_trim``; macOS ``malloc_zone_pressure_relief``).
    Changes nothing but the resident memory; never raises."""
    try:
        import ctypes  # noqa: PLC0415

        if sys.platform.startswith("linux"):
            ctypes.CDLL("libc.so.6").malloc_trim(0)
        elif sys.platform == "darwin":
            libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
            libc.malloc_zone_pressure_relief.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
            libc.malloc_zone_pressure_relief(None, 0)
    except Exception:  # noqa: BLE001,S110 - an optimisation only
        pass


def slim_for_observation(markets: Iterable[Any], relationships: Iterable[Any]) -> None:
    """Drop from a loaded universe's own objects (fresh at each load, shared with nothing else) the
    text nothing in the observation reads - markets' resolution rules, clarifications and source,
    relationships' reasoning, risks and verifier record (only ``event_id`` is kept) - and share
    the repeated strings (tags, event titles and slugs). The archive's meta is built before. The
    whole catalog: about 22 KB of a relationship's 200 KB."""
    intern = sys.intern
    for m in markets:
        m.description = ""
        m.clarifications = ()
        m.resolution_source = ""
        m.tags = tuple(intern(t) if isinstance(t, str) else t for t in m.tags)
        for name in ("event_title", "event_slug", "event_id"):
            value = getattr(m, name, None)
            if isinstance(value, str):
                setattr(m, name, intern(value))
    for r in relationships:
        r.reasoning = ""
        r.risks = []
        v = r.verification
        if isinstance(v, Mapping) and set(v) - {"event_id"}:
            r.verification = {"event_id": v["event_id"]} if "event_id" in v else {}


class ObserveRuntime(RuntimeCore):
    """``apab observe``: the runtime core's feed, books, debounce, reload, REST resync, periodic
    jobs and graceful shutdown, recording every opportunity WITHOUT trading.

    Nothing that trades exists here, by construction: :class:`~apab.runtime.core.RuntimeCore`
    has no order gateway, executor, risk manager, position manager, execution journal, kill
    switch or trading entry point, and neither it nor this module imports them. It reads only public data (WebSocket feed, CLOB ``/books``
    and ``/clob-markets``, Gamma) and never writes the catalog database; observations go to
    ``<data_dir>/observe.db`` through the observation store. It holds the data directory's
    monitor lock like the monitor (one runtime per data directory).

    * The universe comes from :func:`apab.observe.universe.select_universe` (loaded in a worker
      thread at start and every ``reload_interval_s``), not from the ACTIVE relationships;
      clarification refreshes and rules-change suspensions are skipped (nothing trades).
    * CLOB records come from a :class:`PersistentMarketInfoCache` (never distrusted by age,
      refreshed after ``observe.market_info_ttl_h``, never-checked markets first by event
      liquidity); a market never checked is observed with Gamma's fees, one whose record
      contradicts the catalog is not observed.
    * Every dirty relationship goes to ``observer.observe``, every book change to
      ``observer.on_book_change``; ``observer.recheck_ids()`` are re-evaluated every
      ``window_recheck_s``; ``observer.tick`` and ``store.flush`` run every ``tick_interval_s``;
      every ``resolution_interval_s`` Gamma is asked about ``observer.resolution_candidates`` and
      the markets the feed reported resolved, and final prices go to ``observer.on_market_resolved``.
    * Load and coverage (:class:`LoadMeter`, status line) and gaps in ``obs_gaps``: "feed_down"
      (a feed connection is down), "socket_down" (one per connection while it is down), "lag" (a
      connection is lagging: its books are not usable), "sleep" (the wall clock jumped between two
      ticks), "overload" (loop-lag p95 above ``OVERLOAD_LAG_S`` for a minute).
    * Operations (docs/observe_operations.md): ``<data_dir>/observe/status.json`` every
      ``observe.status_every_s`` (:mod:`apab.observe.status`); a crashed job is restarted with a
      backoff (:attr:`RESTART_JOBS`) and only :class:`~apab.runtime.core.FatalRuntimeError` (lock
      lost, observe.db unwritable) or a stop ends the run; SIGHUP stops like SIGTERM, and a stop
      ends the process within ``observe.stop_timeout_s`` (signal handlers installed: the CLI).
    """

    RESTART_JOBS = True
    STOP_SIGNALS = ("SIGINT", "SIGTERM", "SIGHUP")

    def __init__(
        self,
        settings: Settings,
        db: Database,
        *,
        gamma: Any,
        clob: Any,
        store_factory: Callable[..., Any] | None = None,
        observer_factory: Callable[..., Any] | None = None,
        feed_factory: FeedFactory | None = None,
        store: OrderBookStore | None = None,
        clock: Callable[[], float] = time.monotonic,
        wall_ms: Callable[[], int] | None = None,
        sleep: SleepFn = asyncio.sleep,
        process_time: Callable[[], float] = time.process_time,
        debounce_s: float = DEBOUNCE_S,
        reload_interval_s: float = RELOAD_INTERVAL_S,
        resolution_interval_s: float = RESOLUTION_INTERVAL_S,
        status_interval_s: float = STATUS_INTERVAL_S,
        window_recheck_s: float = WINDOW_RECHECK_S,
        tick_interval_s: float = OBSERVE_TICK_S,
        install_signal_handlers: bool = False,
        drain_timeout_s: float = DRAIN_TIMEOUT_S,
        archive_options: Mapping[str, Any] | None = None,
        role: Any = None,
    ):
        # observe.archive: refuse to start (before the lock, the session or any network) when the
        # archive directory cannot be created or written - apab.observe.archive.ArchiveUnavailable
        archive_dir: Path | None = None
        if settings.observe.archive:
            from apab.observe.archive import archive_directory, prepare_archive_dir  # noqa: PLC0415

            archive_dir = prepare_archive_dir(archive_directory(settings))
        if store is None:  # observe.core: the compiled book store, or the Python one
            from apab.polymarket.books_core import make_store  # noqa: PLC0415

            store = make_store(settings.observe.core, clock, wall_ms=wall_ms or (lambda: int(time.time() * 1000)))
        from apab.observe.gap import check_core_eval  # noqa: PLC0415

        check_core_eval(settings.observe.core_eval, store)  # "rust" without the core's store: no start
        # observe.solver_threads, before this process's first HiGHS run; 0 with the solver module
        # not imported yet: nothing to do (and scipy's import is not paid here)
        solver_mod = sys.modules.get("apab.arb.solver")
        if settings.observe.solver_threads or solver_mod is not None:
            from apab.arb.solver import set_highs_threads  # noqa: PLC0415

            set_highs_threads(settings.observe.solver_threads)
        super().__init__(settings, db, gamma=gamma, clob=clob, feed_factory=feed_factory, store=store,
                         clock=clock, wall_ms=wall_ms, sleep=sleep, debounce_s=debounce_s,
                         reload_interval_s=reload_interval_s, resolution_interval_s=resolution_interval_s,
                         status_interval_s=status_interval_s, window_recheck_s=window_recheck_s,
                         install_signal_handlers=install_signal_handlers, drain_timeout_s=drain_timeout_s)
        self.archive_dir = archive_dir
        # a worker process of a coordinator (apab.observe.workers.WorkerRole; None: the one process).
        # It follows the relationships assigned to it, in the coordinator's session, without the
        # data directory's lock; the coordinator migrates observe.db, makes the panel decisions and
        # the verification sample, and owns the session row.
        self.role = role
        if role is not None:  # the workers' reloads spread over half a period
            self.reload_offset_s = reload_offset_s(role.index, role.count, self.reload_interval_s)
            self.reload_wake_delay_s = min(self.reload_offset_s, RELOAD_WAKE_SPREAD_S * max(0, int(role.index)))
        # the inputs of the last universe built (_reload_stamp): a reload whose inputs did not
        # change rebuilds nothing; how many reloads were rebuilt / found unchanged, and why rebuilt
        self._last_reload_stamp: tuple[Any, ...] | None = None
        self.reload_counts: dict[str, int] = {"rebuilt": 0, "unchanged": 0}
        self.reload_last_reason: str | None = None
        self._records_for_reload = 0  # CLOB records that arrived and only a rebuild applies
        self._archive_options = dict(archive_options or {})  # ArchiveWriter keywords (tests)
        self.archive: Any = None  # the session's ArchiveWriter (observe.archive)
        self._archive_rate_base: tuple[float, int] | None = None  # (monotonic, compressed bytes) at the last status
        self._archive_drops = (0, 0)  # writer (records, bytes) dropped before the open archive_drop gap
        self._archive_seen = (0, 0)  # writer (records, bytes) dropped at the previous tick
        self._archive_stop_seen = False
        self.archive_guard: Any = None  # the archive's disk guard (apab.observe.archive_guard), with the writer
        self.archive_guard_interval_s = ARCHIVE_GUARD_S
        self._archive_guard_factory: Callable[..., Any] | None = None  # None: ArchiveGuard.from_settings (tests)
        self._guard_job: asyncio.Task[Any] | None = None
        self._guard_mono: float | None = None  # monotonic time the last check started
        self.mode = "observe"
        self.db_path = observe_db_path(settings)
        self.tick_interval_s = float(tick_interval_s)
        self._store_factory = store_factory or _default_store_factory
        self._observer_factory = observer_factory or _default_observer_factory
        self._process_time = process_time
        self.obs_store: Any = None
        self.observer: Any = None
        self.session_id: int | None = None
        self.end_reason: str | None = None
        self.universe: Universe | None = None
        self._universe_sig: frozenset[tuple[str, str]] | None = None
        self.market_info = PersistentMarketInfoCache(  # type: ignore[assignment]
            clob, wall_ms=self._wall_ms, ttl_s=settings.observe.market_info_ttl_h * 3600.0)
        self.market_checks: dict[str, int | None] = {}  # tradeable condition id -> fetched_ms (None: unchecked)
        self.markets_observed = 0
        self._dirty_since: dict[str, float] = {}  # relationship -> first book change not evaluated yet
        self._eval_slice_s = float(settings.observe.eval_slice_ms) / 1000.0  # (apab.observe.eval_sched)
        self.eval_sched = PassStats()
        # observe.eval_min_interval_ms: relationship -> monotonic time of its last evaluation, the
        # ones postponed (-> when due), book changes folded since its last evaluation
        self._min_interval_s = float(settings.observe.eval_min_interval_ms) / 1000.0
        self._last_eval: dict[str, float] = {}
        # observe.eval_on_top_change_only: an evaluation whose result is known is skipped
        # (Observer.skip); relationship -> monotonic time of its last evaluation or skip
        self._top_only = bool(settings.observe.eval_on_top_change_only)
        self._last_check: dict[str, float] = {}
        self.eval_skips = 0
        self._deferred: dict[str, float] = {}
        self._marks: dict[str, int] = {}
        self.dirty_marks = 0  # relationships marked dirty by book changes (repeats included)
        self.eval_timing: Any = None  # the session's EvalTiming (obs_eval_timing)
        self._pending_resolutions: set[str] = set()  # reported resolved by the feed, final prices not known
        self._gaps: dict[str, int] = {}  # kind -> id of the gap open now
        self._gap_detail: dict[str, dict[str, Any]] = {}
        self._gap_started: dict[str, int] = {}  # kind -> start ms of the gap open now (status)
        self.gap_counts: dict[str, int] = {}
        self.errors: dict[str, int] = {}  # what failed -> how often (logged at the first few)
        self._session_closed = False
        now = self._clock()
        self._started = (now, self._wall_ms())
        self.load = LoadMeter(now_mono=now, process_time=self._process_time())
        self._minute = self._started
        self._last_tick: tuple[float, int] | None = None
        self._feed_seen_up = False
        self._feed_stats: dict[str, Any] = {}
        self.flush_s = 0.0  # duration of the last store flush
        self.flush_s_max = 0.0
        self._quick_base = (0.0, 0.0)  # observer (evals, quick_skips) at the previous status
        self._book_check_base: dict[str, float] = {}  # the feed's book-check totals at the previous status
        self._ctl = self._controller_wiring()  # the load controller (None: observe.controller.enabled = false)
        self._memlog = MemoryLog.for_settings(settings, f"worker {role.index}" if role is not None else "observer",
                                              lambda: {"rt": self}, clock=self._clock)  # (M1: off by default)
        # the stall recorder (apab.observe.stall): started with the loop in _run
        self.stall = StallRecorder(settings.observe.stall_log_ms, rss_mb=lambda: memory_mb().get("rss_mb"),
                                   gap_ms=stall_gap_ms(settings))
        self.stall.on_gap = self._on_stall
        self.tick_steps: dict[str, float] = {}  # ms per step of the last tick
        self.stall.job_steps["tick"] = lambda: self.tick_steps
        self.gc_freeze = GcFreeze(settings.observe.gc_freeze, settings.observe.gc_full_every_h * 3600.0,
                                  clock=self._clock)  # armed when the start-up ends
        self.stall.freeze = self.gc_freeze
        # operations: the status file (apab.observe.status), fatal checks, the stop deadline
        self.status_path = (role.status_path if role is not None
                            else observe_dir(settings.general.data_dir) / STATUS_FILENAME)
        self.status_publisher = StatusPublisher(self, self.status_path, every_s=settings.observe.status_every_s,
                                                wall_ms=self._wall_ms, clock=self._clock, sleep=self._sleep)
        register_observe_status(self, self.status_publisher)
        self._status_task: asyncio.Task[Any] | None = None
        self._running = False
        self._stop_timer: threading.Timer | None = None
        self._flush_base: tuple[float, float] | None = None  # store (flushes, flush_errors) at the last check
        self._flush_failing_since: float | None = None

    # ------------------------------------------------------------------ lifecycle
    async def _run(self, duration_s: float | None) -> None:
        """:meth:`run` (lock held): open the session, observe, close the session whatever happens."""
        reason = "error"
        self._running = True
        try:
            self.stall.start()
            self._open_session()
            self._status_task = asyncio.create_task(self.status_publisher.run(), name="apab-observe-status")
            await self._start()
            await self._run_jobs(self._jobs(), duration_s)
            reason = self._stop_reason() if self._stop.is_set() else "duration"
        except asyncio.CancelledError:
            reason = "cancelled"
            raise
        except BaseException as exc:
            reason = f"error: {type(exc).__name__}: {exc}"[:300]
            raise
        finally:
            await self._cancel_market_info()
            await self._stop_status_task()
            self._close_session(reason)
            self.status_publisher.write_now("stopped")
            self._running = False
            self.stall.stop()
            self.gc_freeze.stop()
            if self._stop_timer is not None:
                self._stop_timer.cancel()

    # ------------------------------------------------------------------ operations (stop, status, fatal checks)
    def stop(self) -> None:
        """:meth:`RuntimeCore.stop`; from the CLI (signal handlers installed) the process also
        exits within ``observe.stop_timeout_s`` whatever happens (:meth:`_stop_timed_out`)."""
        super().stop()
        if self._install_signals and self._running and self._stop_timer is None:
            timer = threading.Timer(self.settings.observe.stop_timeout_s, self._stop_timed_out)
            timer.daemon = True
            self._stop_timer = timer
            timer.start()

    def _stop_reason(self) -> str:
        """``pause`` when this stop is the operator's pause (the supervisor's control file asks for it;
        a worker: its coordinator says so), else ``stopped``: the session, its windows and its
        coverage end with it, so the study can tell a pause from a fault."""
        if self.role is not None:
            return PAUSE_REASON if self.role.close_reason == PAUSE_REASON else "stopped"
        try:
            return PAUSE_REASON if pause_requested(observe_dir(self.settings.general.data_dir)) else "stopped"
        except Exception:
            return "stopped"

    def _take_lock(self) -> Any:
        """A worker process runs under its coordinator's lock and holds its own index's lock
        (``WorkerRole.take_lock``: it waits for an earlier process of its index to be gone)."""
        if self.role is not None:
            return self.role.take_lock()
        return super()._take_lock()

    def _stop_timed_out(self) -> None:
        """Watchdog thread: the stop did not finish in time (a stuck disk or loop): record it in
        the status file if possible and end the process (its windows are closed as "restart" at
        the next start)."""
        log.critical("observe: the stop did not finish within %gs: exiting now", self.settings.observe.stop_timeout_s,
                     extra={"event": "stop_timeout"})
        self.end_reason = self.end_reason or "stop timed out"
        with contextlib.suppress(Exception):
            self.status_publisher.write_now("stopped")
        with contextlib.suppress(Exception):
            logging.shutdown()
        os._exit(EXIT_STOP_TIMEOUT)

    async def _stop_status_task(self) -> None:
        task, self._status_task = self._status_task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _check_health(self) -> None:
        """The "health" job: raise :class:`FatalRuntimeError` (the run ends; a supervisor starts
        a new one) when the single-instance lock file was removed or replaced, or when every
        observe.db flush failed for ``DB_UNWRITABLE_S``."""
        lock = self._lock
        if lock is not None and not lock.held():
            raise FatalRuntimeError(f"the single-instance lock {lock.path} was removed or replaced")
        counters = self._store_counters()
        flushes, errors = counters.get("flushes"), counters.get("flush_errors")
        if not all(isinstance(v, int | float) for v in (flushes, errors)):
            return
        now, base = self._clock(), self._flush_base
        self._flush_base = (float(flushes), float(errors))
        if base is None or flushes > base[0]:
            self._flush_failing_since = None
        elif errors > base[1] and self._flush_failing_since is None:
            self._flush_failing_since = now
        since = self._flush_failing_since
        if since is not None and now - since >= DB_UNWRITABLE_S:
            raise FatalRuntimeError(f"observe.db could not be written for {now - since:.0f}s ({self.db_path})")

    def _open_session(self) -> None:
        now = self._clock()
        self._started = self._minute = (now, self._wall_ms())
        self.load = LoadMeter(now_mono=now, process_time=self._process_time())
        self._quick_base = (0.0, 0.0)
        role = self.role
        store = self._store_factory(self.db_path, max_db_bytes=int(self.settings.observe.max_db_gb * GB),
                                    **(role.store_kwargs if role is not None else {}))
        self.obs_store = store
        if role is not None:  # the saved state of its relationships only (open positions, truth, landscape)
            role.refresh(store)
            store.owns = role.owns
        self._open_panel(store)
        close_unfinished = getattr(store, "close_unfinished_sessions", None)
        if role is not None:
            pass  # the coordinator closed what earlier sessions left and owns the session row
        elif callable(close_unfinished):
            try:
                for sid, ended_ms in close_unfinished():
                    log.warning("observe: session %d had no end (killed?): ended at its last sign of life %d",
                                sid, ended_ms, extra={"event": "session_closed_unclean", "session": sid})
            except Exception:
                self._error("close the sessions left without an end")
        if role is not None:
            self.session_id = int(role.session_id)
            store.gap_session_id = self.session_id
        else:
            self.session_id = int(store.start_session(apab_version=_apab_version(), settings=self._session_settings(),
                                                      started_ms=self._started[1]))
        if self._ctl is not None:
            self._ctl.open_session(store, self.session_id)
        self.observer = self._observer_factory(self.settings, self.db, store, session_id=self.session_id)
        landscape = getattr(self.observer, "landscape", None)
        if landscape is not None and self.reload_offset_s > 0:  # the workers' checkpoints spread too
            landscape.phase_ms = self.reload_offset_s * 1000.0
        verify = getattr(self.observer, "verify", None)
        if role is not None and verify is not None:
            verify.sample_enabled = False  # the coordinator draws the sample (it sees every panel member)
        from apab.observe.eval_timing import EvalTiming  # noqa: PLC0415

        write = getattr(store, "record_eval_timing", None)
        self.eval_timing = EvalTiming(write if callable(write) else None, session_id=self.session_id,
                                      min_interval_ms=self._min_interval_s * 1000.0)
        self.market_info.save = store.save_market_info
        try:
            self.market_info.load(store.load_market_infos())
        except Exception:
            log.exception("could not read the saved CLOB records: every market is checked again")
        log.info("observe session %d: recording into %s (%d saved CLOB record(s))", self.session_id, self.db_path,
                 self.market_info.loaded)
        if self.archive_dir is not None:
            self._open_archive()

    # ------------------------------------------------------------------ raw-feed archive (observe.archive)
    def _open_archive(self) -> None:
        """Start the session's :class:`~apab.observe.archive.ArchiveWriter` (its own thread)."""
        from apab.observe.archive import ArchiveWriter  # noqa: PLC0415 - imported only when archiving

        obs = self.settings.observe
        options = dict(self._archive_options)
        start = bool(options.pop("start", True))
        # started only once the guard owns the limits: its first check would otherwise stop the
        # archive for good on a drive already at the floor (the guard pauses and resumes instead)
        role = self.role
        if role is not None:  # a worker: files of its own; the coordinator's guard owns the limits (archive_workers)
            self.archive = ArchiveWriter(self.archive_dir, level=obs.archive_zstd_level, wall_ms=self._wall_ms,
                                         worker=role.index, **options)
            self._archive_rate_base = (self._clock(), 0)
            self._archive_drops, self._archive_seen, self._archive_stop_seen = (0, 0), (0, 0), False
            if role.archive_paused:
                self.archive_command("pause", role.archive_paused, self._wall_ms())
            log.info("observe worker %d: archiving its tokens' raw feed into %s (the coordinator guards the disk)",
                     role.index, self.archive_dir)
            return
        self.archive = ArchiveWriter(self.archive_dir, level=obs.archive_zstd_level, max_bytes=obs.archive_max_gb * GB,
                                     min_free_bytes=obs.archive_min_free_gb * GB, wall_ms=self._wall_ms,
                                     start=False, **options)
        self._archive_rate_base = (self._clock(), 0)
        self._archive_drops, self._archive_seen, self._archive_stop_seen = (0, 0), (0, 0), False
        self._guard_mono = None
        try:  # the guard owns the size / free-space limits from now on (prune, pause, resume)
            factory = self._archive_guard_factory
            if factory is None:
                from apab.observe.archive_guard import ArchiveGuard  # noqa: PLC0415

                factory = ArchiveGuard.from_settings
            self.archive_guard = factory(self.archive_dir, obs, writer=self.archive, wall_ms=self._wall_ms)
        except Exception:  # the writer's own limits stay: archiving stops for good at the floor
            self.archive_guard = None
            self._error("archive guard setup")
        if start:
            self.archive.start()
        log.info("observe: archiving the raw feed into %s (zstd level %d; %s above %g GB or below %g GB free on its"
                 " drive)", self.archive_dir, obs.archive_zstd_level,
                 "the disk guard prunes shipped files, then pauses," if self.archive_guard is not None
                 else "archiving stops", obs.archive_max_gb, obs.archive_min_free_gb)

    def archive_command(self, op: str, reason: str, at_ms: int) -> None:
        """A worker: the coordinator's archive guard paused (``"pause"``) or resumed archiving;
        applied to this worker's writer and recorded as its own ``archive_paused`` gap, as the one
        process records its guard's actions (on the event loop)."""
        a = self.archive
        if a is None:
            return
        from apab.observe.archive_guard import Action  # noqa: PLC0415

        if op == "pause" and a.pause(reason):
            self._record_guard_actions([Action("pause", int(at_ms), reason=str(reason))])
        elif op == "resume" and a.resume():
            self._record_guard_actions([Action("resume", int(at_ms), reason=str(reason))])

    def _tee_feed(self) -> None:
        """Copy the feed's frames, subscriptions and connection events to the archive."""
        if self.archive is None or self.feed is None:
            return
        set_tee = getattr(self.feed, "set_tee", None)
        if callable(set_tee):
            set_tee(self.archive.add)
        else:
            log.warning("observe: this feed (%s) cannot copy its frames to the archive", type(self.feed).__name__)

    def _archive_scope(self, u: Universe, evaluators: Mapping[str, Any]) -> None:
        """``observe.archive_scope``: "panel" archives only the core panel's tokens (the writer
        records the set and every change), "all" every subscribed token."""
        a = self.archive
        if a is None or not callable(getattr(a, "set_scope", None)):
            return
        if self.settings.observe.archive_scope == "all":
            a.set_scope(None, "all")
            return
        a.set_scope({t for e in u.entries if e.panel and (ev := evaluators.get(e.relationship_id)) is not None
                     for t in ev.token_ids}, "panel")

    def _archive_meta(self, u: Universe, evaluators: Mapping[str, RelationshipEvaluator],
                      records: Mapping[str, tuple[int, MarketInfoResult]]) -> Any:
        """The universe as the archive's meta snapshot: relationships (universe row, members,
        constraints), the Market and Event objects of every observed market / event, the CLOB
        records used, the APAB version and settings. Runs with :meth:`_prepare` (worker thread:
        only reads the catalog); None when it fails (logged)."""
        from apab.observe.archive import build_meta  # noqa: PLC0415 - imported only when archiving

        try:
            relationships: dict[str, Any] = {}
            event_ids: set[str] = set()
            for e in u.entries:
                r = e.relationship
                if r.id not in evaluators:
                    continue
                relationships[r.id] = {**e.row(), "title": r.title,
                                       "members": [[m.alias, m.condition_id] for m in r.markets],
                                       "constraints": list(r.constraints), "status": str(r.status), "source": r.source}
                if e.event_id:
                    event_ids.add(e.event_id)
            markets = {cid: m for ev in evaluators.values() for cid, m in ev.markets.items()}
            event_ids.update(m.event_id for m in markets.values() if m.event_id)
            events = {eid: ev for eid in sorted(event_ids) if (ev := self.db.get_event(eid)) is not None}
            infos: dict[str, Any] = {}
            for cid in markets:
                if cid not in records:
                    continue
                fetched_ms, info = records[cid]
                if isinstance(info, BaseException):
                    record: Any = {"error": str(info)}
                else:
                    record = None if info is None else market_info_to_dict(info)
                infos[cid] = {"fetched_ms": fetched_ms, "record": record}
            return build_meta(apab_version=_apab_version(), settings=self._session_settings(),
                              relationships=relationships, markets=dict(sorted(markets.items())), events=events,
                              market_info=dict(sorted(infos.items())))
        except Exception:
            log.exception("observe: could not build the archive's meta record (the raw feed is archived without it)")
            return None

    def _check_archive(self, now_ms: int) -> None:
        """Gaps: "archive_drop" while records are dropped (the writer fell behind), closed at the
        first tick without new drops; "archive_stopped" once archiving stopped (open until the
        session ends)."""
        a = self.archive
        if a is None:
            return
        dropped, dropped_bytes = int(a.dropped), int(a.dropped_bytes)
        seen = self._archive_seen
        if dropped > seen[0]:
            if "archive_drop" not in self._gaps:
                self._archive_drops = seen  # the counters before this episode
                self._open_gap("archive_drop", a.dropping_since_ms or now_ms, {"records": 0, "bytes": 0}, track=True)
            self._archive_seen = (dropped, dropped_bytes)
        elif "archive_drop" in self._gaps:
            n0, b0 = self._archive_drops
            self._close_gap("archive_drop", a.last_drop_ms or now_ms, {"records": dropped - n0, "bytes": dropped_bytes - b0})
        if a.stop_reason is not None and not self._archive_stop_seen:
            self._archive_stop_seen = True
            self._open_gap("archive_stopped", a.stopped_ms or now_ms,
                           {"reason": a.stop_reason, "dir": str(self.archive_dir)}, track=True)

    def _guard_archive(self, now: float, now_ms: int) -> None:
        """From the tick, about every ``archive_guard_interval_s``: the disk guard's check (file
        I/O) in a worker thread, one at a time; its actions are recorded when it returns. Only the
        raw archive is paused or pruned: the observation is never stopped."""
        guard = self.archive_guard
        if guard is None or self.archive is None:
            return
        if self._guard_mono is not None and now - self._guard_mono < self.archive_guard_interval_s:
            return
        job = self._guard_job
        if job is not None and not job.done():
            return  # the previous check is still running (a slow disk)
        self._guard_mono = now
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:  # called outside the event loop (tests): at once
            try:
                self._record_guard_actions(guard.check(now_ms))
            except Exception:
                self._error("archive guard check")
            return
        self._guard_job = loop.create_task(self._run_guard(guard, now_ms))

    async def _run_guard(self, guard: Any, now_ms: int) -> None:
        try:
            actions = await in_thread("archive-guard", guard.check, now_ms)
        except Exception:  # logged; the next check tries again
            self._error("archive guard check")
            return
        if not self._session_closed:
            self._record_guard_actions(actions)

    def _record_guard_actions(self, actions: Iterable[Any]) -> None:
        """One structured log line per action of the guard (already applied by it) and its gap:
        "archive_paused" from a pause to its resume; "archive_pruned" over the deleted records'
        time range, closed at once."""
        for a in actions:
            detail = a.detail()
            log.warning("observe: archive guard: %s", json.dumps({"at_ms": a.at_ms, **detail}, sort_keys=True))
            if a.kind == "pause":
                self._open_gap("archive_paused", a.at_ms, {**detail, "dir": str(self.archive_dir)}, track=True)
            elif a.kind == "resume":
                self._close_gap("archive_paused", a.at_ms, {"resume_reason": a.reason})
            else:
                gid = self._open_gap("archive_pruned", a.first_ms or a.at_ms, detail)
                if gid is not None:
                    self._close_gap_id(gid, a.last_ms or a.at_ms)

    def _guard_status(self) -> dict[str, Any] | None:
        """The disk guard's last state: free GB on the archive's drive, paused or not, the last
        action and its time (None without a guard)."""
        guard = self.archive_guard
        if guard is None:
            return None
        st = guard.state()
        free, last = st.get("free_bytes"), (st.get("last_actions") or [None])[-1]
        return {"free_gb": None if free is None else free / GB, "paused": st["paused"],
                "pause_reason": st["pause_reason"], "last_check_ms": st["last_check_ms"],
                "last_action": None if last is None else last["kind"],
                "last_action_ms": None if last is None else last["at_ms"],
                "freed_bytes": st["freed_bytes"], "lost_bytes": st["lost_bytes"],
                "errors": self.errors.get("archive guard check", 0)}

    def _close_archive(self, reason: str) -> None:
        """At session end: stop the tee, let the writer finish its file, record final gaps."""
        a = self.archive
        if a is None:
            return
        self.archive_guard = None  # no new check (one running ends without recording)
        set_tee = getattr(self.feed, "set_tee", None)
        if callable(set_tee):
            with contextlib.suppress(Exception):
                set_tee(None)
        try:
            a.close(f"session end: {reason}")
        except Exception:
            log.exception("observe: closing the archive failed")
        now_ms = self._wall_ms()
        self._check_archive(now_ms)
        self._check_archive(now_ms)  # a drop episode still open ends here, with its final counts
        s = a.stats()
        log.info("observe: archive closed: %d records, %.1f MB raw -> %.1f MB on disk%s", s["records"],
                 s["raw_bytes"] / 1e6, s["file_bytes"] / 1e6,
                 f"; {s['dropped']} record(s) dropped" if s["dropped"] else "")

    def _archive_status(self) -> dict[str, Any]:
        """``archive_mb_per_day``: compressed MB per day at the rate since the previous status;
        ``archive_drops``: records dropped this session; ``archive_state``: off / on / stopped."""
        a = self.archive
        if a is None:
            return {"archive_state": "off" if self.archive_dir is None else "starting", "archive_mb_per_day": None,
                    "archive_drops": None, "archive": None, "archive_guard": None}
        stats = a.stats()
        now = self._clock()
        produced = int(stats["compressed_bytes"])
        rate = None
        base = self._archive_rate_base
        if base is not None and now - base[0] > 0:
            rate = (produced - base[1]) / (now - base[0]) * 86400.0 / 1e6
        self._archive_rate_base = (now, produced)
        state = ("stopped" if a.stop_reason is not None else "paused" if a.pause_reason is not None
                 else "on" if a.active else "closed")
        return {"archive_state": state, "archive_mb_per_day": rate, "archive_drops": stats["dropped"],
                "archive": stats, "archive_guard": self._guard_status()}

    def _session_settings(self) -> dict[str, Any]:
        """Everything that shapes what a window is, written with the session (and the archive's
        meta): the observe, strategy, polymarket (feed lag and freshness limits, tokens per
        socket, single_token_per_market) and risk (the verdict budget) sections, the loop's
        intervals that are not settings (``evaluation``: open debounce, window recheck, tick,
        reload, resolution and status intervals, the relaxed strategy of observation) and the code
        (``code``: package version, git commit when it can be read)."""
        from apab.observe.recorder import RELAXED_STRATEGY  # noqa: PLC0415

        out: dict[str, Any] = {name: getattr(self.settings, name).model_dump()
                               for name in ("observe", "strategy", "polymarket", "risk")}
        out["evaluation"] = {
            "debounce_s": self.debounce_s, "window_recheck_s": self.window_recheck_s,
            "tick_interval_s": self.tick_interval_s, "reload_interval_s": self.reload_interval_s,
            "resolution_interval_s": self.resolution_interval_s, "status_interval_s": self.status_interval_s,
            "eval_min_interval_ms": float(self.settings.observe.eval_min_interval_ms),
            "tokens_per_socket": self.settings.polymarket.tokens_per_socket,
            "relaxed_strategy": dict(RELAXED_STRATEGY),
        }
        out["code"] = {"apab_version": _apab_version(), "git_commit": _git_commit()}
        return out

    async def _start(self) -> None:
        log.info("observe mode: nothing is traded - no orders, no account, no kill switch; clarification refreshes"
                 " and rules-change suspensions are skipped")
        tokens = await self._load_universe()
        if self.universe is not None and self.universe.unknown_kinds:
            log.warning("observe.kinds names no relationship kind: %s", ", ".join(self.universe.unknown_kinds))
        if not self.evaluators:
            log.warning("the observe universe is empty: nothing to observe until relationships exist (run `apab"
                        " catalog sync`, `apab discover negrisk` and `apab discover ladders` or `apab discover llm`;"
                        " observe.statuses = %s - proposed ones are observed provisionally)",
                        list(self.settings.observe.statuses))
        await self.refresh_market_info()  # in the background: never-checked markets are observed meanwhile
        self.feed = self._feed_factory(self.store, self._on_feed_event)
        if hasattr(self.feed, "forward_kinds"):  # _on_feed_event reads only these (the others are not decoded)
            self.feed.forward_kinds = FEED_EVENT_KINDS
        self._tee_feed()
        await self.feed.set_assets(self._feed_tokens(tokens))
        self.subscribed = set(tokens)
        self._mark_dirty(self.evaluators)
        log.info("observe started: %d relationships, %d markets, %d tokens; %d market(s) not observed (CLOB check),"
                 " %d not checked yet", len(self.evaluators), self.markets_observed, len(tokens),
                 len(self.market_problems), sum(1 for v in self.market_checks.values() if v is None))

    def _jobs(self) -> dict[str, Callable[[], Awaitable[Any]]]:
        """name -> a function starting the job (restartable after a crash, see RESTART_JOBS)."""
        assert self.feed is not None
        periodic = functools.partial
        return {
            "feed": self.feed.run,
            "evaluate": self._eval_loop,
            "resync": self._resync_loop,
            "reload": self._reload_loop,
            "resolutions": self._resolution_loop,
            "status": periodic(self._periodic, "status", self.status_interval_s, self._log_status),
            "windows": periodic(self._periodic, "windows", self.window_recheck_s, self._recheck_windows),
            "tick": periodic(self._periodic, "tick", self.tick_interval_s, self._tick),
            "flush": periodic(self._periodic, "flush", self.tick_interval_s, self.flush_store),
            "delays": periodic(self._periodic, "delays", DELAY_POLL_S, self.run_delay_rechecks),
            **({"deferred": periodic(self._periodic, "deferred", DELAY_POLL_S, self.release_deferred)}
               if self._min_interval_s > 0 else {}),
            "health": periodic(self._periodic, "health", HEALTH_CHECK_S, self._check_health),
            **self._controller_jobs(),
        }

    async def _shutdown(self) -> None:
        for h in self._timers:
            h.cancel()
        self._timers.clear()
        log.info("observe stopped. %s", self.status_line())

    def resync_interval_s(self) -> float:
        """``polymarket.rest_resync_interval_s``, lengthened so that one REST ``/books`` resync of
        every subscribed token (``books_chunk_size`` tokens per request) uses at most
        ``RESYNC_RATE_SHARE`` of ``polymarket.max_requests_per_second``: a large universe would
        otherwise spend the whole request budget resyncing and starve the CLOB checks."""
        pm = self.settings.polymarket
        configured = float(pm.rest_resync_interval_s)
        if not (configured > 0 and math.isfinite(configured)):
            return configured
        chunk = getattr(self.clob, "books_chunk_size", 50)
        chunk = chunk if isinstance(chunk, int) and chunk > 0 else 50
        rps = float(pm.max_requests_per_second)
        if not (rps > 0 and math.isfinite(rps)):
            return configured
        needed = math.ceil(len(self.subscribed) / chunk) / rps / RESYNC_RATE_SHARE
        return max(configured, needed)

    async def _resync_loop(self) -> None:
        """The REST resync (heals drifted books) every :meth:`resync_interval_s`."""
        logged = None
        while True:
            interval = self.resync_interval_s()
            if not (interval > 0 and math.isfinite(interval)):
                log.info("monitor job resync disabled (interval %r)", interval)
                return
            if interval != logged and interval > self.settings.polymarket.rest_resync_interval_s:
                log.info("REST resync every %.0fs instead of %.0fs: %d tokens at %g requests/s", interval,
                         self.settings.polymarket.rest_resync_interval_s, len(self.subscribed),
                         self.settings.polymarket.max_requests_per_second)
            logged = interval
            await self._sleep(interval)
            try:
                await self.resync_books()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("monitor job resync failed")

    def _close_session(self, reason: str) -> None:
        """``observer.close("stopped")``, close the open gaps, end the session, close the store.
        Runs once; never raises."""
        if self._session_closed:
            return
        self._session_closed = True
        self.end_reason = reason
        now_ms = self._wall_ms()
        role = self.role
        if self.observer is not None:
            try:
                self.observer.close(role.close_reason if role is not None else
                                    (PAUSE_REASON if reason == PAUSE_REASON else "stopped"), now_ms)
            except Exception:
                log.exception("closing the observer failed")
        if self.eval_timing is not None:
            try:
                self.eval_timing.flush()
            except Exception:
                log.exception("writing the last evaluation timing row failed")
        self._daily_flush(now_ms)
        self._close_coverage(now_ms)
        self._close_archive(reason)
        for kind in list(self._gaps):
            self._close_gap(kind, now_ms, {"open_at_end": True})
        store = self.obs_store
        if store is None:
            return
        if self.session_id is not None and role is not None:
            store.flush()  # the session row is the coordinator's
        elif self.session_id is not None:
            try:
                store.end_session(self.session_id, ended_ms=now_ms, reason=reason, counters=self.session_counters())
            except Exception:
                log.exception("could not end observe session %s", self.session_id)
        try:
            store.close()
        except Exception:
            log.exception("closing %s failed", self.db_path)
        log.info("observe session %s ended (%s)", self.session_id, reason)

    def session_counters(self) -> dict[str, Any]:
        """What ``obs_sessions.counters`` keeps: the universe, the observer's counters and the
        runtime's (dropped / skipped / capped included)."""
        mi = self.market_info
        return {
            "universe": self.universe.counts() if self.universe is not None else {},
            "observer": self._observer_counters(),
            "runtime": {
                "evaluations": self.stats.evaluations,
                "eval_errors": self.stats.eval_errors,
                "book_changes": self.load.book_changes,
                "reloads": self.stats.reloads,
                "resyncs": self.stats.resyncs,
                "resync_errors": self.stats.resync_errors,
                "resolution_checks": self.stats.resolution_checks,
                "invalid_relationships": len(self.invalid),
                "markets_excluded": len(self.market_problems),
                "markets_unchecked": sum(1 for v in self.market_checks.values() if v is None),
                "market_info": {"answers": mi.answers, "failures": mi.failures, "loaded": mi.loaded,
                                "unreadable": mi.unreadable, "save_errors": mi.save_errors},
                "gaps": dict(self.gap_counts),
                "errors": dict(self.errors),
                "flush_s_max": round(self.flush_s_max, 3),
            },
            "store": self._store_counters(),
            "archive": self.archive.stats() if self.archive is not None else None,
        }

    def _store_counters(self) -> dict[str, Any]:
        counters = getattr(self.obs_store, "counters", None)
        if not callable(counters):
            return {}
        try:
            return dict(counters())
        except Exception:
            self._error("observation store counters")
            return {}

    def _error(self, what: str) -> None:
        """Count a failure of ``what`` and log it (the first three, then every 1000th)."""
        n = self.errors[what] = self.errors.get(what, 0) + 1
        if n <= 3 or n % 1000 == 0:
            log.exception("observe: %s failed (%d time(s))", what, n)

    # ------------------------------------------------------------------ universe
    def _prepare(self, now_ms: int, records: Mapping[str, tuple[int, MarketInfoResult]],
                 resolved: frozenset[str]) -> _Prepared:
        """Select the universe, apply the CLOB records and build the evaluators. Touches only
        objects it creates (safe in a worker thread)."""
        from apab.observe.universe import select_universe  # noqa: PLC0415

        if self.role is not None:  # the coordinator's assignment and panel decisions, read
            restrict = self.role.read_assigned(self.obs_store)
            universe = select_universe(self.db, self.settings, now_ms, panel=self.role.panel(self.obs_store),
                                       restrict=restrict)
        else:
            universe = select_universe(self.db, self.settings, now_ms, panel=self.panel_state,
                                       policy=self._ctl.policy if self._ctl is not None else None)
        markets = universe.markets
        for cid in resolved & markets.keys():
            markets[cid].closed = True
        restored = self._stored_market_infos([cid for cid in markets if cid not in records])
        if restored:
            records = {**records, **PersistentMarketInfoCache.parse(restored)[0]}
        problems, checks = apply_observed_market_infos(markets, records)
        previous = {**self.evaluators, **(self._ctl.held if self._ctl is not None else {})}
        evaluators, invalid = load_evaluators(self.db, self.settings, universe.relationships,
                                              closed_markets=resolved, markets=markets, previous=previous)
        meta = self._archive_meta(universe, evaluators, records) if self.archive is not None else None
        slim_for_observation(markets.values(), (e.relationship for e in universe.entries))  # (after the meta)
        return _Prepared(universe, evaluators, invalid, problems, checks, meta, restored)

    def _stored_market_infos(self, cids: list[str]) -> dict[str, Any]:
        """The stored CLOB records of these markets (dropped from memory when they left the
        universe, :meth:`PersistentMarketInfoCache.retain`); {} when there is no such store."""
        load = getattr(self.obs_store, "load_market_infos", None)
        if not cids or not callable(load) or not isinstance(self.market_info, PersistentMarketInfoCache):
            return {}
        try:
            return dict(load(cids))
        except Exception:
            self._error("read back saved CLOB records")
            return {}

    def _reload_stamp(self) -> tuple[Any, ...] | None:
        """Everything a worker's reload result depends on that can change while it runs,
        read cheaply (in the reload thread): the catalog's ``PRAGMA data_version`` (it changes
        when another connection commits: a catalog sync, discovery; observe never writes the
        catalog), the worker's assignment as the coordinator wrote it, the panel's size and
        rates, the markets reported resolved, and the CLOB records that arrived and only a
        rebuild applies (:meth:`_apply_checked_market` applies the others at once). Equal stamps:
        :meth:`_prepare` would select, apply and build the same universe again, and
        :meth:`_install` would record nothing new - the reload rebuilds nothing.

        None (always rebuild): the one process (it makes the panel decisions and applies the
        controller's budget policy at each selection itself), a time screen
        (``observe.max_days_to_resolution`` > 0: a relationship crosses it with time alone), the
        controller's token cap (its cap actions read the rates at each reload), or a catalog
        without the pragma."""
        role, store = self.role, self.obs_store
        if role is None or store is None or self.settings.observe.max_days_to_resolution > 0:
            return None
        if self._ctl is not None and self._ctl.cfg.max_tracked_tokens > 0:
            return None
        conn, lock = getattr(self.db, "conn", None), getattr(self.db, "_lock", None)
        query = getattr(store, "query", None)
        if conn is None or lock is None or not callable(query):
            return None
        try:
            with lock:
                version = conn.execute("PRAGMA data_version").fetchone()[0]
            panel = (tuple(tuple(r) for r in query("SELECT count(*) FROM obs_panel")),
                     tuple(sorted(tuple(r) for r in query("SELECT stratum, pi FROM obs_panel_rates"))))
            assigned = role.read_assigned(store)
        except Exception:
            self._error("read the reload's inputs")
            return None
        return (version, assigned, panel, frozenset(self._resolved), self._records_for_reload)

    def _reload_reason(self, stamp: tuple[Any, ...] | None) -> str:
        """Why a reload rebuilt (the first differing part of the stamps), for the status."""
        last = self._last_reload_stamp
        if stamp is None:
            return "always" if self.universe is not None else "start"
        if last is None:
            return "start"
        names = ("catalog", "assignment", "panel", "resolved", "clob_records")
        return ",".join(n for n, a, b in zip(names, stamp, last, strict=True) if a != b) or "unchanged"

    def _reload_needless(self, stamp: tuple[Any, ...] | None) -> bool:
        """True (counted) when the reload need not rebuild: the stamp is the last build's.

        (A market reported resolved changes the stamp: the rebuild unsubscribes its tokens and
        changes its relationships' evaluators, coverage members and the observer's indexes at
        once; deferring that would change what is recorded, so it is not deferred.)"""
        last = self._last_reload_stamp
        if stamp is None or last is None or self.universe is None or stamp != last:
            return False
        self.reload_counts["unchanged"] += 1
        return True

    async def _load_universe(self) -> set[str]:
        """(Re)load the universe in a worker thread, then install it; returns the tokens to subscribe.
        A worker whose inputs did not change since the last build (:meth:`_reload_stamp`)
        rebuilds nothing: what it follows and records stays as it is (the full rebuild every
        5 minutes held the loop for 0.5-1.5 s at a worker's size, in every worker at once)."""
        stamp = await in_thread("reload", self._reload_stamp)
        if self._reload_needless(stamp):
            return set(self.subscribed)
        self.reload_last_reason = self._reload_reason(stamp)
        now_ms = self._wall_ms()
        prepared = await in_thread("reload", self._prepare, now_ms, self.market_info.records(),
                                   frozenset(self._resolved))
        t0 = time.perf_counter()
        tokens = self._install(prepared, self._wall_ms())
        LEDGER.add("reload", time.perf_counter() - t0)  # (on the loop: the CPU ledger's section)
        self._last_reload_stamp = stamp
        self.reload_counts["rebuilt"] += 1
        del prepared
        await in_thread("release-memory", release_free_memory)  # the previous universe is gone now
        return tokens

    def load_relationships(self) -> set[str]:
        """The same (re)load, synchronously (for callers outside the event loop)."""
        stamp = self._reload_stamp()
        self.reload_last_reason = self._reload_reason(stamp)
        now_ms = self._wall_ms()
        tokens = self._install(self._prepare(now_ms, self.market_info.records(), frozenset(self._resolved)), now_ms)
        self._last_reload_stamp = stamp
        self.reload_counts["rebuilt"] += 1
        release_free_memory()
        return tokens

    def _install(self, prepared: _Prepared, now_ms: int) -> set[str]:
        u = prepared.universe
        evaluators = prepared.evaluators
        if self._resolved:  # also those reported resolved while the universe was being loaded
            for ev in evaluators.values():
                for m in ev.markets.values():
                    if m.condition_id in self._resolved:
                        m.closed = True
        if self._ctl is not None:  # the relationships the load controller has out are held, not tracked
            evaluators = self._ctl.split(u, evaluators, now_ms)
        new = set(evaluators) - set(self.evaluators)
        self.universe = u
        self.evaluators = evaluators
        self.invalid = prepared.invalid
        self.stats.invalid_relationships = len(prepared.invalid)
        self._log_market_problems(prepared.problems)
        members = {cid for ev in evaluators.values() for cid in ev.markets}
        self.market_checks = {cid: at for cid, at in prepared.checks.items() if cid in members}
        if isinstance(self.market_info, PersistentMarketInfoCache):  # memory follows the universe
            self.market_info.load(prepared.restored, startup=False)
            self.market_info.retain(u.markets)
        record = getattr(self.market_info, "record", None)
        if callable(record):  # records that arrived while the universe was prepared (in a worker thread)
            for cid, at in list(self.market_checks.items()):
                rec = record(cid)
                if rec is not None and (at is None or rec[0] > at):
                    self._apply_checked_market(cid, notify=False)
        token_rels: dict[str, set[str]] = {}
        by_token: dict[str, Market] = {}
        for rid, ev in evaluators.items():
            for t in ev.token_ids:
                token_rels.setdefault(t, set()).add(rid)
            for m in ev.markets.values():
                by_token[m.yes_token_id] = m
                by_token[m.no_token_id] = m
        self._token_rels = token_rels
        self.markets_by_token.clear()
        self.markets_by_token.update(by_token)
        self.markets_observed = len({m.condition_id for ev in evaluators.values() for m in ev.markets.values()
                                     if m.tradeable})
        for rid in [r for r in self._dirty_since if r not in evaluators]:
            del self._dirty_since[rid]
        for d in (self._last_eval, self._last_check, self._deferred, self._marks):
            for rid in [r for r in d if r not in evaluators]:
                del d[rid]
        strata = {rid: s for rid, s in u.strata.items() if rid in evaluators}
        if self.observer is not None:
            try:
                self.observer.set_universe(evaluators, strata, now_ms)
            except Exception:
                self._error("observer set_universe")
            set_checks = getattr(self.observer, "set_market_checks", None)
            if callable(set_checks):
                try:
                    set_checks(dict(self.market_checks))
                except Exception:
                    self._error("observer set_market_checks")
        sig = frozenset((rid, s) for rid, s in strata.items())
        if sig != self._universe_sig:
            self._universe_sig = sig
            log.info("observe universe: %s%s", u.summary(),
                     f"; {len(prepared.invalid)} invalid relationship(s) skipped" if prepared.invalid else "")
        self._record_universe(u, evaluators, now_ms)
        self._track_universe(u, now_ms)
        self._verify_universe(u, now_ms)
        if prepared.meta is not None and self.archive is not None:
            self.archive.meta(prepared.meta)  # in full the first time, then only what changed
        self._archive_scope(u, evaluators)
        if new and self.feed is not None:  # a reload: new relationships get a first evaluation
            self._mark_dirty(new)
        return set(token_rels)

    def _record_universe(self, u: Universe, evaluators: Mapping[str, Any], now_ms: int,
                         changed: set[str] | None = None) -> None:
        """``store.record_universe`` at every (re)load (the store writes rows only when the
        universe changed), with what was left out and why when the store takes ``extra``.
        ``changed`` (a controller action): only these relationships' rows can differ from the
        last ones recorded (the universe is the same; only their ``tracked`` changed), so only
        they are compared - the same rows, in the same order, as the full comparison writes;
        a worker process skips the session counts (the coordinator writes them)."""
        store, sid = self.obs_store, self.session_id
        if store is None or sid is None:
            return
        record = store.record_universe
        if changed is not None and _accepts_keyword(record, "partial") and getattr(store, "worker", None) is not None:
            held = self._ctl.held if self._ctl is not None else {}
            part = [e.record_row(tracked=True) for e in u.entries
                    if e.relationship.id in changed and e.relationship.id in evaluators]
            part += [e.record_row(tracked=False) for e in u.entries
                     if e.relationship.id in changed and e.relationship.id in held and not e.panel]
            try:
                record(sid, part, now_ms, partial=True)
            except Exception:
                self._error("record the universe")
            return
        rows = u.record_rows(evaluators) + (self._ctl.untracked_rows() if self._ctl is not None else [])
        try:
            if _accepts_keyword(record, "extra"):
                c = u.counts()
                tokens = {t for ev in evaluators.values() for t in getattr(ev, "token_ids", ())}
                cids = {m.condition_id for ev in evaluators.values() for m in (getattr(ev, "markets", None) or {}).values()
                        if m.yes_token_id in tokens or m.no_token_id in tokens}  # the tradeable (followed) ones
                record(sid, rows, now_ms, extra={
                    # distinct followed markets / tokens of the tracked relationships (the store's own
                    # "markets" is a sum over relationships: a market shared by several counts several times)
                    "markets": len(cids), "tokens": len(tokens),
                    "member_markets": sum(len(getattr(ev.rel, "markets", ())) for ev in evaluators.values()),
                    "skipped": c["skipped"], "max_markets": c["max_markets"], "budget_used": c["budget_used"],
                    "candidates": c["candidates"], "invalid": len(self.invalid),
                    "markets_excluded": len(self.market_problems),
                    "markets_unchecked": sum(1 for v in self.market_checks.values() if v is None),
                    **({"panel": u.panel_counts} if u.panel_counts else {})})
            else:
                record(sid, rows, now_ms)
        except Exception:
            self._error("record the universe")

    # ------------------------------------------------------------------ panel and coverage
    # (apab.observe.panel, apab.observe.coverage) - hooks called from one line each in
    # _open_session, _prepare, _install, tick, _on_feed_event and _close_session
    panel_state: Any = None  # PanelState with observe.panel_rates (None: no panel)
    coverage: Any = None  # the session's CoverageTracker
    _coverage_mono: float | None = None  # monotonic time of the last coverage checkpoint
    _coverage_job: Any = None  # the checkpoint running in a worker thread
    _panel_excess_logged: int = 0
    _daily_day: int | None = None
    _daily_pending: list[str] | None = None
    _daily_done: set[str] | None = None

    def _open_panel(self, store: Any) -> None:
        """Session start: the panel recorded in observe.db with the configured rates (a lowered
        rate raises :class:`~apab.observe.panel.PanelRatesLowered`: the session does not start),
        and the coverage intervals a dead session left open closed at their last checkpoint."""
        from apab.observe.panel import PanelRates, PanelState  # noqa: PLC0415

        obs = self.settings.observe
        self.coverage, self._coverage_mono, self._daily_day = None, None, None
        stored = None
        load = getattr(store, "load_panel", None)
        if callable(load):
            try:
                stored = load()
            except Exception:
                self._error("read the recorded panel")
        if obs.panel_rates:
            state = PanelState.from_stored(stored, seed=obs.panel_seed)
            try:
                raised = state.apply_config(PanelRates(obs.panel_rates), obs.panel_seed)
            except ValueError as exc:
                log.error("observe: %s", exc)
                raise
            for stratum, old, new in raised:
                log.info("observe panel: stratum %s rate raised %g -> %g (members are only added)", stratum, old, new)
            self.panel_state = state
        else:
            self.panel_state = None
        recover = getattr(store, "close_crashed_coverage", None)
        if callable(recover):
            try:
                n = int(recover())
            except Exception:
                self._error("close the coverage left open")
                n = 0
            if n:
                log.warning("observe: %d coverage interval(s) left open by a session that did not end were closed at "
                            "their last checkpoint (end_reason crash)", n)

    def _save_panel(self, now_ms: int) -> None:
        if self.role is not None:
            return  # the coordinator records the panel decisions
        state, store = self.panel_state, self.obs_store
        save = getattr(store, "save_panel", None)
        if state is None or not callable(save):
            return
        rates, decisions = state.take_unsaved()
        if not rates and not decisions:
            return
        try:
            save(seed=state.seed, rates=rates, decisions=decisions, session_id=self.session_id, now_ms=now_ms)
        except Exception:
            state.unsaved_rates |= set(rates)
            state.unsaved_decisions |= set(decisions)
            self._error("record the panel")

    def _track_universe(self, u: Universe, now_ms: int) -> None:
        """After a (re)load: store new panel decisions, warn when the panel alone exceeds the
        capacity, and tell the coverage tracker what is tracked now (and why the rest stopped)."""
        try:
            self._save_panel(now_ms)
            if u.panel_tokens > u.capacity_tokens > 0 and u.panel_tokens != self._panel_excess_logged:
                self._panel_excess_logged = u.panel_tokens
                log.error("observe: the core panel alone needs %d tokens, %d more than the capacity (2 x observe.max_markets"
                          " = %d); it is tracked anyway - lower observe.panel_rates before the next test, not during one",
                          u.panel_tokens, u.panel_tokens - u.capacity_tokens, u.capacity_tokens)
            tracker = self._coverage_tracker()
            members = {rid: (ev.token_ids, tuple(ev.markets)) for rid, ev in self.evaluators.items()}
            reasons: dict[str, str] = {}
            for rid in tracker.tracked() - members.keys():
                why = u.left_out.get(rid)
                if why in ("event_closed", "market_closed") or any(c in self._resolved for c in tracker.cids_of(rid)):
                    reasons[rid] = "resolved"
                else:
                    held = self._ctl is not None and rid in self._ctl.held
                    reasons[rid] = "shed" if why == "budget" or held else "unloaded"
            tracker.set_tracked(members, now_ms, reasons)
            self._daily_pending = None  # recomputed at the next tick
        except Exception:
            self._error("coverage universe")

    def _coverage_tracker(self) -> Any:
        if self.coverage is None:
            from apab.observe.coverage import CoverageTracker, Usability  # noqa: PLC0415

            store = self.obs_store if callable(getattr(self.obs_store, "insert", None)) else None
            use = Usability(self.store, max_age_ms=self.settings.strategy.max_book_age_ms,
                            changes=self._coverage_changes)
            self.coverage = CoverageTracker(store, self.session_id, use, blip_s=self.settings.observe.coverage_blip_s)
            if self.observer is not None and hasattr(self.observer, "coverage_since"):
                self.observer.coverage_since = self.coverage.since  # windows: tracking_since_ms
            covered = getattr(self.observer, "note_covered", None)
            if callable(covered):
                self.coverage.on_open = covered  # ground truth: first_covered_ms
        return self.coverage

    def _coverage_resolved(self, cids: Iterable[str], now_ms: int) -> None:
        """Members reported resolved: their relationships' coverage ends now (``resolved``)."""
        t = self.coverage
        gone = set(cids)
        if t is None or not gone:
            return
        try:
            t.retire([rid for rid in t.tracked() if gone.intersection(t.cids_of(rid))], now_ms, "resolved")
        except Exception:
            self._error("coverage resolution")

    def _coverage_tick(self, now: float, now_ms: int) -> None:
        """Every tick: usability changes, the 60 s checkpoint, the daily traits snapshot."""
        t = self.coverage
        if t is None:
            return
        try:
            t.tick(now_ms)
        except Exception:
            self._error("coverage tick")
        from apab.observe.coverage import CHECKPOINT_S  # noqa: PLC0415

        if self._coverage_mono is None:
            self._coverage_mono = now
        elif now - self._coverage_mono >= CHECKPOINT_S:
            self._coverage_mono = now
            self._checkpoint_coverage(now_ms)
        try:
            self._daily_traits(now_ms)
        except Exception:
            self._error("daily traits")

    def _checkpoint_coverage(self, now_ms: int) -> None:
        store, t = self.obs_store, self.coverage
        fn = getattr(store, "checkpoint_coverage", None)
        if not callable(fn) or t is None or self.session_id is None:
            return
        job = self._coverage_job
        if job is not None and not job.done():
            return  # the previous one is still running (a slow disk)
        # first what the observer holds of its open windows (observe.window_checkpoint_s): the flush
        # at the head of the checkpoint writes it, so the file's windows are never older than its coverage
        windows = getattr(self.observer, "checkpoint_windows", None)
        if callable(windows):
            try:
                windows(self._coverage_mono)
            except Exception:
                self._error("window checkpoint")
        overrides = t.checkpoint(now_ms)
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            fn(self.session_id, now_ms, overrides)
            return
        self._coverage_job = loop.create_task(in_thread("coverage-checkpoint", fn, self.session_id, now_ms, overrides))

    def _daily_traits(self, now_ms: int, per_tick: int = 500) -> None:
        """Once per UTC day per tracked relationship, an ``obs_rel_daily`` row (a few hundred per
        tick, so a large universe is spread over a minute or so), written once the "startup" gap
        has closed AND the relationship's own books are usable (covered); one never usable gets
        its row at the end of the day / session (:meth:`_daily_flush`, books NULL), which a later
        session of the same day completes (``daily_done`` leaves such rows out)."""
        store, u = self.obs_store, self.universe
        if store is None or u is None or not callable(getattr(store, "upsert", None)):
            return
        from apab.observe.coverage import utc_day  # noqa: PLC0415

        day = utc_day(now_ms)
        if day != self._daily_day:
            if self._daily_day is not None:
                self._daily_flush(now_ms, self._daily_day)  # yesterday's never usable ones
            self._daily_day = day
            self._daily_pending, self._daily_waiting = None, []
            done = getattr(store, "daily_done", None)
            self._daily_done, self._daily_done_job = None, None
            try:  # the day's rows already written, read in a thread (behind a long flush it waited seconds)
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = None
            if not callable(done):
                self._daily_done = set()
            elif loop is None:
                self._daily_done = set(done(day))
            else:
                self._daily_done_job = loop.create_task(in_thread("daily-done", done, day))
        if self._daily_done is None and self._daily_done_ready() is None:
            return  # (the rows follow at a later tick, the same rows)
        if self.feed is not None and not self._startup_done:
            return
        if self._daily_pending is None:
            done_set = (self._daily_done or set()) | set(self._daily_waiting)
            self._daily_pending = [rid for rid in sorted(self.evaluators) if rid not in done_set]
        if not self._daily_pending and self._daily_waiting and now_ms - self._daily_recheck_ms >= 5_000:
            self._daily_pending, self._daily_waiting = self._daily_waiting, []  # books usable by now?
            self._daily_recheck_ms = now_ms
        if not self._daily_pending:
            return
        cov = self.coverage
        for rid in self._daily_pending[-per_tick:]:
            if rid not in self.evaluators:
                continue
            if cov is not None and not cov.covered(rid):
                self._daily_waiting.append(rid)
                continue
            self._daily_row(rid, now_ms, day, True)
        del self._daily_pending[-per_tick:]

    _daily_waiting: list[str] = []  # (replaced per day) tracked relationships whose books were not usable yet
    _daily_done_job: Any = None  # the day's daily_done query running in a thread

    def _daily_done_ready(self, *, wait: bool = False) -> set[str] | None:
        """The day's rows already written once the thread has read them (``wait``: read them now
        if it has not: the end of the day / session must not write a row twice); None meanwhile."""
        if self._daily_done is not None:
            return self._daily_done
        job = self._daily_done_job
        if job is not None and job.done():
            self._daily_done_job = None
            try:
                self._daily_done = set(job.result())
            except Exception:
                self._error("daily traits: the rows already written")
                job = None
        if self._daily_done is None and wait:
            done = getattr(self.obs_store, "daily_done", None)
            self._daily_done = set(done(self._daily_day)) if callable(done) and self._daily_day is not None else set()
        elif self._daily_done is None and job is None and self._daily_done_job is None:
            self._daily_done = set()  # (the query failed: nothing known written)
        return self._daily_done
    _daily_recheck_ms = 0

    def _daily_row(self, rid: str, now_ms: int, day: int, usable: bool) -> None:
        from apab.arb.detector import parse_end_ms  # noqa: PLC0415
        from apab.observe.coverage import daily_row  # noqa: PLC0415

        ev, u, store = self.evaluators.get(rid), self.universe, self.obs_store
        if ev is None or u is None or store is None:
            return
        gap_of = getattr(self.observer, "latest_gap", None)
        gap = gap_of(rid) if callable(gap_of) and usable else None
        row = daily_row(rid, ev.markets.values(), books=self.store, event_liquidity=u.event_liquidity,
                        event_volume=u.event_volume, event_tags=u.event_tags, now_ms=now_ms,
                        session_id=self.session_id, end_ms=parse_end_ms, gap=gap, books_usable=usable)
        row["day_ms"] = day
        store.upsert("obs_rel_daily", row)
        if self._daily_done is not None:
            self._daily_done.add(rid)

    def _daily_flush(self, now_ms: int, day: int | None = None) -> None:
        """End of the UTC day or of the session: the tracked relationships still without their row
        get one now; the book fields NULL (``books_usable`` false) unless the books are usable now."""
        day = self._daily_day if day is None else day
        if day is None or self.obs_store is None:
            return
        done, cov = self._daily_done_ready(wait=True) or set(), self.coverage
        for rid in sorted(set(self.evaluators) - done):
            try:
                self._daily_row(rid, now_ms, day, cov is not None and cov.covered(rid))
            except Exception:
                self._error("daily traits at the end")
                return

    def _close_coverage(self, now_ms: int) -> None:
        """Session end: every open interval ends (``session_end``), the universe rows close."""
        t = self.coverage
        if t is not None:
            try:
                n = (t.close(now_ms, self.role.coverage_reason) if self.role is not None
                     else t.close(now_ms, PAUSE_REASON) if self.end_reason == PAUSE_REASON else t.close(now_ms))
                log.info("observe coverage: %d interval(s) opened this session, %d blip(s) absorbed, %d open at the end",
                         t.counts["opened"], t.counts["blips"], n)
            except Exception:
                self._error("close the coverage")
        close = getattr(self.obs_store, "close_universe", None)
        if callable(close) and self.session_id is not None:
            try:
                close(self.session_id, now_ms)
            except Exception:
                self._error("close the universe rows")

    def _log_market_problems(self, problems: dict[str, str]) -> None:
        new = {cid: why for cid, why in problems.items() if self.market_problems.get(cid) != why}
        cleared = sorted(set(self.market_problems) - set(problems))
        if new:
            shown = "; ".join(f"{cid}: {why}" for cid, why in sorted(new.items())[:10])
            log.warning("%d market(s) not observed after the CLOB check: %s%s", len(new), shown,
                        "; ..." if len(new) > 10 else "")
        if cleared:
            log.info("%d market(s) passed the CLOB check and are observed again", len(cleared))
        self.market_problems = problems

    async def reload(self) -> None:
        """Reload the universe (new relationships after a catalog sync / discovery, closed
        markets dropped), resubscribe, and start the next background CLOB check."""
        if self._draining:
            return
        tokens = await self._load_universe()
        if self._draining:
            return
        if self.feed is not None and tokens != self.subscribed:
            await self.feed.set_assets(self._feed_tokens(tokens))
        self.subscribed = tokens
        self.stats.reloads += 1
        await self.refresh_market_info()

    # ------------------------------------------------------------------ CLOB checks
    def _due_markets(self) -> list[str]:
        """The universe's markets to check now (see :meth:`PersistentMarketInfoCache.due`)."""
        u = self.universe
        if u is None:
            return []
        liquidity = u.market_liquidity()
        cids = [cid for cid, m in u.markets.items() if m.tradeable or cid in self.market_problems]
        cids.sort(key=lambda c: (-liquidity.get(c, 0.0), c))
        return self.market_info.due(cids)

    async def refresh_market_info(self, *, wait_s: float | None = None) -> None:
        """Start a background CLOB check of the universe's due markets unless one is running;
        waits at most ``wait_s`` (default: not at all - unchecked markets are observed
        meanwhile). A finished check that got answers wakes the reload, which applies them."""
        task = self._market_info_task
        if task is None or task.done():
            due = self._due_markets()
            if not due:
                return
            task = asyncio.create_task(self._fetch_market_info(due), name="apab-observe-clob-check")
            task.add_done_callback(self._market_info_done)
            task.add_done_callback(self._wake_reload_if_answered)
            self._market_info_task = task
        limit = 0.0 if wait_s is None else max(0.0, float(wait_s))
        if limit > 0:
            await asyncio.wait({task}, timeout=None if math.isinf(limit) else limit)

    async def _fetch_market_info(self, markets: list[Any]) -> int:
        """Fetch (and save) the CLOB records of ``markets`` (condition ids, in this order)."""
        cache = self.market_info
        answers, failures = cache.answers, cache.failures
        gate = asyncio.Semaphore(DEFAULT_CONCURRENCY)

        async def fetch(cid: str) -> None:
            async with gate:
                if self._draining:
                    return
                try:
                    await cache.get_market_info(cid)
                except Exception:  # kept and counted by the cache
                    return
                self._apply_checked_market(cid)  # at once, not at the next reload

        await asyncio.gather(*(fetch(str(c)) for c in markets))
        self.stats.market_info_errors += cache.failures - failures
        got = cache.answers - answers
        log.info("CLOB check: %d of %d market(s) answered (%d failed)", got, len(markets), cache.failures - failures)
        return got

    def _apply_checked_market(self, cid: str, *, notify: bool = True) -> None:
        """``cid``'s CLOB record just arrived: apply it to the observed market now, as the next
        reload would (fee schedule merged in place, or - a record that contradicts the catalog -
        the market is no longer observed), and tell the observer when it was fetched, so windows
        opening from now on get ``fee_checked = 1`` without waiting for the reload. A market not
        observed now is left to the reload. ``notify`` False: neither the observer nor the
        evaluations are told (``_install``, which passes every check to the observer itself)."""
        try:
            record = self.market_info.record(cid)
            u = self.universe
            m = u.markets.get(cid) if u is not None else None
            if record is None or m is None:
                return
            if cid not in self.market_checks or not m.tradeable:
                self._records_for_reload += 1  # (a market excluded until now: the next reload rebuilds)
                return
            problems, checks = apply_observed_market_infos({cid: m}, {cid: record})
            if problems:
                del self.market_checks[cid]
                self._log_market_problems({**self.market_problems, **problems})
            else:
                self.market_checks[cid] = checks.get(cid)
                set_check = getattr(self.observer, "set_market_check", None) if notify else None
                if callable(set_check):
                    set_check(cid, checks.get(cid))
            if notify:  # new fees, or a market gone: evaluate its relationships again
                rids = {rid for t in (m.yes_token_id, m.no_token_id) for rid in self._token_rels.get(t, ())}
                if rids:
                    self._mark_dirty(rids)
        except Exception:
            self._error("apply a CLOB check")

    # ------------------------------------------------------------------ events and evaluation
    def _on_book_changes(self, token_id: str, n: int) -> None:
        """``n`` calls of :meth:`_on_book_change` at once (the compiled core's batch of one frame):
        every count is the same, the observer's hook is called ``n`` times."""
        self.load.book_changes += n
        rels = self._token_rels.get(token_id)
        if rels:
            self.dirty_marks += n * len(rels)
            now = self._clock()
            since = self._dirty_since
            marks = self._marks
            dirty = self._dirty
            evaluators = self.evaluators
            added = False
            for rid in rels:
                if rid not in since:
                    since[rid] = now
                marks[rid] = marks.get(rid, 0) + n
                if rid in evaluators:
                    dirty.add(rid)
                    added = True
            if added:
                self._wake.set()
        obs = self.observer
        if obs is not None:
            now_ms = self._wall_ms()
            for _ in range(n):
                try:
                    obs.on_book_change(token_id, now_ms)
                except Exception:
                    self._error("observer on_book_change")

    def _on_book_change(self, token_id: str) -> None:
        self.load.book_changes += 1
        rels = self._token_rels.get(token_id)
        if rels:  # (one pass over its relationships: what _mark_dirty does, inlined on the hot path)
            self.dirty_marks += len(rels)
            now = self._clock()
            since = self._dirty_since
            marks = self._marks
            dirty = self._dirty
            evaluators = self.evaluators
            added = False
            for rid in rels:
                if rid not in since:
                    since[rid] = now
                marks[rid] = marks.get(rid, 0) + 1
                if rid in evaluators:
                    dirty.add(rid)
                    added = True
            if added:
                self._wake.set()
        obs = self.observer
        if obs is not None:
            try:
                obs.on_book_change(token_id, self._wall_ms())
            except Exception:
                self._error("observer on_book_change")

    async def _eval_loop(self) -> None:
        """The evaluation passes (``RuntimeCore._eval_loop`` with sliced scheduling, see
        :mod:`apab.observe.eval_sched`): after the debounce the dirty set is taken at once and
        evaluated oldest first, yielding to the loop by time (``observe.eval_slice_ms``)."""
        stats, budget = self.eval_sched, self._eval_slice_s
        while True:
            await self._wake.wait()
            if self.debounce_s > 0:
                await self._sleep(self.debounce_s)
            self._wake.clear()
            dirty, self._dirty = self._dirty, set()
            self.eval_backlog.add(len(dirty))
            await run_pass(eval_order(dirty, self._dirty_since), self.process_relationship, budget_s=budget,
                           pending=lambda: self._dirty, stats=stats)

    def _mark_dirty(self, rel_ids: Iterable[str]) -> None:
        evaluators = self.evaluators
        added = False
        for rid in rel_ids:
            if rid in evaluators:
                self._dirty.add(rid)
                added = True
        if added:
            self._wake.set()

    async def process_relationship(self, rid: str, *, force: bool = False) -> None:
        """Hand one dirty relationship to the observer (timed; the lag since its first unevaluated
        book change is measured). With ``observe.eval_min_interval_ms``, one evaluated less than
        that long ago is postponed (not dropped): :meth:`release_deferred` marks it dirty again
        when the interval has passed, so its newest state is evaluated then; ``force`` (the
        delay-profile rechecks) evaluates at once."""
        obs = self.observer
        if obs is None or rid not in self.evaluators:
            self._dirty_since.pop(rid, None)
            return
        now = self._clock()
        last_tick = self._last_tick
        if last_tick is not None:  # just woken from a sleep (before the tick saw it): the sleep is
            # recorded first - its windows close at their last sighting BEFORE it, not at a sighting
            # on the books it left behind (either clock: macOS's monotonic one stands still in a sleep)
            now_ms = self._wall_ms()
            if max(now - last_tick[0], (now_ms - last_tick[1]) / 1000.0) > self.tick_interval_s + SLEEP_GAP_S:
                self._check_sleep(now, now_ms)
        if self._top_only and not force and self._skipped(obs, rid, now):
            return
        last = self._last_eval.get(rid)
        if not force and self._min_interval_s > 0 and last is not None and now - last < self._min_interval_s:
            if rid not in self._deferred:
                self._deferred[rid] = last + self._min_interval_s
                if self.eval_timing is not None:
                    self.eval_timing.postponed(self._wall_ms())
            return  # (its first unevaluated book change stays: the lag counts the wait)
        since = self._dirty_since.pop(rid, None)
        self._deferred.pop(rid, None)
        self._last_eval[rid] = now
        checked = self._last_check.get(rid)  # (a skip confirmed the inputs then: not a longer interval)
        self._last_check[rid] = now
        timing = self.eval_timing
        if timing is not None:
            timing.evaluated(self._wall_ms(), self._marks.pop(rid, 0),
                             None if checked is None else (now - checked) * 1000.0)
        if since is not None:
            self.load.lag(now - since)
        started = time.perf_counter()
        try:
            obs.observe(rid, self.store, now_mono=now, now_ms=self._wall_ms())
        except Exception:
            self.stats.eval_errors += 1
            self._error("observer observe")
        spent = time.perf_counter() - started
        self.load.evaluated(spent)
        if self._ctl is not None:
            self._ctl.evaluated(rid, spent, now)
        self.stats.evaluations += 1

    def _skipped(self, obs: Any, rid: str, now: float) -> bool:
        """``observe.eval_on_top_change_only``: the observer found the evaluation's result known
        (only changes below the top of the book since its last one): nothing is evaluated, the
        book changes it folded count as seen (lag, marks), the skip is counted."""
        skip = getattr(obs, "skip", None)
        if skip is None:
            return False
        try:
            if not skip(rid, self.store, self._wall_ms()):
                return False
        except Exception:
            self._error("observer skip")
            return False
        since = self._dirty_since.pop(rid, None)
        if since is not None:
            self.load.lag(now - since)
        self._deferred.pop(rid, None)
        self._marks.pop(rid, None)
        self._last_check[rid] = now
        self.eval_skips += 1
        if self.eval_timing is not None:
            self.eval_timing.skipped(self._wall_ms())
        return True

    async def _recheck_windows(self) -> None:
        """Re-evaluate the relationships with an open window (``observer.recheck_ids()``)."""
        obs = self.observer
        if obs is None:
            return
        try:
            ids = obs.recheck_ids()
        except Exception:
            self._error("observer recheck_ids")
            return
        if ids:
            self._mark_dirty(ids)

    def _on_feed_event(self, event: dict) -> None:
        if event.get("event_type") != "market_resolved":
            return
        cid = str(event.get("market") or "")
        before = set(self._resolved)
        self._stop_trading_market(cid, event.get("assets_ids"))  # in memory only in observe mode
        newly = sorted(self._resolved - before)
        log.info("feed: market %s resolved; asking Gamma for its final prices", cid or "?")
        now_ms = self._wall_ms()
        for c in newly:
            self._pending_resolutions.add(c)
            self._notify_resolved(c, None, now_ms)
        self._coverage_resolved(newly, now_ms)
        self._resolution_wake.set()

    def _notify_resolved(self, condition_id: str, prices: tuple[float, float] | None, now_ms: int) -> None:
        if self.observer is None:
            return
        try:
            self.observer.on_market_resolved(condition_id, prices, now_ms)
        except Exception:
            self._error("observer on_market_resolved")

    async def check_resolutions(self) -> list[str]:
        """The resolution job: ask Gamma about ``observer.resolution_candidates`` and the markets
        the feed reported resolved; final (yes, no) prices (``resolved_prices``) go to
        ``observer.on_market_resolved``. Returns one line per market found resolved."""
        obs = self.observer
        if self._draining or obs is None:
            return []
        try:
            cids = {str(c) for c in obs.resolution_candidates(self._wall_ms())}
        except Exception:
            self._error("observer resolution_candidates")
            cids = set()
        cids |= self._pending_resolutions
        if not cids:
            return []
        self.stats.resolution_checks += 1
        try:
            raw = await self.gamma.get_markets(condition_ids=sorted(cids))
        except Exception as exc:
            if is_network_error(exc):
                log.warning("resolution check failed (network): %s", exc)
            else:
                log.exception("resolution check failed")
            return [f"resolution check failed: {type(exc).__name__}: {exc}"]
        now_ms = self._wall_ms()
        out: list[str] = []
        stop: list[tuple[str, Any]] = []
        for i, record in enumerate(raw or []):
            if i and i % RESOLUTION_SLICE == 0:  # many markets at once: the loop turns between pieces,
                if stop:  # those found so far closed first (nothing evaluates a resolved market meanwhile)
                    self._stop_trading_markets(stop)
                    stop = []
                await asyncio.sleep(0)
            if not isinstance(record, Mapping):
                continue
            cid = str(record.get("conditionId") or "")
            if cid not in cids:
                continue
            prices = resolved_prices(record)
            if prices is None:
                continue
            self._pending_resolutions.discard(cid)
            self._note_closed_time(cid, record)
            self._notify_resolved(cid, prices, now_ms)
            if cid not in self._resolved:
                stop.append((cid, []))
            out.append(f"{cid} resolved: yes {prices[0]:g}, no {prices[1]:g}")
        if stop:  # one pass over the relationships for all of them, not one per market
            self._stop_trading_markets(stop)
        if len(out) == 1:
            log.info("resolutions: %s", out[0])
        elif out:
            log.info("resolutions: %d markets resolved (%s%s)", len(out), "; ".join(out[:5]),
                     "; ..." if len(out) > 5 else "")
        return out

    # ------------------------------------------------------------------ verification requests, ground truth
    # (apab.observe.verify_requests, apab.observe.truth) - called from one line each in _install and
    # check_resolutions
    def _verify_universe(self, u: Universe, now_ms: int) -> None:
        """After a (re)load: the universe entries (panel members not tracked included) to the observer."""
        fn = getattr(self.observer, "on_universe_entries", None)
        if not callable(fn):
            return
        try:
            fn([*u.entries, *u.untracked_panel], now_ms)
        except Exception:
            self._error("observer on_universe_entries")

    def _note_closed_time(self, cid: str, record: Mapping[str, Any]) -> None:
        """Gamma's ``closedTime`` of a market found resolved, to the observer (ground truth)."""
        fn = getattr(self.observer, "note_closed_time", None)
        if not callable(fn):
            return
        from apab.observe.truth import parse_gamma_time  # noqa: PLC0415

        try:
            fn(cid, parse_gamma_time(record.get("closedTime")), parse_gamma_time(record.get("umaEndDate")))
        except Exception:
            self._error("observer note_closed_time")

    # ------------------------------------------------------------------ tick: flush, gaps, load
    async def _tick(self) -> None:
        self.tick()

    async def flush_store(self) -> None:
        """The "flush" job (about every second): ``store.flush()`` - one transaction - in a
        worker thread, so a slow disk never stalls the event loop nor delays the tick (the store
        is thread-safe). Never raises."""
        store = self.obs_store
        if store is None:
            return
        started = time.perf_counter()
        try:
            await in_thread("flush", store.flush)
        except Exception:
            self._error("observation store flush")
        self.flush_s = time.perf_counter() - started
        self.flush_s_max = max(self.flush_s_max, self.flush_s)
        LEDGER.count("flush")  # (its CPU: the ledger's ``flush`` thread, in_thread)

    def tick(self) -> None:
        """About every second: the sleep check, ``observer.tick`` and the feed-down and overload
        gaps (the store is flushed by its own job, :meth:`flush_store`). Never raises. Each step
        is timed (:attr:`tick_steps`, ms of the last tick: a ``job_slow`` line of the tick names
        its slow steps); the whole tick is the CPU ledger's ``tick`` section."""
        perf = time.perf_counter
        steps: dict[str, float] = {}
        t = started = perf()

        def lap(name: str) -> None:
            nonlocal t
            now_t = perf()
            steps[name] = (now_t - t) * 1000.0
            t = now_t

        now = self._clock()
        now_ms = self._wall_ms()
        self._check_sleep(now, now_ms)
        lap("sleep")
        obs = self.observer
        if obs is not None:
            try:
                obs.tick(self.store, now_mono=now, now_ms=now_ms)
            except Exception:
                self._error("observer tick")
            steps.update(getattr(obs, "tick_steps", None) or {})
            lap("observer")
        self._check_feed(now, now_ms)
        lap("feed")
        self._check_sockets(now, now_ms)
        lap("sockets")
        self._check_startup(now, now_ms)
        lap("startup")
        self._check_overload(now, now_ms)
        lap("overload")
        self._fan_out_usability()
        lap("usability")
        self._coverage_tick(now, now_ms)
        lap("coverage")
        if self.eval_timing is not None:
            try:
                self.eval_timing.tick(now_ms)
            except Exception:
                self._error("eval timing")
            lap("eval_timing")
        try:
            self._check_archive(now_ms)
        except Exception:
            self._error("archive check")
        lap("archive")
        try:
            self._guard_archive(now, now_ms)
        except Exception:
            self._error("archive guard")
        lap("archive_guard")
        self._memlog.maybe(now)
        lap("memlog")
        try:
            self.gc_freeze.maybe()
        except Exception:
            self._error("gc freeze")
        lap("gc_freeze")
        self.tick_steps = steps
        LEDGER.add("tick", t - started)

    async def resync_books(self) -> int:
        """:meth:`RuntimeCore.resync_books`, applied :data:`RESYNC_SLICE` books at a time with a
        yield to the event loop between slices (applying a worker's 30,000 books at once held
        the loop 1-1.5 s every 4 minutes); each book is still applied whole, against the book held
        at that moment. When archiving, every snapshot handled also goes to the archive
        with the book held before it (an unchanged book is archived compactly)."""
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
        archive = self.archive if self.archive is not None and self.archive.active else None
        applied = 0
        store = self.store
        for i, (token, book) in enumerate(books.items()):
            if i and i % RESYNC_SLICE == 0:
                await asyncio.sleep(0)
                archive = archive if archive is not None and archive.active else None
            if token in self.subscribed:
                if archive is not None:
                    held = store.get(token)
                    ok = apply_rest_book(store, book)
                    archive.rest(book, held, ok)
                else:
                    ok = apply_rest_book(store, book)
                applied += ok
        self.stats.resync_applied += applied
        if applied:
            log.info("REST resync replaced %d of %d books", applied, len(books))
        return applied

    def _check_sleep(self, now: float, now_ms: int) -> None:
        last, self._last_tick = self._last_tick, (now, now_ms)
        if last is None:
            return
        wall_s = (now_ms - last[1]) / 1000.0
        mono_s = now - last[0]
        # either clock may be the one that kept running (the monotonic one stops in a macOS / Linux sleep)
        if max(wall_s, mono_s) > self.tick_interval_s + SLEEP_GAP_S:
            log.warning("the clocks jumped between two ticks (wall clock: %.0fs, monotonic clock: %.0fs; a sleeping"
                        " machine?): recorded as a sleep gap", wall_s, mono_s)
            gid = self._open_gap("sleep", last[1], {"wall_s": round(wall_s, 3), "monotonic_s": round(mono_s, 3)})
            if gid is not None:
                self._close_gap_id(gid, max(now_ms, last[1]))
            self._observer_slept(last[1], max(now_ms, last[1]))
            self._coverage_slept(last[1], max(now_ms, last[1]))

    def _on_stall(self, start: float, blocked_s: float, now: float) -> None:
        """The stall rule (``docs/observe_operations.md``): the loop did not turn for
        ``blocked_s`` (at least ``observe.stall_gap_ms``), so no book of this process was evaluated
        in time over that span: a ``stall`` gap covers it and every coverage interval ends at its
        start (books count as unusable until confirmed after it, as after a sleep). A stall long
        enough to be a sleep is left to the tick's sleep check (one gap, not two)."""
        if blocked_s > self.tick_interval_s + SLEEP_GAP_S:
            return
        end_ms = self._wall_ms()
        start_ms = end_ms - int(round((now - start) * 1000.0))
        gid = self._open_gap("stall", start_ms, {"stall_ms": round(blocked_s * 1000.0, 1),
                                                 "limit_ms": round(self.stall.gap_s * 1000.0, 1)})
        if gid is not None:
            self._close_gap_id(gid, end_ms)
        self._coverage_slept(start_ms, end_ms)

    def _coverage_slept(self, start_ms: int, wake_ms: int) -> None:
        """Sleep is not coverage: every open interval ends at the sleep's start (``sleep``)."""
        t = self.coverage
        if t is None:
            return
        try:
            n = t.sleep(start_ms, wake_ms)
            if n:
                log.info("observe coverage: %d interval(s) ended at the start of the sleep", n)
        except Exception:
            self._error("coverage sleep")

    def _observer_slept(self, start_ms: int, end_ms: int) -> None:
        """Tell the observer (``on_sleep``): its open windows close at their last sighting."""
        fn = getattr(self.observer, "on_sleep", None)
        if fn is None:
            return
        try:
            fn(start_ms, end_ms)
        except Exception:
            self._error("observer on_sleep")

    async def run_delay_rechecks(self) -> None:
        """The "delays" job (every ``DELAY_POLL_S``): evaluate at once the relationships whose
        window is due a delay-profile re-evaluation (``observer.due_rechecks``: opened + 100 ms,
        1 s, 10 s), whether or not a book changed. Accuracy: the poll period plus the loop lag."""
        fn = getattr(self.observer, "due_rechecks", None)
        if fn is None:
            return
        try:
            rids = fn(self._wall_ms())
        except Exception:
            self._error("observer due_rechecks")
            return
        n = 0
        started = time.perf_counter()  # (evaluations outside a pass: the ledger's section too)
        for rid in rids:
            await self.process_relationship(rid, force=True)
            n += 1
        if n:
            LEDGER.add("evaluations", time.perf_counter() - started, n)

    async def release_deferred(self) -> None:
        """The "deferred" job (every ``DELAY_POLL_S`` when ``observe.eval_min_interval_ms`` > 0):
        the postponed relationships whose interval has passed are marked dirty (the next pass
        evaluates their newest state)."""
        if not self._deferred:
            return
        now = self._clock()
        due = [rid for rid, at in self._deferred.items() if at <= now]
        for rid in due:
            del self._deferred[rid]
        if due:
            self._mark_dirty(due)

    def _check_feed(self, now: float, now_ms: int) -> None:
        feed = self.feed
        if feed is None:
            return
        try:  # every tick: the connection counts only (MarketFeed.health), not every book's state
            health = getattr(feed, "health", None)
            stats = health() if callable(health) else feed.stats()
        except Exception:
            self._error("feed stats")
            return
        self._feed_stats = stats if isinstance(stats, dict) else {}
        total = int(self._feed_stats.get("connections") or 0)
        up = int(self._feed_stats.get("connected") or 0)
        if total > 0 and up >= total:
            self._feed_seen_up = True
        if not self._feed_seen_up and now - self._started[0] < FEED_STARTUP_GRACE_S:
            return
        down = max(0, total - up)
        if down > 0:
            shards = [s for s in self._feed_stats.get("shards") or [] if isinstance(s, Mapping)
                      and not s.get("connected")]
            detail = {"connections": total, "down": down,
                      "assets_down": sum(int(s.get("assets") or 0) for s in shards),
                      "shards_down": [s.get("index") for s in shards][:50]}
            if "feed_down" not in self._gaps:
                start = now_ms if self._feed_seen_up else self._started[1]
                log.warning("feed: %d of %d connection(s) down: recording a feed_down gap", down, total)
                self._open_gap("feed_down", start, detail, track=True)
            else:
                kept = self._gap_detail["feed_down"]
                kept["max_down"] = max(int(kept.get("max_down") or 0), down)
        elif "feed_down" in self._gaps:
            log.info("feed: every connection is up again")
            self._close_gap("feed_down", now_ms, None)

    _startup_done = False

    @functools.cached_property
    def _startup_books(self) -> StartupBooks:
        return StartupBooks()

    def _check_startup(self, now: float, now_ms: int) -> None:
        """The "startup" gap: from the session start until the books are in (a share
        :data:`STARTUP_BOOKS_SHARE` of the subscribed tokens holds a book, or
        :data:`STARTUP_MAX_S` passed). The snapshots of every token and the first evaluation of
        every relationship arrive together then; a loop lag of that time is the start-up, not an
        overload (:meth:`_check_overload` leaves those minutes to this gap). Coverage starts
        per relationship once its own books are usable, as always."""
        if self._startup_done or self.feed is None:
            return
        if "startup" not in self._gaps:
            self._open_gap("startup", self._started[1], {"tokens": len(self.subscribed)}, track=True)
        tokens = self.subscribed
        has = getattr(self.store, "has_snapshot", None)
        missing = [t for t in tokens if not has(t)] if callable(has) else []
        held = len(tokens) - len(missing)
        elapsed = now - self._started[0]
        # tokens the exchange says have no order book are not pending (apab.observe.startup)
        sb = self._startup_books
        mirrors_fn = getattr(self.store, "mirrors", None)
        mirrors = mirrors_fn() if callable(mirrors_fn) and missing else {}
        bookless = sb.count_bookless(missing, mirrors) if missing else 0
        if held + bookless >= STARTUP_BOOKS_SHARE * len(tokens) or elapsed >= STARTUP_MAX_S:
            self._startup_done = True
            self.gc_freeze.arm()  # the long-lived state is built: frozen at the next tick (apab.observe.stall)
            sb.cancel()
            timed_out = held + bookless < STARTUP_BOOKS_SHARE * len(tokens)
            pending = [t for t in missing if mirrors.get(t, t) not in sb.bookless]
            if timed_out:
                log.warning("start-up: time limit (%.0fs) reached with %d token(s) still without a book (%s)",
                            STARTUP_MAX_S, len(pending), ", ".join(sorted(pending)[:5]),
                            extra={"event": "startup_timed_out", "pending": len(pending)})
            detail = {"books": held, "tokens": len(tokens), "seconds": round(elapsed, 1), "timed_out": timed_out}
            if bookless or pending:  # (only then: the detail of a start-up that had neither is as it was)
                detail.update(bookless=bookless, pending=len(pending), pending_ids=sorted(pending)[:5])
            self._close_gap("startup", now_ms, detail)
            return
        st = self._feed_stats
        all_up = int(st.get("connections") or 0) > 0 and st.get("connected") == st.get("connections")
        sb.observe(now, held, missing, mirrors, all_up=all_up, get_books=getattr(self.clob, "get_books", None))

    def _check_overload(self, now: float, now_ms: int) -> None:
        start_mono, start_ms = self._minute
        if now - start_mono < LOAD_WINDOW_S:
            return
        self._minute = (now, now_ms)
        p50, p95, n = self.load.roll_minute()
        over = p95 is not None and p95 > OVERLOAD_LAG_S
        detail = {"lag_p50_ms": None if p50 is None else round(p50 * 1000, 1),
                  "lag_p95_ms": None if p95 is None else round(p95 * 1000, 1), "samples": n}
        in_startup = "startup" in self._gaps or start_ms < self._startup_end_ms()
        if over and in_startup:  # a minute of the start-up: part of the "startup" gap, not an overload
            kept = self._gap_detail.get("startup")
            if kept is not None:
                kept["max_lag_p95_ms"] = max(float(kept.get("max_lag_p95_ms") or 0.0), detail["lag_p95_ms"] or 0.0)
            return
        if over and "overload" not in self._gaps:
            log.warning("overloaded: loop lag p95 %.1fs over the last minute (%d samples): recording an overload gap",
                        p95, n)
            self._open_gap("overload", start_ms, detail, track=True)
        elif over:
            kept = self._gap_detail["overload"]
            kept["max_lag_p95_ms"] = max(float(kept.get("max_lag_p95_ms") or 0.0), detail["lag_p95_ms"] or 0.0)
        elif "overload" in self._gaps:
            log.info("no longer overloaded: loop lag p95 %s ms", detail["lag_p95_ms"])
            self._close_gap("overload", start_ms, None)

    # ------------------------------------------------------------------ feed: lag and per-socket gaps, usability
    # (apab.polymarket.ws / books) - called from one line each in tick
    _usability_buffer: set[str] | None = None  # changes drained for the coverage tracker, not taken yet

    def _check_sockets(self, now: float, now_ms: int) -> None:
        """Gaps from the feed's per-connection health (``MarketFeed.health``, read by
        :meth:`_check_feed`): one "socket_down" gap per connection while it is down (the global
        "feed_down" stays as it was), and one "lag" gap while any connection is lagging (its books
        are not usable), with the connections, the tokens they carry and the peak lag."""
        stats = self._feed_stats
        shards = [s for s in stats.get("shards") or [] if isinstance(s, Mapping)]
        if not shards and not self._gaps:
            return
        grace = not self._feed_seen_up and now - self._started[0] < FEED_STARTUP_GRACE_S
        down = {s.get("index"): s for s in shards if not s.get("connected")}
        for key in [k for k in self._gaps if k.startswith("socket_down#")]:
            if int(key.split("#", 1)[1]) not in down:
                self._close_gap(key, now_ms, None)
        if not grace:
            for idx, s in down.items():
                key = f"socket_down#{idx}"
                if key not in self._gaps:
                    gid = self._open_gap("socket_down", now_ms, {"socket": idx, "assets": int(s.get("assets") or 0)})
                    if gid is not None:
                        self._gaps[key] = gid
                        self._gap_detail[key] = {"socket": idx, "assets": int(s.get("assets") or 0)}
        lagging = [s for s in shards if s.get("lagging")]
        if lagging:
            sockets = sorted(int(s.get("index") or 0) for s in lagging)
            tokens = sum(int(s.get("assets") or 0) for s in lagging)
            peak = max((float(s["lag_ms"]) for s in lagging if isinstance(s.get("lag_ms"), int | float)), default=None)
            if "lag" not in self._gaps:
                log.warning("feed: %d connection(s) lagging (%s tokens, lag %s ms): recording a lag gap", len(sockets),
                            tokens, "?" if peak is None else f"{peak:.0f}")
                self._open_gap("lag", now_ms, {"sockets": sockets[:50], "tokens": tokens, "peak_lag_ms": peak,
                                               "max_sockets": len(sockets), "connections": len(shards)}, track=True)
            else:
                kept = self._gap_detail["lag"]
                kept["sockets"] = sorted(set(kept.get("sockets") or []) | set(sockets))[:50]
                kept["tokens"] = max(int(kept.get("tokens") or 0), tokens)
                kept["max_sockets"] = max(int(kept.get("max_sockets") or 0), len(sockets))
                kept["connections"] = max(int(kept.get("connections") or 0), len(shards))
                if peak is not None:
                    kept["peak_lag_ms"] = max(float(kept.get("peak_lag_ms") or 0.0), peak)
        elif "lag" in self._gaps:
            log.info("feed: no connection is lagging any more")
            self._close_gap("lag", now_ms, None)

    def _fan_out_usability(self) -> None:
        """The single drain of ``OrderBookStore.drain_usability_changes`` with two consumers: the
        coverage tracker (through :meth:`_coverage_changes`) and the observer - the relationships
        of every token whose usability changed are evaluated again, so a window whose books just
        became unusable is suspended with the reason (``unusable_reason``: lag / feed_down) and
        one whose books came back resumes."""
        drain = getattr(self.store, "drain_usability_changes", None)
        if not callable(drain):
            return
        try:
            changed = set(drain())
        except Exception:
            self._error("usability changes")
            return
        if not changed:
            return
        if self.coverage is not None:
            if self._usability_buffer is None:
                self._usability_buffer = set()
            self._usability_buffer |= changed
        rels_of = getattr(self.observer, "relationships_of", None)
        if callable(rels_of):
            try:
                rids = rels_of(changed)
            except Exception:
                self._error("observer relationships_of")
                return
            if rids:
                self._mark_dirty(rids)

    def _coverage_changes(self) -> set[str]:
        """The coverage tracker's share of :meth:`_fan_out_usability`."""
        out, self._usability_buffer = self._usability_buffer or set(), None
        return out

    def _open_gap(self, kind: str, start_ms: int, detail: dict[str, Any], *, track: bool = False) -> int | None:
        store, sid = self.obs_store, self.session_id
        if store is None or sid is None:
            return None
        try:
            gid = int(store.open_gap(sid, kind, int(start_ms), dict(detail)))
        except Exception:
            self._error(f"open a {kind} gap")
            return None
        self.gap_counts[kind] = self.gap_counts.get(kind, 0) + 1
        if track:
            self._gaps[kind] = gid
            self._gap_started[kind] = int(start_ms)
            self._gap_detail[kind] = dict(detail)
        return gid

    _startup_closed_ms: int | None = None

    def _startup_end_ms(self) -> int:
        """When the "startup" gap closed (wall ms; 0 before the feed started it)."""
        return self._startup_closed_ms if self._startup_closed_ms is not None else 0

    def _close_gap(self, kind: str, end_ms: int, extra: dict[str, Any] | None) -> None:
        if kind == "startup":
            self._startup_closed_ms = int(end_ms)
        gid = self._gaps.pop(kind, None)
        detail = self._gap_detail.pop(kind, {})
        self._gap_started.pop(kind, None)
        if gid is not None:
            self._close_gap_id(gid, end_ms, {**detail, **(extra or {})})

    def _close_gap_id(self, gid: int, end_ms: int, detail: dict[str, Any] | None = None) -> None:
        if self.obs_store is None:
            return
        try:
            self.obs_store.close_gap(gid, int(end_ms), detail)
        except Exception:
            self._error("close a gap")

    # ------------------------------------------------------------------ status
    def _observer_counters(self) -> dict[str, Any]:
        if self.observer is None:
            return {}
        try:
            return dict(self.observer.counters())
        except Exception:
            self._error("observer counters")
            return {}

    def _quick_skip_pct(self, counters: Mapping[str, Any]) -> float | None:
        """The share of evaluations the negRisk quick filter settled without the solver since the
        previous status (percent; None without evaluations)."""
        evals, skips = counters.get("evals"), counters.get("quick_skips")
        if not all(isinstance(v, int | float) and not isinstance(v, bool) for v in (evals, skips)):
            return None
        (evals0, skips0), self._quick_base = self._quick_base, (float(evals), float(skips))
        if evals < evals0:  # a new observer: its counters restarted
            evals0 = skips0 = 0.0
        done = evals - evals0
        return 100.0 * (skips - skips0) / done if done > 0 else None

    _BOOK_CHECKS = ("dirty_marks", "top_dirty_marks", "pending_set", "pending_cleared", "pending_snapshot",
                    "pending_expired")

    def _book_checks(self, feed_stats: Mapping[str, Any]) -> dict[str, float | None]:
        """The feed's book-check counts since the previous status: books marked dirty, and
        top-of-book checks that made a book pending, then confirmed by a later frame, replaced
        by a snapshot or not confirmed in time (None: the feed does not count them)."""
        out: dict[str, float | None] = {}
        base = self._book_check_base
        for key in self._BOOK_CHECKS:
            value = feed_stats.get(key)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                out[key] = value - base.get(key, 0.0) if value >= base.get(key, 0.0) else value
                base[key] = value
            else:
                out[key] = None
        return out

    # ------------------------------------------------------------------ load controller (apab.observe.controller)
    def _controller_wiring(self) -> Any:
        if not self.settings.observe.controller.enabled:
            return None
        from apab.observe.controller_wiring import ControllerWiring  # noqa: PLC0415

        return ControllerWiring(self)

    def _controller_jobs(self) -> dict[str, Callable[[], Awaitable[Any]]]:
        ctl = self._ctl
        if ctl is None:
            return {}
        jobs: dict[str, Callable[[], Awaitable[Any]]] = {
            "controller": functools.partial(self._periodic, "controller", ctl.cfg.period_s, ctl.period)}
        if ctl.cfg.backlog_sample_s > 0:  # the backlog between two periods (its median decides)
            jobs["backlog"] = functools.partial(self._periodic, "backlog", ctl.cfg.backlog_sample_s,
                                                ctl.sample_backlog)
        if ctl.sweep is not None:
            jobs["sweep"] = ctl.run_sweep
        return jobs

    def controller_status(self) -> dict[str, Any]:
        """The status file's ``controller`` section (level, signals, tracked / shed, shares, the
        last actions); ``{"enabled": false}`` without a controller."""
        return self._ctl.status() if self._ctl is not None else {"enabled": False}

    def status(self) -> dict[str, Any]:
        """Health and load of the observe runtime (rates since the previous status)."""
        feed_stats: dict[str, Any] = {}
        if self.feed is not None:
            try:
                feed_stats = dict(self.feed.stats())
            except Exception:
                self._error("feed stats")
        rates = self.load.interval(self._clock(), self._process_time(), feed_stats.get("frames"))
        book_checks = self._book_checks(feed_stats)
        counters = self._observer_counters()
        db_bytes = None
        if self.obs_store is not None:
            try:
                db_bytes = int(self.obs_store.size_bytes())
            except Exception:
                self._error("observation store size")
        # the last full minute (before the first one ends: the minute in progress)
        p50, p95, n = self.load.minute_lag if self.load.minute_lag[2] else self.load.current_lag()
        return {
            "mode": self.mode,
            "relationships": len(self.evaluators),
            "markets": self.markets_observed,
            "tokens": len(self.subscribed),
            "connections": feed_stats.get("connections"),
            "connected": feed_stats.get("connected"),
            **rates,
            "lag_p50_ms": None if p50 is None else p50 * 1000.0,
            "lag_p95_ms": None if p95 is None else p95 * 1000.0,
            "lag_samples": n,
            "quick_skip_pct": self._quick_skip_pct(counters),
            "book_checks": book_checks,  # since the previous status
            "windows_open": counters.get("windows_open"),
            "windows_today": counters.get("windows_today"),
            "vps_open": counters.get("vps_open"),
            "db_bytes": db_bytes,
            "markets_unchecked": sum(1 for v in self.market_checks.values() if v is None),
            "markets_excluded": len(self.market_problems),
            # nothing is dropped silently: relationships left out of the universe, rows dropped
            "relationships_skipped": sum(self.universe.skipped.values()) if self.universe is not None else 0,
            "rows_dropped": sum(v for k, v in counters.items()
                                if k.startswith("dropped") and isinstance(v, (int, float))),
            "gaps_open": sorted(self._gaps),
            "flush_ms": self.flush_s * 1000.0,
            "universe": self.universe.counts() if self.universe is not None else {},
            "observer": counters,
            "store": self._store_counters(),
            "feed": feed_stats,
            "feed_lagging": feed_stats.get("lagging"),  # connections whose books are unusable for lag
            "feed_mbit_s": feed_stats.get("mbit_s"),
            "eval_backlog": self.eval_backlog.stats(),  # relationships queued per evaluation pass (per minute)
            "eval_sched": self.eval_sched.as_dict(self._eval_slice_s),  # order / yielding (apab.observe.eval_sched)
            "stats": self.stats,
            **self._archive_status(),
        }

    def status_line(self) -> str:
        s = self.status()

        def num(value: Any, spec: str) -> str:
            return "-" if not isinstance(value, (int, float)) else format(value, spec)

        db = "-" if s["db_bytes"] is None else f"{s['db_bytes'] / 1e6:.1f}MB"
        archive = s["archive_state"]  # off / starting / on (MB per day at the current rate) / stopped / closed
        if archive == "on":
            archive = f"{num(s['archive_mb_per_day'], '.0f')}MB/day"
        if s["archive_drops"] is not None:
            archive += f" archive_drops={s['archive_drops']}"
        bc = s["book_checks"]
        return (
            f"[observe] rels={s['relationships']} markets={s['markets']} tokens={s['tokens']} "
            f"feed={s['connected'] if s['connected'] is not None else '?'}/"
            f"{s['connections'] if s['connections'] is not None else '?'} "
            f"frames/s={num(s['frames_per_s'], '.0f')} evals/s={num(s['evals_per_s'], '.1f')} "
            f"qskip={num(s['quick_skip_pct'], '.0f')}% "
            f"eval_ms={num(s['eval_ms'], '.2f')} lag_p95_ms={num(s['lag_p95_ms'], '.0f')} "
            f"cpu={num(s['cpu_pct'], '.0f')}% dirty_marks={num(bc['dirty_marks'], '.0f')} "
            f"pending={num(bc['pending_cleared'], '.0f')}/{num(bc['pending_expired'], '.0f')} "
            f"windows_open={num(s['windows_open'], '.0f')} "
            f"windows_today={num(s['windows_today'], '.0f')} vps_open={num(s['vps_open'], '.0f')} db={db} "
            f"flush_ms={num(s['flush_ms'], '.0f')} unchecked={s['markets_unchecked']} "
            f"excluded={s['markets_excluded']} skipped_rels={s['relationships_skipped']} "
            f"dropped={num(s['rows_dropped'], '.0f')} gaps_open={','.join(s['gaps_open']) or '-'} "
            f"archive={archive} lagging={num(s['feed_lagging'], '.0f')} mbit={num(s['feed_mbit_s'], '.1f')}"
        )


def _accepts_keyword(fn: Callable[..., Any], name: str) -> bool:
    """Whether ``fn`` takes the keyword argument ``name`` (False when it cannot be told)."""
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    return name in params or any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())


def _apab_version() -> str:
    from apab import __version__  # noqa: PLC0415

    return __version__


@functools.cache
def _git_commit() -> str | None:
    """The commit of the checkout this code runs from (with "+dirty" when files differ), None
    when it cannot be told (no git, not a checkout, an installed package). Never raises."""
    import subprocess  # noqa: PLC0415

    here = Path(__file__).resolve().parent
    try:
        head = subprocess.run(["git", "-C", str(here), "rev-parse", "HEAD"], capture_output=True, text=True,
                              timeout=5, check=False)
        if head.returncode != 0 or not head.stdout.strip():
            return None
        dirty = subprocess.run(["git", "-C", str(here), "status", "--porcelain", "--untracked-files=no"],
                               capture_output=True, text=True, timeout=5, check=False)
        return head.stdout.strip() + ("+dirty" if dirty.returncode == 0 and dirty.stdout.strip() else "")
    except (OSError, subprocess.SubprocessError):
        return None
