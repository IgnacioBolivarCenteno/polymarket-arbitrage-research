"""Asyncio orchestrator: market feed -> local books -> detector -> executor -> positions.

``Monitor.run`` wires every long-running piece together:

* ACTIVE relationships (plus the relationships of still-open positions, for exits) are loaded
  from the database into :class:`~apab.arb.detector.RelationshipEvaluator` objects; invalid
  ones are logged and skipped;
* their token ids are subscribed through the WebSocket :class:`~apab.polymarket.ws.MarketFeed`
  (or any object with the same ``run`` / ``set_assets`` / ``stats`` interface);
* every book change marks the relationships using that token dirty; a debounced loop
  re-evaluates them, maintains the opportunity windows in the database and hands gated
  opportunities to the :class:`~apab.execution.base.Executor` one at a time, respecting the
  per-relationship cooldown and the risk manager's budget;
* periodic jobs: REST ``/books`` resync (heals drift), relationship reload (new approvals),
  position review (early exits), resolution checks and a status log line.

Executions, exit reviews, resolution bookings and reloads are serialised by one execution
lock. An execution together with its database write, an exit review and a resolution booking
each run in a task of their own that cancelling the monitor cannot interrupt (a cancellation
between a fill and its database write would lose the fill). Shutdown - :meth:`Monitor.stop`, a
signal, ``duration_s``, a cancellation or a crashed task - is graceful: nothing new starts, the
other jobs stop, and work in flight gets ``drain_timeout_s`` to finish while the feed keeps the
books fresh (see :meth:`Monitor._drain`). One monitor trades a data directory at a time:
``Monitor.run`` holds an exclusive lock on ``<data_dir>/monitor.lock`` (:class:`MonitorLock`,
released by the kernel when its process ends, even on ``kill -9``), and a second one raises
:class:`MonitorAlreadyRunning` before touching anything.

Every execution that filled something is written to an append-only journal
(``<data_dir>/execution-journal.jsonl``, see :class:`~apab.storage.journal.ExecutionJournal`;
the position manager journals exits and resolution payouts there too) before the database, then
recorded from a worker thread with retries, so the event loop keeps running while another
process holds the SQLite write lock. An execution that cannot be recorded trips the kill switch,
and so do bookings journaled by an earlier run but never confirmed (a crash), at the next
start, until a human has reconciled them. When the kill-switch file itself cannot be written,
trading halts for the rest of the run instead (:attr:`Monitor.halted`, also set through the
position manager after an unknown order state or an unrecorded exit or payout, and through the
risk manager's ``halt_reason`` after an execution's hard stop) - the execution that hit it is
still booked in full. The monitor warns at start when that directory is not writable
(:func:`kill_switch_unwritable`) or the journal file cannot be appended to
(:func:`journal_unwritable`); a booking whose write-ahead line could not be written is completed,
then stops trading (kill switch, else a halt). While trading is halted or the kill switch
exists, resolution payouts are not booked either (the stored holdings may be wrong until a human
has reconciled them); they are booked again as soon as it is cleared. While the kill switch exists
a position resolved below its guaranteed payout still suspends its relationship and is added to
the kill switch. Before every entry the relationship's status is read from the database again,
so a suspension or rejection made by another process stops its entries at once.
Opportunity-window bookkeeping is not critical: it gives up quickly, and pauses, while the
database is busy.

A market the feed reports resolved stays closed for this run (reloads rebuild the markets from
the database) and is marked closed in the database, where catalog syncs never reopen it. REST
snapshots heal books but never make them fresh: only the WebSocket feed vouches for liveness,
and a book whose connection dropped waits for the feed's own snapshot of it.

Every (re)load first refreshes the clarifications of the ACTIVE relationships' markets
(:meth:`Monitor.refresh_member_clarifications`: a market whose refresh failed has unknown rules,
so its relationships are not entered), then runs
:func:`apab.discovery.pipeline.check_rules_changes` (relationships
whose markets' rules changed are suspended before anything is loaded; when that cannot be
saved, the read-only :func:`apab.discovery.pipeline.rules_changes` keeps them out of trading in
memory - it fails closed), and
cross-checks every watched tradeable market with the CLOB
(:func:`apab.polymarket.reconcile.reconcile_markets`):
token ids, YES/NO labels, negRisk flag and fee schedule (merged into the market, so the
detector and executor price fees at least as high as either source says). A market without a
usable, matching CLOB record is not traded (in memory only; the catalog is untouched) and is
listed in :meth:`Monitor.status`. Records are kept in a :class:`MarketInfoCache` and re-applied
at every reload; a (re)load waits at most ``RECONCILE_WAIT_S`` for missing ones, so a large
watch list never holds up the feed - the rest are fetched in the background and trigger a
reload when they arrive.

Trading is simulated: orders go through :class:`~apab.execution.paper.PaperGateway`, which
fills them against the local books after a latency (``execution.mode`` is always ``"paper"``).
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import sqlite3
import statistics
import tempfile
import time
import uuid
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from typing import Any

from apab.arb.detector import Evaluation, RelationshipEvaluator
from apab.config import Settings
from apab.discovery.catalog import refresh_clarifications
from apab.discovery.pipeline import RulesCheckNotSaved, check_rules_changes, rules_changes
from apab.execution.base import ExecutionContext, Executor, OrderGateway
from apab.execution.paper import PaperGateway
from apab.execution.positions import PositionManager, is_realised_part
from apab.execution.risk import RiskManager
from apab.models import (
    ExecutionResult,
    Market,
    Opportunity,
    Position,
    PositionStatus,
    Relationship,
    RelationshipKind,
    RelationshipStatus,
)

# The observation runtime and its helpers live in apab.observe.runtime, the shared trading-free
# runtime in apab.runtime.core; both are re-exported here so that existing imports keep working
# (the reverse never holds: neither imports this module or apab.execution).
from apab.observe.runtime import (  # noqa: F401 - re-exported
    FEED_STARTUP_GRACE_S,
    GB,
    LAG_SAMPLES_MAX,
    LOAD_WINDOW_S,
    OBSERVE_DB_FILENAME,
    OBSERVE_TICK_S,
    OVERLOAD_LAG_S,
    RESYNC_RATE_SHARE,
    SLEEP_GAP_S,
    LoadMeter,
    ObserveRuntime,
    PersistentMarketInfoCache,
    _accepts_keyword,
    _apab_version,
    _default_observer_factory,
    _default_store_factory,
    _num,
    _percentile,
    _Prepared,
    apply_observed_market_infos,
    market_info_from_dict,
    market_info_to_dict,
    observe_db_path,
)
from apab.polymarket.books import OrderBookStore
from apab.polymarket.reconcile import (  # noqa: F401 - re-exported
    DEFAULT_CONCURRENCY,
    MarketInfoResult,
    apply_market_infos,
    reconcile_markets,
)
from apab.runtime.core import (  # noqa: F401 - re-exported
    DEBOUNCE_S,
    DRAIN_CANCEL_GRACE_S,
    DRAIN_TIMEOUT_S,
    MARKET_INFO_MAX_AGE_S,
    MARKET_INFO_RETRY_S,
    MARKET_INFO_TTL_S,
    MONITOR_LOCK_FILENAME,
    RECONCILE_WAIT_S,
    RELOAD_INTERVAL_S,
    RESOLUTION_INTERVAL_S,
    STATUS_INTERVAL_S,
    WINDOW_RECHECK_S,
    BookSource,
    Feed,
    FeedFactory,
    MarketInfoCache,
    MonitorAlreadyRunning,
    MonitorLock,
    MonitorStats,
    RuntimeCore,
    SleepFn,
    T,
    _levels_key,
    apply_rest_book,
    default_feed_factory,
    fcntl,
    is_network_error,
    load_evaluators,
    summarize_mapping,
)
from apab.runtime.resolution import resolved_prices  # noqa: F401 - re-exported
from apab.storage.db import Database, utc_now_iso
from apab.storage.journal import (
    CRITICAL_BUSY_MS,
    DB_RETRY_DELAYS_S,
    EXECUTION_JOURNAL_FILENAME,
    ExecutionJournal,
    write_with_retries,
)

log = logging.getLogger(__name__)

# Recording an execution: CRITICAL_BUSY_MS per attempt, DB_RETRY_DELAYS_S between attempts (from
# apab.storage.journal, re-bound here so they can be tuned per module).
# Non-critical writes (opportunity windows, closing a resolved market) give up after
# BOOKKEEPING_BUSY_MS and are then skipped for BOOKKEEPING_PAUSE_S: a locked database must not
# stall the event loop (no WebSocket reads, no PINGs) or stop the monitor.
BOOKKEEPING_BUSY_MS = 200
BOOKKEEPING_PAUSE_S = 10.0


def kill_switch_unwritable(settings: Settings) -> str | None:
    """Why the kill-switch file could not be written now (None: it can).

    APAB writes it itself to stop trading after an unknown order state, a hard loss stop or a
    booking the database did not take, and the execution journal lives next to it; without it a
    hard stop only halts the running process, and a restart forgets it. The directory is probed
    the way such a write would use it: created if missing, then a scratch file is written and
    deleted next to the kill switch (the kill-switch file itself is never touched)."""
    directory = settings.kill_switch_path.parent
    shown = directory.absolute()  # relative on built-in defaults (no config file)
    try:
        if directory.exists() and not directory.is_dir():
            return f"{shown} is not a directory"
        directory.mkdir(parents=True, exist_ok=True)
        fd, probe = tempfile.mkstemp(prefix=".apab-write-check-", dir=directory)
        try:
            os.write(fd, b"apab: kill-switch directory write check\n")
        finally:
            os.close(fd)
            os.unlink(probe)
    except OSError as exc:
        return f"{shown} is not writable ({type(exc).__name__}: {exc})"
    return None


def journal_unwritable(settings: Settings) -> str | None:
    """Why the existing execution journal (``<data_dir>/execution-journal.jsonl``) cannot be
    appended to now (None: it can, or it does not exist yet - then :func:`kill_switch_unwritable`
    decides, it probes the same directory). A booking whose write-ahead line cannot be written
    stops trading, so the monitor warns at start while this says why."""
    return ExecutionJournal(settings.data_path / EXECUTION_JOURNAL_FILENAME).unappendable()


# ------------------------------------------------------------------------------------- journal


@dataclass
class _Recording:
    """An execution result on its way into the database. Steps already done are skipped when a
    write is retried, so nothing is booked twice."""

    rid: str
    opp: Opportunity
    result: ExecutionResult
    window_id: int | None
    started: str
    key: str | None = None  # journal key (None: nothing filled, not journaled)
    execution_id: int | None = None
    risk_done: bool = False
    position_tried: bool = False
    position_done: bool = False
    position: Position | None = None
    # the risk manager could not write the kill switch for this execution's hard stop (the booking
    # completes all the same; trading halts once it is recorded)
    kill_switch_error: str | None = None
    # its write-ahead journal line could not be written (the booking completes all the same;
    # trading stops once it is recorded)
    journal_error: str | None = None


class _PrefetchedGamma:
    """Answers ``get_markets(condition_ids=...)`` from markets fetched earlier (so the booking
    under the execution lock never waits for the network); any other query - or a condition id
    that was not prefetched - goes to the real client."""

    def __init__(self, gamma: Any, condition_ids: Collection[str], raw_markets: Iterable[Any]):
        self._gamma = gamma
        self._known = set(condition_ids)
        self._raw = [r for r in raw_markets if isinstance(r, Mapping)]

    async def get_markets(self, *, condition_ids: Sequence[str] = (), **filters: Any) -> list[dict]:
        wanted = set(condition_ids)
        if not filters and not wanted:
            return []
        if filters or not wanted <= self._known:
            return await self._gamma.get_markets(condition_ids=condition_ids, **filters)
        return [dict(r) for r in self._raw if r.get("conditionId") in wanted]


class _ShortWrites:
    """The monitor's database as :func:`~apab.discovery.catalog.refresh_clarifications` sees it:
    storing a market's clarifications gives up after ``BOOKKEEPING_BUSY_MS`` while another
    connection holds the write lock (the refresh then lists that market as failed: fail closed),
    so a busy database never stalls the event loop. Everything else is the database itself."""

    def __init__(self, db: Database):
        self._db = db

    def __getattr__(self, name: str) -> Any:
        return getattr(self._db, name)

    def set_market_clarifications(self, condition_id: str, clarifications: Sequence[str]) -> bool:
        with self._db.busy_timeout(BOOKKEEPING_BUSY_MS):  # no await inside: the block is synchronous
            return self._db.set_market_clarifications(condition_id, clarifications)



# ------------------------------------------------------------------------------------- monitor


class Monitor(RuntimeCore):
    """Long-running orchestrator. See the module docstring."""

    def __init__(
        self,
        settings: Settings,
        db: Database,
        *,
        gamma: Any,
        clob: Any,
        feed_factory: FeedFactory | None = None,
        gateway: OrderGateway | None = None,
        store: OrderBookStore | None = None,
        risk: RiskManager | None = None,
        positions: PositionManager | None = None,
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
        reconcile_wait_s: float = RECONCILE_WAIT_S,
    ):
        super().__init__(settings, db, gamma=gamma, clob=clob, feed_factory=feed_factory, store=store,
                         clock=clock, wall_ms=wall_ms, sleep=sleep, debounce_s=debounce_s,
                         reload_interval_s=reload_interval_s, resolution_interval_s=resolution_interval_s,
                         status_interval_s=status_interval_s, window_recheck_s=window_recheck_s,
                         install_signal_handlers=install_signal_handlers, drain_timeout_s=drain_timeout_s)
        self._gateway_arg = gateway
        self.gateway: OrderGateway | None = None
        self.executor: Executor | None = None
        self._init_trading(risk, positions)
        self.reconcile_wait_s = max(0.0, float(reconcile_wait_s))
        # ACTIVE relationships not traded because their rules changed but the suspension could not
        # be saved yet (see _check_rules), or because the clarifications of one of their markets
        # could not be refreshed (their rules are unknown, see refresh_member_clarifications)
        self.rules_excluded: set[str] = set()
        # condition id -> why the last (re)load could not refresh its clarifications
        self.clarifications_failed: dict[str, str] = {}
        self.trading_ids: set[str] = set()  # ACTIVE relationships (entries allowed)
        self._windows: dict[str, int] = {}  # relationship id -> open opportunity window id
        self._unclosed_windows: dict[int, tuple[str, str | None]] = {}  # closes a busy DB has not taken
        self._bookkeeping_paused_until: float | None = None
        self._last_exec: dict[str, float] = {}
        self._last_reason: dict[str, str] = {}
        self._exec_lock = asyncio.Lock()
        # Trading stopped for this run because the kill switch could not be written (see halted).
        self._halted: str | None = None
        # Why resolution payouts are not booked right now (halted / kill switch), logged once.
        self._resolutions_paused: str | None = None
        self._journal_failures_seen = 0  # the journal's pending_failures already acted on

    def _init_trading(self, risk: RiskManager | None, positions: PositionManager | None) -> None:
        """The trading parts: execution journal, risk manager and position manager
        (:class:`ObserveRuntime` builds none of them)."""
        self.journal = ExecutionJournal(self.settings.data_path / EXECUTION_JOURNAL_FILENAME)
        self.risk = risk or RiskManager(self.settings, self.db, self.mode)
        self.positions = positions or PositionManager(self.db, self.settings, self.mode, journal=self.journal)

    # ------------------------------------------------------------------ lifecycle
    @property
    def halted(self) -> str | None:
        """Why all trading (entries, exits, recovery, resolution bookings) is stopped for the rest
        of this run, or None: the kill switch had to be tripped - by the monitor, by the position
        manager (an unknown order state or an unrecorded booking during an exit review or a
        resolution) or by the risk manager (an execution's hard stop: ``halt_reason``) - but its
        file could not be written."""
        return (self._halted or getattr(self.positions, "halted", None)
                or getattr(self.risk, "halt_reason", None))

    async def _run(self, duration_s: float | None) -> None:
        """:meth:`run` once the single-instance lock is held."""
        self._check_journal()
        await self._setup_gateway()
        self._close_stale_windows()
        try:
            await self.refresh_market_info()  # bounded: the rest continues in the background
            await self.refresh_member_clarifications()  # before the rules check of the first load
            if self.halted is None:  # before the first exit review; nothing trades while halted
                await self.positions.learn_resolutions(self.gamma)  # never raises
                self._close_learned_resolutions()  # before the first load: no entry on a resolved market
            tokens = self.load_relationships()
            self.feed = self._feed_factory(self.store, self._on_feed_event)
            await self.feed.set_assets(self._subscription_order(tokens))
        except BaseException:
            await self._cancel_market_info()
            raise
        self.subscribed = set(tokens)
        self._mark_dirty(self.trading_ids)
        log.info("monitor started (%s mode): %d relationships, %d tokens, %d market(s) not traded (CLOB check)",
                 self.mode, len(self.trading_ids), len(tokens), len(self.market_problems))

        jobs: dict[str, Awaitable[Any]] = {
            "feed": self.feed.run(),
            "evaluate": self._eval_loop(),
            "resync": self._periodic("resync", self.settings.polymarket.rest_resync_interval_s, self.resync_books),
            "reload": self._reload_loop(),
            "review": self._periodic("review", self.settings.execution.position_check_interval_s,
                                     self.review_positions),
            "resolutions": self._resolution_loop(),
            "status": self._periodic("status", self.status_interval_s, self._log_status),
            "windows": self._periodic("windows", self.window_recheck_s, self._recheck_windows),
        }
        await self._run_jobs(jobs, duration_s)

    async def _setup_gateway(self) -> None:
        unwritable = kill_switch_unwritable(self.settings)
        if unwritable is not None:
            log.warning("the kill switch cannot be written (%s): a hard stop only halts this run, and the"
                        " execution journal cannot be written either - the first booking halts trading",
                        unwritable)
        unappendable = self.journal.unappendable()
        if unappendable is not None:
            log.warning("%s: the first booking without its write-ahead line stops trading (kill switch)",
                        unappendable)
        self.gateway = self._gateway_arg or PaperGateway(
            self.store,
            self.markets_by_token,
            self.settings.execution.paper_latency_ms,
            sleep=self._sleep,
            min_buy_notional=self.settings.strategy.min_buy_notional_usd,
            db=self.db,  # what earlier runs took stays taken across restarts
        )
        self.executor = Executor(self.gateway, self.mode)

    async def _shutdown(self) -> None:
        for h in self._timers:
            h.cancel()
        self._timers.clear()
        for rid in list(self._windows):
            self._close_window(rid, "closed", "monitor stopped", force=True)
        self._flush_window_closes(force=True)
        aclose = getattr(self.gateway, "aclose", None)
        if aclose is not None and self.gateway is not self._gateway_arg:
            try:
                await aclose()
            except Exception:
                log.exception("closing the order gateway failed")
        log.info("monitor stopped. %s", self.status_line())

    def _check_journal(self) -> None:
        """Trip the kill switch while the journal holds bookings of this mode (executions, exits,
        resolution payouts) that an earlier run may never have written to the database (see
        :class:`~apab.storage.journal.ExecutionJournal`)."""
        try:
            missing = self.journal.unconfirmed(self.mode)
        except OSError as exc:
            missing = [{"key": f"journal unreadable: {exc}"}]
        if not missing:
            return
        keys = ", ".join(f"{m.get('kind', 'execution')} {m['key']}" if m.get("key") else f"line {m.get('line')}"
                         for m in missing[:5])
        reason = (
            f"{len(missing)} booking(s) in {self.journal.path} are not confirmed in the database ({keys}"
            f"{', ...' if len(missing) > 5 else ''}): reconcile them, then append "
            '{"event": "reconciled", "key": ...} for each (or move the journal away)'
        )
        log.critical("%s", reason)
        self._trip_kill_switch(reason)

    def _trip_kill_switch(self, reason: str) -> None:
        """Stop trading until a human has looked: the kill-switch file or, when it cannot be
        written, a halt for the rest of this run (no entries, no exits). Never raises."""
        try:
            self.risk.trip_kill_switch(reason)
        except Exception:
            log.exception("could not write the kill switch; trading halted for this run: %s", reason)
            self._halted = self._halted or reason

    # ------------------------------------------------------------------ relationships
    def _watched_relationships(self, exclude: Collection[str] = ()) -> tuple[list[Relationship], set[str]]:
        """(ACTIVE relationships not in ``exclude`` plus those of this mode's open positions - for
        exits -, the ids of the ACTIVE relationships not in ``exclude``: the ones that may be entered)."""
        active = [r for r in self.db.list_relationships(status=RelationshipStatus.ACTIVE) if r.id not in exclude]
        active_ids = {r.id for r in active}
        held = {p.relationship_id for p in self.db.list_positions(mode=self.mode, status=PositionStatus.OPEN)}
        extra = [r for r in (self.db.get_relationship(i) for i in sorted(held - active_ids)) if r is not None]
        return [*active, *extra], active_ids

    def _load_markets(self, rels: Iterable[Relationship]) -> dict[str, Market]:
        """The markets of ``rels`` from the database, one shared object per condition id, with the
        markets the feed reported resolved closed (the database may not know yet)."""
        markets = self.db.get_markets({rm.condition_id for r in rels for rm in r.markets})
        for cid in self._resolved & set(markets):
            markets[cid].closed = True
        return markets

    def _check_rules(self) -> set[str]:
        """Suspend relationships whose markets' rules changed (``check_rules_changes``) before
        they are loaded; returns the ids that must not be entered although the database may
        still list them ACTIVE (empty when the check was saved).

        Fails closed. The check gives up quickly while another process holds the database write
        lock (``BOOKKEEPING_BUSY_MS``); then, or when it fails otherwise, the read-only
        :func:`~apab.discovery.pipeline.rules_changes` says what it would suspend, and those
        relationships are kept out of trading by this (re)load - every relationship it covers (all
        but negRisk partitions) if even that fails. The next (re)load tries to save the
        suspensions again (every catalog sync also runs it). Both enumerate negRisk worlds within
        ``strategy.max_states``, as discovery does."""
        max_states = self.settings.strategy.max_states
        try:
            ok, suspended = self._bookkeeping("check relationships for rules changes", check_rules_changes,
                                              self.db, max_states, force=True)
        except RulesCheckNotSaved as exc:  # some rows kept changing: those are not suspended
            log.error("%s", exc)
            self.stats.rules_suspended += len(exc.suspended)
            ok, suspended = False, None
        except Exception:
            log.exception("checking relationships for rules changes failed")
            ok, suspended = False, None
        if ok:
            if suspended:
                self.stats.rules_suspended += len(suspended)
                log.warning("suspended %d relationship(s) whose markets' rules changed (not traded until"
                            " re-verified or resumed): %s", len(suspended), ", ".join(suspended))
            return set()
        self.stats.rules_check_failures += 1
        try:
            changes = rules_changes(self.db, max_states)  # reads only: answers while another process holds the write lock
            active = {r.id for r in self.db.list_relationships(status=RelationshipStatus.ACTIVE)}
            excluded = set(changes) & active  # the others are not traded anyway
            shown = "; ".join(f"{rid} ({note})" for rid, note in sorted(changes.items()) if rid in excluded)
            which = "whose markets' rules changed"
        except Exception:
            log.exception("the read-only rules check failed too")
            excluded = {r.id for r in self.db.list_relationships(status=RelationshipStatus.ACTIVE)
                        if r.kind is not RelationshipKind.NEGRISK_PARTITION}
            shown = ", ".join(sorted(excluded))
            which = "covered by the rules check"
        if excluded:
            log.error("rules check NOT SAVED: %d relationship(s) %s are not traded until it is (it is retried at"
                      " every reload): %s", len(excluded), which, shown)
        return excluded

    async def refresh_member_clarifications(self) -> None:
        """Fetch the clarifications Polymarket published for the markets of every ACTIVE
        relationship the rules check covers (all but negRisk partitions) and store those that
        changed (:func:`~apab.discovery.catalog.refresh_clarifications`: one Gamma request per
        market), so the rules check of the (re)load that follows suspends a relationship whose
        market got a clarification after the last catalog sync. Runs before every (re)load,
        outside the execution lock; storing gives up after ``BOOKKEEPING_BUSY_MS`` while another
        connection holds the database write lock.

        Fails closed: a market whose clarifications could not be fetched or stored has unknown
        rules - not unchanged ones - so the (re)load keeps every relationship using it out of
        trading (:attr:`clarifications_failed`, :meth:`_unclarified`) until a refresh succeeds. A
        Gamma source that cannot fetch clarifications (a test fake) is not asked."""
        if not callable(getattr(self.gamma, "get_clarifications", None)):
            self.clarifications_failed = {}
            return
        ids = sorted({rm.condition_id for r in self.db.list_relationships(status=RelationshipStatus.ACTIVE)
                      if r.kind is not RelationshipKind.NEGRISK_PARTITION for rm in r.markets if rm.condition_id})
        try:
            failed = dict((await refresh_clarifications(_ShortWrites(self.db), self.gamma, ids)).failed) if ids else {}
        except Exception as exc:  # unknown for every market
            log.exception("refreshing the clarifications of the relationships' markets failed")
            failed = {cid: f"{type(exc).__name__}: {exc}"[:300] for cid in ids}
        if failed:
            self.stats.clarification_failures += len(failed)
            shown = "; ".join(f"{cid}: {why}" for cid, why in sorted(failed.items())[:5])
            log.warning("the clarifications of %d market(s) could not be refreshed - their rules may have changed"
                        " unseen, so the relationships using them are not entered until a refresh succeeds: %s%s",
                        len(failed), shown, "; ..." if len(failed) > 5 else "")
        self.clarifications_failed = failed

    def _unclarified(self) -> set[str]:
        """The ACTIVE relationships (not negRisk partitions) with a market whose clarifications
        could not be refreshed (:meth:`refresh_member_clarifications`): not entered by this (re)load."""
        failed = self.clarifications_failed
        if not failed:
            return set()
        out = {r.id for r in self.db.list_relationships(status=RelationshipStatus.ACTIVE)
               if r.kind is not RelationshipKind.NEGRISK_PARTITION and any(rm.condition_id in failed for rm in r.markets)}
        if out:
            log.warning("%d relationship(s) not entered until the clarifications of their markets can be refreshed: %s",
                        len(out), ", ".join(sorted(out)))
        return out

    def load_relationships(self) -> set[str]:
        """(Re)build evaluators; returns every token id that must be subscribed.

        Relationships whose rules changed are suspended first - or, while that cannot be saved,
        kept out of trading in memory (:attr:`rules_excluded`, see :meth:`_check_rules`), like
        those with a market whose clarifications could not be refreshed (:meth:`_unclarified`). Every
        tradeable market is then cross-checked with the CLOB records fetched so far
        (:meth:`refresh_market_info` fetches them): fee schedules are merged in, and a market
        without a usable, matching record is not traded (``Market.accepting_orders`` is cleared
        on the in-memory copy only) and is listed in :attr:`market_problems`. Markets the feed
        reported resolved stay closed."""
        excluded = self._check_rules() | self._unclarified()
        rels, active_ids = self._watched_relationships(exclude=excluded)
        self.rules_excluded = excluded
        markets = self._load_markets(rels)
        self._apply_market_info(markets)
        evaluators, invalid = load_evaluators(self.db, self.settings, rels, closed_markets=self._resolved,
                                              markets=markets)
        self.stats.invalid_relationships = len(invalid)
        self.invalid = invalid
        self.evaluators = evaluators
        self.trading_ids = {rid for rid in active_ids if rid in evaluators}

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
        self._save_resolved()
        for rid in [r for r in self._windows if r not in self.trading_ids]:
            self._close_window(rid, "closed", "relationship no longer active")
        return set(token_rels)

    async def reload(self) -> None:
        """Reload relationships (picks up new approvals / suspensions / rules changes) and
        resubscribe. CLOB records (bounded, see :meth:`refresh_market_info`) and clarifications
        (:meth:`refresh_member_clarifications`) are refreshed first, without the lock; the
        reload itself runs under the execution lock: the
        markets and books of a basket being executed or exited are never dropped halfway."""
        if self._draining:
            return
        await self.refresh_market_info()
        await self.refresh_member_clarifications()
        async with self._exec_lock:
            if self._draining:
                return
            tokens = self.load_relationships()
            if self.feed is not None and tokens != self.subscribed:
                await self.feed.set_assets(self._subscription_order(tokens))
            self.subscribed = tokens
        self.stats.reloads += 1
        self._mark_dirty(self.trading_ids)

    # ------------------------------------------------------------------ CLOB cross-check
    def _markets_to_check(self) -> dict[str, Market]:
        """Tradeable markets of the watched relationships (closed / resolved ones need no check)."""
        rels, _ = self._watched_relationships()
        return {cid: m for cid, m in self._load_markets(rels).items() if m.tradeable}

    async def refresh_market_info(self, *, wait_s: float | None = None) -> None:
        """Fetch the CLOB record of every watched tradeable market that has none younger than
        ``MARKET_INFO_TTL_S`` (``reconcile_markets`` through :attr:`market_info`).
        :meth:`load_relationships` applies the records and logs the markets that must not be
        traded.

        Waits at most ``wait_s`` seconds (default ``reconcile_wait_s``; ``math.inf``: until
        done). A fetch still running then goes on in the background and wakes the reload job
        when it has new answers, so the markets it checks are traded without waiting for the
        next periodic reload; until then they are not. Only one refresh runs at a time."""
        limit = self.reconcile_wait_s if wait_s is None else max(0.0, float(wait_s))
        task = self._market_info_task
        if task is None or task.done():
            markets = self._markets_to_check()
            due = self.market_info.due(markets)
            if not due:
                return
            task = asyncio.create_task(self._fetch_market_info([markets[c] for c in due]),
                                       name="apab-monitor-clob-check")
            task.add_done_callback(self._market_info_done)
            self._market_info_task = task
        done, _ = await asyncio.wait({task}, timeout=None if math.isinf(limit) else limit)
        if not done:
            log.warning("CLOB check of the watched markets still running after %.1fs: markets not checked yet are"
                        " not traded until it finishes (in the background)", limit)
            task.add_done_callback(self._wake_reload_if_answered)

    async def _fetch_market_info(self, markets: list[Market]) -> int:
        """Fetch (and cache) the CLOB records of ``markets``; returns how many answers arrived."""
        answers, failures = self.market_info.answers, self.market_info.failures
        # Problems are logged when they change, by _apply_market_info at the next (re)load.
        await reconcile_markets(self.market_info, markets, log_problems=False)
        self.stats.market_info_errors += self.market_info.failures - failures
        return self.market_info.answers - answers

    def _apply_market_info(self, markets: Mapping[str, Market]) -> None:
        """Cross-check freshly loaded ``markets`` with the cached CLOB records: fee schedules are
        merged in place, and every tradeable market without a usable, matching record stops
        being tradeable in memory (never saved: the catalog stays as Gamma reported it)."""
        tradeable = {cid: m for cid, m in markets.items() if m.tradeable}
        problems = apply_market_infos(tradeable, self.market_info.snapshot())
        for cid in problems:
            markets[cid].accepting_orders = False
        new = {cid: why for cid, why in problems.items() if self.market_problems.get(cid) != why}
        cleared = sorted(set(self.market_problems) - set(problems))
        if new:
            shown = "; ".join(f"{cid}: {why}" for cid, why in sorted(new.items())[:10])
            log.warning("%d market(s) not traded after the CLOB check: %s%s", len(new), shown,
                        "; ..." if len(new) > 10 else "")
        if cleared:
            log.info("%d market(s) passed the CLOB check and may be traded again: %s", len(cleared),
                     ", ".join(cleared[:10]) + (", ..." if len(cleared) > 10 else ""))
        self.market_problems = problems

    # ------------------------------------------------------------------ book events
    def _mark_dirty(self, rel_ids: Iterable[str]) -> None:
        added = False
        for rid in rel_ids:
            if rid in self.trading_ids or rid in self._windows:
                self._dirty.add(rid)
                added = True
        if added:
            self._wake.set()

    def _close_learned_resolutions(self) -> None:
        """Close every market Gamma reported resolved (``PositionManager.resolved_markets``: learned
        at start, by the prefetch and by the resolution check) the way the feed's ``market_resolved``
        closes one (:meth:`_stop_trading_market`): the feed may have missed it, and the store's last
        book of a resolved market is stale - no entry, nor its recovery, may use it. Never raises."""
        try:
            for cid in sorted(self.positions.resolved_markets - self._resolved):
                self._stop_trading_market(cid, [])
        except Exception:
            log.exception("could not close the markets Gamma reported resolved")

    def _save_resolved(self) -> None:
        """Mark the markets the feed reported resolved closed in the database (retried at every
        reload while the database is busy)."""
        for cid in sorted(self._unsaved_resolved):
            ok, _ = self._bookkeeping("mark a resolved market closed", self.db.mark_market_closed, cid)
            if not ok:
                return
            self._unsaved_resolved.discard(cid)

    # ------------------------------------------------------------------ evaluation
    def evaluate(self, rid: str, budget: float) -> Evaluation | None:
        """Evaluate one relationship now (None if it is not loaded or evaluation failed)."""
        ev = self.evaluators.get(rid)
        if ev is None:
            return None
        view = getattr(self.gateway, "view", None)
        try:
            res = ev.evaluate(self.store, budget=budget, now_mono=self._clock(), now_ms=self._wall_ms(),
                              book_view=view)
        except Exception:
            self.stats.eval_errors += 1
            log.exception("evaluation of relationship %s failed", rid)
            return None
        self.stats.evaluations += 1
        self.stats.reasons[res.reason] = self.stats.reasons.get(res.reason, 0) + 1
        self._last_reason[rid] = res.reason
        return res

    async def process_relationship(self, rid: str) -> None:
        """Evaluate ``rid``, maintain its opportunity window and execute when allowed."""
        if rid not in self.trading_ids:
            self._close_window(rid, "closed", "relationship no longer active")
            return
        ev = self.evaluators.get(rid)
        decision = self.risk.entry_budget()
        # Without risk approval we still measure opportunities (sized at the per-trade limit).
        budget = decision.max_budget if decision.ok else self.settings.risk.max_cost_per_trade_usd
        res = self.evaluate(rid, budget)
        if res is None:
            return
        if res.opportunity is None:
            self._close_window(rid, "closed", res.reason)
            return
        opp = res.opportunity
        self.stats.opportunities += 1
        window_id = self._record_window(opp)
        if not decision.ok:
            self.stats.risk_refusals += 1
            log.debug("not executing %s: %s", rid, decision.reason)
            return
        await self._maybe_execute(rid, opp, window_id, ev)

    async def _maybe_execute(self, rid: str, opp: Opportunity, window_id: int | None,
                             ev: RelationshipEvaluator | None = None) -> None:
        """Execute ``opp`` unless the cooldown, the risk manager or a shutdown says no. ``ev`` is
        the evaluator that found it: if a reload replaced it meanwhile, nothing is sent."""
        if self._draining or self.halted:
            return
        cooldown = self.settings.strategy.relationship_cooldown_s
        last = self._last_exec.get(rid)
        now = self._clock()
        if last is not None and now - last < cooldown:
            self.stats.cooldown_skips += 1
            self._recheck_later(rid, cooldown - (now - last))
            return
        result = await self._run_critical(self._execute_locked(rid, opp, window_id, ev), f"execute-{rid}")
        if result is not None:
            self._mark_dirty([rid])

    async def _execute_locked(self, rid: str, opp: Opportunity, window_id: int | None,
                              ev: RelationshipEvaluator | None) -> ExecutionResult | None:
        """Risk check, execution and recording of ``opp`` under the execution lock (shielded, see
        :meth:`_run_critical`). None when nothing was sent."""
        assert self.executor is not None
        async with self._exec_lock:
            if self._draining or self.halted:
                return None
            current = self.evaluators.get(rid)
            if current is None or rid not in self.trading_ids or (ev is not None and current is not ev):
                self._mark_dirty([rid])  # reloaded meanwhile (suspended, retired or rebuilt)
                return None
            if not self._still_active(rid):
                return None
            check = self.risk.check_entry(opp)
            if not check.ok:
                self.stats.risk_refusals += 1
                log.info("risk refused opportunity on %s: %s", rid, check.reason)
                return None
            self._last_exec[rid] = self._clock()
            ctx = ExecutionContext(
                relationship=current.rel, space=current.space, markets=current.markets, store=self.store,
                settings=self.settings, budget=check.max_budget,
            )
            started = utc_now_iso()
            log.info("executing %s: cost %.4f, guaranteed %.4f (+%.4f), %s",
                     rid, opp.total_cost, opp.guaranteed_payout, opp.guaranteed_profit, opp.settlement)
            try:
                result = await self.executor.execute(opp, ctx)
            except asyncio.CancelledError:
                # Only when the shutdown stopped waiting for it: record what it filled first.
                self._record_interrupted(rid, opp, window_id, started)
                raise
            except Exception:
                self.stats.execution_errors += 1
                log.exception("executor raised for %s", rid)
                return None
            self.stats.executions += 1
            await self._record(_Recording(rid, opp, result, window_id, started))
            if result.fills:
                self._close_window(rid, "executed", str(result.status))
            return result

    def _still_active(self, rid: str) -> bool:
        """Read ``rid``'s status from the database right before an entry (one primary-key read,
        giving up after ``BOOKKEEPING_BUSY_MS``): a suspension or rejection made by another
        process since the last (re)load - ``apab rel suspend|reject``, the rules check of a catalog
        sync or a discovery run - stops entries at once instead of at the next reload. A status
        that is no longer ACTIVE drops ``rid`` from trading and wakes the reload (open positions
        keep their exits); one that cannot be read refuses this entry only (fail closed).
        Approvals and resumes are still picked up by the next reload."""
        try:
            with self.db.busy_timeout(BOOKKEEPING_BUSY_MS):
                rel = self.db.get_relationship(rid)
        except Exception as exc:
            log.warning("not entering %s: its status could not be read (%s: %s)", rid, type(exc).__name__, exc)
            return False
        status = None if rel is None else rel.status
        if status is RelationshipStatus.ACTIVE:
            return True
        shown = "deleted" if status is None else str(status)
        log.warning("not entering %s: its status is now %s (changed since the last reload)", rid, shown)
        self.stats.status_changes += 1
        self.trading_ids.discard(rid)
        self._close_window(rid, "closed", f"status {shown}")
        self._reload_wake.set()
        return False

    def _recheck_later(self, rid: str, delay_s: float) -> None:
        loop = asyncio.get_running_loop()
        handle: asyncio.TimerHandle | None = None

        def fire() -> None:
            if handle is not None:
                self._timers.discard(handle)
            self._mark_dirty([rid])

        handle = loop.call_later(max(0.0, delay_s), fire)
        self._timers.add(handle)

    # ------------------------------------------------------------------ recording executions
    async def _record(self, rec: _Recording) -> bool:
        """Journal ``rec`` (write-ahead), then record it in the database from a worker thread -
        the event loop keeps running - retrying while another connection holds the write lock.
        False when it could not be recorded (see :meth:`_record_failed`)."""
        self._journal_pending(rec)
        try:
            await write_with_retries(self.db, self._record_steps, rec, what=f"recording the execution on {rec.rid}",
                                     busy_ms=CRITICAL_BUSY_MS, delays=DB_RETRY_DELAYS_S, sleep=self._sleep)
        except BaseException as exc:  # also a cancellation: never lose the fills silently
            self._record_failed(rec, exc)
            self._halt_on_unwritten_kill_switch(rec)
            self._stop_on_unjournaled(f"execution on {rec.rid}")
            if not isinstance(exc, Exception):
                raise
            return False
        self._journal_recorded(rec)
        self._log_recorded(rec)
        self._halt_on_unwritten_kill_switch(rec)
        self._stop_on_unjournaled(f"execution {rec.execution_id} on {rec.rid}")
        return True

    def _record_steps(self, rec: _Recording) -> None:
        """Write ``rec``: the execution row, the risk accounting, the position. Steps an earlier
        attempt completed are skipped, so a retry never books anything twice. (A retried risk
        step may count a loss twice if it failed halfway - the conservative direction.)

        A kill switch the risk manager could not write for this execution's hard stop (OSError:
        everything else it does is in the database) does not stop the booking - the fills are
        real and the position must exist - it halts trading once the booking is done
        (:meth:`_halt_on_unwritten_kill_switch`)."""
        if rec.execution_id is None:
            detail: dict[str, Any] = {"settlement": str(rec.opp.settlement),
                                      "planned_profit": rec.opp.guaranteed_profit,
                                      "opportunity_notes": rec.opp.notes,
                                      "state_unknown": bool(getattr(rec.result, "state_unknown", False))}
            if rec.key is not None:
                detail["journal_key"] = rec.key
            rec.execution_id = self.db.record_execution(
                rec.rid, self.mode, rec.result, opportunity_id=rec.window_id, started_at=rec.started, detail=detail,
            )
        if not rec.risk_done:
            try:
                self.risk.on_execution(rec.result)
            except OSError as exc:  # the loss accounting comes first: it is done
                rec.kill_switch_error = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
                log.critical("the kill switch could not be written after the execution on %s (%s): booking it"
                             " anyway, then halting trading", rec.rid, rec.kill_switch_error)
            rec.risk_done = True
        if not rec.position_done:
            if rec.position_tried:
                # An earlier attempt may have opened (part of) it before failing: never twice.
                existing = self.db.positions_for_execution(rec.execution_id)
                if existing:
                    rec.position = next((p for p in existing if p.status is PositionStatus.OPEN), existing[0])
                    rec.position_done = True
                    return
            rec.position_tried = True
            rec.position = self.positions.open_from_execution(rec.opp, rec.result, rec.execution_id)
            rec.position_done = True

    def _record_interrupted(self, rid: str, opp: Opportunity, window_id: int | None, started: str) -> None:
        """The execution was cancelled (the shutdown stopped waiting for it): record what it
        filled, synchronously - nothing here can be interrupted again. Never raises."""
        try:
            partial = getattr(self.executor, "interrupted", None)
            if not isinstance(partial, ExecutionResult):
                reason = (f"execution on {rid} was interrupted and its partial result is unknown:"
                          " reconcile the holdings with the exchange")
                log.critical("%s", reason)
                self._trip_kill_switch(reason)
                return
            self.stats.executions += 1
            rec = _Recording(rid, opp, partial, window_id, started)
            self._journal_pending(rec)
            try:
                self._record_steps(rec)
            except Exception as exc:
                self._record_failed(rec, exc)
                self._halt_on_unwritten_kill_switch(rec)
                self._stop_on_unjournaled(f"interrupted execution on {rid}")
                return
            self._journal_recorded(rec)
            self._log_recorded(rec)
            self._halt_on_unwritten_kill_switch(rec)
            self._stop_on_unjournaled(f"execution {rec.execution_id} on {rid}")
            if partial.fills:
                self._close_window(rid, "executed", f"{partial.status} (interrupted)")
        except Exception:
            log.exception("recording the interrupted execution on %s failed", rid)
            self._trip_kill_switch(f"recording the interrupted execution on {rid} failed: reconcile")

    def _journal_pending(self, rec: _Recording) -> None:
        """Write-ahead: an execution that filled something (or whose order state is unknown)
        goes to the journal before the database. Never raises: a journal failure is logged, the
        database write is still attempted (the fills are real) and trading stops once it is done
        (:meth:`_stop_on_unjournaled`)."""
        res = rec.result
        if not (res.fills or getattr(res, "state_unknown", False)):
            return
        rec.key = uuid.uuid4().hex
        try:
            self.journal.append({
                "event": "pending", "kind": "execution", "key": rec.key, "mode": self.mode,
                "relationship_id": rec.rid, "opportunity_id": rec.window_id, "started_at": rec.started,
                "result": asdict(res), "opportunity": asdict(rec.opp),
            })
        except OSError as exc:
            rec.journal_error = f"{type(exc).__name__}: {exc}"
            log.exception("could not journal the execution on %s before recording it (trading stops once it is"
                          " recorded): %s", rec.rid, res)

    def _journal_recorded(self, rec: _Recording) -> None:
        if rec.key is None or rec.journal_error is not None:
            return  # nothing filled, or no pending line to confirm (trading stops: _stop_on_unjournaled)
        try:
            self.journal.append({
                "event": "recorded", "key": rec.key, "mode": self.mode, "execution_id": rec.execution_id,
                "position_id": rec.position.id if rec.position is not None else None,
            })
        except OSError:
            log.exception("execution %s is recorded, but journal entry %s could not be confirmed (the next start"
                          " will ask for a reconciliation)", rec.execution_id, rec.key)

    def _record_failed(self, rec: _Recording, exc: BaseException) -> None:
        """The database did not take all of ``rec``: say loudly what is missing, journal it and
        stop trading until a human has reconciled it (kill switch). Never raises."""
        self.stats.record_failures += 1
        missing = [step for step, done in (("execution", rec.execution_id is not None),
                                           ("risk accounting", rec.risk_done),
                                           ("position", rec.position_done)) if not done]
        error = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
        if rec.key is None:  # nothing filled: no holdings to reconcile
            log.error("execution on %s (nothing filled) could not be recorded: %s", rec.rid, error)
            return
        where = (f"its fills are in {self.journal.path} (key {rec.key})" if rec.journal_error is None else
                 f"its fills are only in this log (the journal {self.journal.path} could not be written:"
                 f" {rec.journal_error})")
        reason = (f"execution on {rec.rid} not fully recorded ({error}); missing: {', '.join(missing)};"
                  f" {where} - reconcile before trading again")
        log.critical("%s. Result: %s", reason, rec.result)
        try:
            self.journal.append({"event": "failed", "key": rec.key, "mode": self.mode,
                                 "execution_id": rec.execution_id, "missing": missing, "error": error})
        except OSError:
            log.exception("could not journal the recording failure of %s", rec.key)
        self._trip_kill_switch(reason)

    def _log_recorded(self, rec: _Recording) -> None:
        res, pos = rec.result, rec.position
        log.info("execution %s on %s: %s, cost %.4f, guaranteed %.4f%s", rec.execution_id, rec.rid, res.status,
                 res.actual_cost, res.guaranteed_payout,
                 f", position {pos.id} ({pos.status})" if pos is not None else "")

    def _halt_on_unwritten_kill_switch(self, rec: _Recording) -> None:
        """The risk manager could not write the kill switch for ``rec``'s hard stop (and raised):
        now that the booking is done, stop trading - the kill switch if it can be written now,
        else a halt for the rest of this run. Never raises."""
        if rec.kill_switch_error is None:
            return
        self._trip_kill_switch(
            f"execution {rec.execution_id} on {rec.rid} ({rec.result.status}) hit a hard stop, but the kill switch"
            f" could not be written ({rec.kill_switch_error}): reconcile before trading again")

    def _stop_on_unjournaled(self, what: str) -> None:
        """Stop trading - the kill switch, else a halt for this run - when a booking (``what``:
        an execution, or an exit review's or resolution check's bookings) went to the database
        without its write-ahead journal line: the journal cannot be appended to, so a crash before
        the next booking reaches the database would lose it with nothing left for the next start
        to find. Called once the booking is done, under the execution lock. Never raises."""
        failures = self.journal.pending_failures
        if failures <= self._journal_failures_seen:
            return
        self._journal_failures_seen = failures
        reason = (f"{what}: a booking went to the database without its write-ahead line, as the execution journal"
                  f" {self.journal.path} cannot be written ({self.journal.last_error}) - make it appendable for this"
                  " user and check that the booking is complete, then delete the kill switch")
        log.critical("%s", reason)
        self._trip_kill_switch(reason)

    # ------------------------------------------------------------------ opportunity windows
    def _bookkeeping(
        self, what: str, fn: Callable[..., T], *args: Any, force: bool = False
    ) -> tuple[bool, T | None]:
        """Run a non-critical database write (opportunity windows, closing a resolved market).

        While another connection holds the write lock it gives up after ``BOOKKEEPING_BUSY_MS``
        (logged) and skips such writes for ``BOOKKEEPING_PAUSE_S`` (``force`` ignores the pause),
        so a busy database neither stalls the event loop for long nor stops the monitor.
        Returns (done, what ``fn`` returned)."""
        now = self._clock()
        paused = self._bookkeeping_paused_until
        if not force and paused is not None and now < paused:
            return False, None
        try:
            with self.db.busy_timeout(BOOKKEEPING_BUSY_MS):
                value = fn(*args)
        except sqlite3.OperationalError as exc:
            self.stats.db_errors += 1
            self._bookkeeping_paused_until = now + BOOKKEEPING_PAUSE_S
            log.warning("database busy, could not %s (%s); bookkeeping paused for %.0fs",
                        what, exc, BOOKKEEPING_PAUSE_S)
            return False, None
        self._bookkeeping_paused_until = None
        return True, value

    def _record_window(self, opp: Opportunity) -> int | None:
        rid = opp.relationship_id
        wid = self._windows.get(rid)
        if wid is None:
            ok, new = self._bookkeeping("open an opportunity window", self.db.open_opportunity_window, opp)
            if not ok or new is None:
                return None
            wid = self._windows[rid] = int(new)
            self.stats.windows_opened += 1
            log.info("opportunity window %d opened on %s: profit %.4f (roi %.2f%%, %s)",
                     wid, rid, opp.guaranteed_profit, opp.roi * 100, opp.settlement)
        else:
            self._bookkeeping("update an opportunity window", self.db.update_opportunity_window, wid, opp)
        return wid

    def _close_window(self, rid: str, status: str, note: str | None, *, force: bool = False) -> None:
        wid = self._windows.pop(rid, None)
        if wid is None:
            return
        self.stats.windows_closed += 1
        log.info("opportunity window %d on %s %s (%s)", wid, rid, status, note)
        self._unclosed_windows[wid] = (status, note)
        self._flush_window_closes(force=force)

    def _flush_window_closes(self, *, force: bool = False) -> None:
        """Write the window closes the database has not taken yet (it was busy)."""
        for wid, (status, note) in list(self._unclosed_windows.items()):
            ok, _ = self._bookkeeping("close an opportunity window", self.db.close_opportunity_window,
                                      wid, status, note, force=force)
            if not ok:
                return
            del self._unclosed_windows[wid]

    def _close_stale_windows(self) -> None:
        """Windows left 'open' by a previous process that died are closed at startup."""
        _, rows = self._bookkeeping("list stale opportunity windows", self.db.list_opportunities,
                                    1_000_000, None, "open")
        for row in rows or []:
            self._unclosed_windows[int(row["id"])] = ("closed", "stale at startup")
        self._flush_window_closes()

    async def _recheck_windows(self) -> None:
        """The "windows" job (every ``window_recheck_s``): flush the window closes a busy database
        did not take, re-evaluate the relationships with open windows, and wake the resolution
        check as soon as its bookings are no longer paused (:meth:`_wake_resolutions_if_unpaused`)."""
        self._flush_window_closes()
        if self._windows:
            self._mark_dirty(list(self._windows))
        self._wake_resolutions_if_unpaused()

    def _wake_resolutions_if_unpaused(self) -> None:
        """When a resolution check found its bookings paused and the pause is over (the kill
        switch was deleted), run the check at once: what resolved meanwhile is booked - and the
        realised-loss stops count it - right away rather than up to ``resolution_interval_s``
        later."""
        if self._resolutions_paused is not None and self._resolutions_paused_by() is None:
            self._resolution_wake.set()

    # ------------------------------------------------------------------ trading jobs
    async def review_positions(self) -> list[str]:
        """Early-exit review of open positions, serialised with executions (shielded: shutdown
        waits for a review in flight, so the sells it made are recorded)."""
        if self._draining or self.halted:
            return []
        if not self.db.list_positions(mode=self.mode, status=PositionStatus.OPEN):
            return []
        return await self._run_critical(self._review_locked(), "review")

    async def _review_locked(self) -> list[str]:
        assert self.gateway is not None
        async with self._exec_lock:
            if self._draining or self.halted:
                return []
            try:
                msgs = await self.positions.review(self.store, self.evaluators, self.gateway,
                                                   should_stop=self._review_should_stop)
            finally:
                self._stop_on_unjournaled("an exit review")
        for m in msgs:
            log.info("positions: %s", m)
        self.stats.position_messages += len(msgs)
        return msgs

    def _review_should_stop(self) -> bool:
        """Asked before each position of an exit review: stop once the monitor shuts down or
        trading is halted, and - failing closed - once a booking of this review went to the
        database without its write-ahead line: the kill switch (else a halt) is tripped then,
        before the next position's orders, not after the review."""
        if self.journal.pending_failures > self._journal_failures_seen:
            self._stop_on_unjournaled("an exit review")
            return True
        return self._draining or self.halted is not None

    async def check_resolutions(self) -> list[str]:
        """Realise payouts of resolved positions (paper) via Gamma.

        Gamma is asked first, without the execution lock (a slow API must not hold up trading);
        the positions are then re-read and closed under the lock, so a resolution never
        interleaves with an exit selling the same basket (shielded: shutdown waits for it).
        Nothing is booked while trading is halted or the kill switch exists
        (:meth:`_resolutions_paused_by`). While the kill switch exists Gamma is still asked: a
        position resolved below its guaranteed payout still suspends its relationship and is added
        to the kill switch - the human reviewing it sees it before deleting the file - and the
        outcomes the early exits are valued with are still learned. Once the file is deleted the
        check runs at once (:meth:`_wake_resolutions_if_unpaused`). While trading is halted
        (nothing trades again this run) Gamma is not asked."""
        if self._draining:
            return []
        paused = self._pause_resolutions()
        if paused is not None and self.halted is not None:
            return [paused]
        self.stats.resolution_checks += 1
        try:
            gamma = await self._prefetch_resolutions()
        except Exception as exc:
            if is_network_error(exc):
                log.warning("resolution check failed (network): %s", exc)
            else:
                log.exception("resolution check failed")
            return [f"resolution check failed: {type(exc).__name__}: {exc}"]
        if gamma is None:
            return [paused] if paused is not None else []  # no open position
        return await self._run_critical(self._resolve_locked(gamma), "resolutions")

    async def _prefetch_resolutions(self) -> _PrefetchedGamma | None:
        """Gamma's view of every market held by an open position, and of the other markets of
        their relationships whose outcome is not known yet, fetched before the lock (None without
        open positions). The outcomes of those others are learned from it at once
        (``PositionManager.learn_resolutions``, answered from this prefetch): the early exits are
        valued with them."""
        positions = self.db.list_positions(mode=self.mode, status=PositionStatus.OPEN)
        if not positions:
            return None
        cids: set[str] = set()
        for pos in positions:
            for token in pos.holdings:
                m = self.db.get_market_by_token(token)
                if m is not None:
                    cids.add(m.condition_id)
        if cids:
            cids |= self.positions.resolution_condition_ids(positions) - self.positions.resolved_markets
        raw = await self.gamma.get_markets(condition_ids=sorted(cids)) if cids else []
        prefetched = _PrefetchedGamma(self.gamma, cids, raw)
        await self.positions.learn_resolutions(prefetched)  # never raises
        self._close_learned_resolutions()
        return prefetched

    async def _resolve_locked(self, gamma: Any) -> list[str]:
        async with self._exec_lock:
            if self._draining:
                return []
            paused = self._pause_resolutions()  # again: an execution or exit may have stopped trading meanwhile
            if paused is not None and self.halted is not None:
                return [paused]
            try:
                if paused is None:
                    msgs = await self.positions.check_resolutions(gamma)
                else:  # the kill switch exists: a shortfall still stops trading; nothing is booked
                    msgs = await self.positions.check_resolutions(gamma, book=False)
            finally:
                self._stop_on_unjournaled("a resolution check")
                self._close_learned_resolutions()  # the held markets it found resolved
        for m in msgs:
            log.info("resolutions: %s", m)
        self.stats.position_messages += len(msgs)
        return msgs if paused is None else [paused, *msgs]  # the pause itself is logged when it starts

    def _resolutions_paused_by(self) -> str | None:
        """Why resolution payouts must not be booked now, or None: trading is halted or the kill
        switch exists - after an unknown order state or an unrecorded exit the stored holdings may
        be wrong, and a payout booked from them would be too - until a human has reconciled and
        cleared it."""
        if self.halted is not None:
            return f"trading is halted ({self.halted})"
        if self.settings.kill_switch_active():
            return f"the kill switch exists ({self.settings.kill_switch_path})"
        return None

    def _pause_resolutions(self) -> str | None:
        """:meth:`_resolutions_paused_by` as a message, logged when the pause starts and when it
        ends - not at every check."""
        why = self._resolutions_paused_by()
        if why is None:
            if self._resolutions_paused is not None:
                log.info("resolution payouts are booked again (paused while %s)", self._resolutions_paused)
                self._resolutions_paused = None
            return None
        if self._resolutions_paused is None:
            log.warning("resolution payouts are not booked while %s: the stored holdings may be wrong until a"
                        " human has reconciled them; booking resumes once it is cleared", why)
            self._resolutions_paused = why
        return f"resolution bookings paused: {why}"

    # ------------------------------------------------------------------ status
    def status(self) -> dict[str, Any]:
        """Snapshot of the monitor's health counters.

        ``book_update_age_ms`` (token -> ms since the book's own data last confirmed it, see
        ``OrderBookStore.update_age_ms``) is informational only: the market channel sends nothing
        for a book that does not change, so a large age usually means a quiet market, not a
        stalled one, and it is never used to gate trading (freshness is the feed's liveness). The
        REST resync confirms or replaces every book, so ages far beyond ``rest_resync_interval_s``
        point at the resync failing.

        ``entries_refused`` is why no new entry would be made right now (None: they are allowed) -
        trading halted for this run, else the risk manager's refusal, e.g. the daily loss limit,
        which refuses entries without writing the kill switch. ``resolutions_paused`` is why
        resolution payouts are not booked (halted or kill switch), else None. ``exits_held`` maps
        each open position whose early exit is held - a member of its relationship is closed or in
        resolution, but Gamma has not reported it final - to those members and how long (seconds)
        the hold has lasted (``PositionManager.held_exits``; a warning is logged once it lasts
        ``positions.EXIT_HOLD_WARN_S``)."""
        fresh = sum(
            1 for t in self.subscribed
            if self.store.get_fresh(t, self.settings.strategy.max_book_age_ms) is not None
        )
        update_ages = {t: age for t in sorted(self.subscribed) if (age := self.store.update_age_ms(t)) is not None}
        feed_stats: dict[str, Any] = {}
        if self.feed is not None:
            try:
                feed_stats = self.feed.stats()
            except Exception:
                log.exception("feed stats failed")
        open_positions = self.db.list_positions(mode=self.mode, status=PositionStatus.OPEN)
        return {
            "mode": self.mode,
            "relationships": len(self.trading_ids),
            "invalid_relationships": len(self.invalid),
            "tokens": len(self.subscribed),
            "fresh_books": fresh,
            "book_update_age_ms": update_ages,  # informational only, never a freshness gate
            "feed": feed_stats,
            "open_windows": len(self._windows),
            "open_positions": len(open_positions),
            "exposure": self.db.exposure(self.mode),
            "kill_switch": self.settings.kill_switch_active(),
            "halted": self.halted,
            "entries_refused": self._entries_refused(),  # why no new entry would be made now
            "resolutions_paused": self._resolutions_paused_by(),  # why no resolution payout is booked now
            "exits_held": self._exits_held(),  # position id -> (members waited for, seconds held)
            "market_problems": dict(self.market_problems),  # condition id -> why it is not traded
            "rules_excluded": sorted(self.rules_excluded),  # rules changed, suspension not saved yet
            "stats": self.stats,
        }

    def _exits_held(self) -> dict[Any, tuple[tuple[str, ...], float]]:
        """``PositionManager.held_exits`` (empty for a position manager without it); never raises."""
        held_exits = getattr(self.positions, "held_exits", None)
        if held_exits is None:
            return {}
        try:
            return dict(held_exits())
        except Exception:  # the status must never fail
            log.exception("held exits for the status failed")
            return {}

    def _entries_refused(self) -> str | None:
        """Why no new entry would be made right now, or None: trading is halted for this run
        (:attr:`halted` - the position manager's halt included, which the risk manager does not
        know about), else the risk manager's refusal (its ``entry_budget``)."""
        halted = self.halted
        if halted is not None:
            return f"trading halted for this run ({halted})"
        try:
            decision = self.risk.entry_budget()
        except Exception as exc:  # the status must never fail
            log.exception("risk check for the status failed")
            return f"risk check failed ({type(exc).__name__}: {exc})"
        return None if decision.ok else (decision.reason or "refused")

    def status_line(self) -> str:
        s = self.status()
        st: MonitorStats = s["stats"]
        feed = s["feed"] or {}
        top = sorted(st.reasons.items(), key=lambda kv: -kv[1])[:3]
        kill = "ON" if s["kill_switch"] else "HALTED" if s["halted"] else "off"
        entries = "ok" if s["entries_refused"] is None else f"REFUSED ({s['entries_refused']})"
        ages = s["book_update_age_ms"]
        oldest = f"{max(ages.values()) / 1000:.0f}s" if ages else "-"
        held = s["exits_held"]
        exits_held = f"{len(held)}" + (f"(longest {max(h for _, h in held.values()) / 3600:.1f}h)" if held else "")
        return (
            f"[{s['mode']}] rels={s['relationships']} tokens={s['tokens']} fresh={s['fresh_books']} "
            f"oldest_book_update={oldest} "
            f"feed={feed.get('connected', '?')}/{feed.get('connections', '?')} frames={feed.get('frames', '?')} "
            f"evals={st.evaluations} opps={st.opportunities} windows_open={s['open_windows']} "
            f"execs={st.executions} positions_open={s['open_positions']} exits_held={exits_held} "
            f"exposure={s['exposure']:.2f} "
            f"untraded_markets={len(s['market_problems'])} rules_excluded={len(s['rules_excluded'])} "
            f"kill={kill} entries={entries} reasons={dict(top)}"
        )


# ------------------------------------------------------------------------------------- scan


@dataclass
class ScanRow:
    """One relationship's result in a one-shot scan."""

    relationship_id: str
    title: str
    kind: str
    reason: str
    opportunity: Opportunity | None = None
    profit: float | None = None  # planned guaranteed profit (also for gate-rejected plans)
    cost: float | None = None
    roi: float | None = None
    no_basket_gap: float | None = None  # negRisk only: sum of best NO asks - (k - 1); < 0 = edge


@dataclass
class ScanResult:
    rows: list[ScanRow]
    tokens: int
    books: int
    invalid: dict[str, str]
    budget: float
    excluded: dict[str, str] = field(default_factory=dict)  # condition id -> why (CLOB check)

    @property
    def opportunities(self) -> list[ScanRow]:
        return sorted((r for r in self.rows if r.opportunity is not None), key=lambda r: -(r.profit or 0.0))

    def near_misses(self, limit: int = 10) -> list[ScanRow]:
        """Best rejected relationships: gate-rejected plans first (by profit), then the
        tightest negRisk NO-basket gaps."""
        rejected = [r for r in self.rows if r.opportunity is None]
        with_plan = sorted((r for r in rejected if r.profit is not None), key=lambda r: -(r.profit or 0.0))
        gaps = sorted(
            (r for r in rejected if r.profit is None and r.no_basket_gap is not None),
            key=lambda r: r.no_basket_gap,  # type: ignore[arg-type, return-value]
        )
        return (with_plan + gaps)[:limit]


def no_basket_gap(ev: RelationshipEvaluator, store: OrderBookStore, max_age_ms: float) -> float | None:
    """Sum of best NO asks of a negRisk partition's tradeable markets minus (k - 1), ignoring
    fees and depth (a quick "how close" indicator; < 0 means a NO basket looks profitable)."""
    if ev.rel.kind is not RelationshipKind.NEGRISK_PARTITION:
        return None
    asks: list[float] = []
    for rm in ev.rel.markets:
        m = ev.markets.get(rm.condition_id)
        if m is None or not m.tradeable:
            continue
        book = store.get_fresh(m.no_token_id, max_age_ms)
        if book is None or not book.asks:
            return None
        asks.append(book.asks[0].price)
    if len(asks) < 2:
        return None
    return sum(asks) - (len(asks) - 1)


async def scan_once(
    settings: Settings,
    db: Database,
    clob: BookSource,
    *,
    budget: float | None = None,
    clock: Callable[[], float] = time.monotonic,
    wall_ms: Callable[[], int] | None = None,
) -> ScanResult:
    """One-shot scan: REST books for every ACTIVE relationship, evaluate everything.

    Books are fetched with ``clob.get_books`` into a fresh store marked alive. Every tradeable
    market is then cross-checked with the CLOB like the monitor does
    (:func:`~apab.polymarket.reconcile.reconcile_markets`, through ``clob.get_market_info``):
    fees are merged in, and a market without a usable, matching record is not traded
    (``ScanResult.excluded``). ``budget`` defaults to ``risk.max_cost_per_trade_usd``. Network
    errors of the book request propagate (callers print a friendly message).
    """
    rels = db.list_relationships(status=RelationshipStatus.ACTIVE)
    markets = db.get_markets({rm.condition_id for r in rels for rm in r.markets})
    evaluators, invalid = load_evaluators(db, settings, rels, markets=markets)
    tokens = sorted({t for ev in evaluators.values() for t in ev.token_ids})
    store = OrderBookStore(clock=clock)
    books = await clob.get_books(tokens) if tokens else {}
    used = {cid: m for ev in evaluators.values() for cid, m in ev.markets.items() if m.tradeable}
    excluded = await reconcile_markets(clob, used) if used else {}
    for cid in excluded:
        used[cid].accepting_orders = False
    for book in books.values():
        apply_rest_book(store, book)
    store.mark_feed_alive(books.keys())
    budget = float(budget if budget is not None else settings.risk.max_cost_per_trade_usd)
    now_ms = (wall_ms or (lambda: int(time.time() * 1000)))()
    rows: list[ScanRow] = []
    for rid, ev in evaluators.items():
        try:
            res = ev.evaluate(store, budget=budget, now_mono=clock(), now_ms=now_ms)
        except Exception as exc:
            log.exception("scan: evaluation of %s failed", rid)
            res = Evaluation(None, f"error: {type(exc).__name__}: {exc}")
        row = ScanRow(rid, ev.rel.title, str(ev.rel.kind), res.reason, res.opportunity)
        if res.plan is not None:
            row.cost = res.plan.cost
            row.profit = res.plan.worst_case_payout - res.plan.cost
            row.roi = row.profit / row.cost if row.cost > 0 else None
        row.no_basket_gap = no_basket_gap(ev, store, settings.strategy.max_book_age_ms)
        rows.append(row)
    return ScanResult(rows=rows, tokens=len(tokens), books=len(books), invalid=invalid, budget=budget,
                      excluded=excluded)


# ------------------------------------------------------------------------------------- report


def _median(values: list[float]) -> float | None:
    return statistics.median(values) if values else None


def _pnl_row() -> dict[str, Any]:
    return {"open": 0, "closed": 0, "exposure": 0.0, "realized_pnl": 0.0, "open_guaranteed_payout": 0.0, "wins": 0,
            "losses": 0, "realised_parts": 0}


def build_report(db: Database, *, top: int = 5, settings: Settings | None = None) -> dict[str, Any]:
    """Aggregate opportunity windows, executions, positions/P&L by mode and LLM usage.

    ``positions`` has a row per mode with executions or positions: the positions' realised P&L
    and wins/losses (baskets), the losses of executions that left no position - a leg sold back
    after another leg failed: ``execution_losses`` (the risk manager's running total, the figure
    its daily-loss stop and the paper balance use) and ``losing_executions`` (how many) -,
    ``net_pnl`` (realised P&L minus execution losses) and, for paper when ``settings`` is given,
    ``paper_balance`` (:meth:`RiskManager.paper_balance`)."""
    windows = db.list_opportunities(limit=1_000_000)
    durations = [float(w["duration_ms"]) for w in windows]
    by_status: dict[str, int] = {}
    for w in windows:
        by_status[w["status"]] = by_status.get(w["status"], 0) + 1
    best = sorted(windows, key=lambda w: -float(w["best_profit"]))[:top]

    executions = db.list_executions(limit=1_000_000)
    rows = db.list_positions()
    with_position = {p.execution_id for p in rows if p.execution_id is not None}
    losing: dict[str, int] = {}  # mode -> executions that lost money and left no position
    exec_summary: dict[str, dict[str, Any]] = {}
    for e in executions:
        if e["id"] not in with_position and float(e["actual_cost"]) - float(e["guaranteed_payout"]) > 1e-9:
            losing[e["mode"]] = losing.get(e["mode"], 0) + 1
        s = exec_summary.setdefault(e["mode"], {"count": 0, "by_status": {}, "planned_cost": 0.0,
                                                "actual_cost": 0.0})
        s["count"] += 1
        s["by_status"][e["status"]] = s["by_status"].get(e["status"], 0) + 1
        s["planned_cost"] += float(e["planned_cost"])
        s["actual_cost"] += float(e["actual_cost"])

    positions: dict[str, dict[str, Any]] = {}
    for p in rows:
        s = positions.setdefault(p.mode, _pnl_row())
        if p.status is PositionStatus.OPEN:
            s["open"] += 1
            s["exposure"] += p.entry_cost
            s["open_guaranteed_payout"] += p.guaranteed_payout
        else:
            pnl = float(p.realized_pnl or 0.0)
            s["realized_pnl"] += pnl
            if is_realised_part(p):  # P&L realised from part of another position: not a basket
                s["realised_parts"] += 1
                continue
            s["closed"] += 1
            if pnl > 0:
                s["wins"] += 1
            elif pnl < 0:
                s["losses"] += 1
    for mode in sorted(set(exec_summary) | set(positions)):  # also a mode whose executions all unwound
        s = positions.setdefault(mode, _pnl_row())
        s["losing_executions"] = losing.get(mode, 0)
        s["execution_losses"] = 0.0
        if mode == "paper":
            risk = RiskManager(settings or Settings(), db, mode)  # the settings only matter for the balance
            s["execution_losses"] = risk.execution_losses_total()
            if settings is not None:
                s["paper_balance"] = risk.paper_balance()
        s["net_pnl"] = s["realized_pnl"] - s["execution_losses"]
    return {
        "opportunities": {
            "windows": len(windows),
            "by_status": by_status,
            "median_duration_ms": _median(durations),
            "max_duration_ms": max(durations) if durations else None,
            "best": [
                {"id": w["id"], "relationship_id": w["relationship_id"], "best_profit": w["best_profit"],
                 "best_roi": w["best_roi"], "best_cost": w["best_cost"], "duration_ms": w["duration_ms"],
                 "observations": w["observations"], "status": w["status"], "note": w["note"],
                 "first_seen_at": w["first_seen_at"]}
                for w in best
            ],
        },
        "executions": exec_summary,
        "positions": positions,
        "llm": db.llm_usage_summary(),
    }
