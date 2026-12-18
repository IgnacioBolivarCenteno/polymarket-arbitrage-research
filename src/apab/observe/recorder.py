"""The observer: records every arbitrage opportunity of the observed relationships, never trading.

The runtime calls :meth:`Observer.observe` for each dirty relationship. The observer evaluates it
with a RELAXED twin of its evaluator (:func:`relaxed_settings`: fees, depth, limit-price safety,
max_price, minimum sizes and notionals, taker-delay exclusion and book freshness as in trading;
profit >= 0.001 and no ratio / date gate): for a negRisk partition the quick filter
(:mod:`apab.observe.quickfilter`) runs first and skips the solver when it proves there is no
basket. A relationship HAS AN OPPORTUNITY while the relaxed plan at ``observe.probe_budget_usd``
exists.

Windows (``obs_windows``): one open window per relationship, opened at the first evaluation
with an opportunity and updated by the next ones (observations, last_seen, peak, basket
changes); closed by the first evaluation without one:

* "excluded": a market of the window's current basket is no longer tradeable (closed,
  resolved, ...; a member outside the basket does not end the opportunity by itself);
* "stale": no fresh books ("no fresh books"), or a token of the window's basket has none;
* "gone": otherwise (no plan at the probe budget);

and "unloaded" (left the universe), "stopped" / any reason given to :meth:`Observer.close`,
"restart" (found open in observe.db when the observer starts: closed at its last_seen_ms).

Distance to profit (:mod:`apab.observe.gap`) is evaluated FIRST for every relationship: the solver
runs only when the gap is below ``observe.gap_skip_threshold`` (or a market's books are
inconsistent); for negRisk partitions the quick filter's proof of "no basket" skips it too. The
latest gap is :meth:`Observer.latest_gap`; every gap goes to the landscape.

Suspension instead of split windows: when the books of a window's basket become unusable
("stale"; "feed_down" / "lag" when the book store says why, ``OrderBookStore.unusable_reason``),
the window is SUSPENDED, not closed. A positive evaluation with the same basket within
``observe.window_resume_s`` of the suspension continues it (``interruptions`` + 1, the time in
``suspended_ms``); otherwise - time up, another basket, no plan once the books are back - it
closes with that reason AT ITS LAST SIGHTING. A detected sleep / stall closes every open window at
its last sighting with "sleep" (:meth:`Observer.on_sleep`); :meth:`Observer.shed` closes "shed".
Open-window time (landscape ``opportunity_ms``) and the time-weighted profit (``tw_profit``,
``profit_usd_s`` over ``observed_ms``) count only from one positive sighting to the next, i.e. up
to the last sighting, and not across a suspension.

Every suspension is a row of ``obs_window_suspensions``: ``start_ms`` the window's last usable
sighting, ``detected_ms`` the evaluation that found the books unusable, ``reason``, and ``end_ms``
/ ``outcome``: "resumed" (books back with the same basket in time: the window goes on), "gone"
(books back, no plan: the end happened unseen inside the suspension), "replaced" (books back with
a plan this window cannot go on with - another basket, or the same one after the resume limit -
so it closes and a new one opens at ``end_ms``), "lost" (the books were not seen back within the
limit, or the window closed otherwise meanwhile - sleep, shed, stop, an excluded market, a
restart; ``end_ms`` NULL) and "open" while it lasts. At its close a window records ``end_unseen``
(1 after a "gone" suspension) and ``end_bound_ms`` (when the books came back: the end lies between
``last_seen_ms`` and it).

Left-censoring: ``tracking_since_ms`` is the start of the coverage interval in force when the
window opened (:meth:`CoverageTracker.since`, through :attr:`Observer.coverage_since`; without a
tracker, or when it has no interval open, the start of the observer's own stretch of usable
evaluations), and ``left_censored`` is 1 when no usable evaluation WITHOUT an opportunity was seen
since then - the relationship was already profitable at its first usable evaluation after tracking
began, an outage (an unusable evaluation), a sleep, a shed or a restart, so the true start of the
opportunity is unknown. ``last_clear_ms`` is the latest usable evaluation without an opportunity
before the opening (NULL: none in this process); unlike the censoring flag it is kept across
outages, sleeps and sheds, since the onset lies after it whatever happened since - the window is
left-censored when it is older than ``tracking_since_ms``.

What else a window records: the probe profit re-evaluated at opened + 100 ms / 1 s / 10 s
(``p_100ms`` ...; the runtime re-evaluates at those moments through :meth:`Observer.due_rechecks`;
NULL when it had closed by then, ``gone_by_ms`` the first such delay for a "gone" close, ``delays``
when each was actually evaluated; ``delay_ladders`` the relaxed plan at every ladder budget at
that evaluation, as in ``obs_ladders``); ``near_ms``: per gap threshold, how long the gap had been
continuously below it before the opening (NULL when tracking began inside that episode); the
basket legs' book ages, socket lag and (re)connect ages at the opening (``open_legs_meta``,
``opened_under_lag``, ``opened_after_reconnect``; from ``OrderBookStore.meta()``, NULL while the
book store has no such method); and at a "gone" close which legs' best ask rose or depth (up to
the leg's limit price) shrank since the last positive evaluation (``close_cause``).

At the opening the window also records the real strategy's verdict (the normal evaluator at
``risk.max_cost_per_trade_usd``), every real gate the probe plan fails, whether the CLOB
market-info of its markets was checked (:meth:`Observer.set_market_checks`) and traits
(:mod:`apab.observe.traits`). Samples (``obs_samples``): the probe-budget (cost, profit) when it
changes, at most one per ``observe.sample_interval_s`` per window (a change seen sooner is
written once the interval has passed, with the time it was seen), plus one at close (the last
values at last_seen_ms). Size ladders (``obs_ladders``): the relaxed plan at every
``observe.ladder_usd`` budget at the opening and then at most every ``observe.ladder_interval_s``
(``observe.ladders_per_tick`` periodic ladders a second at most; later ones wait,
counted as ``ladders_deferred``); a ladder identical to the window's previous one is not written
again (``ladders_unchanged``): a window's ladder at time t is its last row with ts_ms <= t.

The window's row and the disk (``observe.window_checkpoint_s``; 0 = off: every change goes to
the next flush): a standing window's RUNNING state - ``last_seen_ms``, ``observations``, the
time-weighted profit (``tw_profit``, ``profit_usd_s``, ``observed_ms``), a peak, ``basket_changes``
- changes at every sighting, and writing it rewrites the whole row (several kB with its traits)
every second. With the setting the running state is kept in memory (:meth:`Observer._running`) and
written (:meth:`Observer._event`) with the next EVENT of the window - its opening, its close
(whatever closes it: gone, a stop, a shed, a sleep, a reload, a worker's restart or move), the
start of a suspension and the resume from one, every sample or ladder row that refers to it, a
delay of its profile resolved - and for all open windows together every ``window_checkpoint_s``
seconds and at each coverage checkpoint of the runtime (:meth:`Observer.checkpoint_windows`). The
values written are the ones every flush would have written last: a run that stops without a crash
leaves the same rows. After a crash a window's row is at most that old (it then closes "restart"
at the ``last_seen_ms`` the file holds), never older than the coverage checkpoint in the file.

Virtual positions and the hourly landscape are hooks (:mod:`apab.observe.hooks`); the defaults are
:class:`~apab.observe.virtual.VirtualPositions` and :class:`~apab.observe.landscape.Landscape`.
Nothing here places, signs or sends an order: there is no executor and no gateway.
"""

from __future__ import annotations

import heapq
import logging
import math
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from apab.arb import solver as _solver
from apab.arb.detector import RelationshipEvaluator
from apab.arb.ladders import build_token_inputs
from apab.arb.solver import EPS, SOLVE_STATS, Plan, TokenInput, _ceil_step, limit_unit_values, walk_ladder
from apab.config import Settings
from apab.models import BookSnapshot, Settlement
from apab.observe.gap import LAZY_BOOK, LAZY_STATS, Gap, GapFunction, GapResult
from apab.observe.hooks import LandscapeHook, VPHook
from apab.observe.landscape import HOUR_MS, Landscape, threshold_key
from apab.observe.quickfilter import PartitionShape, partition_shape, quick_filter
from apab.observe.store import ObservationStore
from apab.observe.traits import TraitsBuilder
from apab.observe.truth import RelTruth
from apab.observe.verify_requests import VerifyRequests
from apab.observe.virtual import VirtualPositions
from apab.polymarket.books import OrderBookStore

log = logging.getLogger(__name__)

# counters per solver shape of the gap function (GapFunction.shape): time, evaluations, relationships
_SHAPE_KEYS = {sh: (f"gap_us_{sh}", f"gaps_{sh}", f"relationships_{sh}") for sh in ("partition", "chain", "vertices", "lp")}

_MS_PER_DAY = 86_400_000

# The relaxed strategy of observation (everything else is the real settings).
RELAXED_STRATEGY: dict[str, float] = {
    "min_profit_usd": 0.001,
    "min_roi": 0.0,
    "min_edge": 0.0,
    "min_annualized_return": 0.0,
    "max_days_to_resolution": 1e9,
    "exclude_ending_within_minutes": 0.0,
}
MAX_PERIODIC_LADDERS_PER_TICK = 4  # the default of observe.ladders_per_tick
DELAYS_MS = (100, 1000, 10_000)  # delay profile of a window: p_100ms, p_1s, p_10s
_DELAY_COLUMNS = {100: "p_100ms", 1000: "p_1s", 10_000: "p_10s"}
UNUSABLE_CLOSES = frozenset({"stale", "feed_down", "lag"})  # reasons a window is suspended for
_STATE_REASONS = {"feed_down": "feed_down", "lagging": "lag"}  # BookMeta.state -> close reason (else "stale")
_UNKNOWN_START = -1  # near-tracking: below the threshold since before tracking began
_LOGGED_ERRORS = 20  # log this many errors with a traceback, then every 1000th
# the plan solver's accounting (process.cpu.plan): ms and count of each step, always on
PLAN_STEPS = ("token_inputs", "probe", "ladder", "verdict", "open", "update", "fruitless")  # (fruitless: in probe)
SLOW_SOLVE_MS = 100.0  # a probe or ladder solve over this counts as slow (per relationship and in all)
PLAN_TOP_N = 15  # relationships listed by plan-solver time (process.cpu.plan.top)

Found = tuple[Plan, Settlement]


def book_meta(store: Any, token_id: str) -> Any | None:
    """``store.meta(token_id)`` (``BookMeta``), None when the store has no such method yet or it
    fails (adapter: the feed package adds it)."""
    fn = getattr(store, "meta", None)
    if fn is None:
        return None
    try:
        return fn(token_id)
    except Exception:
        return None


def unusable_reason(store: Any, token_id: str) -> str | None:
    """``store.unusable_reason(token_id)``, None when unknown (no such method yet)."""
    fn = getattr(store, "unusable_reason", None)
    if fn is None:
        return None
    try:
        return fn(token_id)
    except Exception:
        return None


def _trades_since(store: Any, tokens: Iterable[str], since_ms: int) -> list[list[Any] | None] | None:
    """Per token its last trade print received at or after ``since_ms`` ([price, size, side,
    exchange ts]), None for a token without one; None when the store keeps no trades."""
    fn = getattr(store, "last_trade", None)
    if not callable(fn):
        return None
    out: list[list[Any] | None] = []
    for t in tokens:
        try:
            tr = fn(t)
        except Exception:
            tr = None
        seen = getattr(tr, "received_ms", None)
        if tr is None or seen is None or seen < since_ms:
            out.append(None)
        else:
            out.append([tr.price, tr.size, tr.side, tr.exchange_ts_ms])
    return out


def _ask_depth(book: BookSnapshot | None, limit: float | None) -> tuple[float | None, float]:
    """(best valid ask, shares asked at or below ``limit``) of a book; (None, 0) without one."""
    if book is None:
        return None, 0.0
    best: float | None = None
    depth = 0.0
    for lv in book.asks:
        p, size = lv.price, lv.size
        if not (0.0 < p < 1.0 and size > 0.0 and math.isfinite(size)):
            continue
        if best is None or p < best:
            best = p
        if limit is not None and p <= limit + 1e-12:
            depth += size
    return best, round(depth, 6)


def _solver_key(tokens: Sequence[TokenInput]) -> tuple:
    """Everything the relaxed solver reads of its inputs, by value (NaN limit values as None, so
    equal inputs compare equal): the solver is deterministic, the same key gives the same plan."""

    def side(levels: Sequence[Any]) -> tuple:
        return tuple((lv.price, lv.size, lv.unit_value, lv.limit_value if lv.limit_value == lv.limit_value else None)
                     for lv in levels)

    return tuple((t.token_id, t.alias, t.outcome, t.condition_id, side(t.asks), side(t.bids), t.min_order_size,
                  t.size_step, t.max_buy_shares, t.min_buy_notional) for t in tokens)


@dataclass(slots=True)
class _BasketRel:
    """The part of a relationship :func:`build_token_inputs` reads (id, markets): a basket's."""

    id: str
    markets: list[Any]


def relaxed_settings(settings: Settings) -> Settings:
    """``settings`` with the relaxed strategy of observation (:data:`RELAXED_STRATEGY`)."""
    strategy = settings.strategy.model_copy(update=RELAXED_STRATEGY)
    return settings.model_copy(update={"strategy": strategy})


class FreshBooks:
    """One evaluation's view of an :class:`OrderBookStore`: each token's fresh book is built
    once and shared by the quick filter, the solver inputs and the strategy verdict. Offers what
    the evaluator reads (``get_fresh``, ``silence_ms``, ``mark_dirty``: a book marked dirty is
    dropped from the view); anything else is the store's."""

    __slots__ = ("store", "max_age_ms", "_cache")

    def __init__(self, store: OrderBookStore, max_age_ms: float):
        self.store = store
        self.max_age_ms = max_age_ms
        self._cache: dict[str, BookSnapshot | None] = {}

    def get_fresh(self, token_id: str, max_silence_ms: float) -> BookSnapshot | None:
        if max_silence_ms != self.max_age_ms:
            return self.store.get_fresh(token_id, max_silence_ms)
        cache = self._cache
        if token_id in cache:
            book = cache[token_id]
            return self._resolve(token_id) if book is LAZY_BOOK else book
        book = cache[token_id] = self.store.get_fresh(token_id, max_silence_ms)
        return book

    def fresh(self, token_id: str) -> BookSnapshot | None:
        cache = self._cache  # get_fresh(token_id, max_age_ms), one call less (every token of every evaluation)
        if token_id in cache:
            book = cache[token_id]
            return self._resolve(token_id) if book is LAZY_BOOK else book
        book = cache[token_id] = self.store.get_fresh(token_id, self.max_age_ms)
        return book

    def _resolve(self, token_id: str) -> BookSnapshot | None:
        """A fresh book the compiled evaluation left unbuilt (``apab.observe.gap.LAZY_BOOK``):
        its snapshot now, from the same book state (nothing changes the books meanwhile)."""
        LAZY_STATS[0] += 1
        book = self._cache[token_id] = self.store.get(token_id)
        return book

    def usable(self, token_id: str) -> bool:
        """Whether the token has a fresh book, without building a snapshot the compiled
        evaluation left unbuilt (``LAZY_BOOK``: fresh)."""
        cache = self._cache
        if token_id in cache:
            return cache[token_id] is not None
        return self.fresh(token_id) is not None

    def silence_ms(self, token_id: str) -> float | None:
        return self.store.silence_ms(token_id)

    def mark_dirty(self, token_id: str, reason: str) -> None:
        self._cache.pop(token_id, None)
        self.store.mark_dirty(token_id, reason)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.store, name)


@dataclass(slots=True)
class _Rel:
    ev: RelationshipEvaluator  # real settings (verdict, gate flags)
    relaxed: RelationshipEvaluator  # relaxed twin (opportunities, ladders)
    shape: PartitionShape | None  # quick-filter shape (None: no quick filter)
    stratum: str
    gap: GapFunction | None = None  # distance to profit (None: could not be built; always solve)
    solved: tuple[tuple, Any] | None = None  # (solver inputs, its answer) of the last solver run
    # the duty cycle of its windows' solves: ms and wall ms of its last probe solve (any kind:
    # a probe, an open or suspended window's re-solve), wall ms of its last solve outside the cycle
    cost_ms: float = 0.0
    solved_at: int | None = None
    extra_at: int | None = None


@dataclass(slots=True)
class _Window:
    id: int
    rid: str
    opened_ms: int
    last_seen_ms: int
    basket_tokens: tuple[str, ...]  # the current basket (the row keeps the opening one)
    basket_cids: frozenset[str]  # its markets
    peak_profit: float
    peak_roi: float
    peak_ms: int
    ladder_ms: int  # last ladder
    time_ms: int  # end of the last open-time slice reported to the landscape
    observations: int = 1
    basket_changes: int = 0
    last: tuple[float, float, float, float, float | None] = (0.0, 0.0, 0.0, 0.0, None)  # cost..age
    sample_key: tuple[float, float] | None = None  # (cost, profit) of the last written sample
    sample_wall_ms: int | None = None  # when it was written
    sample_ts: int | None = None  # its ts_ms
    pending: tuple | None = None  # (ts, cost, payout, profit, roi, age, key) not written yet
    ladder_deferred: bool = False
    ladder_sig: tuple | None = None  # the last ladder written
    suspended_since: int | None = None  # books unusable since (None: not suspended)
    suspend_reason: str = ""
    suspension_id: int | None = None  # its obs_window_suspensions row while suspended
    interruptions: int = 0
    suspended_ms: int = 0
    profit_ms: float = 0.0  # integral of the probe profit over observed_ms (USDC * ms)
    observed_ms: int = 0
    delays: dict[int, int] = field(default_factory=dict)  # delay -> ms after opening of the evaluation
    delay_state: dict[int, str] = field(default_factory=dict)
    delay_ladders: dict[str, Any] = field(default_factory=dict)  # delay -> ladder entries at its evaluation
    last_books: dict[str, Any] = field(default_factory=dict)  # basket token -> book at the last positive evaluation
    last_limits: dict[str, float] = field(default_factory=dict)  # basket token -> its leg's limit price then
    plan_ms: int | None = None  # when its plan was last solved (None: solve at the next evaluation)
    found: Any = None  # that plan and its settlement
    ladder_stretched: bool = False  # its ladder waits beyond ladder_interval_s (counted once a time)
    held: float | None = None  # the profit holding since the last sighting when not w.last's (a deferred one)
    unwritten: dict[str, Any] | None = None  # running state not given to the store yet (window_checkpoint_s)
    back: bool = False  # suspended: its basket's books were all usable at its last evaluation


class Observer:
    """Records opportunities of the observed universe into an :class:`ObservationStore`."""

    def __init__(
        self,
        settings: Settings,
        db: Any,
        store: ObservationStore,
        *,
        session_id: int,
        vp_hook: Any | None = None,
        landscape_hook: Any | None = None,
    ):
        self.settings = settings
        self.db = db  # apab.storage.db.Database: event traits only
        self.store = store
        self.session_id = int(session_id)
        # default hooks: virtual positions (restores the ones a previous run left open) and landscape
        self.vp = (vp_hook if vp_hook is not None
                   else VirtualPositions(settings, store, session_id=self.session_id))
        obs = settings.observe
        self._thresholds: tuple[float, ...] = tuple(sorted({float(t) for t in obs.gap_thresholds}))
        self.landscape = (landscape_hook if landscape_hook is not None
                          else Landscape(store, thresholds=self._thresholds, flush_s=obs.landscape_flush_s))
        self._skip = max(0.0, float(obs.gap_skip_threshold))
        self._resume_ms = float(obs.window_resume_s) * 1000.0
        # an open window's running state goes to the store with its next event or checkpoint (0: at once)
        self._wckpt_s = max(0.0, float(getattr(obs, "window_checkpoint_s", 0.0) or 0.0))
        self._wckpt_mono: float | None = None  # monotonic time of the last checkpoint of the open windows
        self._settle_ms = float(obs.reconnect_settle_s) * 1000.0
        lag_limit = getattr(settings.polymarket, "max_feed_lag_ms", None)  # the feed package's setting
        self._lag_flag_ms = float(lag_limit) / 2.0 if isinstance(lag_limit, int | float) and lag_limit > 0 else None
        self._latest: dict[str, tuple[Gap, int]] = {}
        self._near: dict[str, list[int | None]] = {}  # per threshold: below since (ms), _UNKNOWN_START, None
        # left-censoring: the start of the current stretch of usable evaluations, and the latest usable
        # evaluation without an opportunity in it; the runtime sets coverage_since (CoverageTracker.since)
        self._track_since: dict[str, int] = {}
        self._clear_ms: dict[str, int] = {}
        self._last_clear: dict[str, int] = {}  # the same, kept across outages, sleeps and sheds (last_clear_ms)
        self.coverage_since: Callable[[str], int | None] | None = None
        self._timers: list[tuple[int, int, str, int]] = []  # (due ms, seq, rid, window id): delay profile
        self._timer_seq = 0
        self._relaxed = relaxed_settings(settings)
        self._probe = float(obs.probe_budget_usd)
        self._ladder_budgets = sorted({float(b) for b in obs.ladder_usd})
        self._ladder_every_ms = float(obs.ladder_interval_s) * 1000.0
        self._sample_every_ms = float(obs.sample_interval_s) * 1000.0
        self._vp_budget = float(obs.vp_budget_usd)
        self._verdict_budget = float(settings.risk.max_cost_per_trade_usd)
        self._max_age_ms = settings.strategy.max_book_age_ms
        self._rels: dict[str, _Rel] = {}
        self._token_rids: dict[str, tuple[str, ...]] = {}
        self._windows: dict[str, _Window] = {}
        self._checks: dict[str, int | None] = {}
        self._traits = TraitsBuilder(db)
        self._ladders_per_tick = int(obs.ladders_per_tick)  # periodic ladders a tick at most
        self._ladder_allowance = self._ladders_per_tick
        self._day: int | None = None
        self._windows_today = 0
        self._closed = False
        self._n: dict[str, float] = dict.fromkeys((
            "evals", "quick_skips", "solves", "solver_errors", "errors", "hook_errors", "windows_opened",
            "windows_closed", "ladders", "ladders_unchanged", "ladders_deferred", "samples", "unknown_relationships",
            "book_updates",
            "eval_ms", "solver_memo_hits", "windows_restart_closed", "gaps", "gap_errors", "gaps_unusable", "gap_us",
            "windows_suspended", "windows_resumed", "delay_evals", "sleeps", "eval_skips", "plan_deferred",
            "probe_backed_off", "ladders_stretched", "probe_backoff_broken",
        ), 0)
        # the plan solver's accounting: per step [count, ms] (PLAN_STEPS; "open" / "update" are
        # outside the ladder solves and the verdict they make), and per relationship [solves, ms,
        # memo hits, tokens, ladder levels, fruitless probes, their ms, slow solves] of its probe and
        # ladder solves since the process started, kept when it leaves the universe
        if self._wckpt_s > 0.0:  # (not counted when off: the session's counters stay as they were)
            self._n.update(window_updates_held=0, window_checkpoints=0, window_checkpoint_rows=0)
        self._plan: dict[str, list[float]] = {k: [0, 0.0] for k in PLAN_STEPS}
        self._plan_rel: dict[str, list[float]] = {}
        self._slow_solves = 0
        # the probe solve's cost clock (seconds; tests replace it)
        self.clock: Callable[[], float] = time.perf_counter
        # slow fruitless probes back off (observe.probe_backoff_*; fraction 0 = off): per relationship
        # [costs ms of its last fruitless probe solves in a row (up to 3), wall ms of the last, wait ms]
        self._backoff_frac = float(obs.probe_backoff_fraction)
        self._backoff_free_ms = float(obs.probe_backoff_free_ms)
        self._backoff_max_ms = float(obs.probe_backoff_max_s) * 1000.0
        self._backoff: dict[str, list[Any]] = {}  # (with the (value, size) gaps of those probes)
        self._backoff_guard = str(obs.probe_backoff_guard)
        self._backoff_size_margin = float(obs.probe_backoff_size_margin)
        self._backoff_logged: set[str] = set()
        # an old window's ladder less often (observe.window_ladder_fraction; 0 = off)
        self._ladder_frac = float(obs.window_ladder_fraction)
        # re-solving a standing window less often (observe.window_resolve_*; fraction 0 = off)
        self._resolve_frac = float(obs.window_resolve_fraction)
        self._resolve_max_ms = float(obs.window_resolve_max_s) * 1000.0
        self._resolve_min_age_ms = float(obs.window_resolve_min_age_s) * 1000.0
        # the duty cycle of a window's solves (window_resolve_fraction): after a solve of c ms
        # (c above probe_backoff_free_ms) the next waits c / fraction, at most window_resolve_max_s
        # and half of window_resume_s (so a suspension sees a solve before its resume limit)
        self._duty_max_ms = min(self._resolve_max_ms, self._resume_ms / 2.0) if self._resume_ms > 0 \
            else self._resolve_max_ms
        self._by_duty = False  # the last _may_defer deferred by the duty cycle alone
        if self._backoff_frac > 0.0 or self._resolve_frac > 0.0:  # (not counted when off, like the window checkpoint's)
            self._n.update(probe_backed_off_nogap=0, probe_recovery=0, duty_deferred=0, suspended_unsolved=0,
                           suspended_deferred=0, resume_solves=0)
        # relationships whose last evaluation read only the top of its books (see :meth:`skip`)
        self._top_only: set[str] = set()
        # hot path: skip the default no-op hooks entirely
        self._vp_book_change = None if type(self.vp) is VPHook else getattr(self.vp, "on_book_change", None)
        self._ls_book_update = (
            None if type(self.landscape) is LandscapeHook else getattr(self.landscape, "on_book_update", None)
        )
        self._ls_gap = None if type(self.landscape) is LandscapeHook else getattr(self.landscape, "on_gap", None)
        holds = getattr(self.vp, "holds", None)
        self._vp_holds = None if type(self.vp) is VPHook else (holds if callable(holds) else lambda _rid: True)
        # verification requests and ground truth (apab.observe.verify_requests, apab.observe.truth)
        self.verify = VerifyRequests(settings, store, session_id=self.session_id)
        self.truth = RelTruth(settings, store, session_id=self.session_id)
        self._near_gap = self.verify.near_gap if self.verify.enabled else -math.inf
        restarted = store.close_open_windows("restart")
        self._n["windows_restart_closed"] = restarted
        if restarted:
            log.info("closed %d observation window(s) left open by the previous run (close_reason 'restart')",
                     restarted)

    # ------------------------------------------------------------------ runtime interface
    def set_universe(
        self, evaluators: Mapping[str, RelationshipEvaluator], strata: Mapping[str, str], now_ms: int
    ) -> None:
        """The observed relationships after a (re)load; ``evaluators`` use the REAL settings.
        Windows of relationships no longer present close "unloaded". Never raises."""
        now_ms = int(now_ms)
        self._top_only.clear()  # new definitions, fees, markets: evaluate everything again
        try:
            rels: dict[str, _Rel] = {}
            for rid, ev in evaluators.items():
                stratum = str(strata.get(rid, "") or "")
                old = self._rels.get(rid)
                if old is not None and old.ev is ev:
                    old.stratum = stratum
                    rels[rid] = old
                    continue
                try:
                    relaxed = ev.with_settings(self._relaxed)
                    rels[rid] = _Rel(ev, relaxed, partition_shape(ev), stratum)
                except Exception:
                    self._error("loading relationship", rid)
                    continue
                w = self._windows.get(rid)
                if w is not None:  # a rebound relationship (new definition, fees, markets): solve again at once
                    w.plan_ms = None
                try:  # a reload: the same definition keeps its gap function (rebuilding all of them held the loop)
                    gap = old.gap.rebound(relaxed) if old is not None and old.gap is not None else None
                    rels[rid].gap = gap if gap is not None else GapFunction(relaxed)
                except Exception:
                    self._error("building the gap function", rid)
            for rid, w in list(self._windows.items()):
                if rid not in rels:
                    self._close(w, "unloaded", now_ms)
            gone = [rid for rid in self._rels if rid not in rels]
            for rid in gone:
                self._latest.pop(rid, None)
                self._backoff.pop(rid, None)  # (its plan accounting stays)
                self._near.pop(rid, None)
                self._lose_track(rid)
                self._last_clear.pop(rid, None)
            if gone:
                self._hook(self.landscape, "on_unknown", gone, now_ms)
            self._rels = rels
            index: dict[str, list[str]] = {}
            for rid, rel in rels.items():
                for token_id in rel.ev.token_ids:
                    index.setdefault(token_id, []).append(rid)
            self._token_rids = {t: tuple(r) for t, r in index.items()}
            self._traits.reset()
        except Exception:
            self._error("set_universe")
        self._hook(self.vp, "on_universe", frozenset(self._rels), now_ms)
        self._hook(self.verify, "set_definitions", evaluators)
        self._hook(self.truth, "on_universe", evaluators, now_ms)

    def on_universe_entries(self, entries: list[Any], now_ms: int) -> None:
        """The runtime's universe entries after a (re)load (panel key, stratum, pi, provenance):
        verification requests of the panel sample, panel keys of the ground-truth rows."""
        self._top_only.clear()
        self._hook(self.verify, "on_universe", entries, int(now_ms))
        keys = {e.relationship.id: e.panel_key for e in entries if getattr(e, "panel_key", "")}
        if keys:
            self._hook(self.truth, "set_panel_keys", keys)

    def note_closed_time(self, condition_id: str, closed_ms: int | None, resolved_ms: int | None = None) -> None:
        """Gamma's closedTime (and umaEndDate) of a market found resolved (before
        :meth:`on_market_resolved`)."""
        self._hook(self.truth, "note_closed_time", condition_id, closed_ms, resolved_ms)

    def note_covered(self, rid: str, start_ms: int) -> None:
        """A coverage interval of ``rid`` started (ground truth: its first coverage)."""
        self._hook(self.truth, "note_covered", rid, start_ms)

    def set_market_checks(self, checks: Mapping[str, int | None]) -> None:
        """Which markets have a CLOB market-info record, and when it was fetched (epoch ms;
        None or absent: never checked). Replaces the previous mapping (a copy is kept): call it
        again, or :meth:`set_market_check`, when a check completes. Windows opening on a market
        without a record get ``fee_checked = 0``; ``fee_info_age_s`` is the oldest record's age
        among the basket's markets."""
        self._checks = dict(checks)

    def set_market_check(self, condition_id: str, fetched_ms: int | None) -> None:
        self._checks[condition_id] = fetched_ms

    def observe(self, rid: str, books: OrderBookStore, *, now_mono: float, now_ms: int) -> None:
        """Evaluate one dirty relationship and record. Never raises (errors are logged and
        counted)."""
        if self._closed:
            return
        t0 = time.perf_counter()
        try:
            self._observe(rid, books, now_mono, int(now_ms))
        except Exception:
            self._error("observe", rid)
        finally:
            self._n["eval_ms"] += (time.perf_counter() - t0) * 1000.0

    def on_book_change(self, token_id: str, now_ms: int) -> None:
        """A book changed (hot path, O(1)): counted and forwarded to the hooks."""
        self._n["book_updates"] += 1
        try:
            if self._ls_book_update is not None:
                for rid in self._token_rids.get(token_id, ()):
                    self._ls_book_update(rid)
            if self._vp_book_change is not None:
                self._vp_book_change(token_id)
        except Exception:
            self._hook_failed("on_book_change")

    def tick(self, books: OrderBookStore, *, now_mono: float, now_ms: int) -> None:
        """About once a second: samples whose interval has passed, suspended windows whose
        resume time is up (closed at their last sighting), overdue ladders (re-evaluating those
        windows), then the hooks' ticks. (Open-window time goes to the landscape at each sighting.)"""
        if self._closed:
            return
        now_ms = int(now_ms)
        perf = time.perf_counter
        t0 = perf()
        ladders = 0
        try:
            self._ladder_allowance = self._ladders_per_tick
            self._roll_day(now_ms)
            for w in list(self._windows.values()):
                self._write_sample(w, now_ms)
                if w.suspended_since is not None and now_ms - w.suspended_since > self._resume_ms:
                    self._close(w, w.suspend_reason, now_ms, at_last_seen=True)
            if self._wckpt_s > 0.0:  # the open windows' running state, every window_checkpoint_s
                if self._wckpt_mono is None:
                    self._wckpt_mono = now_mono
                elif now_mono - self._wckpt_mono >= self._wckpt_s:
                    self.checkpoint_windows(now_mono)
            t1 = perf()
            due = sorted(
                (w for w in self._windows.values()
                 if w.suspended_since is None and self._ladder_due(w, now_ms)),
                key=lambda w: w.ladder_ms,
            )
            for w in due:
                if self._ladder_allowance > 0:
                    self.observe(w.rid, books, now_mono=now_mono, now_ms=now_ms)
                    ladders += 1
                else:
                    self._defer_ladder(w)
        except Exception:
            self._error("tick")
            t1 = perf()
        t2 = perf()
        self._hook(self.vp, "tick", books, now_ms)
        t3 = perf()
        self._hook(self.landscape, "tick", now_ms)
        # ms per step of this tick (the runtime's job_slow line of the tick carries them)
        self.tick_steps = {"observer.samples": (t1 - t0) * 1000.0, f"observer.ladders_x{ladders}": (t2 - t1) * 1000.0,
                           "observer.vpositions": (t3 - t2) * 1000.0, "observer.landscape": (perf() - t3) * 1000.0}

    def recheck_ids(self) -> set[str]:
        """Relationships with an open window (the runtime re-evaluates them periodically, so a
        window closes even when its books go quiet or stale)."""
        return set(self._windows)

    def latest_gap(self, rid: str) -> tuple[Gap, int] | None:
        """The gap of the relationship's latest evaluation and its wall ms; None before any, or
        when its latest evaluation had an unusable book (or it left the universe)."""
        return self._latest.get(rid)

    def next_due_ms(self) -> int | None:
        """When the next delay-profile re-evaluation is due (wall ms), None when none is."""
        return self._timers[0][0] if self._timers else None

    def due_rechecks(self, now_ms: int) -> list[str]:
        """Relationships to re-evaluate NOW for their window's delay profile (opened + 100 ms,
        1 s, 10 s), whether or not a book changed; each due moment is handed out once."""
        out: list[str] = []
        now_ms = int(now_ms)
        timers = self._timers
        while timers and timers[0][0] <= now_ms:
            _due, _seq, rid, wid = heapq.heappop(timers)
            w = self._windows.get(rid)
            if w is not None and w.id == wid and rid not in out:
                out.append(rid)
        self._n["delay_evals"] += len(out)
        return out

    def on_sleep(self, start_ms: int, end_ms: int) -> None:
        """The runtime saw the machine sleep or the loop stall from ``start_ms`` to ``end_ms``:
        open windows close at their last sighting ("sleep"), nothing is known about any gap from
        ``start_ms`` until the next evaluation (landscape, lead times)."""
        if self._closed:
            return
        self._n["sleeps"] += 1
        try:
            for w in list(self._windows.values()):
                self._close(w, "sleep", int(end_ms), at_last_seen=True)
            self._near.clear()
            self._track_since.clear()
            self._clear_ms.clear()
            self._top_only.clear()
        except Exception:
            self._error("on_sleep")
        self._hook(self.landscape, "on_unknown", None, int(start_ms))

    def shed(self, rids: Iterable[str], now_ms: int) -> None:
        """The relationships stop being followed (a load controller sheds them): their windows
        close at their last sighting ("shed"); their gaps become unknown."""
        rids = list(rids)
        try:
            for rid in rids:
                w = self._windows.get(rid)
                if w is not None:
                    self._close(w, "shed", int(now_ms), at_last_seen=True)
                self._latest.pop(rid, None)
                self._near.pop(rid, None)
                self._lose_track(rid)
        except Exception:
            self._error("shed")
        self._hook(self.landscape, "on_unknown", rids, int(now_ms))

    def relationships_of(self, token_ids: Iterable[str]) -> set[str]:
        """The observed relationships holding any of these tokens (e.g. to re-evaluate them when
        ``OrderBookStore.drain_usability_changes()`` reports their usability changed)."""
        out: set[str] = set()
        for t in token_ids:
            out.update(self._token_rids.get(t, ()))
        return out

    def resolution_candidates(self, now_ms: int) -> set[str]:
        out = self._hook(self.vp, "resolution_candidates", int(now_ms))
        truth = self._hook(self.truth, "resolution_candidates", int(now_ms))
        try:
            return (set(out) if out else set()) | (set(truth) if truth else set())
        except Exception:
            self._hook_failed("resolution_candidates")
            return set()

    def on_market_resolved(self, condition_id: str, prices: tuple[float, float] | None, now_ms: int) -> None:
        """A market resolved: windows whose basket holds it close "excluded"; the virtual
        positions learn the prices."""
        now_ms = int(now_ms)
        try:
            for w in list(self._windows.values()):
                if condition_id in w.basket_cids:
                    self._close(w, "excluded", now_ms)
        except Exception:
            self._error("on_market_resolved")
        self._hook(self.vp, "on_market_resolved", condition_id, prices, now_ms)
        self._hook(self.truth, "on_market_resolved", condition_id, prices, now_ms)

    def counters(self) -> dict[str, float]:
        """windows_open, windows_today, relationships, evals, quick_skips, solves, errors, ... plus
        the store's (dropped_samples, dropped_marks, flush_errors, ...) and the hooks' (e.g.
        vps_open; a name already taken gets a "vp_" / "landscape_" prefix)."""
        out: dict[str, float] = dict(self._n)
        out["windows_open"] = len(self._windows)
        out["windows_today"] = self._windows_today
        out["relationships"] = len(self._rels)
        for rel in self._rels.values():  # relationships per solver shape (beside gap_us_<shape> / gaps_<shape>)
            keys = _SHAPE_KEYS.get(getattr(rel.gap, "shape", None))
            if keys is not None:
                out[keys[2]] = out.get(keys[2], 0) + 1
        sources = (("", self.store.counters), ("vp_", getattr(self.vp, "counters", None)),
                   ("landscape_", getattr(self.landscape, "counters", None)),
                   ("verify_", getattr(self.verify, "counters", None)), ("truth_", getattr(self.truth, "counters", None)))
        for prefix, fn in sources:
            if fn is None:
                continue
            try:
                extra = fn() or {}
                for key, value in extra.items():
                    out[key if key not in out else f"{prefix}{key}"] = value
            except Exception:
                self._hook_failed("counters")
        return out

    def close(self, reason: str, now_ms: int) -> None:
        """Close every open window with ``reason`` (e.g. "stopped"); virtual positions stay open
        (they persist across runs). Further calls do nothing. Never raises."""
        if self._closed:
            return
        now_ms = int(now_ms)
        try:
            for w in list(self._windows.values()):
                self._close(w, reason, now_ms, at_last_seen=w.suspended_since is not None)
        except Exception:
            self._error("close")
        self._closed = True
        self._top_only.clear()
        self._hook(self.vp, "close", now_ms)
        self._hook(self.landscape, "close", now_ms)

    def skip(self, rid: str, books: OrderBookStore, now_ms: int) -> bool:
        """Instead of :meth:`observe` (``observe.eval_on_top_change_only``): True when the
        evaluation can be skipped because its result is known - the relationship's last
        evaluation read only the top of its books (a usable gap at or above the skip threshold,
        so no solver; no open or suspended window, no virtual position, no pending "near"
        request; fee schedules whose cheapest ask is the lowest one) and nothing it read has
        changed since (:meth:`GapFunction.unchanged`: changes below the top of the book only).
        The gap is then what it was: the relationship counts as seen clear now (latest gap,
        last clear evaluation), nothing is recorded (the landscape's time-weighted statistics
        hold the value until the next evaluation; its per-evaluation counters do not count a
        skip). False: evaluate."""
        if rid not in self._top_only or self._closed:
            return False
        rel = self._rels.get(rid)
        latest = self._latest.get(rid)
        try:
            if rel is None or rel.gap is None or latest is None or not rel.gap.unchanged(books):
                return False
        except Exception:
            self._error("skip", rid)
            return False
        now_ms = int(now_ms)
        self._n["eval_skips"] += 1
        self._latest[rid] = (latest[0], now_ms)
        self._clear_ms[rid] = self._last_clear[rid] = now_ms
        return True

    def _top_only_eval(self, rid: str, gres: GapResult | None, run: bool) -> bool:
        """Whether the evaluation just made read nothing but the top of the relationship's
        books, so that its result stands until the top changes (see :meth:`skip`)."""
        if gres is None or gres.gap is None or run or gres.may_have_plan(self._skip) or rid in self._windows:
            return False
        if self._vp_holds is not None and self._vp_holds(rid):
            return False
        return gres.gap.value > self._near_gap or self.verify.near_settled(rid)

    # ------------------------------------------------------------------ the plan solver's load
    def plan_costs(self, n: int = PLAN_TOP_N) -> dict[str, Any]:
        """``process.cpu.plan`` (docs/observe_status.md): ms and count of each plan step since the
        process started (``<step>_ms`` / ``<step>_n``, :data:`PLAN_STEPS`), the solver's LP
        relaxations against its branch and bound (every caller in the process:
        :data:`apab.arb.solver.SOLVE_STATS`), memo hits, deferred re-solves, and ``top``: the ``n``
        relationships with the most plan-solver time (probe and ladder solves)."""
        out: dict[str, Any] = {}
        for k, (count, ms) in self._plan.items():
            out[f"{k}_ms"] = round(ms, 1)
            out[f"{k}_n"] = int(count)
        st = SOLVE_STATS
        out.update(lp_relax_n=int(st[0]), lp_relax_ms=round(st[1] * 1000.0, 1), branch_bound_n=int(st[2]),
                   branch_bound_ms=round(st[3] * 1000.0, 1), rounding_resolves=int(st[4]),
                   solves=int(self._n["solves"]), memo_hits=int(self._n["solver_memo_hits"]),
                   plan_deferred=int(self._n["plan_deferred"]), windows_open=len(self._windows),
                   highs_threads=int(_solver.HIGHS_THREADS), slow_solves=self._slow_solves,
                   probe_backed_off=int(self._n["probe_backed_off"]),
                   probe_backoff_broken=int(self._n["probe_backoff_broken"]),
                   ladders_stretched=int(self._n["ladders_stretched"]))
        for k in ("probe_backed_off_nogap", "probe_recovery", "duty_deferred", "suspended_unsolved",
                  "suspended_deferred", "resume_solves"):
            out[k] = int(self._n.get(k, 0))
        top: list[dict[str, Any]] = []
        for rid, per in heapq.nlargest(n, self._plan_rel.items(), key=lambda kv: kv[1][1]):
            w = self._windows.get(rid)
            top.append({"id": rid, "solves": int(per[0]), "ms": round(per[1], 1), "memo_hits": int(per[2]),
                        "window_open": w is not None, "window_since_ms": w.opened_ms if w is not None else None,
                        "tokens": int(per[3]), "levels": int(per[4]), "fruitless": int(per[5]),
                        "fruitless_ms": round(per[6], 1), "slow": int(per[7]), "backed_off": int(per[8]),
                        "tracked": rid in self._rels})
        out["top"] = top
        return out

    def _plan_cost(self, rid: str, ms: float, tokens: Sequence[TokenInput]) -> None:
        """One probe or ladder solve of ``rid`` (``ms``) on these inputs (their tokens and levels)."""
        per = self._plan_rel.get(rid)
        if per is None:
            per = self._plan_rel[rid] = [0, 0.0, 0, 0, 0, 0, 0.0, 0, 0]
        per[0] += 1
        per[1] += ms
        per[3] = len(tokens)
        per[4] = sum(len(t.asks) + len(t.bids) for t in tokens)
        if ms > SLOW_SOLVE_MS:
            per[7] += 1
            self._slow_solves += 1

    def _fruitless(self, rid: str, ms: float, now_ms: int, gres: GapResult | None = None) -> None:
        """A probe solve of ``rid`` found no plan (or raised) after ``ms`` at the gap ``gres``:
        counted; with the back-off on, its wait follows the last three in a row
        (:meth:`_backing_off`), each with the gap it was made at (a probe without a known gap -
        unusable or inconsistent books, a gap error - enters the row with no gap: it never ends a
        wait by the gap guard, and it does not wipe the row, so unusable books cannot switch the
        back-off off)."""
        step = self._plan["fruitless"]
        step[0] += 1
        step[1] += ms
        per = self._plan_rel.get(rid)
        if per is not None:
            per[5] += 1
            per[6] += ms
        if self._backoff_frac <= 0.0:
            return
        st = self._backoff_state(rid)
        costs, gaps = st[0], st[3]
        g = None if gres is None or gres.inconsistent else gres.gap
        costs.append(ms)
        gaps.append(None if g is None else (float(g.value), float(g.size)))
        if len(costs) > 3:
            del costs[0]
            del gaps[0]
        st[1] = now_ms
        d = min(costs) if len(costs) == 3 else 0.0
        wait = min(max(0.0, d - self._backoff_free_ms) / self._backoff_frac, self._backoff_max_ms) if d else 0.0
        st[2] = wait
        if wait > 0.0 and rid not in self._backoff_logged:
            self._backoff_logged.add(rid)
            log.info("observer: %s backs off: its last three probe solves found no plan, the cheapest took "
                     "%.0f ms; it waits %.1f s (observe.probe_backoff_*; once per relationship and process)",
                     rid, d, wait / 1000.0)

    def _backoff_state(self, rid: str) -> list[Any]:
        """``rid``'s back-off row: [costs, wall ms of the last, wait ms, gaps, books unusable at
        its last evaluation in the back-off, recovery probe used in this wait]."""
        st = self._backoff.get(rid)
        if st is None:
            st = self._backoff[rid] = [[], 0, 0.0, [], False, False]
        elif len(st) < 6:
            st.extend([[], 0, 0.0, [], False, False][len(st):])
        return st

    def _backing_off(self, rid: str, now_ms: int, gres: GapResult | None = None) -> bool:
        """Whether ``rid``'s next probe solve must wait (observe.probe_backoff_*): its last three probe
        solves in a row found nothing and the cheapest of them took d > free ms; it waits
        min((d - free) / fraction, max) after the last one. A probe that finds a plan resets it.
        The wait ends at once (``probe_backoff_broken``) when the current gap is better than
        at each of those three probes: its value below their smallest by the gap's margin
        (``probe_backoff_guard`` "value" or "value_size") or its size above their largest by
        ``probe_backoff_size_margin`` ("value_size"); the guard compares with the probes that had a gap.
        It holds whatever the gap's state: without a gap (a needed book unusable, a gap error)
        only the wait counts, except ONE probe at once (``probe_recovery``) when the books are usable
        again after an evaluation in the wait found them unusable (a window may have appeared while
        they were): once a wait, the allowance comes back with the next probe the wait lets through.
        So at most two probes a wait, whatever the books do."""
        st = self._backoff.get(rid)
        if st is None:
            return False
        if len(st) < 6:
            st = self._backoff_state(rid)
        unusable = gres is not None and gres.gap is None
        was_unusable, st[4] = st[4], unusable
        if st[2] <= 0.0 or now_ms - st[1] >= st[2]:
            st[5] = False
            return False
        g = gres.gap if gres is not None else None
        if g is not None and was_unusable and not st[5]:
            st[5] = True
            self._n["probe_recovery"] += 1
            return False
        known = [x for x in st[3] if x is not None]
        if self._backoff_guard != "none" and g is not None and known:
            value, size = float(g.value), float(g.size)
            better = math.isfinite(value) and value < min(v for v, _ in known) - float(gres.margin)
            if not better and self._backoff_guard == "value_size":
                top = max(z for _, z in known)
                better = math.isfinite(size) and math.isfinite(top) and size > top * (1.0 + self._backoff_size_margin)
            if better:
                self._n["probe_backoff_broken"] += 1
                return False
        return True

    def _backed_off(self, rid: str, gres: GapResult | None, gap_yes: float | None, gap_no: float | None,
                    view: FreshBooks, now_ms: int) -> None:
        """An evaluation during a back-off: the gap (recorded as always) allows a plan, the probe
        waits. Its plan is unknown, so it is NOT a clear evaluation (``_clear_ms`` / ``_last_clear``
        stay at the last real one); the landscape counts the evaluation and its gaps, no opportunity
        claimed either way (no profit); the virtual positions are valued as always."""
        self._n["probe_backed_off"] += 1
        per = self._plan_rel.get(rid)
        if per is not None:
            per[8] += 1
        if gres is None or gres.gap is None:  # no known gap
            self._n["probe_backed_off_nogap"] += 1
        if gres is not None and gres.gap is None:  # unusable books: the continuity is lost, as when solved
            self._lose_track(rid)
        else:
            self._track_since.setdefault(rid, now_ms)
        self._hook(self.landscape, "on_evaluation", rid, now_ms, gap_yes, gap_no, False, None)
        self._hook(self.vp, "on_evaluated", rid, view, now_ms)

    def _ladder_due(self, w: _Window, now_ms: int) -> bool:
        """Whether the window's periodic size ladder is due: every observe.ladder_interval_s, or with
        observe.window_ladder_fraction every max(ladder_interval_s, fraction x its age) at most
        window_resolve_max_s (counted as ladders_stretched once a time it waits longer)."""
        since = now_ms - w.ladder_ms
        if self._ladder_frac <= 0.0:
            return since >= self._ladder_every_ms
        every = max(self._ladder_every_ms, min(self._ladder_frac * (now_ms - w.opened_ms), self._resolve_max_ms))
        if since >= every:
            return True
        if since >= self._ladder_every_ms and not w.ladder_stretched:
            w.ladder_stretched = True
            self._n["ladders_stretched"] += 1
        return False

    def _plan_due(self, w: _Window, now_ms: int, rel: _Rel | None = None, known: bool = True) -> bool:
        """Whether the window's plan must be solved at this evaluation by the re-solve schedule
        (observe.window_resolve_*): always with the setting off, for a suspended window, one never
        solved since a reload rebound it, at a delay of its profile (opened + 100 ms / 1 s / 10 s)
        not yet seen, with its size ladder due (observe.ladder_interval_s: the ladder rows and the
        tick's re-evaluations as without the schedule), in a new UTC hour (each hour of the
        landscape gets its best profit from a solve in it) - :meth:`_forced_due`. Otherwise (with
        ``rel``) never while the relationship's duty cycle waits (:meth:`_duty_due`: a solve
        dearer than probe_backoff_free_ms was made less than cost / fraction ago); then always for
        one younger than the minimum age or without a known gap (``known`` False), else once
        min(fraction x age, max) has passed since the last solve."""
        if self._forced_due(w, now_ms):
            return True
        if rel is not None and not self._duty_due(rel, now_ms):
            return False
        age = now_ms - w.opened_ms
        if not known or age < self._resolve_min_age_ms:
            return True
        return now_ms - w.plan_ms >= min(self._resolve_frac * age, self._resolve_max_ms)

    def _forced_due(self, w: _Window, now_ms: int) -> bool:
        """The solves of a window that neither the schedule nor the duty cycle may defer (see
        :meth:`_plan_due`); bounded per window: three delays, a ladder every ladder interval, one
        an hour, one after a reload."""
        if self._resolve_frac <= 0.0 or w.plan_ms is None or w.suspended_since is not None:
            return True
        if self._ladder_due(w, now_ms):
            return True
        if now_ms // HOUR_MS != w.plan_ms // HOUR_MS:
            return True
        age = now_ms - w.opened_ms
        return any(d not in w.delays and age >= d for d in DELAYS_MS)

    def _duty_wait(self, rel: _Rel) -> float:
        """How long after its last solve the relationship's window may not be re-solved: its
        cost / window_resolve_fraction when the cost is over probe_backoff_free_ms (else 0: cheap
        relationships are not held back), at most window_resolve_max_s and window_resume_s / 2."""
        c = rel.cost_ms
        if self._resolve_frac <= 0.0 or c <= self._backoff_free_ms:
            return 0.0
        return min(c / self._resolve_frac, self._duty_max_ms)

    def _duty_due(self, rel: _Rel, now_ms: int) -> bool:
        """Whether the duty cycle lets the relationship's window be re-solved now."""
        return rel.solved_at is None or now_ms - rel.solved_at >= self._duty_wait(rel)

    def _suspended_due(self, rel: _Rel, w: _Window, view: FreshBooks, now_ms: int) -> bool:
        """Whether a suspended window is re-solved at this evaluation: when the duty cycle allows
        it, once its resume time is up (the solve decides "replaced" / "gone" as always), and at
        once when its basket's books are all usable again after an evaluation that found them not
        (the resume decision) - such a solve outside the cycle once per wait (``resume_solves``),
        so a basket flapping usable / unusable costs at most two solves a wait. Otherwise it waits:
        a later solve resumes it (``end_ms`` of the suspension then that solve's time)."""
        back = all(view.usable(t) for t in w.basket_tokens)
        was, w.back = w.back, back
        if self._duty_due(rel, now_ms) or now_ms - w.suspended_since > self._resume_ms:
            return True
        if back and not was and (rel.extra_at is None or now_ms - rel.extra_at >= self._duty_wait(rel)):
            rel.extra_at = now_ms
            self._n["resume_solves"] += 1
            return True
        return False

    def _may_defer(self, rel: _Rel, w: _Window, gres: GapResult | None, view: FreshBooks,
                   now_ms: int) -> tuple[float, float] | None:
        """An evaluation of an open window whose gap allows a plan may skip the plan solve: the
        schedule says it is not due (:meth:`_plan_due`) and nothing the solver would see at once
        decides the window - the gap is usable and its books consistent (the solver path marks
        inconsistent books dirty), every market of its basket tradeable (else it closes
        "excluded"), every token of its basket with a fresh book (else it is suspended), and the
        last plan still feasible on these books (:meth:`_plan_holds`: else the solver might close
        it, or find another basket). Returns that plan's (profit, cost) on these books, None: solve."""
        self._by_duty = False
        if gres is None or gres.inconsistent:
            return None
        known = gres.gap is not None
        if self._plan_due(w, now_ms, rel, known):
            return None
        markets = rel.ev.markets
        for cid in w.basket_cids:
            m = markets.get(cid)
            if m is None or not m.tradeable or m.taker_delay_ms != 0:
                return None
        if not all(view.usable(t) for t in w.basket_tokens):
            return None
        held = self._plan_holds(rel, w, view)
        if held is not None:  # deferred by the duty cycle alone: the schedule (or no gap) would solve
            self._by_duty = not known or self._plan_due(w, now_ms)
        return held

    def _plan_holds(self, rel: _Rel, w: _Window, view: FreshBooks) -> tuple[float, float] | None:
        """Whether the window's last plan is still a feasible plan of the relaxed solver's model on
        the current books, so that the solver would find a plan now (one at least as good): each
        leg's shares re-priced on its token's current ask ladder (built as the solver's inputs
        are), with the model's own arithmetic - the order's segment at the deepest level it
        reaches (``limit_unit_values``, ``walk_ladder``), its minimum size and notional - and
        the plan's budget at limit prices and its guaranteed profit, at limit prices and walked,
        against the probe's minimum. Then deferring the solve cannot miss or delay a close: the
        window is open by the solver's own verdict. Any doubt (a leg without a book or ladder,
        changed order minimums, inconsistent books): False."""
        found = w.found
        if found is None:
            return None
        plan = found[0]
        legs = plan.buys
        if not legs or plan.sells:
            return None
        ev = rel.relaxed
        cids = {leg.token.condition_id for leg in legs}
        books: dict[str, BookSnapshot] = {}
        for cid in cids:
            m = ev.markets.get(cid)
            if m is None:
                return None
            for t in (m.yes_token_id, m.no_token_id):
                book = view.fresh(t)
                if book is not None:
                    books[t] = book
        stub = _BasketRel(ev.rel.id, [rm for rm in ev.rel.markets if rm.condition_id in cids])
        inputs = {t.token_id: t for t in build_token_inputs(stub, ev.markets, books, ev.settings)}
        limit_cost = walked = 0.0
        for leg in legs:
            old, tok, q = leg.token, inputs.get(leg.token.token_id), float(leg.shares)
            if tok is None or (tok.min_order_size, tok.size_step, tok.max_buy_shares, tok.min_buy_notional) != (
                    old.min_order_size, old.size_step, old.max_buy_shares, old.min_buy_notional):
                return None
            levels = [lv for lv in tok.asks if lv.size > EPS]
            try:
                value, _limit, taken = walk_ladder(levels, q)
            except ValueError:  # not enough depth any more
                return None
            i = len(taken) - 1
            if i < 0:
                return None
            units = limit_unit_values(levels[:i + 1], buy=True)
            depth = sum(lv.size for lv in levels[:i])
            notional = sum(lv.price * lv.size for lv in levels[:i])
            lo = max(depth, _ceil_step(tok.min_order_size, tok.size_step))
            need = tok.min_buy_notional - notional
            if need > EPS:  # (as the model's segment: notional + price * (q - depth) >= the minimum)
                lo = max(lo, _ceil_step(depth + need / levels[i].price, tok.size_step)) if levels[i].price > 0 \
                    else math.inf
            cap = math.inf if tok.max_buy_shares is None else float(tok.max_buy_shares)
            if q + EPS < lo or q > min(depth + levels[i].size, cap) + EPS:
                return None
            limit_cost += q * units[-1]
            walked += value
        payout = float(plan.worst_case_payout)
        min_profit = max(float(ev.settings.strategy.min_profit_usd), 1e-9)
        if limit_cost <= self._probe + 1e-6 and payout - limit_cost >= min_profit and payout - walked >= min_profit:
            return payout - walked, walked  # what the last plan is worth now: a lower bound of the solver's
        return None

    def _deferred(self, rid: str, w: _Window, now_ms: int, gap_yes: float | None, gap_no: float | None,
                  view: FreshBooks, now_plan: tuple[float, float], known: bool = True) -> None:
        """An evaluation whose plan solve was deferred: its last plan is still feasible
        (:meth:`_plan_holds`), so the window is seen open (last_seen_ms, observations, the
        landscape's open time). The time-weighted profit closes the stretch since the last
        sighting with the value that held and goes on with that plan re-priced on these books
        (``now_plan``: its profit and walked cost), the peak may rise to it; the basket,
        samples (``w.last``: the solver's values), ladders and delays wait for the next solve. No
        full token inputs, no solve. Without a known gap (``known`` False: a book outside the
        basket unusable) the relationship's continuity is lost, as at a solved evaluation."""
        self._n["plan_deferred"] += 1
        if known:
            self._track_since.setdefault(rid, now_ms)
        else:
            self._lose_track(rid)
        if now_ms > w.last_seen_ms:
            dt = now_ms - w.last_seen_ms
            w.profit_ms += self._held(w) * dt
            w.observed_ms += dt
            self._hook(self.landscape, "on_window_time", rid, w.last_seen_ms, now_ms)
        w.observations += 1
        w.last_seen_ms = max(w.last_seen_ms, now_ms)
        profit, cost = now_plan
        w.held = profit
        fields: dict[str, Any] = {"observations": w.observations, "last_seen_ms": w.last_seen_ms,
                                  **self._tw_fields(w, profit)}
        if profit > w.peak_profit:
            roi = profit / cost if cost > 0 else 0.0
            w.peak_profit, w.peak_roi, w.peak_ms = profit, roi, now_ms
            fields.update(peak_profit=profit, peak_roi=roi, peak_ms=now_ms)
        self._running(w, fields)
        self._write_sample(w, now_ms)
        self._hook(self.landscape, "on_evaluation", rid, now_ms, gap_yes, gap_no, True, None)
        self._hook(self.vp, "on_evaluated", rid, view, now_ms)

    def _unsolved(self, rid: str, gres: GapResult | None, gap_yes: float | None, gap_no: float | None,
                  view: FreshBooks, now_ms: int) -> None:
        """An evaluation of a window whose solve the duty cycle skipped (suspended, or just
        suspended without a solve): as an evaluation without a plan on unusable books, but never a
        clear one (its plan is unknown); the landscape counts it with its gaps and no profit, the
        virtual positions are valued as always."""
        if gres is not None and gres.gap is None:
            self._lose_track(rid)
        else:
            self._track_since.setdefault(rid, now_ms)
        self._hook(self.landscape, "on_evaluation", rid, now_ms, gap_yes, gap_no, False, None)
        self._hook(self.vp, "on_evaluated", rid, view, now_ms)

    # ------------------------------------------------------------------ evaluation
    def _observe(self, rid: str, books: OrderBookStore, now_mono: float, now_ms: int) -> None:
        rel = self._rels.get(rid)
        if rel is None:
            self._n["unknown_relationships"] += 1
            return
        self._n["evals"] += 1
        self._top_only.discard(rid)
        view = FreshBooks(books, self._max_age_ms)
        gap_yes = gap_no = None
        run = True
        gres = self._gap(rid, rel, view, now_ms)
        if gres is not None:
            run = gres.may_have_plan(self._skip)
        if rel.shape is not None:
            gap_yes, gap_no, maybe = quick_filter(rel.relaxed, rel.shape, view.fresh)
            run = run and maybe  # either proof that no basket exists skips the solver
        if not run:
            self._n["quick_skips"] += 1
        w = self._windows.get(rid)
        if run and w is not None and self._resolve_frac > 0.0:
            if w.suspended_since is None:
                if (now_plan := self._may_defer(rel, w, gres, view, now_ms)) is not None:
                    if self._by_duty:
                        self._n["duty_deferred"] += 1
                    self._deferred(rid, w, now_ms, gap_yes, gap_no, view, now_plan,
                                   known=gres is None or gres.gap is not None)
                    return
                # a basket book unusable while the duty cycle waits: suspended without a solve
                if (gres is not None and not gres.inconsistent and not self._duty_due(rel, now_ms)
                        and not self._forced_due(w, now_ms)
                        and not all(view.usable(t) for t in w.basket_tokens)):
                    self._n["suspended_unsolved"] += 1
                    self._no_plan(rel, w, view, "no fresh books", now_ms)
                    self._unsolved(rid, gres, gap_yes, gap_no, view, now_ms)
                    return
            elif (gres is None or not gres.inconsistent) and not self._suspended_due(rel, w, view, now_ms):
                self._n["suspended_deferred"] += 1  # a suspended window waits for its duty cycle
                self._unsolved(rid, gres, gap_yes, gap_no, view, now_ms)
                return
        found: Found | None = None
        tokens: list[TokenInput] = []
        reason = "no arbitrage"
        # (contradicting books: the gap is no measure then, so the probe runs - the solver path marks
        # them dirty - and enters the three without a gap; no gap or a gap error waits too)
        if (run and w is None and self._backoff_frac > 0.0 and (gres is None or not gres.inconsistent)
                and self._backing_off(rid, now_ms, gres)):
            self._backed_off(rid, gres, gap_yes, gap_no, view, now_ms)
            return
        if run:
            perf = time.perf_counter
            plan = self._plan
            t0 = perf()
            tokens, reason = rel.relaxed.token_inputs(view)
            step = plan["token_inputs"]
            step[0] += 1
            step[1] += (perf() - t0) * 1000.0
            if tokens:
                key = _solver_key(tokens)
                memo = rel.solved
                if memo is not None and memo[0] == key:  # the same inputs as last time: the same answer
                    found = memo[1]
                    self._n["solver_memo_hits"] += 1
                    per = self._plan_rel.get(rid)
                    if per is not None:
                        per[2] += 1
                    if found is not None and self._backoff:
                        self._backoff.pop(rid, None)
                else:
                    self._n["solves"] += 1
                    clock = self.clock
                    t0 = clock()
                    failed = True
                    try:
                        found = rel.relaxed.best_plan(view, self._probe, tokens=tokens)
                        failed = False
                    except (ValueError, ArithmeticError) as exc:
                        self._n["solver_errors"] += 1
                        rel.solved = None
                        log.debug("observer: solver failed for %s: %s", rid, exc)
                        return  # an open window stays as it is until the next evaluation
                    finally:
                        ms = (clock() - t0) * 1000.0
                        rel.cost_ms, rel.solved_at = ms, now_ms  # the duty cycle's clock
                        step = plan["probe"]
                        step[0] += 1
                        step[1] += ms
                        self._plan_cost(rid, ms, tokens)
                        if failed or found is None:
                            self._fruitless(rid, ms, now_ms, gres)
                        elif self._backoff:
                            self._backoff.pop(rid, None)
                    rel.solved = (key, found)
                reason = "ok" if found is not None else "no arbitrage"
        usable = not ((gres is not None and gres.gap is None) or reason == "no fresh books")
        if usable:
            self._track_since.setdefault(rid, now_ms)
        else:
            self._lose_track(rid)
        profit: float | None = None
        if found is None:
            if w is not None:
                self._no_plan(rel, w, view, reason, now_ms)
        else:
            plan, settlement = found
            profit = float(plan.worst_case_payout - plan.cost)
            basket = tuple(sorted(leg.token.token_id for leg in plan.buys))
            if w is not None and w.suspended_since is not None and (
                    basket != w.basket_tokens or now_ms - w.suspended_since > self._resume_ms):
                # the books are back with a plan, but another basket or too late: closed at its last
                # sighting, a new one opens now (suspension "replaced": the opportunity did not end)
                self._close(w, w.suspend_reason, now_ms, at_last_seen=True, suspension=("replaced", now_ms))
                w = None
            if w is None:
                self._open(rid, rel, plan, settlement, view, tokens, books, now_mono, now_ms, gres)
            else:
                self._update(rel, w, plan, settlement, view, tokens, now_ms)
        if usable and found is None:
            self._clear_ms[rid] = self._last_clear[rid] = now_ms
        self._hook(self.landscape, "on_evaluation", rid, now_ms, gap_yes, gap_no, found is not None, profit)
        self._hook(self.vp, "on_evaluated", rid, view, now_ms)  # revalue its positions on these books
        try:
            if self._top_only_eval(rid, gres, run):
                self._top_only.add(rid)
        except Exception:
            self._hook_failed("top_only")

    def _lose_track(self, rid: str) -> None:
        """The continuity of the relationship's evaluations is lost (outage, shed, unloaded)."""
        self._track_since.pop(rid, None)
        self._clear_ms.pop(rid, None)
        self._top_only.discard(rid)

    def _censoring(self, rid: str, now_ms: int) -> tuple[int, int]:
        """(tracking_since_ms, left_censored) of a window opening now (see the module docstring)."""
        since: int | None = None
        fn = self.coverage_since
        if fn is not None:
            try:
                since = fn(rid)
            except Exception:
                self._hook_failed("coverage_since")
        if since is None:
            since = self._track_since.get(rid, now_ms)
        clear = self._clear_ms.get(rid)
        return int(since), int(clear is None or clear < since)

    def _gap(self, rid: str, rel: _Rel, view: FreshBooks, now_ms: int) -> GapResult | None:
        """Evaluate the relationship's gap; record it (latest gap, landscape, lead times)."""
        fn = rel.gap
        if fn is None:
            return None
        t0 = time.perf_counter()
        try:
            res = fn.evaluate(view)  # (re-reads only the books that changed, see GapFunction._costs_view)
        except Exception:
            self._n["gap_errors"] += 1
            self._error("gap", rid)
            return None
        us = (time.perf_counter() - t0) * 1e6
        n = self._n
        n["gap_us"] += us
        n["gaps"] += 1
        keys = _SHAPE_KEYS.get(fn.shape)  # (per solver shape: what each kind of relationship costs)
        if keys is not None:
            n[keys[0]] = n.get(keys[0], 0) + us
            n[keys[1]] = n.get(keys[1], 0) + 1
        g = res.gap
        if g is None:
            self._n["gaps_unusable"] += 1
            self._latest.pop(rid, None)
            self._near.pop(rid, None)  # unusable books: the continuity of an episode is lost
        else:
            self._latest[rid] = (g, now_ms)
            self._track_near(rid, g.value, now_ms)
            if g.value <= self._near_gap:
                self._hook(self.verify, "on_near", rid, g, now_ms)
        if self._ls_gap is not None:
            try:
                self._ls_gap(rid, now_ms, None if g is None else g.value, None if g is None else g.size)
            except Exception:
                self._hook_failed("landscape.on_gap")
        return res

    def _track_near(self, rid: str, value: float, now_ms: int) -> None:
        prev = self._near.get(rid)
        cur: list[int | None] = []
        for i, t in enumerate(self._thresholds):
            if not value < t:
                cur.append(None)
            elif prev is None:
                cur.append(_UNKNOWN_START)  # below from the first sighting: its start is unknown
            else:
                since = prev[i]
                cur.append(now_ms if since is None else since)
        self._near[rid] = cur

    def _near_at(self, rid: str, now_ms: int) -> dict[str, int | None]:
        """{threshold: ms the gap has been continuously below it} for the thresholds it is below
        now (None: since before tracking began)."""
        since = self._near.get(rid)
        if since is None:
            return {}
        return {threshold_key(t): (None if s == _UNKNOWN_START else int(now_ms - s))
                for t, s in zip(self._thresholds, since, strict=False) if s is not None}

    def _no_plan(self, rel: _Rel, w: _Window, view: FreshBooks, reason: str, now_ms: int) -> None:
        """An evaluation without a plan for an open (or suspended) window."""
        why = self._close_reason(rel, w, view, reason)
        if why in UNUSABLE_CLOSES:
            why = self._unusable_cause(w, view)
            if w.suspended_since is None:
                self._event(w)  # the suspension's row starts at the row's last_seen_ms
                sid = self.store.insert("obs_window_suspensions", {
                    "window_id": w.id, "session_id": self.session_id, "start_ms": w.last_seen_ms,
                    "detected_ms": now_ms, "reason": why, "outcome": "open" if self._resume_ms > 0 else "lost"})
                if self._resume_ms <= 0:
                    self._close(w, why, now_ms, at_last_seen=True)
                    return
                w.suspended_since, w.suspend_reason, w.suspension_id = now_ms, why, sid
                w.back = False  # its resume solve comes when the basket's books are all usable
                self._n["windows_suspended"] += 1
            elif now_ms - w.suspended_since > self._resume_ms:
                self._close(w, w.suspend_reason, now_ms, at_last_seen=True)
            return
        if w.suspended_since is not None:
            if why == "excluded":
                self._close(w, why, now_ms)
            else:  # the books are back and there is no plan: it ended while we could not see it
                self._close(w, w.suspend_reason, now_ms, at_last_seen=True, suspension=("gone", now_ms))
            return
        self._close(w, why, now_ms, view=view)

    def _unusable_cause(self, w: _Window, view: FreshBooks) -> str:
        """"feed_down" / "lag" when the book store says so for a basket token, else "stale"."""
        for t in w.basket_tokens:
            if view.fresh(t) is None:
                cause = _STATE_REASONS.get(str(unusable_reason(view.store, t)))
                if cause is not None:
                    return cause
        return "stale"

    @staticmethod
    def _close_reason(rel: _Rel, w: _Window, view: FreshBooks, reason: str) -> str:
        for cid in w.basket_cids:
            m = rel.ev.markets.get(cid)
            if m is None or not m.tradeable or m.taker_delay_ms != 0:
                return "excluded"
        if reason == "no tradeable markets":
            return "excluded"
        if reason == "no fresh books" or any(view.fresh(t) is None for t in w.basket_tokens):
            return "stale"
        return "gone"

    @staticmethod
    def _metrics(plan: Plan, view: FreshBooks) -> tuple[float, float, float, float, float, float, float | None]:
        """(cost, payout, profit, roi, edge, profit_at_limits, book_age_ms) of a plan."""
        cost = float(plan.cost)
        payout = float(plan.worst_case_payout)
        profit = payout - cost
        roi = profit / cost if cost > 0 else 0.0
        edge = profit / payout if payout > 0 else 0.0
        age: float | None = None
        for leg in plan.buys:
            silence = view.silence_ms(leg.token.token_id)
            if silence is not None and (age is None or silence > age):
                age = silence
        return cost, payout, profit, roi, edge, payout - float(plan.cost_at_limits), age

    def _legs_meta(self, plan: Plan, view: FreshBooks, now_ms: int) -> tuple[dict[str, list[Any]] | None, int | None,
                                                                            int | None]:
        """Per bought leg (columnar, basket order): exchange-timestamp age, receive age, socket
        lag, reconnect age, snapshot age (ms) and state, from ``OrderBookStore.meta()``; and the
        flags opened_under_lag / opened_after_reconnect (None when unknown)."""
        cols: dict[str, list[Any]] = {k: [] for k in ("exchange_age_ms", "receive_age_ms", "lag_ms",
                                                     "reconnect_age_ms", "snapshot_age_ms", "state")}
        known = False
        lags: list[float] = []
        settle: list[float | None] = []
        for leg in sorted(plan.buys, key=lambda lg: lg.token.token_id):
            meta = book_meta(view.store, leg.token.token_id)
            if meta is not None:
                known = True
            ex = getattr(meta, "exchange_ts_ms", None)
            up = getattr(meta, "updated_ms", None)
            lag = getattr(meta, "lag_ms", None)
            rec = getattr(meta, "reconnect_age_ms", None)
            snap = getattr(meta, "snapshot_age_ms", None)
            cols["exchange_age_ms"].append(None if ex is None else int(now_ms - ex))
            cols["receive_age_ms"].append(None if up is None else int(now_ms - up))
            cols["lag_ms"].append(None if lag is None else round(float(lag), 1))
            cols["reconnect_age_ms"].append(None if rec is None else round(float(rec), 1))
            cols["snapshot_age_ms"].append(None if snap is None else round(float(snap), 1))
            cols["state"].append(getattr(meta, "state", None))
            if lag is not None:
                lags.append(float(lag))
            ages = [float(x) for x in (rec, snap) if x is not None]
            settle.append(min(ages) if ages else None)
        if not known:
            return None, None, None
        under_lag = None
        if self._lag_flag_ms is not None and lags:
            under_lag = int(any(lag > self._lag_flag_ms for lag in lags))
        if any(a is not None and a < self._settle_ms for a in settle):
            after = 1
        elif settle and all(a is not None for a in settle):
            after = 0
        else:
            after = None
        return cols, under_lag, after

    # ------------------------------------------------------------------ windows
    def _open(
        self, rid: str, rel: _Rel, plan: Plan, settlement: Settlement, view: FreshBooks,
        tokens: list[TokenInput], books: OrderBookStore, now_mono: float, now_ms: int,
        gres: GapResult | None = None,
    ) -> None:
        """Open a window (timed for the plan accounting, outside its ladder solves and verdict)."""
        acc = self._plan
        perf = time.perf_counter
        inner = acc["ladder"][1] + acc["verdict"][1]
        t0 = perf()
        try:
            self._open_window(rid, rel, plan, settlement, view, tokens, books, now_mono, now_ms, gres)
        finally:
            step = acc["open"]
            step[0] += 1
            step[1] += (perf() - t0) * 1000.0 - (acc["ladder"][1] + acc["verdict"][1] - inner)

    def _open_window(
        self, rid: str, rel: _Rel, plan: Plan, settlement: Settlement, view: FreshBooks,
        tokens: list[TokenInput], books: OrderBookStore, now_mono: float, now_ms: int,
        gres: GapResult | None,
    ) -> None:
        ev = rel.ev
        cost, payout, profit, roi, edge, at_limits, age = self._metrics(plan, view)
        basket = tuple(sorted(leg.token.token_id for leg in plan.buys))
        fee_checked, fee_age = self._fee_info({leg.token.condition_id for leg in plan.buys}, now_ms)
        deadline = ev.deadline_ms()
        try:
            gates: list[str] | None = ev.gate_failures(plan, settlement, now_ms)
        except Exception:
            self._error("gate_failures", rid)
            gates = None
        strategy_ok, strategy_reason = self._verdict(rel, view, now_mono, now_ms)
        try:
            traits: dict[str, Any] = self._traits.build(
                ev, plan, view.fresh, deadline_ms=deadline, now_ms=now_ms, roi=roi)
        except Exception as exc:
            self._error("traits", rid)
            traits = {"error": f"{type(exc).__name__}: {exc}"}
        try:
            legs_meta, under_lag, after_reconnect = self._legs_meta(plan, view, now_ms)
        except Exception:
            self._error("legs meta", rid)
            legs_meta = under_lag = after_reconnect = None
        open_gap = gres.gap.value if gres is not None and gres.gap is not None else None
        tracking_since, censored = self._censoring(rid, now_ms)
        wid = self.store.insert("obs_windows", {
            "session_id": self.session_id, "relationship_id": rid, "kind": str(ev.rel.kind),
            "stratum": rel.stratum, "k": len(ev.rel.markets), "opened_ms": now_ms, "last_seen_ms": now_ms,
            "observations": 1, "basket_sig": ",".join(basket), "basket_changes": 0, "settlement": str(settlement),
            "deadline_ms": deadline, "open_cost": cost, "open_payout": payout, "open_profit": profit,
            "open_roi": roi, "open_edge": edge, "open_profit_at_limits": at_limits, "open_book_age_ms": age,
            "peak_profit": profit, "peak_roi": roi, "peak_ms": now_ms, "gate_failures": gates,
            "strategy_ok": strategy_ok, "strategy_reason": strategy_reason, "fee_checked": fee_checked,
            "fee_info_age_s": fee_age, "traits": traits,
            "open_gap": open_gap if open_gap is not None and math.isfinite(open_gap) else None,
            "near_ms": self._near_at(rid, now_ms), "open_legs_meta": legs_meta,
            "opened_under_lag": under_lag, "opened_after_reconnect": after_reconnect,
            "tw_profit": profit, "profit_usd_s": 0.0, "observed_ms": 0, "interruptions": 0, "suspended_ms": 0,
            "tracking_since_ms": tracking_since, "left_censored": censored,
            "last_clear_ms": self._last_clear.get(rid),
        })
        assert wid is not None
        self._hook(self.verify, "on_window_open", rid, wid, open_gap,
                   gres.gap.size if gres is not None and gres.gap is not None else None, now_ms)
        w = _Window(id=wid, rid=rid, opened_ms=now_ms, last_seen_ms=now_ms, basket_tokens=basket,
                    basket_cids=frozenset(leg.token.condition_id for leg in plan.buys),
                    peak_profit=profit, peak_roi=roi, peak_ms=now_ms,
                    ladder_ms=now_ms, time_ms=now_ms, plan_ms=now_ms, found=(plan, settlement))
        self._windows[rid] = w
        self._remember_books(w, plan, view)
        for d in DELAYS_MS:
            self._timer_seq += 1
            heapq.heappush(self._timers, (now_ms + d, self._timer_seq, rid, wid))
        self._roll_day(now_ms)
        self._windows_today += 1
        self._n["windows_opened"] += 1
        self._sample(w, now_ms, (cost, payout, profit, roi, age))
        plans = self._ladder(rel, w, view, tokens, (plan, settlement), now_ms)
        vp = self._vp_plan(rel, view, tokens, (plan, settlement), plans)
        vp_id = self._hook(self.vp, "on_window_open", wid, rid, rel.relaxed, vp[0], vp[1], books, now_ms)
        if isinstance(vp_id, int) and not isinstance(vp_id, bool):
            self._event(w, {"vp_id": vp_id})

    # ------------------------------------------------------------------ the window's row and the disk
    def _running(self, w: _Window, fields: dict[str, Any]) -> None:
        """The window's running state after a sighting. Off (``observe.window_checkpoint_s`` 0): to
        the store at once (the next flush writes the row). On: kept, merged with what is kept
        already (the last value of a column wins, as in the store), until :meth:`_event` writes the
        row; ``fields`` is kept, not copied."""
        if self._wckpt_s <= 0.0:
            self.store.update("obs_windows", w.id, fields)
            return
        if w.unwritten is None:
            w.unwritten = fields
        else:
            w.unwritten.update(fields)
        self._n["window_updates_held"] += 1

    def _event(self, w: _Window, fields: dict[str, Any] | None = None) -> None:
        """Give the window's row to the store now: the running state kept so far (if any), then
        ``fields`` (an event's own columns; they win). Nothing to write: nothing happens."""
        held = w.unwritten
        if held is not None:
            w.unwritten = None
            if fields:
                held.update(fields)
            fields = held
        if fields:
            self.store.update("obs_windows", w.id, fields)

    def checkpoint_windows(self, now_mono: float | None = None) -> int:
        """Every open window's running state kept in memory goes to the store (the next flush
        writes the rows); the windows written. Called every ``observe.window_checkpoint_s`` by
        :meth:`tick`, and by the runtime right before each coverage checkpoint - so the file never
        holds a coverage end later than what it knows of the windows open then - with its monotonic
        time: the next one is due ``window_checkpoint_s`` after it. Nothing is kept when the
        setting is 0. Never raises."""
        n = 0
        try:
            for w in self._windows.values():
                if w.unwritten is not None:
                    self._event(w)
                    n += 1
            if self._wckpt_s > 0.0:
                self._n["window_checkpoints"] += 1
                self._n["window_checkpoint_rows"] += n
        except Exception:
            self._error("window checkpoint")
        if now_mono is not None:
            self._wckpt_mono = float(now_mono)
        return n

    @staticmethod
    def _remember_books(w: _Window, plan: Plan, view: FreshBooks) -> None:
        """The basket's books and limit prices at this positive evaluation (for ``close_cause``)."""
        w.last_books = {leg.token.token_id: view.fresh(leg.token.token_id) for leg in plan.buys}
        w.last_limits = {leg.token.token_id: float(leg.limit_price) for leg in plan.buys}

    def _update(
        self, rel: _Rel, w: _Window, plan: Plan, settlement: Settlement, view: FreshBooks,
        tokens: list[TokenInput], now_ms: int,
    ) -> None:
        """A positive evaluation of an open window, its plan just solved (timed for the plan
        accounting, outside its ladder solves)."""
        w.plan_ms, w.found = now_ms, (plan, settlement)
        acc = self._plan
        perf = time.perf_counter
        inner = acc["ladder"][1]
        t0 = perf()
        try:
            self._update_window(rel, w, plan, settlement, view, tokens, now_ms)
        finally:
            step = acc["update"]
            step[0] += 1
            step[1] += (perf() - t0) * 1000.0 - (acc["ladder"][1] - inner)

    def _update_window(
        self, rel: _Rel, w: _Window, plan: Plan, settlement: Settlement, view: FreshBooks,
        tokens: list[TokenInput], now_ms: int,
    ) -> None:
        cost, payout, profit, roi, _edge, _at_limits, age = self._metrics(plan, view)
        fields: dict[str, Any] = {}
        resumed = w.suspended_since is not None
        if resumed:  # the same basket is back in time: the window goes on
            w.interruptions += 1
            w.suspended_ms += max(0, now_ms - w.suspended_since)
            w.suspended_since, w.suspend_reason = None, ""
            self._end_suspension(w, "resumed", now_ms)
            self._n["windows_resumed"] += 1
            fields.update(interruptions=w.interruptions, suspended_ms=w.suspended_ms)
        elif now_ms > w.last_seen_ms:  # observed from the last sighting to this one
            dt = now_ms - w.last_seen_ms
            w.profit_ms += self._held(w) * dt
            w.observed_ms += dt
            self._hook(self.landscape, "on_window_time", w.rid, w.last_seen_ms, now_ms)
        w.held = None  # from here the solver's profit holds (w.last, set by _sample below)
        w.observations += 1
        w.last_seen_ms = max(w.last_seen_ms, now_ms)
        basket = tuple(sorted(leg.token.token_id for leg in plan.buys))
        if basket != w.basket_tokens:
            w.basket_tokens = basket
            w.basket_cids = frozenset(leg.token.condition_id for leg in plan.buys)
            w.basket_changes += 1
        self._remember_books(w, plan, view)
        fields.update({
            "observations": w.observations, "last_seen_ms": w.last_seen_ms, "basket_changes": w.basket_changes,
            **self._tw_fields(w, profit),
        })
        if profit > w.peak_profit:
            w.peak_profit, w.peak_roi, w.peak_ms = profit, roi, now_ms
            fields.update(peak_profit=profit, peak_roi=roi, peak_ms=now_ms)
        delays, resolved = self._delays_seen(w, now_ms, profit, resumed)
        if resolved:  # what was still there at each delay, at every ladder budget
            entries = self._ladder_entries(self._ladder_plans(rel, view, tokens, (plan, settlement)))
            for d in resolved:
                w.delay_ladders[str(d)] = entries
            delays["delay_ladders"] = dict(w.delay_ladders)
        fields.update(delays)
        if resumed or delays:  # events: the suspension's row says "resumed"; a delay of the profile is resolved
            self._event(w, fields)
        else:
            self._running(w, fields)
        self._sample(w, now_ms, (cost, payout, profit, roi, age))
        if self._ladder_due(w, now_ms):
            if self._ladder_allowance > 0:
                self._ladder_allowance -= 1
                self._ladder(rel, w, view, tokens, (plan, settlement), now_ms)
            else:
                self._defer_ladder(w)

    @staticmethod
    def _held(w: _Window) -> float:
        """The probe profit that held since the window's last sighting: the last solve's, or a
        deferred evaluation's re-priced last plan."""
        return w.last[2] if w.held is None else w.held

    @staticmethod
    def _tw_fields(w: _Window, profit_now: float) -> dict[str, Any]:
        tw = w.profit_ms / w.observed_ms if w.observed_ms > 0 else profit_now
        return {"tw_profit": tw, "profit_usd_s": w.profit_ms / 1000.0, "observed_ms": w.observed_ms}

    def _delays_seen(self, w: _Window, now_ms: int, profit: float,
                     resumed: bool) -> tuple[dict[str, Any], list[int]]:
        """A positive evaluation at or after opened + d resolves delay d with this profit (state
        "open", or "open_after_suspension" when the window was suspended at that moment): the
        fields, and the delays resolved now."""
        out: dict[str, Any] = {}
        resolved: list[int] = []
        for d in DELAYS_MS:
            if d in w.delays or now_ms - w.opened_ms < d:
                continue
            w.delays[d] = int(now_ms - w.opened_ms)
            w.delay_state[d] = "open" if not resumed else "open_after_suspension"
            out[_DELAY_COLUMNS[d]] = profit
            resolved.append(d)
        if out:
            out["delays"] = self._delays_json(w)
        return out, resolved

    @staticmethod
    def _delays_json(w: _Window) -> dict[str, list[Any]]:
        return {str(d): [w.delays.get(d), w.delay_state[d]] for d in DELAYS_MS if d in w.delay_state}

    def _end_suspension(self, w: _Window, outcome: str, back_ms: int | None) -> None:
        """The window's open suspension ends with ``outcome`` (books usable again at ``back_ms``,
        None when they did not come back before the close)."""
        if w.suspension_id is not None:
            self.store.update("obs_window_suspensions", w.suspension_id, {"end_ms": back_ms, "outcome": outcome})
            w.suspension_id = None

    def _close(self, w: _Window, reason: str, now_ms: int, *, at_last_seen: bool = False,
               view: FreshBooks | None = None, suspension: tuple[str, int | None] = ("lost", None)) -> None:
        """Close ``w`` at ``now_ms`` (the evaluation or event that ended it) or, with
        ``at_last_seen``, at its last sighting (suspension, sleep, shed). A suspended window's
        suspension ends with ``suspension`` (outcome, books back ms): by default "lost" (the
        books did not come back within the limit, or the window ended otherwise meanwhile)."""
        if self._windows.get(w.rid) is w:
            del self._windows[w.rid]
        end = w.last_seen_ms if at_last_seen else max(now_ms, w.last_seen_ms)
        self._write_sample(w, end, force=True)
        if w.sample_ts is None or w.sample_ts < w.last_seen_ms:  # the last values, at the last sighting
            cost, payout, profit, roi, age = w.last
            self._insert_sample(w.id, w.last_seen_ms, cost, payout, profit, roi, age)
        fields: dict[str, Any] = {
            "closed_ms": end, "close_reason": str(reason), "last_seen_ms": w.last_seen_ms,
            "observations": w.observations, "basket_changes": w.basket_changes,
            "interruptions": w.interruptions, "suspended_ms": w.suspended_ms, **self._tw_fields(w, w.last[2]),
            "end_unseen": 0, "end_bound_ms": None,
        }
        if w.suspension_id is not None:
            outcome, back = suspension
            self._end_suspension(w, outcome, back)
            fields["end_unseen"], fields["end_bound_ms"] = int(outcome == "gone"), back
        pending = [d for d in DELAYS_MS if d not in w.delay_state]
        for d in pending:
            w.delay_state[d] = str(reason)
        if pending:
            fields["delays"] = self._delays_json(w)
            if reason == "gone":
                fields["gone_by_ms"] = pending[0]
        if reason == "gone" and view is not None:
            try:
                fields["close_cause"] = self._close_cause(w, view)
            except Exception:
                self._error("close cause", w.rid)
        self._event(w, fields)
        self._n["windows_closed"] += 1
        key = f"closed_{reason}"
        self._n[key] = self._n.get(key, 0) + 1

    @staticmethod
    def _close_cause(w: _Window, view: FreshBooks) -> dict[str, Any]:
        """Each basket leg's best ask and depth up to its limit price at the last positive
        evaluation and now; the category: "price_moved" (a best ask rose or vanished),
        "size_taken" (depth up to a leg's limit shrank), "both", or "other" (neither: e.g. a fee
        or minimum changed, or another leg's deeper levels). ``trades``: per leg the last trade
        print received since the last positive evaluation ([price, size, side, exchange ts]; None:
        none since), from ``OrderBookStore.last_trade``; None when the store keeps no trades."""
        legs: dict[str, list[Any]] = {"ask_before": [], "ask_after": [], "depth_before": [], "depth_after": []}
        rose = lost = False
        for t in w.basket_tokens:
            limit = w.last_limits.get(t)
            before = _ask_depth(w.last_books.get(t), limit)
            after = _ask_depth(view.fresh(t), limit)
            legs["ask_before"].append(before[0])
            legs["ask_after"].append(after[0])
            legs["depth_before"].append(before[1])
            legs["depth_after"].append(after[1])
            if before[0] is not None and (after[0] is None or after[0] > before[0] + 1e-12):
                rose = True
            if after[1] + 1e-9 < before[1]:
                lost = True
        category = "both" if rose and lost else "price_moved" if rose else "size_taken" if lost else "other"
        return {"category": category, "legs": legs, "trades": _trades_since(view.store, w.basket_tokens, w.last_seen_ms)}

    # ------------------------------------------------------------------ samples
    def _sample(self, w: _Window, now_ms: int, values: tuple[float, float, float, float, float | None]) -> None:
        cost, payout, profit, roi, age = values
        w.last = values
        key = (round(cost, 6), round(profit, 6))
        if key == w.sample_key:
            w.pending = None  # back to the written values: nothing new to write
        elif w.pending is None or w.pending[6] != key:
            w.pending = (now_ms, cost, payout, profit, roi, age, key)
        self._write_sample(w, now_ms)

    def _write_sample(self, w: _Window, now_ms: int, *, force: bool = False) -> None:
        p = w.pending
        if p is None:
            return
        if not force and w.sample_wall_ms is not None and now_ms - w.sample_wall_ms < self._sample_every_ms:
            return
        ts, cost, payout, profit, roi, age, key = p
        self._insert_sample(w.id, ts, cost, payout, profit, roi, age)
        w.sample_key, w.sample_wall_ms, w.sample_ts, w.pending = key, now_ms, ts, None
        self._event(w)  # a sample's row never refers to a time after its window's last_seen_ms in the file

    def _insert_sample(self, window_id: int, ts: int, cost: float, payout: float, profit: float, roi: float,
                       age: float | None) -> None:
        self.store.insert("obs_samples", {"window_id": window_id, "ts_ms": ts, "cost": cost, "payout": payout,
                                          "profit": profit, "roi": roi, "book_age_ms": age})
        self._n["samples"] += 1

    # ------------------------------------------------------------------ ladders, verdict, fees
    def _solve(self, rel: _Rel, view: FreshBooks, tokens: list[TokenInput], budget: float) -> Found | None:
        """A ladder (or virtual-position) budget's relaxed plan (timed: the plan accounting's "ladder")."""
        t0 = time.perf_counter()
        try:
            return rel.relaxed.best_plan(view, budget, tokens=tokens)
        except (ValueError, ArithmeticError) as exc:
            self._n["solver_errors"] += 1
            log.debug("observer: solver failed for %s at %g USDC: %s", rel.ev.rel.id, budget, exc)
            return None
        finally:
            ms = (time.perf_counter() - t0) * 1000.0
            step = self._plan["ladder"]
            step[0] += 1
            step[1] += ms
            self._plan_cost(rel.ev.rel.id, ms, tokens)

    def _ladder_plans(
        self, rel: _Rel, view: FreshBooks, tokens: list[TokenInput], probe: Found
    ) -> dict[float, Found | None]:
        """The relaxed plan at every ladder budget. The probe plan is reused for budgets from its
        cost at limits up to the probe budget (it is the best plan there too); below its cost, a
        budget without a plan means none for smaller budgets."""
        probe_cost = float(probe[0].cost_at_limits)
        plans: dict[float, Found | None] = {}
        none_below = False
        for budget in reversed(self._ladder_budgets):
            if probe_cost <= budget <= self._probe:
                plans[budget] = probe
            elif budget < probe_cost and none_below:
                plans[budget] = None
            else:
                plans[budget] = found = self._solve(rel, view, tokens, budget)
                if found is None and budget < probe_cost:
                    none_below = True
        return plans

    def _ladder_entries(self, plans: Mapping[float, Found | None]) -> list[dict[str, Any]]:
        """The ``obs_ladders`` entries of these plans (budget order)."""
        entries: list[dict[str, Any]] = []
        for budget in self._ladder_budgets:
            found = plans[budget]
            if found is None:
                entries.append({"budget": budget, "cost": None, "payout": None, "profit": None, "roi": None,
                                "legs": 0})
                continue
            p = found[0]
            cost, payout = float(p.cost), float(p.worst_case_payout)
            entries.append({"budget": budget, "cost": round(cost, 6), "payout": round(payout, 6),
                            "profit": round(payout - cost, 6),
                            "roi": round((payout - cost) / cost, 6) if cost > 0 else None, "legs": len(p.buys)})
        return entries

    def _ladder(
        self, rel: _Rel, w: _Window, view: FreshBooks, tokens: list[TokenInput], probe: Found, now_ms: int
    ) -> dict[float, Found | None]:
        """The relaxed plan at every ladder budget, written to obs_ladders (unless unchanged)."""
        plans = self._ladder_plans(rel, view, tokens, probe)
        entries = self._ladder_entries(plans)
        sig = tuple((e["budget"], e["cost"], e["payout"], e["legs"]) for e in entries)
        if sig != w.ladder_sig:
            self.store.insert("obs_ladders", {"window_id": w.id, "ts_ms": now_ms, "ladder": entries})
            self._event(w)  # as a sample
            w.ladder_sig = sig
            self._n["ladders"] += 1
        else:  # the ladder written last still holds
            self._n["ladders_unchanged"] += 1
        w.ladder_ms = now_ms
        w.ladder_deferred = False
        w.ladder_stretched = False
        return plans

    def _vp_plan(
        self, rel: _Rel, view: FreshBooks, tokens: list[TokenInput], probe: Found, plans: Mapping[float, Found | None]
    ) -> tuple[Plan | None, Settlement | None]:
        """The relaxed plan at observe.vp_budget_usd, else at the smallest ladder budget with
        one, else the probe plan."""
        budget = self._vp_budget
        if budget in plans:
            found = plans[budget]
        elif float(probe[0].cost_at_limits) <= budget <= self._probe:
            found = probe
        else:
            found = self._solve(rel, view, tokens, budget)
        if found is None:
            found = next((plans[b] for b in self._ladder_budgets if plans.get(b) is not None), None)
        if found is None:
            found = probe
        return found[0], found[1]

    def _verdict(self, rel: _Rel, view: FreshBooks, now_mono: float, now_ms: int) -> tuple[bool | None, str]:
        """Would today's strategy take it: the normal evaluator at risk.max_cost_per_trade_usd."""
        t0 = time.perf_counter()
        try:
            res = rel.ev.evaluate(view, budget=self._verdict_budget, now_mono=now_mono, now_ms=now_ms)
        except Exception as exc:
            self._error("strategy verdict", rel.ev.rel.id)
            return None, f"error: {type(exc).__name__}"
        finally:
            step = self._plan["verdict"]
            step[0] += 1
            step[1] += (time.perf_counter() - t0) * 1000.0
        return res.opportunity is not None, res.reason

    def _fee_info(self, cids: set[str], now_ms: int) -> tuple[int, float | None]:
        fetched = [self._checks.get(c) for c in sorted(cids)]
        checked = bool(fetched) and all(f is not None for f in fetched)
        ages = [max(0.0, (now_ms - f) / 1000.0) for f in fetched if f is not None]
        return int(checked), (max(ages) if ages else None)

    # ------------------------------------------------------------------ helpers
    def _defer_ladder(self, w: _Window) -> None:
        if w.ladder_deferred:
            return
        w.ladder_deferred = True
        self._n["ladders_deferred"] += 1
        if self._n["ladders_deferred"] == 1:
            log.info("observer: more than %d periodic ladders due in a second; the others wait for the next "
                     "tick (counted as ladders_deferred)", self._ladders_per_tick)

    def _roll_day(self, now_ms: int) -> None:
        day = now_ms // _MS_PER_DAY
        if day != self._day:
            self._day = day
            self._windows_today = 0

    def _hook(self, hook: Any, name: str, *args: Any) -> Any:
        fn = getattr(hook, name, None)
        if fn is None:
            return None
        try:
            return fn(*args)
        except Exception:
            self._hook_failed(f"{type(hook).__name__}.{name}")
            return None

    def _hook_failed(self, where: str) -> None:
        self._n["hook_errors"] += 1
        n = int(self._n["hook_errors"])
        if n <= _LOGGED_ERRORS or n % 1000 == 0:
            log.exception("observer: hook %s failed (hook error %d; counted)", where, n)

    def _error(self, where: str, rid: str | None = None) -> None:
        self._n["errors"] += 1
        n = int(self._n["errors"])
        if n <= _LOGGED_ERRORS or n % 1000 == 0:
            log.exception("observer: %s failed%s (error %d; counted)", where, f" for {rid}" if rid else "", n)
