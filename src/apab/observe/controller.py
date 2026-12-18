"""The load controller: keep the observer on time by following fewer relationships.

When the process falls behind, every book is late and every recorded opportunity is doubtful. The
controller sheds WHOLE relationships (one untracked leg makes a relationship useless), the lowest
value per unit of load first, and brings them back slowly. The core panel (:mod:`apab.observe.panel`)
is never shed; a relationship with an open window is shed only in an emergency. Default: track
everything.

This module is a pure decision core: no I/O, no clock, no feed. Everything comes in as plain data
once per period (:meth:`Controller.step`) and the result is a list of :class:`Action`. Tested by
simulation (``tests/test_observe_controller.py``).

Load is what THIS process does, never what the network does: the controller sheds on the frame
wait (``wait_ms``: handled time minus receive time), the event-loop delay, the evaluation
backlog and the event loop's CPU share. The feed lag (``lag_ms``: receive time minus the
exchange's time stamp, plus the wait) is recorded with every decision but decides nothing: a late
or stalled connection makes ITS books unusable (``lag`` gap, coverage ends ``lag``, a reconnect
after ``lag_recycle_s``), and following fewer relationships would not make it deliver sooner.
The ``*_lag_ms`` marks of the settings apply to ``wait_ms``.

Levels (one per period, from :class:`Signals`):

* ``emergency``: frame wait above ``emergency_lag_ms`` (0: ``polymarket.max_feed_lag_ms``) or the
  evaluation backlog above ``emergency_backlog_ms``, continuously for ``emergency_s``: every
  non-panel relationship is shed at once (open windows and dwell times included).
* ``overloaded``: any signal above its high mark in ``confirm_periods`` consecutive periods. A shed
  step removes at least ``shed_step`` of the estimated load; the next step needs another
  ``confirm_periods`` periods above the mark (the effect of a step shows up a period later; without
  this wait one slow signal would shed several steps for one overload).
* ``recovering``: every known signal below its low mark while something is out (with nothing out
  that is just ``ok``). A re-add step (about ``readd_step`` of the load, best score first) is due
  at ``recovering`` or ``ok`` when the last ``readd_after_s`` (counted at the earliest from the
  last re-add, the last period above a high mark or the end of a hold) were QUIET: at least
  ``readd_quiet_share`` of their periods below every low mark and none above a high mark. A
  blip into the band does not restart the wait (the live lag swings around any single mark). A re-add followed by ``overloaded`` within ``probation_s`` is undone and
  ``readd_after_s`` doubles (up to ``readd_after_max_s``); a re-add that passes probation halves
  it back towards the configured value (otherwise one bad hour would slow recovery for the rest
  of the test).
* ``ok``: anything else (the band between the marks): nothing changes. This band is the hysteresis.
  Promotions from the sweep happen at ``ok`` / ``recovering`` when no signal is above its high mark.
* ``hold``: an interruption of the whole process (the caller says so: a ``sleep``, ``feed_down``,
  ``startup`` or all-socket ``lag`` gap is open) or less than ``grace_after_gap_s`` since one
  ended. The lag of catching up after a pause is not load: no shed, no re-add, no promotion, and
  every "sustained" counter (overload, emergency, the quiet stretch) starts again after the
  hold, so an emergency or an overload needs its own signals high AFTER the grace time.

Dwell: a re-added relationship stays at least ``min_tracked_s`` (except in an emergency or a
probation undo); a shed one stays out at least ``min_shed_s`` (except a promotion from the sweep,
which is the point of the sweep: near profit is fleeting).

``max_tracked_tokens`` (> 0) is a permanent load limit in tokens: above it, shed (reason ``cap``)
until under; re-adds and promotions only when they fit (promotions swap out lower scores).

LOAD of a relationship (share of one core): sum over its tokens of the token's load divided by
the number of tracked relationships using it (+1 for an untracked one: as if added), plus its own
evaluation cost (evaluations/s x mean evaluation s). Token load = its decayed message rate x one
global coefficient, CPU seconds per message, fitted online from the process CPU (minus evaluation
cost) over the summed rates of the subscribed tokens. An untracked token's rate is its last known
one, else the median of tracked tokens of the same liquidity tier. The split share ranks; what a
shed REMOVES (or a re-add adds) is counted exactly: a token's load leaves only when its last
tracked user goes (tokens shared with the panel never leave).

VALUE: ``exp(-max(gap, 0) / s) * log1p(size USD)`` with ``s`` the relationship's own gap movement
(:class:`GapMovement`, floored at ``gap_std_floor``), plus fixed bonuses (``BONUSES``). Unknown gap:
the median of that first term over its stratum (else over all), plus its own bonuses.
SCORE = value / load. Ties by relationship id: deterministic.

Cost: :meth:`Controller.assess` (level only) runs every period; the per-relationship inputs are
built and :meth:`Controller.act` runs only when the period may act (overloaded with a step due,
an emergency, a re-add due, a promotion, a cap); otherwise :meth:`Controller.idle`. The runtime
side is :mod:`apab.observe.controller_wiring`.
"""

from __future__ import annotations

import math
import statistics
from collections import deque
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from apab.config import ControllerSettings
from apab.observe.panel import Candidate, StickyFillPolicy, TrackerState

ControllerConfig = ControllerSettings  # the [observe.controller] settings

LEVELS = ("ok", "overloaded", "recovering", "emergency", "hold")
DEFAULT_EMERGENCY_LAG_MS = 1500.0  # polymarket.max_feed_lag_ms default (the feed package's setting)
# CPU seconds per feed message: 55% of a core for 17,900 frames/s on the observation machine (probe, quiet hour)
DEFAULT_CPU_PER_MSG = 0.55 / 17_900
CPU_FIT_ALPHA = 0.2  # weight of a new period in the fitted coefficient
CPU_FIT_STALE_PERIODS = 10  # a fit older than this many periods is replaced by the next sample
MIN_LOAD = 1e-9  # score floor of the denominator
BONUSES = ("opus_only", "verify_pending", "ending_48h", "virtual_position")
# Stricter values of every setting that the current defaults relax so that shedding is the last
# resort: the simulator's S2 rule sets, and what the tests of those mechanics run under.
S2_DEFAULTS: dict[str, Any] = {
    "high_lag_ms": 1000.0, "high_loop_ms": 250.0, "high_backlog_ms": 1000.0,
    "low_lag_ms": 500.0, "low_loop_ms": 50.0, "low_backlog_ms": 200.0,
    "shed_late_periods": 4, "shed_window_periods": 6, "emergency_lag_ms": 0.0, "emergency_backlog_ms": 5000.0,
    "emergency_s": 30.0, "readd_step": 0.05, "readd_step_max": 0.25, "readd_after_s": 120.0,
    "grace_after_gap_s": 60.0, "readd_after_max_s": 900.0, "probation_s": 120.0, "min_shed_s": 120.0,
}
# The rules of the 41-hour dry run, as settings: rule set "R0" of the simulator
# (apab.observe.controller_sim), and what the tests of the older mechanics run under.
PRE_S2_RULES: dict[str, Any] = {
    **S2_DEFAULTS,
    "confirm_periods": 2, "shed_late_periods": 1, "shed_window_periods": 1, "settle_s": 0.0,
    "emergency_s": 20.0, "emergency_step": 1.0, "shed_step": 0.15, "shed_step_max": 1.0, "shed_step_growth": 1.0,
    "shed_step_rels": 0.0, "readd_step": 0.05, "readd_step_max": 1.0, "readd_step_growth": 1.0,
    "readd_after_s": 300.0, "readd_quiet_share": 0.9, "quiet_resets_on_spike": True, "backlog_sample_s": 0.0,
    "readd_after_max_s": 3600.0, "min_shed_s": 300.0, "shed_on_cpu": True, "low_cpu_pct": 60.0,
}


@dataclass(frozen=True, slots=True)
class Signals:
    """One period's measurements (None: unknown, ignored)."""

    ts_ms: int
    lag_ms: float | None = None  # feed lag: the worst socket's recent median (network + wait; recorded only)
    loop_delay_p95_ms: float | None = None
    backlog_age_ms: float | None = None  # age of the oldest relationship waiting for evaluation
    cpu_pct: float | None = None  # this process, % of one core
    frames_s: float | None = None
    wait_ms: float | None = None  # frames' wait in this process, receipt to handling (the load signal)
    stall_ms: float | None = None  # the worst loop stall since the previous period (recorded only)
    # the period's time-weighted median backlog age (samples every backlog_sample_s): what the
    # marks judge when known (a single stall cannot dominate it); None: backlog_age_ms is judged
    backlog_p50_ms: float | None = None
    backlog_max_ms: float | None = None  # the period's worst sample (recorded only)

    @property
    def backlog_ms(self) -> float | None:
        """The backlog value the marks judge."""
        return self.backlog_age_ms if self.backlog_p50_ms is None else self.backlog_p50_ms

    def as_dict(self) -> dict[str, Any]:
        out = {"ts_ms": self.ts_ms, "lag_ms": self.lag_ms, "wait_ms": self.wait_ms,
               "loop_delay_p95_ms": self.loop_delay_p95_ms, "backlog_age_ms": self.backlog_age_ms,
               "cpu_pct": self.cpu_pct, "frames_s": self.frames_s}
        if self.stall_ms is not None:  # (only then: rows without a stall recorder are as they were)
            out["stall_ms"] = self.stall_ms
        if self.backlog_p50_ms is not None:  # (likewise without the backlog sampler: the replay)
            out["backlog_p50_ms"] = self.backlog_p50_ms
            out["backlog_max_ms"] = self.backlog_max_ms
        return out


@dataclass(slots=True)  # not frozen: tens of thousands are built per deciding period (frozen init is slow)
class RelInput:
    """What the controller needs to know about one relationship this period."""

    rid: str
    tokens: frozenset[str]
    panel: bool = False  # core panel member: never shed
    panel_key: str = ""
    stratum: str = ""  # value stratum (the panel stratum) for an unknown gap
    tier: str = ""  # liquidity tier for an unknown token rate
    gap: float | None = None  # latest top-of-book gap (None: unknown; +inf: no cover)
    gap_std: float | None = None  # its recent movement (GapMovement); None: the floor
    size_usd: float | None = None  # size available at that gap
    eval_cost: float | None = None  # cores: evaluations/s x mean evaluation s (None: last known)
    open_window: bool = False
    bonuses: frozenset[str] = frozenset()  # names in BONUSES


Inputs = Callable[[], tuple[Sequence["RelInput"], Mapping[str, float]]]


@dataclass(frozen=True, slots=True)
class Action:
    kind: str  # "shed" | "readd"
    rid: str
    score: float
    value: float
    load: float
    reason: str  # overload | emergency | probation | cap | recover | promote | swap
    components: Mapping[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {"kind": self.kind, "rid": self.rid, "score": self.score, "value": self.value, "load": self.load,
                "reason": self.reason}


@dataclass(frozen=True, slots=True)
class Decision:
    ts_ms: int
    level: str
    previous: str
    actions: tuple[Action, ...]
    hold: str | None = None  # why the level is "hold": the interruption's kind, or "grace:<kind>"
    previous_hold: str | None = None

    @property
    def changed(self) -> bool:
        return self.level != self.previous or self.hold != self.previous_hold


@dataclass(slots=True)
class _Out:
    since_ms: int
    reason: str


class GapMovement:
    """Exponentially weighted mean and variance of each relationship's gap, one sample per
    period (``half_life`` samples). Infinite / unknown gaps are not samples."""

    def __init__(self, half_life: float = 720.0):
        self.alpha = 1.0 - 0.5 ** (1.0 / max(1.0, half_life))
        self._m: dict[str, tuple[float, float, int]] = {}  # rid -> (mean, variance, samples)

    def add(self, rid: str, gap: float | None) -> None:
        if gap is None or not math.isfinite(gap):
            return
        cur = self._m.get(rid)
        if cur is None:
            self._m[rid] = (float(gap), 0.0, 1)
            return
        mean, var, n = cur
        d = gap - mean
        mean += self.alpha * d
        var = (1.0 - self.alpha) * (var + self.alpha * d * d)
        self._m[rid] = (mean, var, n + 1)

    def std(self, rid: str) -> float | None:
        cur = self._m.get(rid)
        if cur is None or cur[2] < 2:
            return None
        return math.sqrt(max(0.0, cur[1]))

    def forget(self, rids: Iterable[str]) -> None:
        for rid in rids:
            self._m.pop(rid, None)


@dataclass
class _View:
    """One period's derived quantities."""

    rels: dict[str, RelInput]
    tracked: set[str]  # panel + non-panel not out
    users: dict[str, int]  # token -> tracked relationships using it
    token_load: dict[str, float]  # token -> cores
    eval_load: dict[str, float]  # rid -> cores
    value: dict[str, tuple[float, dict[str, Any]]] = field(default_factory=dict)
    load: float = 0.0  # estimated load of the tracked set (cores)
    panel: int = 0
    total_load: float = 0.0  # ... of every known relationship

    def rel_load(self, rid: str) -> tuple[float, float]:
        """(split-share token load, evaluation load) of ``rid``."""
        extra = 0 if rid in self.tracked else 1
        load, users = self.token_load, self.users
        tl = 0.0
        for t in self.rels[rid].tokens:
            n = users.get(t, 0) + extra
            tl += load[t] / n if n > 1 else load[t]
        return tl, self.eval_load.get(rid, 0.0)

    def tokens_tracked(self) -> int:
        return sum(1 for n in self.users.values() if n > 0)


class Controller:
    """See the module docstring. ``step`` once per period; ``promote`` from the sweep;
    ``reconcile`` from the tracker policy at each universe (re)load."""

    def __init__(self, config: ControllerSettings | None = None, *, emergency_lag_ms: float | None = None,
                 cpu_per_msg: float = DEFAULT_CPU_PER_MSG):
        self.cfg = config or ControllerSettings()
        lag = self.cfg.emergency_lag_ms or emergency_lag_ms or DEFAULT_EMERGENCY_LAG_MS
        self.emergency_lag_ms = float(lag)
        self.cpu_per_msg = float(cpu_per_msg)
        self.level = "ok"
        self.out: dict[str, _Out] = {}  # non-panel relationships not tracked, since when and why
        self.added: dict[str, int] = {}  # rid -> ms it was (re)added (min_tracked dwell)
        self.readd_after_s = float(self.cfg.readd_after_s)
        self.gaps = GapMovement()
        self.history: deque[Action] = deque(maxlen=10)
        self.signals: Signals | None = None
        self._above = 0  # consecutive LATE periods counted (a signal above its high mark, not settling)
        self._late: deque[bool] = deque(maxlen=self.cfg.shed_window_periods)  # the last periods: late (counted)?
        self._sustained = False  # this period: the lateness is sustained (a shed may be due)
        self._settle_until: int | None = None  # ms: no period counts as late before (one shed, then watch)
        self._late_since: int | None = None  # ms of the first period of the current late run (status)
        self.level_since: int | None = None  # ms the current level (and hold) began (status)
        self._shed_share = float(self.cfg.shed_step)  # the next overload shed step (grows in an episode)
        self._readd_share = float(self.cfg.readd_step)  # the next re-add step (grows while they pass)
        self._emerg_stage = 0  # 0: none yet in this emergency; 1: emergency_step shed; 2: down to the panel
        self._last_shed_ms: int | None = None
        self._below = False  # every known signal below its low mark this period
        self.inputs_built = 0  # periods that built the per-relationship inputs
        self._fit_at: int | None = None  # ms of the last CPU coefficient fit
        self._since_shed = 1 << 30  # periods since the last overload shed
        self._emerg_since: int | None = None
        self._quiet_since: int | None = None  # start of the stretch without a period above a high mark
        self._quiet: deque[tuple[int, bool]] = deque()  # (ts, below every low mark) of that stretch
        self._last_readd_ms: int | None = None
        self.hold: str | None = None  # the current hold's reason (None: no hold)
        self._pause_end: tuple[str, int] | None = None  # (kind, last ms seen) of the latest interruption
        self._probation: tuple[int, tuple[str, ...], float] | None = None  # (ms, re-added, step share)
        self._promote: dict[str, tuple[float, float | None]] = {}  # rid -> (gap, size) from the sweep
        self._rate: dict[str, float] = {}  # token -> last known msgs/s
        self._eval: dict[str, float] = {}  # rid -> last known evaluation cost
        self._tiers: dict[str, str] = {}  # token -> liquidity tier (of a relationship using it)
        self._status: dict[str, Any] = {"tracked": 0, "shed": 0, "panel": 0, "load": 0.0, "total_load": 0.0,
                                        "tokens": 0}

    @classmethod
    def from_settings(cls, settings: Any) -> Controller:
        lag = getattr(getattr(settings, "polymarket", None), "max_feed_lag_ms", None)
        return cls(settings.observe.controller, emergency_lag_ms=lag)

    # ------------------------------------------------------------------ inputs between periods
    def promote(self, results: Iterable[tuple[str, float, float | None]]) -> None:
        """Relationships the sweep found near profit: (rid, gap, size). Considered at the next
        period if the level is ok / recovering."""
        for rid, gap, size in results:
            old = self._promote.get(rid)
            if old is None or gap < old[0]:
                self._promote[rid] = (float(gap), size)

    def is_tracked(self, rid: str) -> bool:
        return rid not in self.out

    def shed_ids(self) -> list[str]:
        """The relationships out now (what the sweep rotates over), sorted."""
        return sorted(self.out)

    def reconcile(self, ids: Iterable[str]) -> None:
        """A universe (re)load: forget the relationships no longer in it (``ids``: its non-panel
        relationships)."""
        ids = set(ids)
        self.out = {rid: o for rid, o in self.out.items() if rid in ids}
        self.added = {rid: t for rid, t in self.added.items() if rid in ids}
        self._promote = {rid: p for rid, p in self._promote.items() if rid in ids}

    # ------------------------------------------------------------------ the period
    def step(self, signals: Signals, rels: Sequence[RelInput] | None = None,
             token_rates: Mapping[str, float] | None = None, *, inputs: Inputs | None = None,
             pause: str | None = None) -> Decision:
        """One period: the new level and the actions to apply now. The relationships and token
        rates are given directly, or by ``inputs()``, which is called only when a decision needs
        them (an idle period - level ok, nothing out, no cap, no promotion - builds nothing)."""
        level, needs = self.assess(signals, pause)
        if level == "hold":
            return self.idle(signals, level)
        if rels is None:
            if inputs is None or not needs:
                return self.idle(signals, level)
            rels, token_rates = inputs()
        return self.act(signals, level, rels, token_rates or {})

    def assess(self, signals: Signals, pause: str | None = None) -> tuple[str, bool]:
        """The first half of :meth:`step`: this period's level, and whether it may act (then
        :meth:`act` with the inputs, else :meth:`idle`). Cheap: no per-relationship work.
        ``pause``: the kind of process-wide interruption open now (None: none)."""
        self.signals = signals
        now = int(signals.ts_ms)
        self._prev_hold, self.hold = self.hold, self._hold_reason(pause, now)
        if self.hold is not None:
            self._above = 0  # every sustained counter starts again after the hold
            self._late.clear()
            self._sustained = False
            self._late_since = None
            self._emerg_since = None
            self._emerg_stage = 0
            self._quiet_since = None
            self._quiet.clear()
            return "hold", False
        level = self._level(signals)
        return level, self._needs_inputs(level, now)

    _prev_hold: str | None = None

    def _hold_reason(self, pause: str | None, now: int) -> str | None:
        if pause:
            self._pause_end = (pause, now)
            return pause
        if self._pause_end is not None:
            kind, last = self._pause_end
            if now - last < self.cfg.grace_after_gap_s * 1000:
                return f"grace:{kind}"
            self._pause_end = None
        return None

    def idle(self, signals: Signals, level: str) -> Decision:
        """A period without inputs: nothing but the level (and probation expiry)."""
        now = int(signals.ts_ms)
        previous = self.level
        self._expire_probation(level, now)
        self._set_level(level, now)
        self._since_shed += 1
        self._status["shed"] = len(self.out)
        return Decision(now, level, previous, (), self.hold, self._prev_hold)

    def _set_level(self, level: str, now: int) -> None:
        if level != self.level or self.hold != self._prev_hold or self.level_since is None:
            self.level_since = now
        self.level = level
        if not self.out:
            self._readd_share = float(self.cfg.readd_step)  # everything is back: the next episode starts small
            self._shed_share = float(self.cfg.shed_step)

    def act(self, signals: Signals, level: str, rels: Sequence[RelInput], token_rates: Mapping[str, float]
            ) -> Decision:
        """The second half of :meth:`step` with the inputs (may run in a worker thread: it
        touches only the controller)."""
        cfg = self.cfg
        now = int(signals.ts_ms)
        previous = self.level
        self.inputs_built += 1
        view = self._view(signals, rels, token_rates)
        actions: list[Action] = []
        undone = False

        if self._probation is not None:
            p_ms, p_rids, p_share = self._probation
            if level in ("overloaded", "emergency") and now - p_ms <= cfg.probation_s * 1000:
                for rid in sorted(p_rids):  # only the last step is undone
                    if rid in view.tracked and rid in view.rels and not view.rels[rid].panel:
                        actions.append(self._shed(view, rid, "probation", now))
                self.readd_after_s = min(cfg.readd_after_max_s, self.readd_after_s * 2.0)
                self._readd_share = max(float(cfg.readd_step), p_share / 2.0)
                self._probation = None
                self._since_shed = 0
                self._after_shed(now)
                undone = True
        self._expire_probation(level, now)

        if level == "emergency":
            victims = [rid for rid in view.tracked if not view.rels[rid].panel]
            if self._emerg_stage == 0 and cfg.emergency_step < 1.0:  # stepwise: first a share of the load
                target = cfg.emergency_step * view.load
                removed = 0.0
                for rid in self._ranked(view, victims):
                    if removed >= target:
                        break
                    removed += self._removal(view, rid)
                    actions.append(self._shed(view, rid, "emergency", now))
                self._emerg_stage = 1
                self._emerg_since = now  # the next stage needs another emergency_s
            else:
                for rid in self._ranked(view, victims):
                    actions.append(self._shed(view, rid, "emergency", now))
                self._emerg_stage = 2
            self._after_shed(now)
        elif level == "overloaded" and not undone and self._sustained:
            share = self._shed_share
            target = share * view.load
            sheddable = self._sheddable(view, now)
            most = (max(1, math.ceil(share * cfg.shed_step_rels * len(sheddable))) if cfg.shed_step_rels > 0
                    else len(sheddable))
            removed = 0.0
            for rid in self._ranked(view, sheddable):
                if removed >= target or len(actions) >= most:
                    break
                removed += self._removal(view, rid)
                actions.append(self._shed(view, rid, "overload", now))
            if removed > 0 or actions:
                self._since_shed = 0
                self._shed_share = min(float(cfg.shed_step_max), share * cfg.shed_step_growth)
                self._after_shed(now)
        self._apply_cap(view, now, actions)

        if level in ("ok", "recovering") and self.out and self._above == 0 and self._readd_due(now):
            share = self._readd_share
            added = self._readd_step(view, now, actions, share)
            if added:
                self._last_readd_ms = now
                self._probation = (now, tuple(added), share)
                self._readd_share = min(float(cfg.readd_step_max), share * cfg.readd_step_growth)
                self._shed_share = float(cfg.shed_step)  # the shed episode is over
        if level in ("ok", "recovering") and self._above == 0 and self._promote:
            self._promotions(view, level, now, actions)
        self._promote.clear()

        self._set_level(level, now)
        self._since_shed += 1
        for a in actions:
            self.history.append(a)
        self._remember(view)
        return Decision(now, level, previous, tuple(actions), self.hold, self._prev_hold)

    def cap_actions(self, rels: Sequence[RelInput], token_rates: Mapping[str, float], now_ms: int) -> list[Action]:
        """Only the ``max_tracked_tokens`` check (a universe (re)load applies it before
        subscribing anything); [] without a cap."""
        if self.cfg.max_tracked_tokens <= 0:
            return []
        view = self._view(Signals(ts_ms=int(now_ms)), rels, token_rates)
        actions: list[Action] = []
        self._apply_cap(view, int(now_ms), actions)
        for a in actions:
            self.history.append(a)
        self._remember(view)
        return actions

    def _apply_cap(self, view: _View, now: int, actions: list[Action]) -> None:
        cap = self.cfg.max_tracked_tokens
        if cap > 0 and view.tokens_tracked() > cap:
            for rid in self._ranked(view, self._sheddable(view, now)):
                if view.tokens_tracked() <= cap:
                    break
                actions.append(self._shed(view, rid, "cap", now))

    def _remember(self, view: _View) -> None:
        self._status = {"tracked": len(view.tracked), "shed": len(self.out), "panel": view.panel,
                        "load": self._tracked_load(view), "total_load": view.total_load,
                        "tokens": view.tokens_tracked()}

    def _after_shed(self, now: int) -> None:
        """One shed, then watch: the late window starts again and nothing counts as late for
        ``settle_s``; the quiet stretch starts again."""
        self._last_shed_ms = now
        self._late.clear()
        self._above = 0
        self._sustained = False
        self._settle_until = now + int(self.cfg.settle_s * 1000)
        self._quiet_since = None
        self._quiet.clear()

    def _expire_probation(self, level: str, now: int) -> None:
        """A re-add that saw no overload for ``probation_s`` passed: the wait halves back."""
        if self._probation is not None and level not in ("overloaded", "emergency") \
                and now - self._probation[0] > self.cfg.probation_s * 1000:
            self.readd_after_s = max(float(self.cfg.readd_after_s), self.readd_after_s / 2.0)
            self._probation = None

    def _needs_inputs(self, level: str, now: int) -> bool:
        """Whether this period may act (only then are the per-relationship inputs built)."""
        cfg = self.cfg
        if cfg.max_tracked_tokens > 0 or level == "emergency":
            return True
        if level == "overloaded" and (self._sustained or (
                self._probation is not None and now - self._probation[0] <= cfg.probation_s * 1000)):
            return True
        if level in ("ok", "recovering") and self.out and self._above == 0 and self._readd_due(now):
            return True
        return bool(self._promote) and level in ("ok", "recovering") and self._above == 0

    # ------------------------------------------------------------------ level
    def _level(self, s: Signals) -> str:
        cfg = self.cfg
        now = int(s.ts_ms)
        if self._emergency_signals(s):
            if self._emerg_since is None:
                self._emerg_since = now
        else:
            self._emerg_since = None
            self._emerg_stage = 0
        pairs = self._marks(s)
        late = any(v is not None and v > hi for n, v, hi, _lo in pairs if n != "cpu_pct" or cfg.shed_on_cpu)
        below = all(v is None or v < lo for _n, v, _hi, lo in pairs)
        settling = self._settle_until is not None and now < self._settle_until
        counted = late and not settling  # (the shed's own effect, and its work on the loop, are not load)
        self._late.append(counted)
        self._above = self._above + 1 if counted else 0
        self._late_since = (now if self._late_since is None else self._late_since) if late else None
        self._sustained = self._above >= cfg.confirm_periods and sum(self._late) >= cfg.shed_late_periods
        if self._emerg_since is not None and now - self._emerg_since >= cfg.emergency_s * 1000:
            level = "emergency"
        elif self._sustained or (late and self.level in ("overloaded", "emergency")):
            level = "overloaded"
        elif below and self.out:
            level = "recovering"  # (below every low mark with nothing out is simply ok)
        else:
            level = "ok"
        self._below = below and level != "overloaded"
        if level in ("overloaded", "emergency") or (late and cfg.quiet_resets_on_spike):
            self._quiet_since = None  # a sustained overload ends the quiet stretch (a single late period does not)
            self._quiet.clear()
        else:
            if self._quiet_since is None:
                self._quiet_since = now
            self._quiet.append((now, below))
            horizon = now - max(self.readd_after_s, self.cfg.readd_after_max_s) * 1000
            while self._quiet and self._quiet[0][0] < horizon:
                self._quiet.popleft()
        return level

    def _marks(self, s: Signals) -> tuple[tuple[str, float | None, float, float], ...]:
        """(name, value, high mark, low mark) of the load signals: the process's own (the feed
        lag is not one of them, see the module docstring)."""
        cfg = self.cfg
        return (("wait_ms", s.wait_ms, cfg.high_lag_ms, cfg.low_lag_ms),
                ("loop_delay_p95_ms", s.loop_delay_p95_ms, cfg.high_loop_ms, cfg.low_loop_ms),
                ("backlog_ms", s.backlog_ms, cfg.high_backlog_ms, cfg.low_backlog_ms),
                ("cpu_pct", s.cpu_pct, cfg.high_cpu_pct, cfg.low_cpu_pct))

    def _emergency_signals(self, s: Signals) -> list[str]:
        out = []
        if s.wait_ms is not None and s.wait_ms > self.emergency_lag_ms:
            out.append(f"wait_ms {s.wait_ms:.0f} > {self.emergency_lag_ms:.0f}")
        b = s.backlog_ms
        if b is not None and b > self.cfg.emergency_backlog_ms:
            out.append(f"backlog_ms {b:.0f} > {self.cfg.emergency_backlog_ms:.0f}")
        return out

    def why(self, s: Signals | None) -> str:
        """In words, which load signals are above their high (or emergency) mark; "" when none."""
        if s is None:
            return ""
        emerg = self._emergency_signals(s)
        if emerg:
            return "emergency: " + ", ".join(emerg)
        return ", ".join(f"{n} {v:.0f} > {hi:.0f}" for n, v, hi, _lo in self._marks(s) if v is not None and v > hi
                         and (n != "cpu_pct" or self.cfg.shed_on_cpu))

    def _readd_due(self, now: int) -> bool:
        """The last ``readd_after_s`` (since the last re-add at the earliest) were quiet: no
        sustained overload, at least ``readd_quiet_share`` of the periods keeping up (below every
        low mark)."""
        if self._quiet_since is None:
            return False
        span = self.readd_after_s * 1000
        start = max(self._quiet_since, self._last_readd_ms or self._quiet_since)
        if now - start < span:
            return False
        window = [b for ts, b in self._quiet if ts > now - span]
        return bool(window) and sum(window) >= self.cfg.readd_quiet_share * len(window)

    # ------------------------------------------------------------------ view, value, load
    def _view(self, s: Signals, rels: Sequence[RelInput], token_rates: Mapping[str, float]) -> _View:
        by_id = {r.rid: r for r in rels}
        for t, rate in token_rates.items():
            if rate is not None and math.isfinite(rate) and rate >= 0:
                self._rate[t] = float(rate)
        for r in rels:
            if r.eval_cost is not None and math.isfinite(r.eval_cost) and r.eval_cost >= 0:
                self._eval[r.rid] = float(r.eval_cost)
            if r.tier:
                for t in r.tokens:
                    self._tiers.setdefault(t, r.tier)
        tracked = {rid for rid, r in by_id.items() if r.panel or rid not in self.out}
        users: dict[str, int] = {}
        for rid in tracked:
            for t in by_id[rid].tokens:
                users[t] = users.get(t, 0) + 1
        eval_load = {rid: self._eval.get(rid, 0.0) for rid in by_id}
        # the coefficient: process CPU minus evaluation cost, over the subscribed tokens' messages
        msgs = sum(self._rate.get(t, 0.0) for t in users)
        if s.cpu_pct is not None and math.isfinite(s.cpu_pct) and msgs > 0:
            feed = max(0.0, s.cpu_pct / 100.0 - sum(eval_load[rid] for rid in tracked))
            stale = self._fit_at is None or s.ts_ms - self._fit_at > CPU_FIT_STALE_PERIODS * self.cfg.period_s * 1000
            alpha = 1.0 if stale and self._fit_at is not None else CPU_FIT_ALPHA
            self.cpu_per_msg += alpha * (feed / msgs - self.cpu_per_msg)
            self._fit_at = int(s.ts_ms)
        known: dict[str, list[float]] = {}
        for t in users:
            if t in self._rate:
                known.setdefault(self._tiers.get(t, ""), []).append(self._rate[t])
        tier_median = {tier: statistics.median(v) for tier, v in known.items()}
        all_known = [x for v in known.values() for x in v]
        overall = statistics.median(all_known) if all_known else 0.0
        token_load: dict[str, float] = {}
        coef = self.cpu_per_msg
        for r in by_id.values():
            for t in r.tokens:
                if t not in token_load:
                    rate = self._rate.get(t)
                    if rate is None:
                        rate = tier_median.get(self._tiers.get(t, ""), overall)
                    token_load[t] = rate * coef
        view = _View(by_id, tracked, users, token_load, eval_load)
        view.load = self._tracked_load(view)
        view.panel = sum(1 for r in rels if r.panel)
        view.total_load = sum(token_load.values()) + sum(eval_load.values())
        self._values(view)
        return view

    @staticmethod
    def _tracked_load(view: _View) -> float:
        return (sum(view.token_load.get(t, 0.0) for t, n in view.users.items() if n > 0)
                + sum(view.eval_load.get(rid, 0.0) for rid in view.tracked))

    def _bonus(self, r: RelInput) -> tuple[float, dict[str, float]]:
        if not r.bonuses:
            return 0.0, {}
        cfg = self.cfg
        table = {"opus_only": cfg.bonus_opus_only, "verify_pending": cfg.bonus_verify_pending,
                 "ending_48h": cfg.bonus_ending_48h, "virtual_position": cfg.bonus_virtual_position}
        got = {b: table[b] for b in sorted(r.bonuses) if b in table}
        return sum(got.values()), got

    def _closeness(self, gap: float, std: float | None, size: float | None) -> tuple[float, dict[str, Any]]:
        s = max(self.cfg.gap_std_floor, std or 0.0)
        close = math.exp(-max(gap, 0.0) / s) if math.isfinite(gap) else 0.0
        sz = max(0.0, size or 0.0) if size is None or math.isfinite(size) else 0.0
        return close * math.log1p(sz), {"gap": gap if math.isfinite(gap) else None, "s": s, "closeness": close,
                                        "size_usd": sz}

    def _values(self, view: _View) -> None:
        base: dict[str, tuple[float, dict[str, Any]]] = {}
        by_stratum: dict[str, list[float]] = {}
        for rid, r in view.rels.items():
            gap, size = r.gap, r.size_usd
            promo = self._promote.get(rid)
            if promo is not None and rid not in view.tracked:
                gap, size = promo
            if gap is None or math.isnan(gap):
                continue
            std = r.gap_std if r.gap_std is not None else self.gaps.std(rid)
            v, comp = self._closeness(gap, std, size)
            comp["value_source"] = "sweep" if promo is not None and rid not in view.tracked else "gap"
            base[rid] = (v, comp)
            by_stratum.setdefault(r.stratum, []).append(v)
        med = {k: statistics.median(v) for k, v in by_stratum.items()}
        everything = [v for v, _c in base.values()]
        overall = statistics.median(everything) if everything else 1.0
        for rid, r in view.rels.items():
            if rid in base:
                v, comp = base[rid]
            else:
                v = med.get(r.stratum, overall)
                comp = {"gap": None, "value_source": "stratum_median" if r.stratum in med else "median"}
            b, got = self._bonus(r)
            comp["base"] = v
            if got:
                comp["bonus"] = got
            view.value[rid] = (v + b, comp)

    def _score(self, view: _View, rid: str) -> tuple[float, float, float, dict[str, Any]]:
        value, comp = view.value[rid]
        tl, el = view.rel_load(rid)
        load = tl + el
        components = {**comp, "token_load": tl, "eval_load": el, "tokens": len(view.rels[rid].tokens)}
        return value / max(load, MIN_LOAD), value, load, components

    def _ranked(self, view: _View, rids: Iterable[str], *, best_first: bool = False) -> list[str]:
        """Sorted by score (lowest first unless ``best_first``), ties by id. Scores are taken
        before any action of this period."""
        value = view.value
        scored = []
        for rid in rids:
            tl, el = view.rel_load(rid)
            scored.append((value[rid][0] / max(tl + el, MIN_LOAD), rid))
        if best_first:
            scored.sort(key=lambda x: (-x[0], x[1]))
        else:
            scored.sort()
        return [rid for _s, rid in scored]

    def _sheddable(self, view: _View, now: int) -> list[str]:
        min_tracked = self.cfg.min_tracked_s * 1000
        out = []
        for rid in view.tracked:
            r = view.rels[rid]
            if r.panel or r.open_window:
                continue
            t = self.added.get(rid)
            if t is not None and now - t < min_tracked:
                continue
            out.append(rid)
        return out

    # ------------------------------------------------------------------ actions
    def _removal(self, view: _View, rid: str) -> float:
        """The load that shedding ``rid`` now would remove (tokens whose last user it is)."""
        r = view.rels[rid]
        return (sum(view.token_load.get(t, 0.0) for t in r.tokens if view.users.get(t, 0) == 1)
                + view.eval_load.get(rid, 0.0))

    def _addition(self, view: _View, rid: str) -> tuple[float, int]:
        """(load, new tokens) that adding ``rid`` now would bring."""
        r = view.rels[rid]
        new = [t for t in r.tokens if view.users.get(t, 0) == 0]
        return sum(view.token_load.get(t, 0.0) for t in new) + view.eval_load.get(rid, 0.0), len(new)

    def _shed(self, view: _View, rid: str, reason: str, now: int) -> Action:
        score, value, load, comp = self._score(view, rid)
        for t in view.rels[rid].tokens:
            view.users[t] = view.users.get(t, 0) - 1
        view.tracked.discard(rid)
        self.out[rid] = _Out(now, reason)
        self.added.pop(rid, None)
        return Action("shed", rid, score, value, load, reason, comp)

    def _add(self, view: _View, rid: str, reason: str, now: int) -> Action:
        score, value, load, comp = self._score(view, rid)
        for t in view.rels[rid].tokens:
            view.users[t] = view.users.get(t, 0) + 1
        view.tracked.add(rid)
        self.out.pop(rid, None)
        self.added[rid] = now
        return Action("readd", rid, score, value, load, reason, comp)

    def _readd_candidates(self, view: _View, now: int) -> list[str]:
        min_shed = self.cfg.min_shed_s * 1000
        return [rid for rid, o in self.out.items() if rid in view.rels and now - o.since_ms >= min_shed]

    def _readd_step(self, view: _View, now: int, actions: list[Action], share: float | None = None) -> list[str]:
        cap = self.cfg.max_tracked_tokens
        target = (self.cfg.readd_step if share is None else share) * view.load
        added_load = 0.0
        added: list[str] = []
        tokens = view.tokens_tracked()
        for rid in self._ranked(view, self._readd_candidates(view, now), best_first=True):
            if added and added_load >= target:
                break
            load, new = self._addition(view, rid)
            if cap > 0 and tokens + new > cap:
                continue
            if added and added_load + load > 2 * target:
                continue  # a large one would overshoot the step: a smaller, worse one may still fit
            actions.append(self._add(view, rid, "recover", now))
            added.append(rid)
            added_load += load
            tokens += new
        return added

    def _promotions(self, view: _View, level: str, now: int, actions: list[Action]) -> None:
        cap = self.cfg.max_tracked_tokens
        for rid in sorted(self._promote, key=lambda r: (self._promote[r][0], r)):
            if rid not in self.out or rid not in view.rels:
                continue
            load, new = self._addition(view, rid)
            fits = cap <= 0 or view.tokens_tracked() + new <= cap
            if level == "recovering" and fits:
                actions.append(self._add(view, rid, "promote", now))
                continue
            # no headroom: swap out lower scores until the load (and the cap) allow it
            score = self._score(view, rid)[0]
            victims: list[str] = []
            freed, freed_tokens = 0.0, 0
            users = dict(view.users)
            for v in self._ranked(view, self._sheddable(view, now)):
                if self._score(view, v)[0] >= score:
                    break
                if freed >= load and (cap <= 0 or view.tokens_tracked() - freed_tokens + new <= cap):
                    break
                victims.append(v)
                for t in view.rels[v].tokens:
                    users[t] -= 1
                    if users[t] == 0:
                        freed += view.token_load.get(t, 0.0)
                        freed_tokens += 1
                freed += view.eval_load.get(v, 0.0)
            ok = freed >= load and (cap <= 0 or view.tokens_tracked() - freed_tokens + new <= cap)
            if not ok:
                continue
            for v in victims:
                actions.append(self._shed(view, v, "swap", now))
            actions.append(self._add(view, rid, "promote", now))

    # ------------------------------------------------------------------ reporting
    def readd_in_s(self, now: int) -> float | None:
        """Seconds until the quiet stretch can complete (None: nothing out, or it has not begun)."""
        if not self.out or self._quiet_since is None:
            return None
        start = max(self._quiet_since, self._last_readd_ms or self._quiet_since)
        return max(0.0, self.readd_after_s - (now - start) / 1000.0)

    def kept_up_share(self, now: int) -> float | None:
        """Share of the periods of the last ``readd_after_s`` that kept up (None: none yet)."""
        window = [b for ts, b in self._quiet if ts > now - self.readd_after_s * 1000]
        return sum(window) / len(window) if window else None

    def explain(self) -> str:
        """What the controller is doing, in plain words (``observe status``, the dashboard)."""
        s = self.signals
        if s is None:
            return "starting: no period yet"
        now = int(s.ts_ms)
        if self.hold is not None:
            return f"holding ({self.hold}): catching up after a pause is not load, nothing is decided"
        st = self._status
        known = st["tracked"] + st["shed"]
        share = st["tracked"] / known if known else 1.0
        late_s = (now - self._late_since) / 1000.0 + self.cfg.period_s if self._late_since is not None else 0.0
        settle = (self._settle_until - now) / 1000.0 if self._settle_until is not None and now < self._settle_until \
            else 0.0
        if self.level == "emergency":
            what = "half of the load shed, the core panel next if it lasts" if self._emerg_stage == 1 \
                else "shed down to the core panel"
            return f"emergency: {self.why(s)}; {what}"
        if self.level == "overloaded":
            if settle > 0:
                return f"late for {late_s:.0f} s: shed, watching its effect for {settle:.0f} s more ({share:.0%} tracked)"
            return f"late for {late_s:.0f} s: shedding {self._shed_share:.0%} ({share:.0%} tracked)"
        if self._late_since is not None:
            n = sum(self._late)
            return (f"late for {late_s:.0f} s ({n} of the last {len(self._late)} periods late): not shedding"
                    f" unless {self.cfg.shed_late_periods} of {self.cfg.shed_window_periods} are")
        if not self.out:
            return "keeping up"
        due = self.readd_in_s(now)
        kept = self.kept_up_share(now)
        if settle > 0:
            return f"keeping up again: {share:.0%} tracked, watching the last shed for {settle:.0f} s more"
        if due is None:
            return f"taking back: {share:.0%} tracked, waiting for a quiet stretch"
        if due > 0:
            return (f"taking back: {share:.0%} tracked, next step ({self._readd_share:.0%} of the load)"
                    f" in {due:.0f} s")
        need = self.cfg.readd_quiet_share
        return (f"taking back: {share:.0%} tracked, waiting: {kept or 0.0:.0%} of the last"
                f" {self.readd_after_s:.0f} s kept up, {need:.0%} needed")

    def status(self) -> dict[str, Any]:
        st = self._status
        known = st["tracked"] + st["shed"]
        return {"level": self.level, "hold": self.hold,
                "signals": self.signals.as_dict() if self.signals else None,
                "tracked": st["tracked"], "shed": st["shed"], "panel": st["panel"], "tokens": st["tokens"],
                "share_tracked": st["tracked"] / known if known else 1.0,
                "share_load_tracked": st["load"] / st["total_load"] if st["total_load"] > 0 else 1.0,
                "load": st["load"], "readd_after_s": self.readd_after_s, "cpu_per_msg": self.cpu_per_msg,
                "state": self.explain(), "level_since_ms": self.level_since,
                "late_periods": sum(self._late), "settling": bool(
                    self.signals is not None and self._settle_until is not None
                    and self.signals.ts_ms < self._settle_until),
                "shed_step": self._shed_share, "readd_step": self._readd_share,
                "readd_in_s": None if self.signals is None else self.readd_in_s(int(self.signals.ts_ms)),
                "kept_up_share": None if self.signals is None else self.kept_up_share(int(self.signals.ts_ms)),
                "last_actions": [a.as_dict() for a in list(self.history)]}  # (a C-level copy: thread-safe)


def decision_rows(decision: Decision, signals: Signals, panel_keys: Mapping[str, str] | None = None
                  ) -> list[dict[str, Any]]:
    """``obs_controller`` rows of one period: one per action and one per level change."""
    sig = signals.as_dict()
    rows: list[dict[str, Any]] = []
    if decision.changed:  # reason: the previous level; a hold's own reason in components
        rows.append({"ts_ms": decision.ts_ms, "action": "level", "rid": None, "level": decision.level,
                     "reason": decision.previous, "signals": sig,
                     **({"components": {"hold": decision.hold}} if decision.hold else {})})
    for a in decision.actions:
        rows.append({"ts_ms": decision.ts_ms, "action": a.kind, "rid": a.rid,
                     "panel_key": (panel_keys or {}).get(a.rid) or None, "score": _finite(a.score),
                     "value": _finite(a.value), "load": _finite(a.load), "components": dict(a.components),
                     "level": decision.level, "reason": a.reason, "signals": sig})
    return rows


def _finite(x: float) -> float | None:
    return x if math.isfinite(x) else None


class ControllerPolicy:
    """The :class:`~apab.observe.panel.TrackerPolicy` of a controlled session (panel mode). The
    universe keeps the relationships the controller has OUT (the runtime holds their evaluators
    without subscribing, so the sweep can price them and a re-add needs no reload); the
    capacity (``observe.max_markets``) is filled like :class:`StickyFillPolicy`, tracked ones
    first, so when it binds the out ones leave the universe first. Read-only on the controller:
    it runs in the universe worker thread (the runtime reconciles on the event loop)."""

    def __init__(self, controller: Controller, fill: Any = None):
        self.controller = controller
        self.fill = fill or StickyFillPolicy()

    def choose(self, candidates: Sequence[Candidate], capacity_tokens: int, state: TrackerState) -> set[str]:
        c = self.controller
        tracked = [x for x in candidates if c.is_tracked(x.relationship_id)]
        out = [x for x in candidates if not c.is_tracked(x.relationship_id)]
        chosen = set(self.fill.choose(tracked, capacity_tokens, state))
        used = set(state.base_tokens).union(*(x.tokens for x in tracked if x.relationship_id in chosen))
        rest = TrackerState(chosen=state.chosen, base_tokens=frozenset(used), latest_gap=state.latest_gap)
        spent = len(used) - len(state.base_tokens)
        chosen |= set(self.fill.choose(out, max(0, capacity_tokens - spent), rest))
        return chosen
