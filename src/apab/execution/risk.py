"""Risk limits: per-trade size, total exposure, open positions, daily loss and the kill switch.

Every number here is enforced in code on every paper trade, as it would be on real orders.

The kill switch is a plain file (``settings.kill_switch_path``) for hard stops: a human must
look at what happened and delete the file to resume. While it exists trading is *reduce-only*:
no entry and no early exit starts, an execution or exit under way sends no further entry or exit
leg, and only recovery orders still go out - each recovery plan improves
the worst case of what is held (:mod:`apab.execution.base`). It is written by a human, or

* here, when an execution's order state is unknown or its guaranteed result is below
  ``-risk.max_unwind_loss_usd``, and when today's *realised* loss reaches
  ``risk.daily_loss_limit_usd`` (see below);
* by the position manager, when an exit's order state is unknown, a booking fails, or a position
  resolves below its guaranteed payout (``apab.execution.positions``).

No path that trips it ever raises because the file cannot be written: it logs CRITICAL and sets
:attr:`RiskManager.halt_reason` (``PositionManager.halted`` there) instead, and the monitor halts
all trading for the rest of the run.

Loss accounting
---------------
* Realised P&L of positions closed today (UTC) comes from the ``positions`` table (a partial
  early exit that recovers more than a position's cost basis books the excess as a closed
  position row of its own, see ``apab.execution.positions``).
* *Execution losses* are losses realised during an execution that leaves no position behind
  (e.g. a failed leg that was unwound at the bids). They never reach the ``positions`` table,
  so they are tracked here in the ``kv`` table, per mode and per UTC day, plus a running total
  (needed for the paper balance).
* An execution that leaves holdings opens a position whose cost basis carries any loss. While
  the position is open, its *locked-in shortfall* ``max(0, entry_cost - guaranteed_payout)`` -
  what it loses in its worst feasible world - counts toward the daily loss (on every day it
  stays open). Once it closes, its realised P&L takes over and the shortfall no longer counts,
  so nothing is counted twice.
* The *daily loss* (execution losses today - realised P&L today + open shortfall) reaching
  ``risk.daily_loss_limit_usd`` refuses NEW ENTRIES (logged once per UTC day). Entries resume
  once it is below the limit again (a new UTC day, gains realised today, a position closed). An
  open shortfall never writes the kill switch: otherwise a position whose locked-in shortfall
  alone reaches the limit would re-create the switch the moment a human deleted it, and the
  switch would block the early exit that closes that position.
* The *realised* daily loss (execution losses today - realised P&L today, open positions
  excluded) reaching the limit is a hard stop: the kill switch is written, so the stop does not
  simply clear itself at 00:00 UTC without anyone having looked. It is raised once per UTC day
  and mode (``kv``): a human who reviewed it and deleted the switch is not overruled; entries
  stay refused for the rest of that day (the daily loss above includes the realised loss).
* An execution whose guaranteed result is below ``-risk.max_unwind_loss_usd``, or whose order
  state is unknown, trips the kill switch at once.
* A ``risk.daily_loss_limit_usd`` that is not a finite amount greater than 0 (Settings built in
  code or changed after loading skip the config validator) is never compared against - NaN would
  never trip, 0 would write the kill switch every UTC day with nothing lost: every new entry is
  refused instead, with the reason (:func:`daily_loss_limit_error`, logged CRITICAL once).
  Nothing else stops: exits, recovery and resolution bookings go on.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from apab.config import Settings
from apab.models import ExecutionResult, Opportunity, PositionStatus, Side
from apab.storage.db import Database

log = logging.getLogger(__name__)

SHARE_TOL = 1e-6
_KV_PREFIX = "risk"


@dataclass
class RiskDecision:
    """Outcome of a risk check. ``max_budget`` is the USDC the next entry may spend."""

    ok: bool
    reason: str = ""
    max_budget: float = 0.0


def net_holdings(result: ExecutionResult) -> dict[str, float]:
    """Token -> shares held after the execution's fills (buys minus sells), dust removed."""
    out: dict[str, float] = {}
    for f in result.fills:
        sign = 1.0 if Side(f.side) is Side.BUY else -1.0
        out[f.token_id] = out.get(f.token_id, 0.0) + sign * float(f.shares)
    return {t: s for t, s in out.items() if s > SHARE_TOL}


def daily_loss_limit_error(settings: Settings) -> str | None:
    """Why ``risk.daily_loss_limit_usd`` cannot be used as a loss limit (None: it is a finite
    amount greater than 0). The config validator rejects such a value at load; this is the
    runtime check for Settings built in code or changed after loading."""
    limit = settings.risk.daily_loss_limit_usd
    if isinstance(limit, int | float) and not isinstance(limit, bool) and math.isfinite(limit) and limit > 0:
        return None
    return (f"risk.daily_loss_limit_usd is {limit!r}, not a finite amount greater than 0 (configuration error):"
            " every new entry is refused until it is fixed")


def write_kill_switch(settings: Settings, mode: str, reason: str, now: datetime | None = None) -> None:
    """Create the kill-switch file (appending ``reason``); trading stops until a human deletes it.

    Raises OSError if the file cannot be written (never fail silently)."""
    path = settings.kill_switch_path
    stamp = (now or datetime.now(UTC)).isoformat()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as fh:
            fh.write(f"{stamp} [{mode}] {reason}\n")
    except OSError:
        log.exception("could not write kill switch file %s", path)
        raise
    log.critical("KILL SWITCH TRIPPED (%s): %s - delete %s to resume", mode, reason, path)


class RiskManager:
    """Decides how much the next entry may spend; trips the kill switch on hard stops only."""

    def __init__(
        self,
        settings: Settings,
        db: Database,
        mode: str,
        *,
        now: Callable[[], datetime] | None = None,
    ):
        if mode != "paper":
            raise ValueError(f"unknown execution mode {mode!r}")
        self.settings = settings
        self.db = db
        self.mode = mode
        self._now = now or (lambda: datetime.now(UTC))
        self._loss_limit_logged: str | None = None  # UTC day the daily-loss refusal was logged
        self._limit_error_logged: str | None = None  # the unusable daily loss limit logged already
        # Why every order must stop for the rest of this run although the kill switch could not be
        # written for a hard stop (None: not halted); the monitor honours it like a kill switch.
        self.halt_reason: str | None = None

    # ------------------------------------------------------------------ public API
    def entry_budget(self) -> RiskDecision:
        """How much may be spent on the next entry (refuses when any limit is hit). Trips the
        kill switch for today's realised loss (:meth:`check_realised_loss`); the daily loss with
        the open shortfall only refuses entries (module docstring)."""
        risk = self.settings.risk
        if self.settings.kill_switch_active():
            return RiskDecision(False, f"kill switch present: {self.settings.kill_switch_path}")
        if self.halt_reason is not None:
            return RiskDecision(False, f"trading halted for this run (the kill switch could not be written):"
                                       f" {self.halt_reason}")
        bad_limit = self._loss_limit_error()
        if bad_limit is not None:  # nothing to compare the daily losses against: fail closed
            return RiskDecision(False, bad_limit)
        stop = self.check_realised_loss()
        if stop is not None:
            return RiskDecision(False, stop)
        open_positions = len(self.db.list_positions(mode=self.mode, status=PositionStatus.OPEN))
        if open_positions >= risk.max_open_positions:
            return RiskDecision(False, f"open positions {open_positions} >= max {risk.max_open_positions}")
        loss = self.daily_loss()
        if loss >= risk.daily_loss_limit_usd:
            reason = f"daily loss {loss:.4f} >= limit {risk.daily_loss_limit_usd:g} USDC"
            self._daily_limit_reached(reason)
            return RiskDecision(False, f"{reason}: new entries refused")

        exposure = self.db.exposure(self.mode)
        budget = min(risk.max_cost_per_trade_usd, risk.max_total_exposure_usd - exposure)
        limits = f"per-trade {risk.max_cost_per_trade_usd:g}, exposure room {risk.max_total_exposure_usd - exposure:.4f}"
        balance = self.paper_balance()
        budget = min(budget, balance)
        limits += f", paper balance {balance:.4f}"
        if not math.isfinite(budget) or budget < max(self.settings.strategy.min_buy_notional_usd, 0.01):
            return RiskDecision(False, f"no budget left ({limits})", max(0.0, budget) if math.isfinite(budget) else 0.0)
        return RiskDecision(True, "ok", budget)

    def check_entry(self, opp: Opportunity) -> RiskDecision:
        """Approve or refuse executing ``opp`` under the current limits."""
        decision = self.entry_budget()
        if not decision.ok:
            return decision
        cost = opp.total_cost
        if not math.isfinite(cost) or cost <= 0:
            return RiskDecision(False, f"invalid opportunity cost {cost!r}", decision.max_budget)
        # Each leg may fill entirely at its limit price: the budget bounds that worst-case spend
        # (Opportunity.cost_at_limits, set by the detector), not just the walked cost.
        at_limits = opp.cost_at_limits if opp.cost_at_limits is not None else cost
        if not math.isfinite(at_limits):
            return RiskDecision(False, f"invalid cost at limit prices {at_limits!r}", decision.max_budget)
        if cost > decision.max_budget + 1e-9:
            return RiskDecision(
                False, f"cost {cost:.4f} exceeds budget {decision.max_budget:.4f}", decision.max_budget
            )
        if at_limits > decision.max_budget + 1e-9:
            return RiskDecision(
                False, f"cost at limit prices {at_limits:.4f} exceeds budget {decision.max_budget:.4f}",
                decision.max_budget,
            )
        if not math.isfinite(opp.guaranteed_payout) or opp.guaranteed_payout <= cost:
            return RiskDecision(False, "opportunity has no guaranteed profit", decision.max_budget)
        if not opp.legs:
            return RiskDecision(False, "opportunity has no legs", decision.max_budget)
        return RiskDecision(True, "ok", decision.max_budget)

    def on_execution(self, result: ExecutionResult) -> None:
        """Track losses realised by ``result``. Trips the kill switch (a hard stop) when the
        order state is unknown, the execution's guaranteed result is below
        ``-max_unwind_loss_usd``, or today's realised loss reached the daily limit; the open
        shortfall only refuses new entries. Never raises because the kill switch cannot be
        written (:attr:`halt_reason` is set instead); database errors propagate."""
        loss = self.execution_loss(result)
        if loss > 0:
            day = self._today()
            self._add_kv(self._day_key(day), loss)
            self._add_kv(self._total_key(), loss)
            log.warning("execution realised a loss of %.4f USDC (%s, %s)", loss, self.mode, result.status)
        reasons: list[str] = []
        if result.state_unknown:
            reasons.append(f"order state unknown after execution ({result.status}): reconcile holdings with the exchange")
        value = float(result.guaranteed_payout) - float(result.actual_cost)
        floor = self.settings.risk.max_unwind_loss_usd
        if result.fills and not (math.isfinite(value) and value >= -floor):
            reasons.append(
                f"execution guaranteed result {value:+.4f} below -max_unwind_loss_usd ({floor:g}) ({result.status})"
            )
        if reasons:
            self.trip_kill_switch("; ".join(reasons))
        self.check_realised_loss()
        if self._loss_limit_error() is not None:
            return  # no daily-loss comparison: entry_budget refuses every new entry instead
        today = self.daily_loss()
        limit = self.settings.risk.daily_loss_limit_usd
        if today >= limit:
            self._daily_limit_reached(f"daily loss {today:.4f} >= limit {limit:g} USDC after execution ({result.status})")

    def _loss_limit_error(self) -> str | None:
        """:func:`daily_loss_limit_error`, logged CRITICAL once per unusable value."""
        error = daily_loss_limit_error(self.settings)
        if error is not None and self._limit_error_logged != error:
            self._limit_error_logged = error
            log.critical("DAILY LOSS LIMIT UNUSABLE (%s): %s", self.mode, error)
        return error

    def _daily_limit_reached(self, reason: str) -> None:
        """Log, once per UTC day, that the daily loss limit refuses new entries (entry_budget
        runs on every evaluation). The open shortfall alone never writes the kill switch."""
        day = self._today()
        if self._loss_limit_logged == day:
            return
        self._loss_limit_logged = day
        log.warning("DAILY LOSS LIMIT (%s): %s - new entries are refused while it lasts; exits and position"
                    " reviews go on unless the kill switch exists", self.mode, reason)

    # ------------------------------------------------------------------ realised-loss hard stop
    def realised_loss_today(self) -> float:
        """Today's (UTC) realised loss: execution losses minus the realised P&L of positions
        closed today, without the open positions' shortfall (infinite if the numbers are corrupt)."""
        since = self._today() + "T00:00:00.000000Z"
        loss = self.execution_losses_today() - self.db.realized_pnl_since(self.mode, since)
        if not math.isfinite(loss):
            return math.inf  # fail closed
        return max(0.0, loss)

    def realised_loss_breach(self) -> str | None:
        """Why the kill switch must be written now: today's realised loss reached
        ``risk.daily_loss_limit_usd`` and no stop was raised for it yet today (None otherwise,
        also for a limit that is not a finite amount > 0: :meth:`entry_budget` refuses every
        entry then, see :func:`daily_loss_limit_error`)."""
        if self._loss_limit_error() is not None:
            return None
        limit = self.settings.risk.daily_loss_limit_usd
        loss = self.realised_loss_today()
        if not loss >= limit:
            return None
        day = self._today()
        if self.db.get_kv(self._stop_key(day)) is not None:
            return None  # raised already today: a human reviewed it (or still will)
        return (f"realised daily loss {loss:.4f} >= limit {limit:g} USDC ({self.mode}, {day} UTC: execution losses"
                " minus realised position P&L, open positions excluded) - review what lost money before deleting"
                " the kill switch; new entries stay refused for the rest of the UTC day")

    def record_realised_loss_stop(self, reason: str) -> None:
        """Remember that today's realised-loss stop was raised (once per UTC day and mode). Never
        raises: when it cannot be saved, the stop may be raised once more (the safe direction)."""
        try:
            self.db.set_kv(self._stop_key(self._today()), reason)
        except Exception:
            log.exception("could not record today's realised-loss stop (%s); it may be raised again", self.mode)

    def check_realised_loss(self) -> str | None:
        """The realised-loss hard stop: write the kill switch the first time each UTC day that
        today's realised loss reaches the daily limit. Returns the reason when it was raised now.
        Never raises because the kill switch cannot be written (:attr:`halt_reason`)."""
        reason = self.realised_loss_breach()
        if reason is None:
            return None
        if self.trip_kill_switch(reason):
            self.record_realised_loss_stop(reason)
        return reason

    # ------------------------------------------------------------------ accounting
    @staticmethod
    def execution_loss(result: ExecutionResult) -> float:
        """Loss realised by an execution that leaves no holdings (0 when a position remains:
        that position's locked-in shortfall counts while it is open, see :meth:`daily_loss`)."""
        if net_holdings(result):
            return 0.0  # carried by the position's cost basis
        loss = float(result.actual_cost) - float(result.guaranteed_payout)
        return loss if math.isfinite(loss) and loss > 1e-9 else 0.0

    def execution_losses_today(self) -> float:
        return self._get_kv(self._day_key(self._today()))

    def execution_losses_total(self) -> float:
        return self._get_kv(self._total_key())

    def open_shortfall(self) -> float:
        """Worst-case loss locked into this mode's OPEN positions: the sum over them of
        ``max(0, entry_cost - guaranteed_payout)`` (infinite if a position's numbers are corrupt)."""
        total = 0.0
        for pos in self.db.list_positions(mode=self.mode, status=PositionStatus.OPEN):
            gap = float(pos.entry_cost) - float(pos.guaranteed_payout)
            if not math.isfinite(gap):
                log.error("position %s has corrupt cost/payout; treating as limit breach", pos.id)
                return math.inf  # fail closed
            total += max(0.0, gap)
        return total

    def daily_loss(self) -> float:
        """Today's (UTC) net loss: execution losses minus realised P&L of positions closed
        today, plus the shortfall locked into open positions (:meth:`open_shortfall`)."""
        since = self._today() + "T00:00:00.000000Z"
        realised = self.db.realized_pnl_since(self.mode, since)
        return max(0.0, self.execution_losses_today() - realised + self.open_shortfall())

    def paper_balance(self) -> float:
        """Paper cash: starting balance + all realised P&L - execution losses - open exposure."""
        start = self.settings.execution.paper_starting_balance_usd
        realised = self.db.realized_pnl_since(self.mode, "")
        return start + realised - self.execution_losses_total() - self.db.exposure(self.mode)

    # ------------------------------------------------------------------ kill switch
    def trip_kill_switch(self, reason: str) -> bool:
        """Create the kill-switch file (appending ``reason``); trading stops until a human deletes
        it. Never raises: when the file cannot be written it logs CRITICAL and sets
        :attr:`halt_reason`, which halts all trading for the rest of the run. True when written."""
        try:
            write_kill_switch(self.settings, self.mode, reason, self._now())
        except Exception:  # write_kill_switch logged why
            self.halt_reason = self.halt_reason or reason
            log.critical("could not write the kill switch: trading HALTED for the rest of this run (%s)", reason)
            return False
        return True

    # ------------------------------------------------------------------ kv helpers
    def _today(self) -> str:
        return self._now().astimezone(UTC).strftime("%Y-%m-%d")

    def _day_key(self, day: str) -> str:
        return f"{_KV_PREFIX}:{self.mode}:execution_loss:{day}"

    def _stop_key(self, day: str) -> str:
        return f"{_KV_PREFIX}:{self.mode}:realised_loss_stop:{day}"

    def _total_key(self) -> str:
        return f"{_KV_PREFIX}:{self.mode}:execution_loss:total"

    def _get_kv(self, key: str) -> float:
        raw = self.db.get_kv(key)
        if raw is None:
            return 0.0
        try:
            value = float(raw)
        except ValueError:
            log.error("corrupt risk value %r for %s; treating as limit breach", raw, key)
            return math.inf  # fail closed
        return value if math.isfinite(value) else math.inf

    def _add_kv(self, key: str, amount: float) -> None:
        self.db.set_kv(key, repr(self._get_kv(key) + amount))
