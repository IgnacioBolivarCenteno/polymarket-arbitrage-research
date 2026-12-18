"""Open baskets: opening from executions, early exits, settlement and resolution payouts.

* :meth:`PositionManager.open_from_execution` records what an execution actually acquired.
  MERGE / CONVERT baskets are realised immediately only when
  ``execution.onchain_settlement`` is enabled (a what-if simulation of an on-chain
  merge/convert). Otherwise they are held exactly like hold-to-resolution baskets (early exit or
  resolution), so paper results do not book profits that an exchange position could not.
* :meth:`PositionManager.review` sells a basket early when the bids pay more than holding it
  (worst case) by at least ``execution.exit_min_profit_usd``. The sells go through
  :meth:`~apab.execution.base.Executor.execute_exit` (least liquid leg first, stop at the first
  partial fill, then recovery from what is really held), so an exit never leaves a naked leg.
  A partial exit first recovers the position's cost basis; proceeds beyond it are realised at
  once as a closed position row, so a cost basis never goes negative. The exit (and its
  recovery) is valued only over the worlds that agree with the final, decisive resolutions of
  the relationship's markets seen so far - the markets the position does not hold too
  (:meth:`PositionManager.learn_resolutions`, :func:`restrict_to_resolved`) - so a basket a
  resolution made certain is not sold below what it now pays. It never sends an order on a
  market Gamma reported resolved (its book is closed on the exchange; the store's last book of
  it is stale): such tokens are held to redemption and valued at their payout (after a 50-50
  resolution, 0.5 per share in every world: :class:`FiftyFiftySpace`). And while a market of the
  relationship is closed or in resolution but Gamma has not reported its outcome final yet, the
  relationship's exits are held: that resolution may already have ruled out worlds the exit
  would be valued over. Only an exit that beats holding in every world (and never trades the
  resolving members) still goes out then, and only while filling just a prefix of its legs could
  leave the position at most ``risk.max_unwind_loss_usd`` worse than holding in any world - and
  none after one that filled only in part, so that much legging risk remains over the whole hold
  (:meth:`PositionManager._escape_refusal`). It is small on purpose: with the default cap only a
  small position escapes (50 shares sold at 0.99 risk 0.5), a larger one waits for the
  resolution. Held exits are listed by
  :meth:`PositionManager.held_exits` and warned about once they last ``EXIT_HOLD_WARN_S``. Only a
  final outcome or an explicitly open Gamma record ends a hold - a partial or malformed one
  changes nothing.
* :meth:`PositionManager.check_resolutions` realises the payout of positions whose markets have
  all resolved.

Exit fills and resolution payouts are booked like executions (:mod:`apab.monitor`): written to the
execution journal (:class:`~apab.storage.journal.ExecutionJournal`) first, then recorded from a
worker thread and retried while another connection holds the SQLite write lock
(``CRITICAL_BUSY_MS`` per attempt, ``DB_RETRY_DELAYS_S`` between attempts), so the event loop keeps
running. A booking the database never takes is logged CRITICAL (with the fills) and stops all
trading, and so does an unknown order state: the review stops at once and the kill switch is
tripped - or, when its file cannot be written, the manager halts for the rest of the run
(:attr:`PositionManager.halted`, which the monitor honours for entries, exits and recovery).

Hard loss stops (kill switch, else :attr:`PositionManager.halted`): a position that resolves more
than ``RESOLUTION_SHORTFALL_TOL`` below its guaranteed payout means the relationship's logic or
the resolution failed, so its relationship is also suspended (once per position); and a close that realises a loss runs the realised daily-loss
stop of :meth:`apab.execution.risk.RiskManager.check_realised_loss`.

Positions are re-read from the database after every await, and a position that was closed
elsewhere in the meantime (``Database.close_position`` returns None,
``update_position_holdings`` False) is never booked twice.
"""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from typing import Any, NamedTuple, Protocol

import numpy as np

from apab.arb.detector import RelationshipEvaluator
from apab.arb.solver import Plan, optimize
from apab.config import Settings
from apab.execution.base import (
    COST_TOL,
    SHARE_TOL,
    ExecutionContext,
    Executor,
    ExitResult,
    OrderGateway,
    fresh_books,
    legging_loss,
    solver_tokens_with_holdings,
)
from apab.execution.risk import RiskManager, net_holdings, write_kill_switch
from apab.logic.states import StateSpace
from apab.models import (
    ExecutionResult,
    ExecutionStatus,
    Market,
    Opportunity,
    Outcome,
    Position,
    PositionStatus,
    Relationship,
    RelationshipStatus,
    Settlement,
)
from apab.polymarket.books import OrderBookStore
from apab.runtime.resolution import DECISIVE_PRICES, resolved_prices  # noqa: F401 - moved there, re-exported
from apab.storage.db import Database, utc_now_iso
from apab.storage.journal import (
    CRITICAL_BUSY_MS,
    DB_RETRY_DELAYS_S,
    EXECUTION_JOURNAL_FILENAME,
    ExecutionJournal,
    write_with_retries,
)

log = logging.getLogger(__name__)

# USDC a resolution payout may fall short of the position's guaranteed payout (rounding) before
# it counts as the relationship's logic - or the resolution - having failed.
RESOLUTION_SHORTFALL_TOL = 0.01
# Statuses of a market Gamma explicitly reports open (absent / null counts as open too): UMA
# "" / "requested" (a request opened at creation), V2 "" / "active" / "inactive" (placeholders).
_OPEN_UMA = {"", "requested"}
_OPEN_V2 = {"", "active", "inactive"}
# Seconds an early exit may be held for a member's resolution before a warning (once per hold):
# UMA settles an undisputed proposal in about 2 hours, so a hold this long means a dispute or a
# stuck status - check that market by hand (the exits that beat holding in every world still go).
EXIT_HOLD_WARN_S = 24 * 3600.0
# close_reason of the closed rows that realise PART of a position (see PositionManager._realise):
# "partial early exit of position N" and "execution N sold for more than it paid". They carry
# realised P&L but are not positions of their own; reports count them apart.
PARTIAL_EXIT_REASON = "partial early exit of position"
OVERSOLD_REASON = "sold for more than it paid"


def is_realised_part(pos: Position) -> bool:
    """True for a closed row that books part of another position (not a basket of its own)."""
    reason = pos.close_reason or ""
    return reason.startswith(PARTIAL_EXIT_REASON) or reason.endswith(OVERSOLD_REASON)


class GammaMarkets(Protocol):
    """Anything that can fetch raw Gamma market dicts (e.g. ``apab.polymarket.gamma.GammaClient``)."""

    async def get_markets(self, *, condition_ids: Sequence[str] = (), **filters: Any) -> list[dict]: ...


class _PositionNotOpen(Exception):
    """The position was closed elsewhere while an exit was being booked (rolls the booking back)."""


@dataclass(frozen=True)
class FiftyFiftySpace(StateSpace):
    """A state space in which both tokens of each alias in ``even`` - a market resolved 50-50 -
    pay exactly 0.5 per share in every world: such a market pays that whatever the others do, so
    no payout depends on its alias's value in a world any more (the worlds still pair it with the
    others - the relationship's logic projected onto them - but it constrains nothing)."""

    even: frozenset[str] = frozenset()

    def payoff_vector(self, alias: str, outcome: Outcome) -> np.ndarray:
        if alias in self.even:
            self.index(alias)  # (an unknown alias still raises KeyError)
            return np.full(self.n_states, 0.5)
        return super().payoff_vector(alias, outcome)


def with_fifty_fifty(space: StateSpace, rel: Relationship, even: Collection[str]) -> StateSpace:
    """``space`` with the tokens of ``rel``'s markets in ``even`` (condition ids resolved 50-50)
    paying 0.5 per share in every world (:class:`FiftyFiftySpace`); ``space`` itself when none."""
    aliases = frozenset(rm.alias for rm in rel.markets if rm.condition_id in even and rm.alias in space.aliases)
    if not aliases:
        return space
    return FiftyFiftySpace(aliases=space.aliases, states=space.states, constraints=space.constraints, even=aliases)


# Contradictions already logged by restrict_to_resolved (relationship id, resolved aliases): once,
# not at every review.
_CONTRADICTIONS_LOGGED: set[tuple[str, tuple[tuple[str, bool], ...]]] = set()
_CONTRADICTIONS_LOGGED_MAX = 1_000


def restrict_to_resolved(space: StateSpace, rel: Relationship, outcomes: Mapping[str, bool]) -> StateSpace:
    """``space`` without the worlds a final resolution ruled out. ``outcomes`` maps the condition
    id of a market that resolved YES (True) or NO (False) - never 50-50 - to its outcome.

    Returns ``space`` itself when no member of ``rel`` has resolved, and also (logged once) when no
    world agrees with the resolutions: the relationship's logic contradicts them, so positions
    are valued over every world - the conservative valuation (a position that resolves
    below its guaranteed payout trips the resolution hard stop)."""
    fixed = [(space.aliases.index(rm.alias), outcomes[rm.condition_id]) for rm in rel.markets
             if rm.condition_id in outcomes and rm.alias in space.aliases]
    if not fixed:
        return space
    states = tuple(s for s in space.states if all(s[i] == v for i, v in fixed))
    if not states:
        key = (rel.id, tuple(sorted((space.aliases[i], v) for i, v in fixed)))
        if key not in _CONTRADICTIONS_LOGGED:
            if len(_CONTRADICTIONS_LOGGED) >= _CONTRADICTIONS_LOGGED_MAX:
                _CONTRADICTIONS_LOGGED.clear()
            _CONTRADICTIONS_LOGGED.add(key)
            log.error("relationship %s: no feasible world agrees with the resolutions of its markets %s - its"
                      " logic looks wrong; its positions are valued over every world", rel.id,
                      {alias: ("YES" if v else "NO") for alias, v in key[1]})
        return space
    return StateSpace(aliases=space.aliases, states=states, constraints=space.constraints)


def _resolving(closed: Any, uma: Any, v2: Any) -> bool:
    """A market whose outcome is being decided, or decided: closed, in UMA resolution (any status
    but ""/"requested") or V2 "resolved". (V2 "inactive" is not: placeholders carry it.)"""
    def low(x: Any) -> str:
        return x.strip().lower() if isinstance(x, str) else ""
    return closed is True or low(uma) not in ("", "requested") or low(v2) == "resolved"


def _reported_open(raw: Mapping[str, Any]) -> bool:
    """True only for a Gamma record that says explicitly that its market is open: ``closed`` is
    False and its UMA / V2 resolution statuses are absent, null or open ones (:data:`_OPEN_UMA`,
    :data:`_OPEN_V2`). A partial or malformed record (no ``closed``, a status of another type, an
    unknown V2 status) says nothing about the market."""
    def open_status(x: Any, allowed: set[str]) -> bool:
        return x is None or (isinstance(x, str) and x.strip().lower() in allowed)
    return (raw.get("closed") is False and open_status(raw.get("umaResolutionStatus"), _OPEN_UMA)
            and open_status(raw.get("resolutionStatus"), _OPEN_V2))


def _gamma_resolutions(
    raw_markets: Iterable[Any], cids: Collection[str]
) -> tuple[dict[str, tuple[float, float]], set[str], set[str]]:
    """Gamma's answer about the markets ``cids``: (their decisive resolutions, the ids it answered
    about clearly - final, pending or explicitly open (:func:`_reported_open`) - and those it
    reports closed or in resolution without a final outcome). A record that is none of these
    (partial, malformed, stale) is left out of all three, so its market keeps its state."""
    prices: dict[str, tuple[float, float]] = {}
    seen: set[str] = set()
    pending: set[str] = set()
    for raw in raw_markets:
        cid = raw.get("conditionId") if isinstance(raw, Mapping) else None
        if not (isinstance(cid, str) and cid in cids):
            continue
        res = resolved_prices(raw)
        if res is not None:
            prices[cid] = res
        elif _resolving(raw.get("closed"), raw.get("umaResolutionStatus"), raw.get("resolutionStatus")):
            pending.add(cid)
        elif not _reported_open(raw):
            continue  # unknown: neither final, nor pending, nor explicitly open
        seen.add(cid)
    return prices, seen, pending - prices.keys()


class _ExitHold(NamedTuple):
    """An early exit held while ``aliases`` resolve (:meth:`PositionManager._exit_held`)."""

    aliases: tuple[str, ...]  # the members it waits for, as last reported
    since: float  # PositionManager clock (seconds) when the hold began
    warned: bool  # the long-hold warning was given
    escape_refused: bool = False  # a dominating exit was refused for its legging risk (reported once)
    # An escape of this hold filled only in part: no further one goes out until the hold ends, so
    # risk.max_unwind_loss_usd bounds the legging loss of the whole hold (:meth:`_escape_refusal`).
    under_filled: bool = False


class PositionManager:
    """Tracks the baskets of one mode (``"paper"``, the only one) in the database."""

    def __init__(self, db: Database, settings: Settings, mode: str, *, journal: ExecutionJournal | None = None,
                 clock: Callable[[], float] = time.monotonic, hold_warn_s: float = EXIT_HOLD_WARN_S):
        if mode != "paper":
            raise ValueError(f"unknown execution mode {mode!r}")
        self.db = db
        self.settings = settings
        self.mode = mode
        # Write-ahead journal of exit and resolution bookings (the monitor passes its own).
        self.journal = journal if journal is not None else ExecutionJournal(
            settings.data_path / EXECUTION_JOURNAL_FILENAME)
        # Why every order must stop for the rest of this run although the kill switch could not
        # be written (an order state became unknown, or a booking failed); the monitor honours it.
        self.halted: str | None = None
        # condition id -> resolved YES (True) / NO (False): the final, decisive resolutions seen
        # of the markets of open positions' relationships, held or not (check_resolutions,
        # learn_resolutions). Early exits are valued only over the worlds that agree with them.
        self.resolved_outcomes: dict[str, bool] = {}
        # The markets Gamma reported resolved 50-50 (they pin no world; see resolved_markets).
        self.resolved_even: set[str] = set()
        # Markets Gamma last reported closed or in resolution without a final outcome: like a
        # market closed here (the feed's market_resolved, the catalog), they hold the exits of
        # their relationships' positions until Gamma reports the outcome final.
        self.pending_resolutions: set[str] = set()
        self._exit_holds: dict[int | None, _ExitHold] = {}  # position id -> its held exit
        self._clock = clock  # seconds, for how long exits are held
        self.hold_warn_s = float(hold_warn_s)  # warn once when an exit has been held this long

    @property
    def resolved_markets(self) -> set[str]:
        """Every market Gamma reported decisively resolved (YES, NO or 50-50): no exit, nor its
        recovery, sends an order there - the market's book is closed on the exchange."""
        return self.resolved_outcomes.keys() | self.resolved_even

    def held_exits(self) -> dict[int | None, tuple[tuple[str, ...], float]]:
        """The open positions whose early exits are held now: position id -> (aliases of the
        members whose resolution they wait for, seconds held so far). Kept in memory: a restart
        counts again from the first review that holds them."""
        now = self._clock()
        return {pid: (hold.aliases, max(0.0, now - hold.since)) for pid, hold in self._exit_holds.items()}

    def resolution_condition_ids(self, positions: Sequence[Position]) -> set[str]:
        """Every market of ``positions``' relationships - those they do not hold too: their
        resolutions restrict the worlds early exits are valued over (:func:`restrict_to_resolved`)."""
        cids: set[str] = set()
        for rel_id in sorted({pos.relationship_id for pos in positions}):
            rel = self.db.get_relationship(rel_id)
            if rel is not None:
                cids.update(rm.condition_id for rm in rel.markets)
        return cids

    # ------------------------------------------------------------------ opening
    def open_from_execution(self, opp: Opportunity, result: ExecutionResult, execution_id: int) -> Position | None:
        """Open a position for whatever ``result`` left us holding (None if nothing)."""
        holdings = net_holdings(result)
        if not holdings:
            return None
        # Merge/convert only applies to the exact planned basket; anything recovered is held.
        settlement = opp.settlement if result.status is ExecutionStatus.FILLED else Settlement.RESOLUTION
        onchain = settlement in (Settlement.MERGE, Settlement.CONVERT) and self.settings.execution.onchain_settlement
        if settlement in (Settlement.MERGE, Settlement.CONVERT) and not onchain:
            log.info("%s basket on %s is held to resolution (execution.onchain_settlement is off)",
                     settlement, opp.relationship_id)
            settlement = Settlement.RESOLUTION
        cost = float(result.actual_cost)
        pos = Position(
            relationship_id=opp.relationship_id,
            mode=self.mode,
            holdings=holdings,
            entry_cost=max(0.0, cost),  # never negative: that would inflate the exposure room
            guaranteed_payout=float(result.guaranteed_payout),
            opened_at=utc_now_iso(),
            settlement=settlement,
            execution_id=execution_id,
        )
        if cost >= 0:
            pos_id = self.db.open_position(pos)
        else:  # recovery already sold part of it for more than the whole entry paid: realise that
            with self.db.transaction():
                pos_id = self.db.open_position(pos)
                self._realise(pos, {}, 0.0, -cost, f"execution {execution_id} {OVERSOLD_REASON}")
        log.info("opened %s position %s for %s (%s)", self.mode, pos_id, opp.relationship_id, settlement)
        if result.state_unknown:
            log.critical("position %s holds only the KNOWN fills of an execution whose order state is unknown:"
                         " reconcile its holdings %s with the exchange", pos_id, holdings)
        if onchain:
            closed = self.db.close_position(pos_id, pos.guaranteed_payout, f"paper {settlement}")
            return closed if closed is not None else self.db.get_position(pos_id)
        return self.db.get_position(pos_id)

    # ------------------------------------------------------------------ early exits
    async def review(
        self,
        store: OrderBookStore,
        evaluators: Mapping[str, RelationshipEvaluator],
        gateway: OrderGateway,
        *,
        should_stop: Callable[[], bool] | None = None,
    ) -> list[str]:
        """Sell open baskets early when the bids beat their worst-case payout by at least
        ``exit_min_profit_usd``. Sends nothing while the kill switch exists or the manager is
        :attr:`halted`, and stops (tripping the kill switch, else halting) as soon as an order's
        state is unknown or an exit's fills cannot be recorded. ``should_stop`` is asked before
        each position (the monitor starts no new exit once it shuts down). Returns one message
        per action/skip."""
        if self.settings.kill_switch_active():
            return [f"review skipped: kill switch present ({self.settings.kill_switch_path})"]
        if self.halted is not None:
            return [f"review skipped: trading halted ({self.halted})"]
        messages: list[str] = []
        executor = Executor(gateway, self.mode)  # uses the gateway's consumed-liquidity view
        open_positions = self.db.list_positions(mode=self.mode, status=PositionStatus.OPEN)
        for pid in self._exit_holds.keys() - {p.id for p in open_positions}:  # closed meanwhile
            del self._exit_holds[pid]
        for listed in open_positions:
            if should_stop is not None and should_stop():
                messages.append("review stopped: shutting down")
                break
            pos = self.db.get_position(listed.id)  # re-read: an earlier exit may have changed it
            if pos is None or pos.status is not PositionStatus.OPEN:
                continue
            ev = evaluators.get(pos.relationship_id)
            if ev is None:
                messages.append(f"position {pos.id}: no evaluator for {pos.relationship_id}; skipped")
                continue
            try:
                msg, halt = await self._review_one(pos, ev, store, executor)
            except Exception as exc:  # one bad position must not stop the others
                log.exception("review of position %s failed", pos.id)
                msg, halt = f"position {pos.id}: review failed ({type(exc).__name__}: {exc})", False
            if msg:
                messages.append(msg)
            if halt or self.halted is not None:
                messages.append("review stopped: reconcile with the exchange before trading resumes")
                break
        return messages

    async def _review_one(self, pos: Position, ev: RelationshipEvaluator, store: OrderBookStore,
                          executor: Executor) -> tuple[str | None, bool]:
        """Exit ``pos`` early if worth it. Returns (message, halt: no further orders at all)."""
        holdings = {t: float(s) for t, s in pos.holdings.items() if float(s) > SHARE_TOL}
        if not holdings:
            return None, False
        # While a member resolves without a final outcome on Gamma, its resolution may already
        # have ruled out worlds unseen: the exit is held, except one that beats holding in EVERY
        # world (dominate) - and none trades the resolving members (their books may be closed;
        # held, they are worth the same whether the exit happens or not, even after a 50-50).
        resolving = self._resolving_members(ev)
        markets = self._exit_markets(ev, also_closed={rm.condition_id for rm in ev.rel.markets
                                                      if rm.alias in resolving})
        books = fresh_books(ev.rel, markets, store, self.settings, executor.book_view)
        tokens, unknown = solver_tokens_with_holdings(ev.rel, markets, books, self.settings, holdings)
        if unknown:
            return f"position {pos.id}: holdings {unknown} not in relationship {ev.rel.id}; skipped", False
        held: str | None = None  # the hold's message, if any
        if resolving:
            held = self._exit_held(pos, resolving)
        else:
            self._exit_holds.pop(pos.id, None)
        # Markets of the relationship that resolved pin their outcome: a basket a resolution made
        # certain is not sold below what it now pays (nor valued so by the exit's recovery).
        space = self._exit_space(ev)
        plan = optimize(
            space, tokens, holdings, budget=0.0, allow_buys=False, allow_sells=True,
            time_limit_s=self.settings.strategy.solver_time_limit_s,
            min_improvement=max(self.settings.execution.exit_min_profit_usd, 1e-9),
            dominate=bool(resolving),
        )
        if plan is None or not plan.sells:
            return held, False
        ctx = ExecutionContext(ev.rel, space, markets, store, self.settings, budget=0.0, dominate=bool(resolving))
        if resolving:
            refusal = self._escape_refusal(ctx, plan, holdings, self._exit_holds.get(pos.id))
            if refusal is not None:
                return self._escape_refused(pos, held, refusal), False
        try:
            res = await executor.execute_exit(plan, holdings, ctx)
        except BaseException:  # cancelled mid-exit: still record what was sold
            if isinstance(executor.interrupted, ExitResult):
                if resolving and (executor.interrupted.fills or executor.interrupted.state_unknown):
                    self._escape_under_filled(pos, resolving)  # cancelled: it may have filled only in part
                self._book_interrupted(pos, executor.interrupted)
            raise
        stopped = ""
        if res.state_unknown:  # stop everything first: recording the known fills can take a while
            stopped = self._trip_kill_switch(
                f"order state unknown during the early exit of position {pos.id}: reconcile its holdings")
        if res.fills:
            msg, recorded = await self._record_exit(pos, res)
        else:
            msg, recorded = f"position {pos.id}: early exit planned (+{plan.improvement:.4f}) but nothing filled", True
        if resolving:
            escape = f"{msg} (exit held for {', '.join(resolving)}: this one beats holding in every world)"
            if not res.complete and (res.fills or res.state_unknown):
                self._escape_under_filled(pos, resolving)
                escape += ("; it filled only in part, so no further exit goes out during this hold"
                           " (max_unwind_loss_usd bounds the legging loss of the whole hold)")
            msg = f"{held}; {escape}" if held else escape
            if not res.holdings:  # nothing left to hold
                self._exit_holds.pop(pos.id, None)
        if res.state_unknown:
            return f"{msg}; ORDER STATE UNKNOWN - {stopped}", True
        return msg, not recorded

    def _escape_refusal(self, ctx: ExecutionContext, plan: Plan, holdings: Mapping[str, float],
                        hold: _ExitHold | None) -> str | None:
        """Why a held exit that beats holding in every world must not go out (None = OK).

        That guarantee covers the whole plan, but its sells go out one by one and stop at the
        first that does not fill in full: a plan whose first legs filled and whose later ones did
        not can end worse than holding in a world - the very world the hold protects, if the
        resolving member already resolved unseen - and the dominating recovery may find nothing
        to repair it. So the escape goes out only while every prefix of its send order, filled
        at its limit prices with the later legs filling nothing (:func:`legging_loss`), leaves
        the position at most ``risk.max_unwind_loss_usd`` worse than holding in every world; its
        recovery plans are bounded the same way (``Executor._legging_refusal``). Each is measured
        against what is held when it is sent, so none goes out once an escape of this ``hold``
        filled only in part (``under_filled``): a second could add its legging loss to the first's.
        An escape that filled in full beats what was held before it in every world, so the bound
        covers the whole hold: remaining legging risk, that much below what the position held when
        the hold began, in the world of a leg that filled while a later one did not (holds are
        kept in memory: after a restart the hold begins again from what is held then). The bound
        takes every leg at its limit price and the fees the solver's limit values count
        (VERIFY-LIVE, as for every exit). It is small on purpose - holding to the resolution is the
        safe default - so only a small position escapes: with the default cap of 0.5, 50 fee-free
        shares sold at 0.99 (exactly 0.5); 51 shares, or 50 on a fee-enabled market, wait for the
        resolution."""
        cap = float(self.settings.risk.max_unwind_loss_usd)
        if hold is not None and hold.under_filled:
            return (f"an exit that beats holding in every world (+{plan.improvement:.4f}) was not sent: an earlier one"
                    f" during this hold filled only in part, and max_unwind_loss_usd {cap:g} bounds the legging loss"
                    " of the whole hold; it waits for the resolution")
        loss = legging_loss(ctx, plan, holdings)
        if loss <= cap + COST_TOL:  # (NaN: refused)
            return None
        return (f"an exit that beats holding in every world (+{plan.improvement:.4f}) was not sent: its legs go out"
                f" one by one, and if only some filled it could leave the position {loss:.4f} worse than holding in"
                f" a world (more than max_unwind_loss_usd {cap:g}); it waits for the resolution")

    def _escape_under_filled(self, pos: Position, aliases: tuple[str, ...]) -> None:
        """Record that an escape of ``pos``'s hold filled (or may have filled) only in part: its
        legging loss may be spent, so no further escape goes out until the hold ends."""
        hold = self._exit_holds.get(pos.id)
        hold = _ExitHold(aliases, self._clock(), False) if hold is None else hold
        self._exit_holds[pos.id] = hold._replace(under_filled=True)

    def _escape_refused(self, pos: Position, held: str | None, refusal: str) -> str | None:
        """The review message for a refused escape: once per hold (logged at every review)."""
        log.info("position %s: %s", pos.id, refusal)
        hold = self._exit_holds.get(pos.id)
        if hold is None or hold.escape_refused:
            return held
        self._exit_holds[pos.id] = hold._replace(escape_refused=True)
        return f"{held}; {refusal}" if held else f"position {pos.id}: {refusal}"

    def _exit_markets(self, ev: RelationshipEvaluator, also_closed: Collection[str] = ()) -> Mapping[str, Market]:
        """``ev.markets`` with every market Gamma reported resolved - and those in ``also_closed``
        (members still resolving) - closed, for an exit and its recovery: its book is closed on
        the exchange, so the store's last book of it is stale and an order there could never
        fill. Its tokens are held to redemption, valued at their payout (:meth:`_exit_space`:
        :func:`restrict_to_resolved` pins a YES / NO outcome; after a 50-50 one both tokens pay
        0.5 per share in every world)."""
        closed = self.resolved_markets | set(also_closed)
        if closed.isdisjoint(ev.markets):
            return ev.markets
        return {cid: replace(m, closed=True) if cid in closed else m for cid, m in ev.markets.items()}

    def _exit_space(self, ev: RelationshipEvaluator) -> StateSpace:
        """The worlds an exit of ``ev``'s positions (and its recovery) is valued over: those that
        agree with the final YES / NO resolutions seen (:func:`restrict_to_resolved`), in which
        the tokens of a market resolved 50-50 pay 0.5 per share (:func:`with_fifty_fifty`)."""
        space = restrict_to_resolved(ev.space, ev.rel, self.resolved_outcomes)
        return with_fifty_fifty(space, ev.rel, self.resolved_even)

    def _resolving_members(self, ev: RelationshipEvaluator) -> tuple[str, ...]:
        """Aliases of ``ev``'s markets whose resolution may already have ruled worlds out although
        Gamma has not reported it final: closed (the feed's market_resolved, the catalog) or in
        resolution here, or so reported by Gamma (:attr:`pending_resolutions`)."""
        resolved = self.resolved_markets
        out: list[str] = []
        for rm in ev.rel.markets:
            if rm.condition_id in resolved:
                continue
            m = ev.markets.get(rm.condition_id)
            if rm.condition_id in self.pending_resolutions or (
                    m is not None and _resolving(m.closed, m.resolution_status, m.v2_resolution_status)):
                out.append(rm.alias)
        return tuple(out)

    def _exit_held(self, pos: Position, aliases: tuple[str, ...]) -> str | None:
        """Record that ``pos``'s exit is held while ``aliases`` resolve (:meth:`held_exits`) and
        return its message: once per position and set of markets, not at every review, and once
        more - a warning - when the hold has lasted :attr:`hold_warn_s`."""
        now = self._clock()
        prev = self._exit_holds.get(pos.id)
        hold = (_ExitHold(aliases, now, False) if prev is None
                else prev._replace(aliases=aliases, escape_refused=prev.escape_refused and prev.aliases == aliases))
        msg = None
        if prev is None or prev.aliases != aliases:
            cap = float(self.settings.risk.max_unwind_loss_usd)
            msg = (f"position {pos.id}: early exit held until Gamma reports the resolution of {', '.join(aliases)}"
                   " final (closed or in resolution; the resolution check asks again). Only an exit that beats"
                   " holding in every world still goes out, and only if filling just some of its legs cannot"
                   f" leave the position more than max_unwind_loss_usd ({cap:g}) worse in any world over the"
                   " whole hold: usually only a small position (50 shares sold at 0.99 risk 0.5); a larger one"
                   " waits for the resolution")
        if not hold.warned and now - hold.since >= self.hold_warn_s:
            hold = hold._replace(warned=True)
            msg = (f"position {pos.id}: early exit held for {(now - hold.since) / 3600:.1f} h, waiting for the"
                   f" resolution of {', '.join(aliases)}: check {'its' if len(aliases) == 1 else 'their'} status on"
                   " Gamma / UMA by hand (a dispute, or a status APAB does not accept as final)")
            log.warning("%s", msg)
        self._exit_holds[pos.id] = hold
        return msg

    async def _record_exit(self, pos: Position, res: ExitResult) -> tuple[str, bool]:
        """Journal ``res`` (write-ahead), then record it on ``pos`` from a worker thread, retried
        while another connection holds the database write lock. Returns (message, recorded); an
        exit the database never takes stops trading (:meth:`_exit_not_recorded`)."""
        key = self._journal_pending("exit", pos, result=asdict(res))
        try:
            msg, booked = await write_with_retries(
                self.db, self._book_exit, pos, res, what=f"recording the early exit of position {pos.id}",
                busy_ms=CRITICAL_BUSY_MS, delays=DB_RETRY_DELAYS_S)
        except BaseException as exc:  # also a cancellation: never lose the fills silently
            msg = self._exit_not_recorded(pos, res, exc, key)
            if not isinstance(exc, Exception):
                raise
            return msg, False
        self._journal_event("recorded", "exit", key, pos, booked=booked)
        closed = self.db.get_position(pos.id) if booked and not res.holdings else None
        if closed is not None and closed.realized_pnl is not None and closed.realized_pnl < 0:
            stop = self._check_realised_loss()
            if stop:
                msg = f"{msg}; {stop}"
        return msg, True

    def _book_interrupted(self, pos: Position, partial: ExitResult) -> None:
        """Record the fills of an exit that was cancelled midway, synchronously (the caller is
        propagating the cancellation; nothing here can be interrupted again). Never raises."""
        try:
            if partial.state_unknown:
                self._trip_kill_switch(f"early exit of position {pos.id} interrupted with an order in flight:"
                                       " reconcile its holdings")
            if not partial.fills:
                return
            key = self._journal_pending("exit", pos, result=asdict(partial))
            try:
                msg, booked = self._book_exit(pos, partial)
            except Exception as exc:
                self._exit_not_recorded(pos, partial, exc, key)
                return
            self._journal_event("recorded", "exit", key, pos, booked=booked)
            log.critical("position %s: exit interrupted - %s", pos.id, msg)
        except Exception:  # never mask the cancellation
            log.exception("position %s: could not record an interrupted exit (fills %s)", pos.id, partial.fills)
            self._trip_kill_switch(f"recording the interrupted early exit of position {pos.id} failed: reconcile")

    def _exit_not_recorded(self, pos: Position, res: ExitResult, exc: BaseException, key: str) -> str:
        """An exit filled orders but the database did not take them, so the stored holdings are
        wrong: log the fills (CRITICAL), journal the failure and stop all trading until a human
        has reconciled (:meth:`_trip_kill_switch`). Never raises."""
        error = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
        reason = (f"early exit of position {pos.id} filled {len(res.fills)} order(s) that could not be recorded"
                  f" ({error}); reconcile its holdings (journal {self.journal.path}, key {key})")
        log.critical("%s. Fills: %s; holdings after the exit: %s; net proceeds %.4f", reason, res.fills,
                     res.holdings, res.net_proceeds)
        self._journal_event("failed", "exit", key, pos, error=error)
        stopped = self._trip_kill_switch(reason)
        return f"position {pos.id}: early exit filled but NOT RECORDED ({type(exc).__name__}) - {stopped}"

    def _trip_kill_switch(self, reason: str) -> str:
        """Stop every order until a human has reconciled: write the kill switch or, when its file
        cannot be written, halt for the rest of this run (:attr:`halted`; the monitor honours it
        for entries, exits and recovery). Never raises; returns what was done, for messages."""
        if self._write_kill_switch(reason):
            return "kill switch tripped"
        return "trading HALTED for this run (the kill switch could not be written)"

    def _write_kill_switch(self, reason: str) -> bool:
        """:meth:`_trip_kill_switch`, returning whether the file was written. Never raises."""
        try:
            write_kill_switch(self.settings, self.mode, reason)
        except Exception:  # write_kill_switch logged why
            self.halted = self.halted or reason
            log.critical("could not write the kill switch: trading HALTED for the rest of this run (%s)", reason)
            return False
        return True

    def _check_realised_loss(self) -> str | None:
        """After this manager booked a loss: the realised daily-loss hard stop (see
        :meth:`RiskManager.check_realised_loss`, once per UTC day) - the kill switch, else
        :attr:`halted`, once today's realised loss reached the daily limit. Returns what was done,
        for messages (None: nothing). Never raises."""
        try:
            risk = RiskManager(self.settings, self.db, self.mode)
            reason = risk.realised_loss_breach()
            if reason is None:
                return None
            written = self._write_kill_switch(reason)
            if written:
                risk.record_realised_loss_stop(reason)
        except Exception:  # the monitor's risk manager checks it again before every entry
            log.exception("could not check today's realised loss (%s) after booking a loss", self.mode)
            return None
        stopped = ("kill switch tripped" if written
                   else "trading HALTED for this run (the kill switch could not be written)")
        return f"{reason.split(' (')[0]}: {stopped}"

    def _journal_pending(self, kind: str, pos: Position, **detail: Any) -> str:
        """Write-ahead: a booking goes to the journal before the database; returns its key. Never
        raises: a journal failure is logged and the database write is still attempted."""
        key = uuid.uuid4().hex
        self._journal_event("pending", kind, key, pos, relationship_id=pos.relationship_id, **detail)
        return key

    def _journal_event(self, event: str, kind: str, key: str, pos: Position, **detail: Any) -> None:
        try:
            self.journal.append({"event": event, "kind": kind, "key": key, "mode": self.mode,
                                 "position_id": pos.id, **detail})
        except OSError:
            log.exception("could not journal the %s of position %s (%s, key %s): %s", kind, pos.id, event, key,
                          detail)

    def _book_exit(self, pos: Position, res: ExitResult) -> tuple[str, bool]:
        """Record an exit's outcome on ``pos`` (close it, or update it after a partial exit).
        Returns (message, booked) - not booked when the position was closed elsewhere. Safe to
        retry after ``sqlite3.OperationalError``: a failed attempt writes nothing."""
        proceeds = res.net_proceeds
        if not res.holdings:
            closed = self.db.close_position(pos.id, proceeds, "early exit")
            if closed is None:
                return self._not_booked(pos, "early exit", proceeds), False
            return (f"position {pos.id}: closed by early exit, value {proceeds:.4f},"
                    f" pnl {closed.realized_pnl:+.4f}"), True
        # Partial exit: the proceeds first recover the cost basis; anything beyond it is profit
        # realised now (a closed row of its own), so the cost basis never goes negative.
        cost = float(pos.entry_cost) - proceeds
        realised = max(0.0, -cost)
        cost = max(0.0, cost)
        try:
            with self.db.transaction():
                if realised > 0:
                    sold = {t: float(s) - res.holdings.get(t, 0.0) for t, s in pos.holdings.items()}
                    self._realise(pos, {t: s for t, s in sold.items() if s > SHARE_TOL}, float(pos.entry_cost),
                                  proceeds, f"{PARTIAL_EXIT_REASON} {pos.id}")
                if not self.db.update_position_holdings(pos.id, res.holdings, cost, res.guaranteed_payout):
                    raise _PositionNotOpen
        except _PositionNotOpen:
            return self._not_booked(pos, "partial early exit", proceeds), False
        return (
            f"position {pos.id}: partial early exit, proceeds {proceeds:.4f}, cost basis now {cost:.4f},"
            f" guaranteed payout {res.guaranteed_payout:.4f}"
            + (f", realised {realised:+.4f}" if realised > 0 else "")
        ), True

    def _realise(self, pos: Position, sold: dict[str, float], cost: float, value: float, reason: str) -> None:
        """Book ``value - cost`` as realised P&L now: a closed position row (same relationship,
        execution and mode as ``pos``) for the part of it that is gone. Used when proceeds exceed
        a position's whole cost basis, which therefore stays at 0 instead of going negative."""
        part = Position(
            relationship_id=pos.relationship_id,
            mode=pos.mode,
            holdings=sold,
            entry_cost=cost,
            guaranteed_payout=value,
            opened_at=pos.opened_at,
            settlement=pos.settlement,
            execution_id=pos.execution_id,
        )
        part_id = self.db.open_position(part)
        self.db.close_position(part_id, value, reason)

    def _not_booked(self, pos: Position, what: str, proceeds: float) -> str:
        log.error("position %s was closed elsewhere during its %s: proceeds %.4f NOT booked - reconcile",
                  pos.id, what, proceeds)
        return f"position {pos.id}: already closed elsewhere; {what} proceeds {proceeds:.4f} not booked (reconcile)"

    # ------------------------------------------------------------------ resolutions
    async def check_resolutions(self, gamma: GammaMarkets, *, book: bool = True) -> list[str]:
        """Realise the payout of open positions whose markets have all resolved.

        Each payout is journaled, then recorded from a worker thread with retries while the
        database is locked; one the database never takes stops the check and all trading (kill
        switch, else :attr:`halted`). A payout more than ``RESOLUTION_SHORTFALL_TOL`` below a
        position's guaranteed payout trips the kill switch and suspends its relationship; the other resolved
        positions are still booked (accounting only: no order is sent), then the realised
        daily-loss stop runs after every loss booked.

        Every YES / NO resolution seen is kept in :attr:`resolved_outcomes` for the early exits,
        every final one in :attr:`resolved_markets`, and the markets Gamma reports closed or in
        resolution without a final outcome in :attr:`pending_resolutions`
        (:meth:`learn_resolutions` asks about the markets the positions do not hold).

        ``book=False`` - the monitor while the kill switch exists, when the stored holdings may be
        wrong until a human has reconciled them - books, records and journals nothing: a payout
        below the guaranteed one still trips the kill switch (appending to it) and suspends the
        relationship, once per position, and the outcomes are still learned."""
        positions = self.db.list_positions(mode=self.mode, status=PositionStatus.OPEN)
        if not positions:
            return []
        token_market: dict[str, Market] = {}
        messages: list[str] = []
        for pos in positions:
            for token in pos.holdings:
                if token not in token_market:
                    m = self.db.get_market_by_token(token)
                    if m is not None:
                        token_market[token] = m
        cids = sorted({m.condition_id for m in token_market.values()})
        if not cids:
            return [f"position {p.id}: markets unknown in catalog" for p in positions]
        try:
            raw_markets = await gamma.get_markets(condition_ids=cids)
        except Exception as exc:
            log.exception("resolution check failed")
            return [f"resolution check failed: {type(exc).__name__}: {exc}"]
        prices, seen, pending = _gamma_resolutions(raw_markets, cids)
        self._learn_outcomes(prices, seen, pending)
        for listed in positions:
            # Re-read after the await: an early exit may have changed or closed the position.
            pos = self.db.get_position(listed.id)
            if pos is None or pos.status is not PositionStatus.OPEN:
                continue
            msg, recorded = await self._resolve_one(pos, token_market, prices, book=book)
            if msg:
                messages.append(msg)
            if not recorded:
                messages.append("resolution check stopped: reconcile before trading resumes")
                break
        return messages

    def _learn_outcomes(self, prices: Mapping[str, tuple[float, float]], seen: Collection[str] = (),
                        pending: Collection[str] = ()) -> None:
        """Keep the YES / NO resolutions among ``prices`` in :attr:`resolved_outcomes` and the 50-50
        ones (they pin no world) in :attr:`resolved_even`; of the markets ``seen`` in Gamma's
        answer, those ``pending`` - and only those - are :attr:`pending_resolutions` now (a market
        the answer left out, or whose record was not clear - see :func:`_gamma_resolutions` -
        keeps its state: only an explicitly open record releases a hold)."""
        for cid, (yes, no) in prices.items():
            if yes != no:
                self.resolved_outcomes[cid] = yes > no
            else:
                self.resolved_even.add(cid)
        self.pending_resolutions = (self.pending_resolutions - set(seen) - prices.keys()) | set(pending)

    async def learn_resolutions(self, gamma: GammaMarkets) -> dict[str, bool]:
        """Ask Gamma about every market of the open positions' relationships - held or not - not
        known to be resolved yet, and keep each final YES / NO resolution (:func:`resolved_prices`;
        a 50-50 one pins no world) in :attr:`resolved_outcomes`, which the early exits are valued
        with (:func:`restrict_to_resolved`), every final one in :attr:`resolved_markets`, and those
        closed or in resolution without a final outcome in :attr:`pending_resolutions` (their
        exits are held). Read-only - nothing is booked or sent - so it may run
        while bookings are paused; the monitor runs it outside the execution lock (a slow API must
        not hold up trading). Returns the outcomes learned now. Never raises: without them the
        exits are valued over every world."""
        try:
            positions = self.db.list_positions(mode=self.mode, status=PositionStatus.OPEN)
            wanted = self.resolution_condition_ids(positions) - self.resolved_markets
            if not wanted:
                return {}
            raw_markets = await gamma.get_markets(condition_ids=sorted(wanted))
            prices, seen, pending = _gamma_resolutions(raw_markets, wanted)
        except Exception as exc:
            log.warning("could not learn the resolutions of the open positions' markets (%s: %s); their early exits"
                        " are valued over every world", type(exc).__name__, exc)
            return {}
        known = set(self.resolved_outcomes)
        self._learn_outcomes(prices, seen, pending)
        learned = {cid: yes for cid, yes in self.resolved_outcomes.items() if cid not in known}
        for cid, yes in learned.items():
            log.info("market %s resolved %s: early exits of its relationships are valued accordingly", cid,
                     "YES" if yes else "NO")
        return learned

    async def _resolve_one(self, pos: Position, token_market: Mapping[str, Market],
                           prices: Mapping[str, tuple[float, float]], *, book: bool = True) -> tuple[str | None, bool]:
        """Book ``pos``'s payout if all its markets resolved (not with ``book=False``). Returns
        (message, False only when a payout could not be recorded). A payout below the guaranteed
        one first stops trading (:meth:`_resolved_below_guarantee`)."""
        payout = 0.0
        for token, shares in pos.holdings.items():
            m = token_market.get(token) or self.db.get_market_by_token(token)
            if m is None:
                return f"position {pos.id}: token {token} unknown in catalog; cannot resolve", True
            if m.condition_id not in prices:
                return None, True  # not (decisively) resolved yet
            yes, no = prices[m.condition_id]
            payout += float(shares) * (yes if m.outcome_of(token) is Outcome.YES else no)
        stop = await self._resolved_below_guarantee(pos, payout)
        if not book:  # paused: only the stop above
            return (f"position {pos.id}: resolved (payout {payout:.4f}), not booked yet; {stop}" if stop else None), True
        msg, recorded = await self._record_resolution(pos, payout)
        return (f"{msg}; {stop}" if stop else msg), recorded

    async def _resolved_below_guarantee(self, pos: Position, payout: float) -> str | None:
        """A position that resolves more than ``RESOLUTION_SHORTFALL_TOL`` below its guaranteed
        payout means the relationship's logic - or the resolution - failed: trip the kill switch
        (a human reviews before anything trades again; :attr:`halted` when it cannot be written)
        and suspend the relationship with the note ``resolved below its guaranteed payout: X < Y``.
        Once per position. Returns what was
        done, for messages (None: the payout is as guaranteed). Never raises."""
        guaranteed = float(pos.guaranteed_payout)
        if not payout < guaranteed - RESOLUTION_SHORTFALL_TOL:
            return None
        key = f"positions:{self.mode}:resolved_below_guarantee:{pos.id}"
        try:
            if self.db.get_kv(key) is not None:
                return None  # stopped for this position already
        except Exception:  # unknown: stop (again) rather than not at all
            log.exception("could not read whether position %s was reported before", pos.id)
        note = f"resolved below its guaranteed payout: {payout:.4f} < {guaranteed:.4f}"
        reason = (f"position {pos.id} of relationship {pos.relationship_id} {note} - the relationship's logic or"
                  " the resolution failed; the relationship is suspended. Review both before trading resumes")
        log.critical("%s", reason)
        stopped = self._trip_kill_switch(reason)
        suspended = await self._suspend_relationship(pos.relationship_id, note, key)
        return f"{note} - {stopped}, relationship {pos.relationship_id} {suspended}"

    async def _suspend_relationship(self, rel_id: str, note: str, key: str) -> str:
        """Set ``rel_id`` SUSPENDED with ``note`` and remember ``key`` (kv), from a worker thread
        retried while the database is locked. Returns what was done, for messages. Never raises."""

        def write() -> bool:
            try:
                self.db.set_relationship_status(rel_id, RelationshipStatus.SUSPENDED, note=note)
                known = True
            except KeyError:
                known = False
            self.db.set_kv(key, note)
            return known

        try:
            known = await write_with_retries(self.db, write, what=f"suspending relationship {rel_id}",
                                             busy_ms=CRITICAL_BUSY_MS, delays=DB_RETRY_DELAYS_S)
        except Exception as exc:
            log.critical("relationship %s could not be suspended (%s: %s) after it %s: suspend it by hand",
                         rel_id, type(exc).__name__, exc, note)
            return f"NOT suspended ({type(exc).__name__}): suspend it by hand"
        if not known:
            log.error("relationship %s is not in the database: nothing to suspend (%s)", rel_id, note)
            return "not found (nothing to suspend)"
        log.warning("relationship %s suspended: %s", rel_id, note)
        return "suspended"

    async def _record_resolution(self, pos: Position, payout: float) -> tuple[str, bool]:
        """Journal, then close ``pos`` at ``payout`` from a worker thread, retried while another
        connection holds the database write lock. Returns (message, recorded); a payout the
        database never takes is logged CRITICAL and stops trading until a human has looked."""
        key = self._journal_pending("resolution", pos, payout=payout, holdings=pos.holdings)
        try:
            closed = await write_with_retries(
                self.db, self.db.close_position, pos.id, payout, "resolved",
                what=f"recording the resolution of position {pos.id}", busy_ms=CRITICAL_BUSY_MS,
                delays=DB_RETRY_DELAYS_S)
        except BaseException as exc:  # also a cancellation
            error = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
            reason = (f"resolution payout {payout:.4f} of position {pos.id} could not be recorded ({error}); the"
                      f" position is still open - check it (journal {self.journal.path}, key {key})")
            log.critical("%s. Holdings: %s", reason, pos.holdings)
            self._journal_event("failed", "resolution", key, pos, error=error)
            stopped = self._trip_kill_switch(reason)
            if not isinstance(exc, Exception):
                raise
            return f"position {pos.id}: resolution NOT RECORDED ({type(exc).__name__}) - {stopped}", False
        self._journal_event("recorded", "resolution", key, pos, booked=closed is not None)
        if closed is None:
            log.error("position %s was closed elsewhere before its resolution was booked", pos.id)
            return f"position {pos.id}: already closed elsewhere; resolution payout {payout:.4f} not booked", True
        msg = f"position {pos.id}: resolved, payout {payout:.4f}, pnl {closed.realized_pnl:+.4f}"
        if closed.realized_pnl is not None and closed.realized_pnl < 0:
            stop = self._check_realised_loss()
            if stop:
                msg = f"{msg}; {stop}"
        return msg, True
