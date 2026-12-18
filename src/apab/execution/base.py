"""Executor: leg ordering, submission and recovery, against any :class:`OrderGateway`.

This release ships one gateway, :class:`~apab.execution.paper.PaperGateway` (simulated fills).
The executor and the gateway protocol are written for an exchange's behaviour (fill-or-kill
BUYs, price improvement, unknown order states), so paper books what the exchange would.

Leg risk is the main way an arbitrage bot loses money: Polymarket has no atomic multi-order
transaction. The executor therefore

1. re-checks every leg against the CURRENT fresh book right before sending anything and aborts
   (sending nothing) when a leg no longer fits at its limit price, when the basket re-priced on
   those books (fees included) no longer makes ``strategy.min_profit_usd`` or exceeds the
   budget, or when filling every leg entirely at its limit price - which a limit order may
   legally do; every BUY at the worst case paper books for it and an exchange fill may be charged -
   could cost more than the guaranteed payout, leave less than ``min_profit_usd`` of it, or
   exceed the budget;
2. sends legs most-fragile first and stops at the first failure (``leg_submission =
   "sequential"``), re-pricing the remaining legs (a BUY at that same worst case) before each
   further leg and stopping when finishing the basket would no longer make ``min_profit_usd``
   or would exceed the budget; or sends them all at once (``"batch"``);
3. on any failure runs *recovery*: the solver re-optimises the worst-case value of what is
   actually held, on fresh books with bids, allowing buys (complete the basket at worse
   prices) and sells (unwind) - whichever is worth more in the worst case - for at most
   ``MAX_RECOVERY_ROUNDS`` rounds. Recovery restores the hedge, never adds exposure: a recovery
   BUY of a token is capped at the planned shares of that token minus what is held (0 for a
   token outside the opportunity). When one of a recovery plan's sells under-fills, the rest
   of the plan goes out only while it still improves the worst case of what is held;
   otherwise the next round re-plans from what is held;
4. stops at once - no further legs, no recovery orders - when a gateway raises
   :class:`OrderStateUnknown` (or halts itself: see ``halted`` in :class:`OrderGateway`), and flags
   the result ``state_unknown`` for reconciliation;
5. reports every fill and every step in :class:`~apab.models.ExecutionResult`.

:meth:`Executor.execute_exit` sells a held basket early with the same discipline: least liquid
leg first, stop at the first partial or missing fill, then recovery from what is really held.

Reduce-only mode: while the kill switch exists, no entry leg and no exit leg is sent - checked
right before each order, so a switch that appears mid-entry
or mid-exit stops the remaining legs (they are noted as not sent; they are not failures of the
token's liquidity). Recovery orders still go out, BUYs included: a recovery plan improves the
worst-case value of what is held if its legs fill at their limit prices (the solver guarantees
it), the rest of a plan goes out after an under-filled sell only while it still does, and
recovery BUYs only restore the planned basket (after an exit: what the exit sold) - so recovery
re-hedges or unwinds a half-done basket, whichever is worth more in the worst case, and never
opens new exposure. A plan can still stop part-way (a later FOK BUY is killed); the next round
re-plans from what is held. They are marked as such: a gateway that declares
``supports_reduce_only = True`` (the paper gateway does) gets ``reduce_only=True`` with
them, so a gateway can let only those through while the kill switch exists.

Every order is a limit order at the price of the plan being executed (BUY = fill-or-kill,
SELL = fill-and-kill); the executor never sends an unpriced order.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable

import numpy as np

from apab.arb.fees import FeeSchedule
from apab.arb.ladders import build_token_inputs, worst_buy_cost
from apab.arb.solver import Plan, TokenInput, TradeLeg, evaluate_holdings, optimize
from apab.config import Settings
from apab.logic.states import StateSpace
from apab.models import (
    BookSnapshot,
    ExecutionResult,
    ExecutionStatus,
    Fill,
    LegPlan,
    Market,
    Opportunity,
    Outcome,
    Relationship,
    Side,
)
from apab.polymarket.books import OrderBookStore

log = logging.getLogger(__name__)

SHARE_TOL = 1e-6
PRICE_TOL = 1e-9
COST_TOL = 1e-9  # USDC of float noise tolerated when re-priced costs are compared with targets
BUDGET_TOL = 1e-6  # USDC
RECOVERY_MIN_IMPROVEMENT = 1e-4  # USDC; smaller "improvements" are not worth extra orders
# After this many failed buys of a token in one execution its asks are no longer trusted by
# recovery (the displayed liquidity evidently is not there), so recovery unwinds instead.
MAX_BUY_FAILURES_PER_TOKEN = 2
# Likewise after this many partial/failed sells its bids are no longer trusted, so recovery
# re-hedges what it cannot sell instead of trying to sell it again.
MAX_SELL_FAILURES_PER_TOKEN = 2
# Enough rounds for a token whose liquidity first fails INSIDE recovery to fail again, be
# distrusted and be worked around (re-hedged) before recovery gives up: an entry or exit that
# the kill switch stopped early (reduce-only mode) leaves that first failure to recovery.
MAX_RECOVERY_ROUNDS = max(MAX_BUY_FAILURES_PER_TOKEN, MAX_SELL_FAILURES_PER_TOKEN) + 1

BookView = Callable[[str, BookSnapshot], BookSnapshot]


class OrderStateUnknown(RuntimeError):
    """A gateway cannot tell whether an order reached the exchange or what it filled.

    Raised by a gateway (e.g. one that sends real orders, after a network error mid-request). The
    executor must stop: no further legs, no recovery orders; holdings are unknown until a
    human or a reconciliation step checks the exchange."""


@runtime_checkable
class OrderGateway(Protocol):
    """Sends priced orders. Implemented by the paper gateway (simulated fills).

    ``buy_fok`` buys ``shares`` at prices <= ``limit_price`` or nothing (fill-or-kill); a fill
    below the limit may bring more than ``shares`` for at most ``shares * limit_price`` USDC
    (on the exchange: taker price improvement; the paper gateway books the worst of both,
    exactly ``shares`` for ``shares * limit_price``).
    ``sell_fak`` sells up to ``shares`` at prices >= ``limit_price``; the rest is cancelled.
    Both return the resulting :class:`Fill` (average price, fee in USDC) or None if nothing
    filled. They raise :class:`OrderStateUnknown` when the order's fate cannot be determined.

    Optional: a gateway whose class sets ``supports_reduce_only = True`` (and whose order
    methods take the keyword) receives ``reduce_only=True`` with recovery orders - the only
    orders the executor sends while the kill switch exists; every other gateway is called with
    the three arguments above. A gateway that has stopped itself for reconciliation may say so
    in a ``halted`` attribute (a reason string): the executor then sends nothing more.

    Optional: a gateway whose class sets ``fills_delayed_orders = True`` can fill orders on a
    market that delays taker orders (``Market.taker_delay_ms`` != 0). No other gateway gets an
    order on such a market from the executor (no entry leg, no recovery order): an order the
    exchange answers "delayed" is cancelled, and paper refuses them to match.
    """

    async def buy_fok(self, token_id: str, limit_price: float, shares: float) -> Fill | None: ...

    async def sell_fak(self, token_id: str, limit_price: float, shares: float) -> Fill | None: ...


@dataclass
class ExecutionContext:
    """Everything the executor needs besides the opportunity itself.

    ``budget`` is the most USDC (net of sale proceeds) this execution may spend in total,
    entry plus recovery - normally the risk manager's ``entry_budget().max_budget`` (the monitor
    always passes it). ``None`` means the plan's own worst case at its limit prices as planned
    (``opp.cost_at_limits``; the walked ``opp.total_cost`` when unknown) or
    ``settings.risk.max_cost_per_trade_usd``, whichever is more.

    ``dominate``: a recovery plan (and the rest of one after a sell under-fills) must beat what
    is held in EVERY world of ``space``, not only in the worst one (``optimize(dominate=True)``),
    and no prefix of its legs may leave what is held more than ``risk.max_unwind_loss_usd``
    below what was held before the exit in any world (:func:`legging_loss`) - for an exit sent
    while a member's resolution may already have ruled worlds out unseen.
    """

    relationship: Relationship
    space: StateSpace
    markets: Mapping[str, Market]  # condition_id -> Market
    store: OrderBookStore
    settings: Settings
    budget: float | None = None
    dominate: bool = False


@dataclass
class ExitResult:
    """Outcome of :meth:`Executor.execute_exit` (an early exit of a held basket)."""

    fills: list[Fill]  # every order filled during the exit (sells and any recovery buys)
    holdings: dict[str, float]  # what is held afterwards (token_id -> shares)
    net_proceeds: float  # USDC: sale proceeds (net of fees) minus what recovery bought
    guaranteed_payout: float  # worst-case payout of ``holdings``
    complete: bool  # every sell of the exit plan filled completely
    state_unknown: bool = False  # an order's fate is unknown: reconcile before trading again
    notes: list[str] = field(default_factory=list)


# --------------------------------------------------------------------------------- helpers


def _fill_value(fill: Fill) -> float:
    """USDC paid (BUY, fees on top) or received (SELL, fees deducted) for ``fill``."""
    notional = float(fill.price) * float(fill.shares)
    if Side(fill.side) is Side.BUY:
        return notional + float(fill.fee)
    return notional - float(fill.fee)


def available_at_limit(book: BookSnapshot | None, side: Side, limit_price: float) -> float:
    """Shares a ``side`` order limited at ``limit_price`` can take from ``book`` right now."""
    if book is None:
        return 0.0
    if side is Side.BUY:
        return sum(lv.size for lv in book.asks if lv.price <= limit_price + PRICE_TOL)
    return sum(lv.size for lv in book.bids if lv.price >= limit_price - PRICE_TOL)


def walk_book(
    book: BookSnapshot | None, side: Side, limit_price: float, shares: float, fees: FeeSchedule
) -> tuple[float, float]:
    """Take up to ``shares`` from ``book``, best price first, at prices within ``limit_price``.

    Returns (USDC value with taker fees - paid for a BUY, received for a SELL, shares taken)."""
    if book is None or not shares > 0:
        return 0.0, 0.0
    if side is Side.BUY:
        levels = sorted((lv for lv in book.asks if lv.price <= limit_price + PRICE_TOL), key=lambda lv: lv.price)
    else:
        levels = sorted((lv for lv in book.bids if lv.price >= limit_price - PRICE_TOL), key=lambda lv: -lv.price)
    value = taken = 0.0
    for lv in levels:
        if shares - taken <= SHARE_TOL:
            break
        q = min(float(lv.size), shares - taken)
        if q <= 0:
            continue
        fee = fees.taker_fee_per_share(lv.price)
        value += q * (lv.price + fee if side is Side.BUY else lv.price - fee)
        taken += q
    return value, taken


def limit_cost(
    side: Side, limit_price: float, shares: float, fees: FeeSchedule, *, best_price: float | None = None
) -> float:
    """Signed worst-case cost of a limit order for ``shares`` - the worst it may legally do:
    what a BUY pays, :func:`~apab.arb.ladders.worst_buy_cost` (all of its ``shares *
    limit_price`` plus the highest fee per share between ``best_price``, the lowest price it can
    fill at - None: the limit itself - and the limit on every share a price-improved fill can
    receive), minus what a SELL receives (``shares * (price - fee)`` at the limit)."""
    if side is Side.BUY:
        return worst_buy_cost(fees, limit_price, shares, best_price)
    return -shares * (limit_price - fees.taker_fee_per_share(limit_price))


def lowest_fill_price(leg: LegPlan, book: BookSnapshot | None) -> float | None:
    """The lowest price ``leg`` (a BUY) is known to be able to fill at: the cheapest of the
    levels its plan walked and of ``book``'s asks within its limit. None when neither has one."""
    prices = [float(lv.price) for lv in leg.levels if float(lv.size) > 0]
    if book is not None:
        prices += [float(lv.price) for lv in book.asks
                   if float(lv.size) > 0 and float(lv.price) <= leg.limit_price + PRICE_TOL]
    prices = [p for p in prices if math.isfinite(p) and p > 0]
    return min(prices) if prices else None


def order_legs(
    opp: Opportunity, store: OrderBookStore, *, book_view: BookView | None = None
) -> list[LegPlan]:
    """Legs sorted most-fragile first: least slack between the depth available at the leg's
    limit price and the shares it needs (ties keep the plan's order). A leg without a book
    has no slack at all and goes first (it is the most likely to fail)."""

    def slack(leg: LegPlan) -> float:
        book = store.get(leg.token_id)
        if book is None:
            return -math.inf
        if book_view is not None:
            book = book_view(leg.token_id, book)
        return available_at_limit(book, Side(leg.side), leg.limit_price) - leg.shares

    return sorted(opp.legs, key=slack)


def _token_lookup(rel: Relationship, markets: Mapping[str, Market]) -> dict[str, tuple[str, Outcome, str]]:
    """token_id -> (alias, outcome, condition_id) for every market of ``rel`` in ``markets``."""
    out: dict[str, tuple[str, Outcome, str]] = {}
    for rm in rel.markets:
        m = markets.get(rm.condition_id)
        if m is None:
            continue
        out[m.yes_token_id] = (rm.alias, Outcome.YES, m.condition_id)
        out[m.no_token_id] = (rm.alias, Outcome.NO, m.condition_id)
    return out


def payoff_tokens(
    rel: Relationship, markets: Mapping[str, Market], token_ids: Sequence[str]
) -> tuple[list[TokenInput], list[str]]:
    """Ladder-less solver tokens for ``token_ids`` (payout evaluation only) plus the ids that
    do not belong to ``rel``."""
    lookup = _token_lookup(rel, markets)
    tokens: list[TokenInput] = []
    unknown: list[str] = []
    for t in dict.fromkeys(token_ids):
        if t not in lookup:
            unknown.append(t)
            continue
        alias, outcome, cid = lookup[t]
        tokens.append(TokenInput(token_id=t, alias=alias, outcome=outcome, condition_id=cid))
    return tokens, unknown


def guaranteed_payout(
    space: StateSpace, rel: Relationship, markets: Mapping[str, Market], holdings: Mapping[str, float]
) -> float:
    """Minimum payout of ``holdings`` over every feasible world (0 for no holdings).

    Tokens outside the relationship are ignored, which can only understate the payout."""
    held = [t for t, s in holdings.items() if s > SHARE_TOL]
    if not held:
        return 0.0
    tokens, unknown = payoff_tokens(rel, markets, held)
    if unknown:
        log.warning("holdings outside relationship %s ignored for payout: %s", rel.id, unknown)
    if not tokens:
        return 0.0
    return float(evaluate_holdings(space, tokens, holdings).min())


def solver_tokens_with_holdings(
    rel: Relationship,
    markets: Mapping[str, Market],
    books: Mapping[str, BookSnapshot],
    settings: Settings,
    holdings: Mapping[str, float],
    *,
    include_bids: bool = True,
) -> tuple[list[TokenInput], list[str]]:
    """Solver inputs from ``books`` plus a ladder-less entry for every held token that has no
    book (or whose market is not tradeable), so the worst case always counts every holding.
    Returns (tokens, held token ids that do not belong to ``rel``)."""
    tokens = build_token_inputs(rel, markets, books, settings, include_bids=include_bids)
    have = {t.token_id for t in tokens}
    missing = [t for t, s in holdings.items() if s > SHARE_TOL and t not in have]
    extra, unknown = payoff_tokens(rel, markets, missing)
    return tokens + extra, unknown


# --------------------------------------------------------------------------------- run state


@dataclass
class _Run:
    """Mutable bookkeeping of one execution (or exit)."""

    fills: list[Fill] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    holdings: dict[str, float] = field(default_factory=dict)
    net_cost: float = 0.0  # buys (incl. fees) minus sell proceeds (net of fees)
    buy_failures: dict[str, int] = field(default_factory=dict)  # token -> failed/partial buys
    sell_failures: dict[str, int] = field(default_factory=dict)  # token -> failed/partial sells
    state_unknown: bool = False  # an order's fate is unknown: send nothing more
    settings: Settings | None = None  # for the kill switch (reduce-only mode), checked before each order

    def kill_switch(self) -> str | None:
        """The kill-switch file while it exists (reduce-only mode), else None."""
        if self.settings is not None and self.settings.kill_switch_active():
            return str(self.settings.kill_switch_path)
        return None

    def add(self, fill: Fill) -> None:
        self.fills.append(fill)
        sign = 1.0 if Side(fill.side) is Side.BUY else -1.0
        self.holdings[fill.token_id] = self.holdings.get(fill.token_id, 0.0) + sign * fill.shares
        self.net_cost += sign * _fill_value(fill)

    def held(self) -> dict[str, float]:
        return {t: s for t, s in self.holdings.items() if s > SHARE_TOL}

    def note(self, text: str) -> None:
        log.info("execution: %s", text)
        self.notes.append(text)


@dataclass(frozen=True)
class _GatewayOutcome:
    """What one gateway call returned: a fill (or None), an error text, or an unknown state -
    and whether the gateway has halted itself since (``halted``: its reason)."""

    fill: Fill | None
    error: str | None = None
    state_unknown: bool = False
    halted: str | None = None


def _accepts_keyword(method: Callable[..., object], name: str) -> bool:
    """True if ``method`` can be called with the keyword argument ``name``."""
    try:
        params = inspect.signature(method).parameters
    except (TypeError, ValueError):
        return False
    return name in params or any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())


# --------------------------------------------------------------------------------- executor


class Executor:
    """Executes opportunities through an :class:`OrderGateway` with leg-risk recovery."""

    def __init__(
        self,
        gateway: OrderGateway,
        mode: str,
        *,
        book_view: BookView | None = None,
        max_recovery_rounds: int = MAX_RECOVERY_ROUNDS,
    ):
        if mode != "paper":
            raise ValueError(f"unknown execution mode {mode!r}")
        self.gateway = gateway
        self.mode = mode
        # Paper trading subtracts liquidity it already consumed (PaperGateway.view).
        self.book_view: BookView | None = book_view or getattr(gateway, "view", None)
        self.max_recovery_rounds = max(0, int(max_recovery_rounds))
        # Partial result of the last execute/execute_exit that was cancelled (e.g. at monitor
        # shutdown) after sending orders: the fills it made still have to be recorded.
        self.interrupted: ExecutionResult | ExitResult | None = None

    # ------------------------------------------------------------------ entry point
    async def execute(self, opp: Opportunity, ctx: ExecutionContext) -> ExecutionResult:
        """Execute ``opp``; never raises for market/gateway failures (they become notes).

        An unexpected internal error stops the execution and returns what was filled so far.
        A cancellation is re-raised after the partial result is logged and kept in
        :attr:`interrupted`. While the kill switch exists no entry leg is sent (reduce-only mode: see the
        module docstring); recovery orders still are."""
        run = _Run(settings=ctx.settings)
        self.interrupted = None
        try:
            complete = await self._run_entry(opp, ctx, run)
        except Exception as exc:  # a bug must never lose the fills already made
            log.exception("executor error on %s", opp.relationship_id)
            run.note(f"internal error {type(exc).__name__}: {exc}; stopped, holdings recorded as they are")
            complete = False
        except BaseException:  # cancelled (shutdown) or interrupted mid-execution
            self.interrupted = self._interrupted(run, lambda: self._result(opp, ctx, run, entry_complete=False))
            raise
        return self._result(opp, ctx, run, entry_complete=complete)

    async def _run_entry(self, opp: Opportunity, ctx: ExecutionContext, run: _Run) -> bool:
        """Pre-check, submit and (if needed) recover. True when every entry leg filled."""
        budget = self._total_budget(opp, ctx)
        problem = self._precheck(opp, ctx, budget)
        if problem:
            run.note(f"aborted before sending any order: {problem}")
            return False
        if ctx.settings.execution.leg_submission == "batch":
            complete = await self._submit_batch(opp, run)
        else:
            complete = await self._submit_sequential(opp, ctx, run, budget)
        if not complete and run.held() and not run.state_unknown:
            planned: dict[str, float] = {}  # the basket recovery restores - never more
            for leg in opp.legs:
                planned[leg.token_id] = planned.get(leg.token_id, 0.0) + float(leg.shares)
            await self._recover(ctx, run, budget, planned)
        return complete

    # ------------------------------------------------------------------ pre-flight
    @staticmethod
    def _total_budget(opp: Opportunity, ctx: ExecutionContext) -> float:
        """``ctx.budget``; without one (the monitor always passes the risk manager's), the plan's
        own worst case at its limit prices as planned - ``opp.cost_at_limits``, which the detector
        held to the budget it planned with, else the walked ``total_cost`` - or
        ``risk.max_cost_per_trade_usd``, whichever is more. A worst case that grew on the current
        books beyond the planned one is still over it (:meth:`_precheck`)."""
        if ctx.budget is not None:
            return float(ctx.budget)
        planned = float(opp.total_cost)
        at_limits = opp.cost_at_limits
        if at_limits is not None and math.isfinite(at_limits):  # (unknown / not finite: the walked cost)
            planned = max(planned, float(at_limits))
        return max(planned, float(ctx.settings.risk.max_cost_per_trade_usd))

    def _precheck(self, opp: Opportunity, ctx: ExecutionContext, budget: float) -> str | None:
        """Why the plan must not be sent (None = OK). Checks every leg against the CURRENT
        fresh book (after the gateway's consumed-liquidity view), re-prices the basket on those
        books (walked: never over the budget, never below ``min_profit_usd``), and bounds what it
        could cost if every leg filled at its limit price - every BUY at the worst case paper books
        for it and an exchange fill may be charged, :func:`limit_cost` from :func:`lowest_fill_price`
        (fee-free: all of its ``shares * limit_price``; on a fee-enabled market also the worst fee
        on the extra shares a price-improved fill may receive), as the between-legs re-check
        (:meth:`_leg_cost_bound`) counts it: never more than the guaranteed payout, never so much
        that less than ``min_profit_usd`` would be left, never over the budget. On books the plan
        was detected on, that worst case is its ``cost_at_limits``, which the detector already
        held to ``min_profit_usd`` and the solver to the budget; it differs after a book change
        (a cheaper ask lets a price-improved fill on a fee-enabled market receive more shares)."""
        if opp.relationship_id != ctx.relationship.id:
            return f"opportunity is for {opp.relationship_id}, context for {ctx.relationship.id}"
        if not opp.legs:
            return "opportunity has no legs"
        if not math.isfinite(opp.total_cost) or opp.total_cost > budget + BUDGET_TOL:
            return f"planned cost {opp.total_cost:.4f} exceeds budget {budget:.4f}"
        payout = float(opp.guaranteed_payout)
        if not math.isfinite(payout):
            return f"invalid guaranteed payout {payout!r}"
        if len({leg.token_id for leg in opp.legs}) != len(opp.legs):
            return "opportunity has several legs on one token"
        lookup = _token_lookup(ctx.relationship, ctx.markets)
        max_age = ctx.settings.strategy.max_book_age_ms
        walked = 0.0  # signed cost of the basket re-priced on the current books
        worst = 0.0  # signed cost if every leg fills entirely at its limit price (a BUY at its worst case)
        for leg in opp.legs:
            name = f"{leg.token_id} ({leg.side} {leg.shares:g} @ <= {leg.limit_price:g})"
            side = Side(leg.side)
            if not (math.isfinite(leg.shares) and leg.shares > 0):
                return f"leg {name}: invalid share count"
            if not (math.isfinite(leg.limit_price) and 0 < leg.limit_price < 1):
                return f"leg {name}: invalid limit price"
            if leg.token_id not in lookup:
                return f"leg {name}: token not in relationship"
            market = ctx.markets[lookup[leg.token_id][2]]
            if not market.tradeable:
                return f"leg {name}: market {market.condition_id} not tradeable"
            if self._never_fills(market):
                return (f"leg {name}: market {market.condition_id} delays taker orders ({market.taker_delay_ms} ms),"
                        " which this gateway never fills")
            try:
                fees = FeeSchedule.for_market(market)
            except ValueError as exc:
                return f"leg {name}: invalid fee schedule ({exc})"
            book = ctx.store.get_fresh(leg.token_id, max_age)
            if book is None:
                return f"leg {name}: book missing, dirty or stale"
            if self.book_view is not None:
                book = self.book_view(leg.token_id, book)
            avail = available_at_limit(book, side, leg.limit_price)
            if avail + SHARE_TOL < leg.shares:
                return f"leg {name}: only {avail:g} shares available at the limit now"
            value, _ = walk_book(book, side, leg.limit_price, leg.shares, fees)
            walked += value if side is Side.BUY else -value
            best = lowest_fill_price(leg, book) if side is Side.BUY else None
            worst += limit_cost(side, leg.limit_price, leg.shares, fees, best_price=best)
        if not math.isfinite(worst) or worst > payout + COST_TOL:
            return (
                f"filling every leg at its limit price could cost {worst:.4f}, more than the guaranteed"
                f" payout {payout:.4f}"
            )
        if walked > budget + BUDGET_TOL:
            return f"basket re-priced on the current books costs {walked:.4f}, over the budget {budget:.4f}"
        min_profit = float(ctx.settings.strategy.min_profit_usd)
        if payout - walked < min_profit - COST_TOL:
            return (
                f"basket re-priced on the current books costs {walked:.4f} for a guaranteed {payout:.4f}:"
                f" profit {payout - walked:+.4f} < min_profit {min_profit:g}"
            )
        at_worst = (
            "with every buy at its worst case on the current books (all of its shares x limit; on a fee-enabled"
            f" market also a price-improved fill's extra shares and their fees) the basket costs up to {worst:.4f}"
        )
        if payout - worst < min_profit - COST_TOL:
            return f"{at_worst} for a guaranteed {payout:.4f}: profit {payout - worst:+.4f} < min_profit {min_profit:g}"
        if worst > budget + BUDGET_TOL:
            return f"{at_worst}, over the budget {budget:.4f}"
        return None

    def _recheck(
        self, opp: Opportunity, ctx: ExecutionContext, run: _Run, remaining: Sequence[LegPlan], budget: float
    ) -> str | None:
        """Why the remaining entry legs must not be sent (None = OK): what the fills so far
        cost plus the most the remaining legs can cost on the current books would leave less
        than ``min_profit_usd`` of the guaranteed payout, or exceed the budget."""
        rest = sum(self._leg_cost_bound(leg, ctx) for leg in remaining)
        total = run.net_cost + rest
        payout = float(opp.guaranteed_payout)
        min_profit = float(ctx.settings.strategy.min_profit_usd)
        if not math.isfinite(total) or payout - total < min_profit - COST_TOL:
            return (
                f"fills so far cost {run.net_cost:.4f} and the remaining legs now up to {rest:.4f}:"
                f" profit {payout - total:+.4f} on the guaranteed {payout:.4f} < min_profit {min_profit:g}"
            )
        if total > budget + BUDGET_TOL:
            return (
                f"fills so far cost {run.net_cost:.4f} and the remaining legs now up to {rest:.4f},"
                f" over the budget {budget:.4f}"
            )
        return None

    def _leg_cost_bound(self, leg: LegPlan, ctx: ExecutionContext) -> float:
        """Most a not-yet-sent leg can cost (signed, fees included). A BUY: its worst case, the
        one the pre-send check counts - what paper books for it and an exchange fill may be charged:
        :func:`limit_cost`, all of its ``shares * limit_price`` (a FOK BUY that fills below its
        limit may spend its whole makerAmount), and on a fee-enabled market the worst fee on every
        share a price-improved fill may receive from the lowest price it is known to be able to
        fill at (:func:`lowest_fill_price`: its plan's levels and its current fresh book; infinite
        when no such price is known). A SELL: its current fresh book walked down to the leg's
        limit, and any shares the book cannot show there counted at the limit price. Infinite if
        its fees are unknown."""
        side = Side(leg.side)
        lookup = _token_lookup(ctx.relationship, ctx.markets)
        if leg.token_id not in lookup:
            return math.inf
        try:
            fees = FeeSchedule.for_market(ctx.markets[lookup[leg.token_id][2]])
        except ValueError:
            return math.inf
        book = ctx.store.get_fresh(leg.token_id, ctx.settings.strategy.max_book_age_ms)
        if book is not None and self.book_view is not None:
            book = self.book_view(leg.token_id, book)
        if side is Side.BUY:
            if fees.is_zero:
                return limit_cost(side, leg.limit_price, leg.shares, fees)
            best = lowest_fill_price(leg, book)
            return math.inf if best is None else limit_cost(side, leg.limit_price, leg.shares, fees, best_price=best)
        value, taken = walk_book(book, side, leg.limit_price, leg.shares, fees)
        rest = limit_cost(side, leg.limit_price, max(0.0, leg.shares - taken), fees)
        return (value if side is Side.BUY else -value) + rest

    # ------------------------------------------------------------------ submission
    async def _submit_sequential(self, opp: Opportunity, ctx: ExecutionContext, run: _Run, budget: float) -> bool:
        legs = order_legs(opp, ctx.store, book_view=self.book_view)
        run.note("sequential submission, order: " + ", ".join(leg.token_id for leg in legs))
        for i, leg in enumerate(legs):
            if i:
                problem = self._recheck(opp, ctx, run, legs[i:], budget)
                if problem:
                    run.note(f"entry stopped before {leg.token_id}: {problem}; recovery decides")
                    return False
            if not await self._send_leg(leg.token_id, Side(leg.side), leg.limit_price, leg.shares, run, "entry"):
                return False
        return True

    async def _submit_batch(self, opp: Opportunity, run: _Run) -> bool:
        run.note(f"batch submission of {len(opp.legs)} legs")

        async def send(leg: LegPlan) -> bool:
            # Recorded in the very step its order returns (_call_gateway never raises, except on
            # cancellation), so cancelling the batch midway keeps the fills of the finished legs.
            # Every leg goes out (all at once) unless the kill switch or a halted gateway stops it.
            return await self._send(leg.token_id, Side(leg.side), leg.limit_price, leg.shares, run, "entry")

        # With return_exceptions, gather returns - or, when this execution is cancelled, cancels the
        # legs still in flight and re-raises CancelledError - only once every leg's task is done.
        done = await asyncio.gather(*(send(leg) for leg in opp.legs), return_exceptions=True)
        for res in done:
            if isinstance(res, BaseException):
                raise res  # a bug while recording: execute() keeps what was recorded
        return all(done)

    async def _send_leg(
        self, token_id: str, side: Side, limit_price: float, shares: float, run: _Run, stage: str,
        *, reduce_only: bool = False,
    ) -> bool:
        """Send one order and record it (:meth:`_send`); nothing once an order's state is unknown."""
        if run.state_unknown:  # never send anything once an order's state is unknown
            return False
        return await self._send(token_id, side, limit_price, shares, run, stage, reduce_only=reduce_only)

    async def _send(
        self, token_id: str, side: Side, limit_price: float, shares: float, run: _Run, stage: str,
        *, reduce_only: bool = False,
    ) -> bool:
        """Send one order and record it; True only if it filled completely. Nothing is sent when
        the gateway has halted itself, nor - unless it is a ``reduce_only`` recovery order -
        while the kill switch exists (reduce-only mode, checked right before the order: a switch
        that appears mid-entry or mid-exit stops the remaining legs)."""
        label = f"{stage} {side} {shares:g} {token_id} @ limit {limit_price:g}"
        halted = self._gateway_halted()
        if halted is not None:
            run.state_unknown = True
            run.note(f"{label}: NOT SENT - the gateway halted trading ({halted}); no further orders - reconcile the"
                     " holdings with the exchange")
            return False
        killed = None if reduce_only else run.kill_switch()
        if killed is not None:
            run.note(f"{label}: NOT SENT - kill switch present ({killed}): reduce-only mode, no {stage} orders;"
                     " only recovery orders, which improve the worst case, go out")
            return False
        outcome = await self._call_gateway(token_id, side, limit_price, shares, reduce_only=reduce_only)
        return self._record(token_id, side, limit_price, shares, outcome, run, stage)

    def _gateway_halted(self) -> str | None:
        """The reason the gateway stopped itself for reconciliation (``halted``), or None."""
        halted = getattr(self.gateway, "halted", None)
        return halted if isinstance(halted, str) and halted else None

    async def _call_gateway(
        self, token_id: str, side: Side, limit_price: float, shares: float, *, reduce_only: bool = False
    ) -> _GatewayOutcome:
        method = self.gateway.buy_fok if side is Side.BUY else self.gateway.sell_fak
        # Only a gateway that declares it (and takes the keyword) hears that an order is reduce-only.
        kwargs = {"reduce_only": True} if reduce_only and self._passes_reduce_only(method) else {}
        try:
            outcome = _GatewayOutcome(await method(token_id, limit_price, shares, **kwargs))
        except OrderStateUnknown as exc:
            log.critical("order state unknown for %s %s %s: %s", side, shares, token_id, exc)
            return _GatewayOutcome(None, f"{type(exc).__name__}: {exc}", state_unknown=True)
        except Exception as exc:  # a gateway failure must never crash the executor
            log.exception("gateway error on %s %s %s", side, shares, token_id)
            # A gateway that cannot tell whether the order reached the exchange must raise
            # OrderStateUnknown; anything else means "not filled".
            outcome = _GatewayOutcome(None, f"{type(exc).__name__}: {exc}")
        halted = self._gateway_halted()  # e.g. a fill booked at its worst case: amounts unreadable
        return outcome if halted is None else _GatewayOutcome(outcome.fill, outcome.error, halted=halted)

    def _never_fills(self, market: Market) -> bool:
        """``market`` delays taker orders and the gateway does not declare it fills those
        (``fills_delayed_orders``, see :class:`OrderGateway`): no order is sent there."""
        return market.taker_delay_ms != 0 and getattr(self.gateway, "fills_delayed_orders", False) is not True

    def _passes_reduce_only(self, method: Callable[..., object]) -> bool:
        declared = getattr(self.gateway, "supports_reduce_only", False) is True
        return declared and _accepts_keyword(method, "reduce_only")

    def _record(
        self,
        token_id: str,
        side: Side,
        limit_price: float,
        shares: float,
        outcome: _GatewayOutcome,
        run: _Run,
        stage: str,
    ) -> bool:
        """Record a gateway outcome; True only if the order filled completely."""
        label = f"{stage} {side} {shares:g} {token_id} @ limit {limit_price:g}"
        if outcome.state_unknown:
            run.state_unknown = True
            run.note(
                f"{label}: ORDER STATE UNKNOWN ({outcome.error}); no further orders - reconcile the"
                " holdings with the exchange"
            )
            return False
        complete = self._record_outcome(
            label, token_id, side, limit_price, shares, outcome.fill, outcome.error, run
        )
        if outcome.halted is not None:  # what it reported is recorded, but nothing more is sent
            run.state_unknown = True
            run.note(f"{label}: the gateway halted trading ({outcome.halted}); no further orders - reconcile the"
                     " holdings with the exchange")
            return False
        if not complete:
            failures = run.buy_failures if side is Side.BUY else run.sell_failures
            failures[token_id] = failures.get(token_id, 0) + 1
        return complete

    @staticmethod
    def _record_outcome(
        label: str,
        token_id: str,
        side: Side,
        limit_price: float,
        shares: float,
        fill: Fill | None,
        error: str | None,
        run: _Run,
    ) -> bool:
        if error is not None:
            run.note(f"{label}: gateway error ({error}), treated as unfilled")
            return False
        if fill is None:
            run.note(f"{label}: not filled")
            return False
        if fill.token_id != token_id or Side(fill.side) is not side:
            run.note(f"{label}: gateway returned a fill for {fill.side} {fill.token_id}; recorded as is")
        if not (
            math.isfinite(fill.shares) and math.isfinite(fill.price) and fill.shares > 0
            and math.isfinite(fill.fee) and fill.fee >= 0
        ):
            run.note(f"{label}: invalid fill {fill!r} ignored")
            log.error("invalid fill from gateway: %r", fill)
            return False
        breach = fill.price > limit_price + PRICE_TOL if side is Side.BUY else fill.price < limit_price - PRICE_TOL
        if breach:
            log.error("gateway filled %s at %s beyond limit %s", token_id, fill.price, limit_price)
            run.note(f"{label}: LIMIT VIOLATION by gateway (avg price {fill.price:g})")
        run.add(fill)
        complete = fill.shares + SHARE_TOL >= shares
        run.note(
            f"{label}: filled {fill.shares:g} @ {fill.price:.4f} fee {fill.fee:.4f}"
            + ("" if complete else " (partial)")
        )
        return complete

    # ------------------------------------------------------------------ recovery
    async def _recover(
        self, ctx: ExecutionContext, run: _Run, budget: float, hedge: Mapping[str, float], *,
        careful_sells: bool = False,
    ) -> None:
        """Up to ``max_recovery_rounds`` rounds of: re-optimise what is held on fresh books
        (buys limited to ``budget`` minus the net cost so far), then send that plan.

        Recovery restores the hedge, never adds exposure: ``hedge`` is the basket it restores
        (token -> shares: an entry's planned legs, or what was held before an exit), and a
        recovery BUY of a token is capped at that basket's shortfall, ``hedge[token]`` minus
        what is held (0 for any other token) - always, not only under the kill switch.

        Recovery orders are reduce-only: every plan improves the worst-case value of what is
        held if its legs fill at their limit prices (``optimize`` guarantees it), and after one
        of its sells under-fills the rest goes out only while it still does (see
        :meth:`_execute_plan`). They go out while the kill switch exists too - BUYs included, so
        a half-done basket is re-hedged or unwound, whichever is worth more in the worst case -
        marked ``reduce_only`` for the gateway (see the module docstring).

        With ``ctx.dominate`` (a held exit; ``hedge`` is then what was held before it) a plan
        must beat what is held in every world, and goes out only while no prefix of its legs
        could leave what is held more than ``risk.max_unwind_loss_usd`` below what ``hedge``
        pays in any world (:meth:`_legging_refusal`)."""
        strat = ctx.settings.strategy
        for rnd in range(1, self.max_recovery_rounds + 1):
            if run.state_unknown:
                return
            holdings = run.held()
            if not holdings:
                return
            tokens, unknown = self._recovery_tokens(ctx, holdings, run, hedge)
            if unknown:
                run.note(f"recovery round {rnd}: held tokens outside the relationship {unknown}; stopping")
                return
            left = max(0.0, budget - run.net_cost)
            killed = run.kill_switch()
            if killed is not None:
                run.note(f"recovery round {rnd}: kill switch present ({killed}) - reduce-only mode: only this"
                         " recovery, which improves the worst case of what is held, still sends orders")
            try:
                plan = optimize(
                    ctx.space, tokens, holdings, budget=left, allow_buys=True, allow_sells=True,
                    time_limit_s=strat.solver_time_limit_s, min_improvement=RECOVERY_MIN_IMPROVEMENT,
                    dominate=ctx.dominate,
                )
            except (ValueError, ArithmeticError) as exc:
                run.note(f"recovery round {rnd}: solver error {exc}; holding")
                return
            if plan is None:
                run.note(f"recovery round {rnd}: no improving plan (budget left {left:.4f}); holding")
                return
            refusal = self._legging_refusal(ctx, plan, run, hedge) if ctx.dominate else None
            if refusal:
                run.note(f"recovery round {rnd}: {self._describe(plan)} not sent: {refusal}; holding")
                return
            run.note(f"recovery round {rnd}: {self._describe(plan)}")
            if await self._execute_plan(plan, run, f"recovery {rnd}", careful_sells=careful_sells, reduce_only=True,
                                        ctx=ctx):
                return

    @staticmethod
    def _legging_refusal(ctx: ExecutionContext, plan: Plan, run: _Run, before: Mapping[str, float]) -> str | None:
        """Why a recovery plan of a held exit (``ctx.dominate``) must not go out (None = OK): it
        beats what is held now in every world if every leg fills, but its legs go out one by one
        and stop at the first that does not fill in full, so any prefix of them may be all that
        fills. None while every such prefix (:func:`legging_loss`) leaves what is held at most
        ``risk.max_unwind_loss_usd`` - or what it already is, if more - below what ``before``
        (what was held before the exit) pays in every world."""
        cap = float(ctx.settings.risk.max_unwind_loss_usd)
        held, cash = run.held(), -run.net_cost
        reference = _payout_by_world(ctx, before)
        start = reference - (_payout_by_world(ctx, held) + cash)
        allowed = max(cap, float(start.max())) if start.size and np.all(np.isfinite(start)) else cap
        loss = legging_loss(ctx, plan, held, cash=cash, reference=reference)
        if loss <= allowed + COST_TOL:  # (NaN: refused)
            return None
        return (f"its legs go out one by one; if only some filled, what is held could be worth {loss:.4f} less than"
                f" before the exit in a world (more than max_unwind_loss_usd {cap:g})")

    def _recovery_tokens(
        self, ctx: ExecutionContext, holdings: Mapping[str, float], run: _Run, hedge: Mapping[str, float]
    ) -> tuple[list[TokenInput], list[str]]:
        books = fresh_books(ctx.relationship, ctx.markets, ctx.store, ctx.settings, self.book_view)
        tokens, unknown = solver_tokens_with_holdings(
            ctx.relationship, ctx.markets, books, ctx.settings, holdings, include_bids=True
        )
        no_asks, no_bids = self._distrusted(ctx, run)
        lookup = _token_lookup(ctx.relationship, ctx.markets)
        delayed: list[str] = []
        for tok in tokens:
            # restore the hedge, never add exposure: buy at most the shortfall to ``hedge``
            tok.max_buy_shares = max(0.0, float(hedge.get(tok.token_id, 0.0)) - holdings.get(tok.token_id, 0.0))
            entry = lookup.get(tok.token_id)
            if entry is not None and self._never_fills(ctx.markets[entry[2]]) and (tok.asks or tok.bids):
                tok.asks = tok.bids = ()  # an order there would never fill (see OrderGateway)
                delayed.append(tok.token_id)
            if tok.token_id in no_asks and tok.asks:
                tok.asks = ()
                run.note(f"recovery ignores the asks of {tok.token_id} after repeated failed orders on them")
            if tok.token_id in no_bids and tok.bids:
                tok.bids = ()
                run.note(f"recovery ignores the bids of {tok.token_id} after repeated failed orders on them")
        note = f"recovery sends no order on {sorted(delayed)}: their markets delay taker orders"
        if delayed and note not in run.notes:
            run.note(note)
        return tokens, unknown

    @staticmethod
    def _distrusted(ctx: ExecutionContext, run: _Run) -> tuple[set[str], set[str]]:
        """(tokens whose asks, tokens whose bids) recovery no longer trusts: a token's asks after
        repeated failed buys and its bids after repeated failed sells - and the mirrored side of
        its complementary token too, since a YES ask at p and a NO bid at 1-p are the same
        resting orders (research R1-4)."""
        complement: dict[str, str] = {}
        for rm in ctx.relationship.markets:
            m = ctx.markets.get(rm.condition_id)
            if m is not None:
                complement[m.yes_token_id] = m.no_token_id
                complement[m.no_token_id] = m.yes_token_id
        no_asks = {t for t, n in run.buy_failures.items() if n >= MAX_BUY_FAILURES_PER_TOKEN}
        no_bids = {t for t, n in run.sell_failures.items() if n >= MAX_SELL_FAILURES_PER_TOKEN}
        mirrored_asks = {complement[t] for t in no_bids if t in complement}
        mirrored_bids = {complement[t] for t in no_asks if t in complement}
        return no_asks | mirrored_asks, no_bids | mirrored_bids

    async def _execute_plan(
        self, plan: Plan, run: _Run, stage: str, *, careful_sells: bool = False, reduce_only: bool = False,
        ctx: ExecutionContext | None = None,
    ) -> bool:
        """Send a plan: sells first (they reduce risk), least liquid first, then buys most-fragile
        first. True when every leg filled completely. With ``careful_sells`` the sells stop at
        the first partial or missing fill, so the caller re-plans from what is really held
        instead of finishing a plan whose premise (every sell fills) already failed. Without
        it, the rest of the plan goes out after such a sell only while it - every share at its
        limit price - still improves the worst case of what is held then (judged with ``ctx``;
        without one it never does); otherwise the plan stops there and the caller re-plans.
        ``reduce_only``: a recovery plan (sent while the kill switch exists too)."""
        complete = True
        sells, buys = send_order(plan)
        for i, leg in enumerate(sells):
            held = run.holdings.get(leg.token.token_id, 0.0)
            shares = math.floor(min(leg.shares, held) * 100 + 1e-6) / 100
            if shares > 0:
                ok = await self._send_leg(leg.token.token_id, Side.SELL, leg.limit_price, shares, run, stage,
                                          reduce_only=reduce_only)
            else:
                run.note(f"{stage} SELL {leg.token.token_id}: nothing left to sell")
                ok = False
            complete = complete and ok
            if not ok and (careful_sells or run.state_unknown):
                return False
            rest = sells[i + 1:]
            if not ok and (rest or buys) and not _rest_improves(ctx, run, rest, buys):
                run.note(f"{stage}: the rest of the plan no longer improves the worst case of what is held"
                         " (a sell under-filled); stopped to re-plan")
                return False
        for leg in buys:
            if not await self._send_leg(leg.token.token_id, Side.BUY, leg.limit_price, leg.shares, run, stage,
                                        reduce_only=reduce_only):
                return False
        return complete

    # ------------------------------------------------------------------ early exits
    async def execute_exit(self, plan: Plan, holdings: Mapping[str, float], ctx: ExecutionContext) -> ExitResult:
        """Sell ``plan`` (an exit plan for the basket ``holdings``) without leaving it naked.

        The sells go least liquid first and stop at the first partial or missing fill - or at
        the first one the kill switch stops (reduce-only mode: no exit order is sent while it
        exists, checked before each one). If anything filled but not everything, recovery
        re-plans from what is really held, on fresh books - selling more and/or buying hedges
        back with at most the proceeds just received (``ctx.budget`` is ignored) and at most the
        shares the exit sold of each token, whichever is worth more in the worst case; under
        the kill switch too, as reduce-only orders - for at
        most ``max_recovery_rounds`` rounds, with the same careful sells. Never raises for
        market/gateway failures; sends nothing more after :class:`OrderStateUnknown`. A
        cancellation is re-raised after the partial result is kept in :attr:`interrupted`."""
        run = _Run(holdings={t: float(s) for t, s in holdings.items() if float(s) > SHARE_TOL},
                   settings=ctx.settings)
        basket = dict(run.holdings)  # recovery buys back at most what the exit sold of each token
        self.interrupted = None
        run.note(f"exit {self._describe(plan)}")
        try:
            complete = await self._execute_plan(plan, run, "exit", careful_sells=True)
            if not complete and run.fills and not run.state_unknown:
                await self._recover(ctx, run, 0.0, basket, careful_sells=True)  # buys only from the proceeds
        except Exception as exc:  # a bug must never lose the fills already made
            log.exception("exit error on %s", ctx.relationship.id)
            run.note(f"internal error {type(exc).__name__}: {exc}; stopped, holdings recorded as they are")
            complete = False
        except BaseException:  # cancelled (shutdown) or interrupted mid-exit
            self.interrupted = self._interrupted(run, lambda: self._exit_result(ctx, run, False))
            raise
        return self._exit_result(ctx, run, complete)

    def _exit_result(self, ctx: ExecutionContext, run: _Run, complete: bool) -> ExitResult:
        held = run.held()
        payout = guaranteed_payout(ctx.space, ctx.relationship, ctx.markets, held)
        run.note(
            f"exit result: net proceeds {-run.net_cost:.4f}, holdings {held}, guaranteed payout {payout:.4f}"
            + (" - ORDER STATE UNKNOWN, reconcile with the exchange" if run.state_unknown else "")
        )
        return ExitResult(
            fills=list(run.fills), holdings=held, net_proceeds=-run.net_cost, guaranteed_payout=payout,
            complete=complete and not run.state_unknown, state_unknown=run.state_unknown, notes=list(run.notes),
        )

    def _interrupted(
        self, run: _Run, build: Callable[[], ExecutionResult | ExitResult]
    ) -> ExecutionResult | ExitResult | None:
        """Partial result of a cancelled run; its fills are logged so they are never silently
        lost. A paper fill happens right after the simulated latency, so a cancelled paper order
        never filled: a cancellation alone does not make the order state unknown."""
        run.note(
            "INTERRUPTED mid-execution"
            + (" with an order possibly in flight - reconcile" if run.state_unknown else "")
            + ": record these fills"
        )
        if run.fills:
            log.critical("execution interrupted after %d fill(s), record them: %s", len(run.fills), run.fills)
        try:
            return build()
        except Exception:  # never mask the cancellation
            log.exception("could not build the result of an interrupted execution")
            return None

    @staticmethod
    def _describe(plan: Plan) -> str:
        parts = [
            f"{leg.side} {leg.shares:g} {leg.token.token_id} @ {'<=' if leg.side == 'BUY' else '>='} {leg.limit_price:g}"
            for leg in plan.legs
        ]
        return (
            "plan " + "; ".join(parts)
            + f" (cost {plan.cost:.4f}, proceeds {plan.proceeds:.4f}, worst payout {plan.worst_case_payout:.4f},"
            f" improvement {plan.improvement:.4f})"
        )

    # ------------------------------------------------------------------ result
    def _result(self, opp: Opportunity, ctx: ExecutionContext, run: _Run, *, entry_complete: bool) -> ExecutionResult:
        holdings = run.held()
        payout = guaranteed_payout(ctx.space, ctx.relationship, ctx.markets, holdings)
        if run.state_unknown:
            status = ExecutionStatus.PARTIAL if run.fills else ExecutionStatus.FAILED
        elif not run.fills:
            status = ExecutionStatus.FAILED
        elif entry_complete:
            status = ExecutionStatus.FILLED
        elif not holdings:
            status = ExecutionStatus.UNWOUND
        else:
            status = ExecutionStatus.PARTIAL
        result_value = payout - run.net_cost
        run.note(
            f"result {status}: net cost {run.net_cost:.4f}, guaranteed payout {payout:.4f},"
            f" guaranteed result {result_value:+.4f} (planned cost {opp.total_cost:.4f})"
        )
        if run.state_unknown:
            run.note(
                "ORDER STATE UNKNOWN: these fills are only what is known; reconcile the holdings with the"
                " exchange before trading again"
            )
        if run.fills and result_value < -ctx.settings.risk.max_unwind_loss_usd:
            run.note(
                f"WARNING: guaranteed result {result_value:+.4f} is below -max_unwind_loss_usd"
                f" ({ctx.settings.risk.max_unwind_loss_usd:g})"
            )
            log.warning("execution of %s ended with guaranteed result %.4f", opp.relationship_id, result_value)
        return ExecutionResult(
            status=status,
            fills=list(run.fills),
            planned_cost=float(opp.total_cost),
            actual_cost=run.net_cost,
            guaranteed_payout=payout,
            notes=list(run.notes),
            state_unknown=run.state_unknown,
        )


def _rest_improves(
    ctx: ExecutionContext | None, run: _Run, sells: Sequence[TradeLeg], buys: Sequence[TradeLeg]
) -> bool:
    """True if ``sells`` and ``buys`` - the rest of a plan one of whose sells under-filled -
    with every share filled at its limit price still raise the worst-case value of what is held
    now by ``RECOVERY_MIN_IMPROVEMENT`` (with ``ctx.dominate``: the value in every world). False
    without ``ctx`` or when a leg's value at its limit is unknown (NaN): the caller then re-plans
    from what is held."""
    if ctx is None:
        return False
    held = run.held()
    after = dict(held)
    cash = 0.0
    for leg in sells:  # as _execute_plan sends them: at most what is held, floored to the cent
        t = leg.token.token_id
        shares = math.floor(min(leg.shares, after.get(t, 0.0)) * 100 + 1e-6) / 100
        if shares > 0:
            after[t] = after.get(t, 0.0) - shares
            cash += leg.worst_value * shares / leg.shares
    for leg in buys:
        t = leg.token.token_id
        after[t] = after.get(t, 0.0) + leg.shares
        cash -= leg.worst_value
    if ctx.dominate:
        gain = _payout_by_world(ctx, after) + cash - _payout_by_world(ctx, held)
        return bool(gain.size) and bool(np.all(gain >= RECOVERY_MIN_IMPROVEMENT))  # NaN: False, re-plan
    now = guaranteed_payout(ctx.space, ctx.relationship, ctx.markets, held)
    later = guaranteed_payout(ctx.space, ctx.relationship, ctx.markets, after) + cash
    return later >= now + RECOVERY_MIN_IMPROVEMENT  # NaN compares False: re-plan


def _payout_by_world(ctx: ExecutionContext, holdings: Mapping[str, float]) -> np.ndarray:
    """Payout of ``holdings`` in every world of ``ctx.space`` (tokens outside the relationship
    count 0, as in :func:`guaranteed_payout`)."""
    held = [t for t, s in holdings.items() if s > SHARE_TOL]
    tokens, _ = payoff_tokens(ctx.relationship, ctx.markets, held)
    if not tokens:
        return np.zeros(ctx.space.n_states)
    return evaluate_holdings(ctx.space, tokens, holdings)


def send_order(plan: Plan) -> tuple[list[TradeLeg], list[TradeLeg]]:
    """(sells, buys) of a recovery/exit plan in the order :meth:`Executor._execute_plan` sends
    them: sells first, least liquid first, then buys, most fragile first (:func:`_leg_slack`)."""
    return sorted(plan.sells, key=_leg_slack), sorted(plan.buys, key=_leg_slack)


def legging_loss(
    ctx: ExecutionContext, plan: Plan, holdings: Mapping[str, float], *, cash: float = 0.0,
    reference: np.ndarray | None = None,
) -> float:
    """The most what is held while ``plan`` is sent with careful sells (an exit and its
    recovery: they stop at the first sell that does not fill in full, and at the first buy that
    does not fill) can be worth less than ``reference`` in any world of ``ctx.space`` (USDC).

    What is held is ``holdings`` plus ``cash`` (USDC received so far) before the first leg, then
    after each leg of the send order (:func:`send_order`; a sell at most what is held, floored to
    the cent, as :meth:`Executor._execute_plan` sends it), every leg so far filled at its limit
    price (its ``worst_value``) and the later ones filling nothing. A sell that fills in part
    lies between two of those states (the value is linear in its shares) and a fill at a better
    price only does better, so they are covered. ``reference``: the value per world to compare
    with (default: what ``holdings`` and ``cash`` are worth now). Infinite when a value is not
    finite (a leg's value at its limit unknown)."""
    sells, buys = send_order(plan)
    after = {t: float(s) for t, s in holdings.items()}
    money = float(cash)
    now = _payout_by_world(ctx, after) + money
    ref = now if reference is None else np.asarray(reference, dtype=float)
    worst = -math.inf
    for i, leg in enumerate([None, *sells, *buys]):
        if leg is not None:
            t = leg.token.token_id
            if leg.side == "SELL":
                shares = math.floor(min(leg.shares, after.get(t, 0.0)) * 100 + 1e-6) / 100
                if shares <= 0:
                    continue
                after[t] = after.get(t, 0.0) - shares
                money += leg.worst_value * shares / leg.shares
            else:
                after[t] = after.get(t, 0.0) + leg.shares
                money -= leg.worst_value
        loss = ref - (now if i == 0 else _payout_by_world(ctx, after) + money)
        if loss.size == 0 or not np.all(np.isfinite(loss)):
            return math.inf
        worst = max(worst, float(loss.max()))
    return worst


def _leg_slack(leg: TradeLeg) -> float:
    """Depth left at a recovery/exit leg's limit after the leg (smaller = more fragile)."""
    if leg.side == "BUY":
        depth = sum(lv.size for lv in leg.token.asks if lv.price <= leg.limit_price + PRICE_TOL)
    else:
        depth = sum(lv.size for lv in leg.token.bids if lv.price >= leg.limit_price - PRICE_TOL)
    return depth - leg.shares


def fresh_books(
    rel: Relationship,
    markets: Mapping[str, Market],
    store: OrderBookStore,
    settings: Settings,
    book_view: BookView | None = None,
) -> dict[str, BookSnapshot]:
    """Fresh (consistent, live-feed) books of every token of ``rel``'s tradeable markets,
    passed through ``book_view`` when given."""
    out: dict[str, BookSnapshot] = {}
    max_age = settings.strategy.max_book_age_ms
    for rm in rel.markets:
        m = markets.get(rm.condition_id)
        if m is None or not m.tradeable:
            continue
        for token_id in (m.yes_token_id, m.no_token_id):
            book = store.get_fresh(token_id, max_age)
            if book is None:
                continue
            if book_view is not None:
                book = book_view(token_id, book)
            out[token_id] = book
    return out
