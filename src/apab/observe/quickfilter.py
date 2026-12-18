"""negRisk quick filter: a top-of-book bound that proves "no basket" without running the solver.

For a relationship whose feasible worlds are those of ``exactly_one`` or ``at_most_one`` over
its k members (a negRisk partition), let ``a_j`` / ``b_j`` be the lowest cost per share of
member j's YES / NO token over the ask levels the solver may use - price plus the taker fee per
share at that price (``FeeSchedule.taker_fee_per_share``, what ``ladders.ask_ladder`` charges) -
and +inf for a token that cannot be bought (member not tradeable, taker delay, unusable fee
schedule, no fresh book, no ask at or under ``strategy.max_price``).

Buying shares at those prices is a linear program whose dual (one weight ``pi_j`` per world,
summing to 1) is feasible - so no basket of any size has a positive guaranteed profit - exactly
when ``max(0, 1 - b_j) <= pi_j <= a_j`` can hold for every j:

* ``a_j + b_j >= 1`` for every member (a YES + NO pair of one market pays 1);
* ``L = sum_j max(0, 1 - b_j) <= 1`` (the best NO basket: a NO of every member with
  ``b_j < 1`` pays ``|S| - 1`` and costs ``sum b_j``);
* for ``exactly_one`` only: ``U = sum_j a_j >= 1`` (a YES of every member pays 1). Under
  ``at_most_one`` the "no member" world pays nothing to YES baskets, and a member that cannot be
  bought turns ``exactly_one`` into that case (``a_j = +inf``).

Deeper levels, minimum order sizes and notionals, size steps, limit-price safety and the budget
only shrink what the solver may buy, so when all three conditions hold the solver finds no plan
with a positive profit: the observer skips it. The landscape gaps are the same quantities:
``gap_yes = U - 1`` and ``gap_no = 1 - L`` (= ``sum b_j - (k - 1)`` when every ``b_j < 1``);
``< 0`` means a top-of-book basket is profitable.

Books the detector would reject as inconsistent (crossed, or YES/NO mirrors that cannot both be
current) make the filter answer "maybe": the solver path then marks them dirty as usual.

Hot path: a relationship is evaluated each time one of its 2k books changes, so most of its
books are unchanged since the previous evaluation. Each :class:`PartitionShape` therefore keeps
a memo (:class:`_Memo`, per relationship): the members' markets resolved once per evaluator
(a universe load builds new evaluators and markets), each market's fee schedule (rebuilt when
its fee fields change) and, per token, the ask/bid scans keyed by the identity of the
snapshot's level tuples (the store hands out the same tuple until that side of the book
changes). Results are exactly those of a fresh computation. A market's tradeability is read
once per evaluator, except ``closed`` and ``accepting_orders``, which the runtimes change in
place (a resolution, a failed CLOB check) and which are read at every evaluation; no runtime
makes a market tradeable again in place.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any, NamedTuple

from apab.arb.detector import RelationshipEvaluator
from apab.arb.fees import FeeSchedule
from apab.arb.ladders import MIRROR_TOL
from apab.models import BookSnapshot, Level, Market

INF = math.inf

# token id -> its fresh book (None: unavailable), e.g. ``lambda t: store.get_fresh(t, max_age_ms)``
FreshBook = Callable[[str], BookSnapshot | None]


class _Memo:
    """What :func:`quick_filter` remembers between evaluations of one relationship (see the
    module docstring). Bound to one evaluator: another one starts it afresh."""

    __slots__ = ("ev", "max_price", "members", "fees", "asks", "bids")

    def __init__(self) -> None:
        self.ev: Any = None
        self.max_price = 0.0
        # per alias: None (never buyable under this evaluator) or (market, yes token, no token, index)
        self.members: list[tuple[Market, str, str, int] | None] = []
        self.fees: list[tuple[tuple, FeeSchedule | None]] = []  # per buyable member: (fee fields, schedule)
        self.asks: dict[str, tuple[tuple[Level, ...], FeeSchedule, float, float]] = {}  # token -> (levels, fees, raw, eff)
        self.bids: dict[str, tuple[tuple[Level, ...], float | None]] = {}  # token -> (levels, best bid)

    def bind(self, ev: RelationshipEvaluator, aliases: tuple[str, ...]) -> None:
        cids = {rm.alias: rm.condition_id for rm in ev.rel.markets}
        members: list[tuple[Market, str, str, int] | None] = []
        fees: list[tuple[tuple, FeeSchedule | None]] = []
        for alias in aliases:
            m = ev.markets.get(cids.get(alias, ""))
            if m is not None and m.tradeable and m.taker_delay_ms == 0 and m.yes_token_id in ev.token_ids:
                members.append((m, m.yes_token_id, m.no_token_id, len(fees)))
                fees.append(((), None))  # filled at first use
            else:
                members.append(None)  # stays unbuyable: no runtime makes a market tradeable in place
        self.members, self.fees = members, fees
        self.asks, self.bids = {}, {}
        self.max_price = ev.settings.strategy.max_price
        self.ev = ev


@dataclass(frozen=True, slots=True)
class PartitionShape:
    """The feasible worlds of a partition relationship (and :func:`quick_filter`'s memo for it,
    which takes no part in comparisons)."""

    exact: bool  # True: exactly_one (one member is YES in every world); False: at_most_one
    aliases: tuple[str, ...]
    memo: _Memo = field(default_factory=_Memo, compare=False, repr=False)

    @property
    def kind(self) -> str:
        return "exactly_one" if self.exact else "at_most_one"


class QuickFilter(NamedTuple):
    gap_yes: float | None  # sum(a_j) - 1; exactly_one with every YES buyable only
    gap_no: float | None  # 1 - sum(max(0, 1 - b_j)); None without any NO ask
    may_have_plan: bool  # False: the solver cannot find a plan (skip it)


def partition_shape(ev: RelationshipEvaluator) -> PartitionShape | None:
    """``exactly_one`` / ``at_most_one`` over all of the relationship's aliases, read from the
    worlds the evaluator enumerated (what the solver uses: redundant extra constraints do not
    matter); None for any other shape (the observer then always runs the solver)."""
    space = ev.space
    k = len(space.aliases)
    if k == 0 or len(space.states) not in (k, k + 1) or set(space.aliases) != set(ev.rel.aliases()):
        return None
    states = set(space.states)
    units = {tuple(i == j for i in range(k)) for j in range(k)}
    if states == units:
        return PartitionShape(True, tuple(space.aliases))
    if states == units | {(False,) * k}:
        return PartitionShape(False, tuple(space.aliases))
    return None


def _ask_stats(levels: Iterable[Level], fees: FeeSchedule, max_price: float) -> tuple[float, float]:
    """(lowest valid ask price, lowest price + taker fee per share among valid asks priced at
    most ``max_price``), +inf when there is none. Valid as in ``ladders._valid_levels``; every
    level is looked at (order does not matter), but the fee only where it could lower the cost."""
    raw = eff = INF
    for lv in levels:
        p = lv.price
        if not p < eff:  # cost >= price >= eff (and raw <= eff): cannot improve either (or NaN)
            continue
        s = lv.size
        if not (0.0 < p < 1.0 and s > 0.0 and math.isfinite(s)):
            continue
        if p < raw:
            raw = p
        if p <= max_price + 1e-12:
            unit = p + fees.taker_fee_per_share(p)
            if unit < eff:
                eff = unit
    return raw, eff


def _best_bid(levels: Iterable[Level]) -> float | None:
    """The first valid bid price: bids are sorted best (highest) first (``BookSnapshot``)."""
    for lv in levels:
        p, s = lv.price, lv.size
        if 0.0 < p < 1.0 and s > 0.0 and math.isfinite(s):
            return p
    return None


def _fees_of(m: Market, memo: _Memo, i: int) -> FeeSchedule | None:
    """The member's fee schedule (None: unusable, the market cannot be bought), rebuilt only
    when its fee fields changed (``reconcile`` merges CLOB records in place)."""
    key = (m.fees_enabled, m.fee_rate, m.fee_exponent, m.fee_taker_only)
    cached = memo.fees[i]
    if cached[0] == key:
        return cached[1]
    try:
        fees: FeeSchedule | None = FeeSchedule.for_market(m)
    except ValueError:  # build_token_inputs skips the market: not buyable
        fees = None
    memo.fees[i] = (key, fees)
    return fees


def _asks_of(token: str, book: BookSnapshot, fees: FeeSchedule, memo: _Memo) -> tuple[float, float]:
    """``_ask_stats`` of the book's asks, remembered while the store hands out the same tuple."""
    levels = book.asks
    cached = memo.asks.get(token)
    if cached is not None and cached[0] is levels and cached[1] is fees:
        return cached[2], cached[3]
    raw, eff = _ask_stats(levels, fees, memo.max_price)
    if type(levels) is tuple:  # immutable: its identity stands for its content
        memo.asks[token] = (levels, fees, raw, eff)
    return raw, eff


def _bid_of(token: str, book: BookSnapshot, memo: _Memo) -> float | None:
    levels = book.bids
    cached = memo.bids.get(token)
    if cached is not None and cached[0] is levels:
        return cached[1]
    best = _best_bid(levels)
    if type(levels) is tuple:
        memo.bids[token] = (levels, best)
    return best


def _inconsistent(
    yes_ask: float, yes_bid: float | None, no_ask: float, no_bid: float | None, both: bool
) -> bool:
    """What ``ladders.book_inconsistency`` rejects (crossed book, mirrored books that cannot
    both be current); raw prices, +inf / None for a missing side."""
    tol = MIRROR_TOL
    if yes_bid is not None and yes_ask < INF and yes_bid >= yes_ask - tol:
        return True
    if no_bid is not None and no_ask < INF and no_bid >= no_ask - tol:
        return True
    if not both:
        return False
    if yes_ask < INF and no_ask < INF and yes_ask + no_ask < 1.0 - tol:
        return True
    return yes_bid is not None and no_bid is not None and yes_bid + no_bid > 1.0 + tol


def quick_filter(ev: RelationshipEvaluator, shape: PartitionShape, fresh_book: FreshBook) -> QuickFilter:
    """The top-of-book bound of the module docstring for ``ev``'s partition: ``(gap_yes,
    gap_no, may_have_plan)``. ``fresh_book`` must apply the evaluator's freshness rule (the
    solver only sees fresh books; a staler view would only make the filter more permissive).
    Only the members' current state counts: a market the runtime closed is not buyable.
    Repeated calls with the same ``shape`` reuse its memo (see the module docstring)."""
    memo = shape.memo
    if memo.ev is not ev:
        memo.bind(ev, shape.aliases)
    maybe = False
    yes_sum = 0.0  # U
    no_relief = 0.0  # L
    any_no = False
    for member in memo.members:
        a = b = INF
        # closed / accepting_orders: the tradeability fields the runtimes change in place
        if member is not None and not member[0].closed and member[0].accepting_orders:
            m, yes_token, no_token, i = member
            fees = _fees_of(m, memo, i)
            if fees is not None:
                yes, no = fresh_book(yes_token), fresh_book(no_token)
                ya = na = INF
                yb = nb = None
                if yes is not None:
                    ya, a = _asks_of(yes_token, yes, fees, memo)
                    yb = _bid_of(yes_token, yes, memo)
                if no is not None:
                    na, b = _asks_of(no_token, no, fees, memo)
                    nb = _bid_of(no_token, no, memo)
                if _inconsistent(ya, yb, na, nb, yes is not None and no is not None) or a + b < 1.0:
                    maybe = True  # the solver path decides (and marks inconsistent books dirty)
        yes_sum += a
        if b < INF:
            any_no = True
            if b < 1.0:
                no_relief += 1.0 - b
    gap_yes = yes_sum - 1.0 if shape.exact and yes_sum < INF else None
    gap_no = 1.0 - no_relief if any_no else None
    if no_relief > 1.0 or (shape.exact and yes_sum < 1.0):
        maybe = True
    return QuickFilter(gap_yes, gap_no, maybe)
