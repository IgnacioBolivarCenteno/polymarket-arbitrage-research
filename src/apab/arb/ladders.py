"""Order books -> fee-adjusted ladders the solver can consume.

Research R1-4 (docs/research/clob-rest-api.md): the YES and NO books of a binary market are
mirrored views of ONE set of resting orders (a NO bid at q is a YES ask at 1-q). Each token's
own book therefore already contains every way of acquiring that token, and liquidity must never
be added from the complementary token's book - that would double count. This module only ever
reads a token's own book.

The mirror also means a consistent pair of books always has best_ask(YES) + best_ask(NO) >= 1
and best_bid(YES) + best_bid(NO) <= 1 (and neither book is crossed): the orders behind a
violation would have matched. A violation therefore means a stale local book (e.g. one token's
snapshot applied while the other still shows pre-trade levels), and such a market is skipped -
otherwise the solver would "find" a YES + NO merge that cannot exist.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Callable, Iterable, Mapping

from apab.arb.fees import FeeSchedule
from apab.arb.solver import LadderLevel, TokenInput
from apab.config import Settings
from apab.models import BookSnapshot, Level, Market, Outcome, Relationship

log = logging.getLogger(__name__)

SIZE_STEP = 0.01  # shares; V2 order sizes have 2 decimals (research R1-5)
MIRROR_TOL = 1e-6  # price tolerance of the YES/NO book consistency check

# Called with (market, reason) when a market's books are skipped as inconsistent.
InconsistentBooks = Callable[[Market, str], None]

# Markets skipped for an unusable fee schedule are skipped at every evaluation: warn once per
# market and reason (then debug), or the monitor's log fills with the same line.
_FEE_WARNED: dict[str, str] = {}
_FEE_WARNED_MAX = 10_000


def _skip_unusable_fees(market: Market, rel_id: str, exc: ValueError) -> None:
    reason = str(exc)
    if _FEE_WARNED.get(market.condition_id) == reason:
        log.debug("skipping market %s in relationship %s: %s", market.condition_id, rel_id, reason)
        return
    if len(_FEE_WARNED) >= _FEE_WARNED_MAX:
        _FEE_WARNED.clear()
    _FEE_WARNED[market.condition_id] = reason
    log.warning("skipping market %s in relationship %s: %s (not traded until its fee schedule is usable;"
                " logged once)", market.condition_id, rel_id, reason)


def _valid_levels(levels: Iterable[Level]) -> list[Level]:
    """Drop levels that cannot be traded (non-finite, non-positive size, price outside (0, 1))."""
    out: list[Level] = []
    for lv in levels:
        p, s = float(lv.price), float(lv.size)
        if not (math.isfinite(p) and math.isfinite(s)) or s <= 0 or p <= 0 or p >= 1:
            continue
        out.append(Level(p, s))
    return out


def worst_fee_per_share(fees: FeeSchedule, low: float, high: float) -> float:
    """The highest taker fee per share at any price between ``low`` and ``high``:
    ``rate * (p(1-p))**exponent`` rises to its peak at 0.5 and falls after it (exponent >= 0), so
    that is the fee at 0.5 clamped into the interval."""
    if fees.is_zero:
        return 0.0
    lo, hi = sorted((float(low), float(high)))
    peak = min(max(0.5, lo), hi)
    return max(fees.taker_fee_per_share(p) for p in (lo, peak, hi))


def worst_buy_fee(
    fees: FeeSchedule, limit_price: float, shares: float, best_price: float | None = None, *,
    received: float | None = None,
) -> float:
    """The most taker fee a FOK BUY of ``shares`` limited at ``limit_price`` can be charged when it
    cannot fill below ``best_price`` (None: the limit itself, i.e. no price improvement).

    The order is signed for ``shares * limit_price`` USDC (its makerAmount): one that fills below
    its limit may spend all of it and receive up to ``shares * limit_price / best_price`` shares
    (taker price improvement; ``received``: the shares it did receive, when known), and the price
    the fee is charged at - each maker's, the average or the limit (VERIFY-LIVE) - lies between
    ``best_price`` and ``limit_price``. So the fee is at most the highest fee per share there on
    every share received. Infinite when ``best_price`` is not positive (no bound on the shares)."""
    if fees.is_zero or not shares > 0:
        return 0.0
    best = float(limit_price if best_price is None else best_price)
    if not best > 0:  # (also NaN)
        return math.inf
    n = shares * limit_price / min(best, limit_price) if received is None else float(received)
    return worst_fee_per_share(fees, best, limit_price) * n


def worst_buy_cost(
    fees: FeeSchedule, limit_price: float, shares: float, best_price: float | None = None, *,
    received: float | None = None,
) -> float:
    """The most a FOK BUY of ``shares`` limited at ``limit_price`` can cost (USDC, fees included)
    when it cannot fill below ``best_price``: all of its makerAmount, ``shares * limit_price``, plus
    :func:`worst_buy_fee`. This one bound is what the solver's limit values (:func:`ask_ladder`),
    the detector's profit at limit prices, the executor's pre-send and between-legs checks and the
    paper booking of a FOK BUY all use. Fee-free: exactly ``shares * limit_price``."""
    return shares * limit_price + worst_buy_fee(fees, limit_price, shares, best_price, received=received)


def _best_price(levels: Iterable[Level], *, lowest: bool) -> float | None:
    prices = [lv.price for lv in _valid_levels(levels)]
    if not prices:
        return None
    return min(prices) if lowest else max(prices)


def book_inconsistency(
    yes: BookSnapshot | None, no: BookSnapshot | None, tol: float = MIRROR_TOL
) -> str | None:
    """Why the local books of one binary market cannot both be current (None = consistent).

    Checks that no book is crossed and, when both books are present, that
    best_ask(YES) + best_ask(NO) >= 1 - tol and best_bid(YES) + best_bid(NO) <= 1 + tol.
    """
    for name, book in (("YES", yes), ("NO", no)):
        if book is None:
            continue
        bid, ask = _best_price(book.bids, lowest=False), _best_price(book.asks, lowest=True)
        if bid is not None and ask is not None and bid >= ask - tol:
            return f"{name} book crossed: best bid {bid:g} >= best ask {ask:g}"
    if yes is None or no is None:
        return None
    ya, na = _best_price(yes.asks, lowest=True), _best_price(no.asks, lowest=True)
    if ya is not None and na is not None and ya + na < 1.0 - tol:
        return f"best asks YES {ya:g} + NO {na:g} < 1"
    yb, nb = _best_price(yes.bids, lowest=False), _best_price(no.bids, lowest=False)
    if yb is not None and nb is not None and yb + nb > 1.0 + tol:
        return f"best bids YES {yb:g} + NO {nb:g} > 1"
    return None


def ask_ladder(book: BookSnapshot, fees: FeeSchedule, *, max_price: float, max_levels: int) -> list[LadderLevel]:
    """Ask levels of ``book`` (best = lowest price first) with ``unit_value = price + fee`` and
    ``limit_value`` = the most a share of a FOK BUY limited at the level's price can cost
    (:func:`worst_buy_cost` from the best ask up: ``price + fee(price)`` for the best level,
    more for deeper ones on a fee-enabled market, ``price`` on a fee-free one).

    Levels priced above ``max_price`` are skipped; at most ``max_levels`` levels are returned.
    """
    if max_levels <= 0:
        return []
    out: list[LadderLevel] = []
    best: float | None = None
    for lv in sorted(_valid_levels(book.asks), key=lambda x: x.price):
        if lv.price > max_price + 1e-12:
            break  # ascending: every later level is above the cap too
        best = lv.price if best is None else best
        out.append(LadderLevel(lv.price, lv.size, lv.price + fees.taker_fee_per_share(lv.price),
                               worst_buy_cost(fees, lv.price, 1.0, best)))
        if len(out) >= max_levels:
            break
    return out


def bid_ladder(
    book: BookSnapshot, fees: FeeSchedule, *, min_price: float = 0.001, max_levels: int
) -> list[LadderLevel]:
    """Bid levels of ``book`` (best = highest price first) with ``unit_value = price - fee``.

    Levels priced below ``min_price`` or whose net proceeds are not positive are skipped; at
    most ``max_levels`` levels are returned.
    """
    if max_levels <= 0:
        return []
    out: list[LadderLevel] = []
    for lv in sorted(_valid_levels(book.bids), key=lambda x: -x.price):
        if lv.price < min_price - 1e-12:
            break  # descending: every later level is below the floor too
        net = lv.price - fees.taker_fee_per_share(lv.price)
        if net <= 0:
            continue
        out.append(LadderLevel(lv.price, lv.size, net))
        if len(out) >= max_levels:
            break
    return out


def build_token_inputs(
    rel: Relationship,
    markets: Mapping[str, Market],
    books: Mapping[str, BookSnapshot],
    settings: Settings,
    *,
    include_bids: bool = False,
    on_inconsistent: InconsistentBooks | None = None,
) -> list[TokenInput]:
    """Solver inputs for every tradeable market of ``rel`` whose token books are in ``books``.

    ``markets`` is keyed by condition id, ``books`` by token id. Markets that are missing or not
    tradeable, or that delay taker orders (``Market.taker_delay_ms`` != 0, whatever
    ``strategy.max_taker_delay_ms`` says: no gateway fills an order there yet, see
    ``OrderGateway.fills_delayed_orders``), contribute no tokens (their alias still constrains the
    feasible worlds, and a held token there is valued at its worst case by the exits - never sold,
    so it is held to resolution); a token without a book is simply unavailable. A fee-enabled
    market with invalid fee parameters is
    skipped (fail closed), and so is a market whose books fail :func:`book_inconsistency`:
    a warning is logged and ``on_inconsistent(market, reason)`` is called (the detector marks
    both books dirty there, so they are re-snapshotted before being used again).
    """
    strat = settings.strategy
    out: list[TokenInput] = []
    for rm in rel.markets:
        market = markets.get(rm.condition_id)
        if market is None or not market.tradeable:
            continue
        if market.taker_delay_ms != 0:
            # Delayed taker orders make a multi-leg basket non-atomic (research L-11), and no
            # gateway fills one yet (OrderGateway.fills_delayed_orders: the exchange cancels every
            # order answered "delayed", paper refuses them to match). Planning such a market - an entry
            # leg, an exit sell, a recovery order - would only produce orders that never fill, so
            # strategy.max_taker_delay_ms cannot admit it until a gateway declares it fills them.
            log.debug("skipping market %s: taker delay %d ms", rm.condition_id, market.taker_delay_ms)
            continue
        try:
            fees = FeeSchedule.for_market(market)
        except ValueError as exc:
            _skip_unusable_fees(market, rel.id, exc)
            continue
        problem = book_inconsistency(books.get(market.yes_token_id), books.get(market.no_token_id))
        if problem:
            log.warning(
                "skipping market %s in relationship %s: inconsistent books (%s)", rm.condition_id, rel.id, problem
            )
            if on_inconsistent is not None:
                on_inconsistent(market, problem)
            continue
        for outcome in (Outcome.YES, Outcome.NO):
            token_id = market.token_id(outcome)
            book = books.get(token_id)
            if book is None:
                continue
            asks = ask_ladder(book, fees, max_price=strat.max_price, max_levels=strat.max_levels_per_token)
            bids = (
                bid_ladder(book, fees, max_levels=strat.max_levels_per_token) if include_bids else []
            )
            out.append(
                TokenInput(
                    token_id=token_id,
                    alias=rm.alias,
                    outcome=outcome,
                    condition_id=market.condition_id,
                    asks=tuple(asks),
                    bids=tuple(bids),
                    min_order_size=max(float(market.min_order_size), float(book.min_order_size or 0.0)),
                    size_step=SIZE_STEP,
                    # VERIFY-LIVE: the ~$1 minimum notional for marketable BUYs (an open question in docs/research/clob-rest-api.md).
                    min_buy_notional=strat.min_buy_notional_usd,
                )
            )
    return out
