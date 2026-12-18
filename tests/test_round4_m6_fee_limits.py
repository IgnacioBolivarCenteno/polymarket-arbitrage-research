"""Limit safety on fee-enabled markets.

A FOK BUY limited at ``L`` for ``shares`` is signed for ``shares * L`` USDC; one that fills below
its limit may spend all of it and receive more shares (taker price improvement), each charged a
taker fee at a price the operator picks between the best ask and ``L`` (not verified against
live fills). Paper books that worst case: ``shares * L`` plus the highest fee per share over
[best ask, L] on every share received. The plan's at-limit bound must cover it, or a
"limit-safe" basket books below ``min_profit_usd`` (even a guaranteed loss) and the sequential
re-check aborts mid-basket.
"""

from __future__ import annotations

import math

import numpy as np
import pytest

from apab.arb.detector import RelationshipEvaluator
from apab.arb.fees import FeeSchedule
from apab.arb.ladders import ask_ladder, worst_buy_cost
from apab.arb.solver import LadderLevel, limit_unit_values
from apab.config import ExecutionSettings, GeneralSettings, Settings, StrategySettings
from apab.execution.base import ExecutionContext, Executor, limit_cost
from apab.execution.paper import PaperGateway
from apab.models import (
    BookSnapshot,
    ExecutionStatus,
    Level,
    Market,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    Side,
)
from apab.polymarket.books import OrderBookStore

NOW_MS = 1_793_000_000_000  # 2026-10-27, before the markets' end date
RATE = 0.04  # the docs' politics rate, exponent 1


async def no_sleep(_):
    return None


def market(cid, rate=RATE, exponent=1.0):
    m = Market(condition_id=cid, question=f"Will {cid}?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
               neg_risk=True, end_date="2026-11-20T00:00:00Z", min_order_size=5.0, tick_size=0.001)
    if rate:
        m.fees_enabled, m.fee_rate, m.fee_exponent = True, rate, exponent
    return m


def put_market(store, m, yes_bids=(), yes_asks=()):
    """YES book as given; the NO book is its mirror (NO asks = 1 - YES bids)."""
    store.apply_snapshot(m.yes_token_id, list(yes_bids), list(yes_asks), min_order_size=5)
    store.apply_snapshot(m.no_token_id, [(round(1 - p, 6), s) for p, s in yes_asks],
                         [(round(1 - p, 6), s) for p, s in yes_bids], min_order_size=5)


def make_settings(tmp_path, submission, **strategy):
    return Settings(general=GeneralSettings(data_dir=str(tmp_path)),
                    strategy=StrategySettings(min_annualized_return=0.0, **strategy),
                    execution=ExecutionSettings(paper_latency_ms=0.0, leg_submission=submission))


def world(tmp_path, submission, books, *, constraint="at_most_one(A, B, C)", rate=RATE, exponent=1.0,
          **strategy):
    settings = make_settings(tmp_path, submission, **strategy)
    markets = {c: market(c, rate, exponent) for c in books}
    rel = Relationship(id="rel", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                       markets=[RelationshipMarket(c, c) for c in books], constraints=[constraint])
    store = OrderBookStore(clock=lambda: 1000.0)
    for cid, (bids, asks) in books.items():
        put_market(store, markets[cid], yes_bids=bids, yes_asks=asks)
    return settings, markets, rel, store, RelationshipEvaluator(rel, markets, settings)


async def run_paper(settings, markets, rel, store, ev, opp, budget):
    by_token = {t: m for m in markets.values() for t in (m.yes_token_id, m.no_token_id)}
    gw = PaperGateway(store, by_token, latency_ms=0.0, sleep=no_sleep)
    return await Executor(gw, "paper").execute(
        opp, ExecutionContext(rel, ev.space, markets, store, settings, budget=budget))


# NO_A asks 90 @ 0.45 and 1000 @ 0.612 (a deep level whose at-limit margin is thin but positive
# under the naive bound shares * (L + fee(L))); NO_B / NO_C asks 1000 @ 0.68.
PROBE = {"A": ([(0.55, 90), (0.388, 1000)], [(0.60, 1000)]),
         "B": ([(0.32, 1000)], [(0.34, 1000)]),
         "C": ([(0.32, 1000)], [(0.34, 1000)])}


@pytest.mark.parametrize("submission", ["batch", "sequential"])
async def test_probe_limit_safe_plan_keeps_min_profit_when_paper_books_it(tmp_path, submission):
    """A probe case: the naive bound accepts 100 of each (profit at limits +0.1094), and paper
    books A-N at 100 @ 0.612 plus fee(0.5) on 123.8 shares: a guaranteed -0.1790."""
    settings, markets, rel, store, ev = world(tmp_path, submission, PROBE)
    opp = ev.evaluate(store, budget=200.0, now_mono=1000.0, now_ms=NOW_MS).opportunity
    assert opp is not None
    min_profit = settings.strategy.min_profit_usd
    assert opp.guaranteed_payout - opp.cost_at_limits >= min_profit
    out = await run_paper(settings, markets, rel, store, ev, opp, 200.0)
    assert out.status is ExecutionStatus.FILLED, out.notes
    assert out.actual_cost <= opp.cost_at_limits + 1e-9  # paper never books above the plan's bound
    assert out.guaranteed_payout - out.actual_cost >= min_profit - 1e-9


async def test_probe_sequential_with_the_walking_leg_first_is_not_aborted_mid_basket(tmp_path):
    """Same basket with A-N's deep level thinner (150), so A-N is the most fragile leg and goes
    first: after A-N was booked at its worst case, the re-check refused B-N and C-N
    ("profit -0.1791 < min_profit") and recovery ended partial at -0.2164."""
    books = dict(PROBE, A=([(0.55, 90), (0.388, 150)], [(0.60, 1000)]))
    settings, markets, rel, store, ev = world(tmp_path, "sequential", books)
    opp = ev.evaluate(store, budget=200.0, now_mono=1000.0, now_ms=NOW_MS).opportunity
    assert opp is not None
    out = await run_paper(settings, markets, rel, store, ev, opp, 200.0)
    assert out.status is ExecutionStatus.FILLED, out.notes
    assert not any("entry stopped" in n for n in out.notes)
    assert out.guaranteed_payout - out.actual_cost >= settings.strategy.min_profit_usd - 1e-9


@pytest.mark.parametrize("submission", ["batch", "sequential"])
async def test_a_cheaper_ask_before_sending_is_counted_at_its_worst_case(tmp_path, submission):
    """Between detection and sending, 1000 NO_A asks at 0.30 appear below the plan's 0.45: a
    price-improved FOK BUY of 90 @ <= 0.45 may now take 135 shares and pay their fees, leaving
    +14.1968 < min_profit 14.5. The pre-send check counts a fee-enabled BUY at that worst case
    (it only refused a guaranteed loss), so nothing is sent - paper would book +14.1968."""
    settings, markets, rel, store, ev = world(tmp_path, submission, PROBE, min_profit_usd=14.5)
    opp = ev.evaluate(store, budget=200.0, now_mono=1000.0, now_ms=NOW_MS).opportunity
    assert opp is not None and opp.guaranteed_payout - opp.cost_at_limits >= 14.5
    put_market(store, markets["A"], yes_bids=[(0.70, 1000), (0.55, 90), (0.388, 1000)], yes_asks=[(0.72, 1000)])
    out = await run_paper(settings, markets, rel, store, ev, opp, 200.0)
    assert out.fills == [] and out.status is ExecutionStatus.FAILED
    assert "worst case" in out.notes[0] and "profit +14.1968 < min_profit 14.5" in out.notes[0]


def test_ask_ladder_limit_value_counts_the_fee_of_a_price_improved_fill():
    """An order whose deepest level is L may spend shares * L from the best ask up: per share
    L + max fee over [best, L] * L / best. A one-level order keeps L + fee(L)."""
    fees = FeeSchedule(rate=RATE)
    book = BookSnapshot("T", bids=(), asks=(Level(0.45, 90), Level(0.612, 1000)))
    ladder = ask_ladder(book, fees, max_price=0.995, max_levels=15)
    units = limit_unit_values(ladder, buy=True)
    assert units[0] == pytest.approx(0.45 + fees.taker_fee_per_share(0.45))
    assert units[1] == pytest.approx(0.612 + fees.taker_fee_per_share(0.5) * 0.612 / 0.45)
    assert units[1] > ladder[1].unit_value  # the naive bound, 0.612 + fee(0.612), is too low
    assert worst_buy_cost(fees, 0.612, 100.0, 0.45) == pytest.approx(100 * units[1])


def test_fee_free_ladders_and_limit_costs_are_unchanged():
    free = FeeSchedule()
    book = BookSnapshot("T", bids=(Level(0.30, 5),), asks=(Level(0.45, 90), Level(0.612, 1000)))
    ladder = ask_ladder(book, free, max_price=0.995, max_levels=15)
    assert limit_unit_values(ladder, buy=True) == [0.45, 0.612]
    assert worst_buy_cost(free, 0.612, 100.0, 0.45) == 100 * 0.612
    assert limit_cost(Side.BUY, 0.612, 100.0, free, best_price=0.01) == 100 * 0.612
    # a hand-built ladder without limit values keeps its unit values (running max)
    assert limit_unit_values([LadderLevel(0.4, 1, 0.41), LadderLevel(0.5, 1, 0.405)], buy=True) == [0.41, 0.41]


def test_limit_cost_of_a_buy_counts_the_price_improved_fee():
    fees = FeeSchedule(rate=RATE)
    assert limit_cost(Side.BUY, 0.612, 100.0, fees) == pytest.approx(100 * (0.612 + fees.taker_fee_per_share(0.612)))
    worst = limit_cost(Side.BUY, 0.612, 100.0, fees, best_price=0.45)
    assert worst == pytest.approx(61.2 + fees.taker_fee_per_share(0.5) * 61.2 / 0.45)
    assert limit_cost(Side.SELL, 0.40, 10, fees, best_price=0.1) == pytest.approx(-10 * (0.40 - 0.04 * 0.24))
    assert math.isinf(worst_buy_cost(fees, 0.5, 10.0, 0.0))  # no lower bound on the fill price: unknown


@pytest.mark.parametrize("submission", ["batch", "sequential"])
async def test_leg_cost_bound_of_a_fee_market_buy_is_its_worst_case(tmp_path, submission):
    """The sequential re-check bounds a not-yet-sent fee-market BUY by what paper may book for
    it (its makerAmount plus the worst fee on every share it may receive), not by the walked
    book: the walked bound let the rest of a basket out whose bookings then lost money."""
    settings, markets, rel, store, ev = world(tmp_path, submission, PROBE)
    opp = ev.evaluate(store, budget=200.0, now_mono=1000.0, now_ms=NOW_MS).opportunity
    ctx = ExecutionContext(rel, ev.space, markets, store, settings, budget=200.0)
    gw = PaperGateway(store, {t: m for m in markets.values() for t in (m.yes_token_id, m.no_token_id)},
                      latency_ms=0.0, sleep=no_sleep)
    executor = Executor(gw, "paper")
    fees = FeeSchedule(rate=RATE)
    for leg in opp.legs:
        best = min(lv.price for lv in leg.levels)
        bound = executor._leg_cost_bound(leg, ctx)
        assert bound == pytest.approx(worst_buy_cost(fees, leg.limit_price, leg.shares, best))
        assert bound >= leg.expected_cost - 1e-9


# ------------------------------------------------------------------ randomised: every accepted plan books >= min_profit


def random_books(rng, names):
    """Mirrored books for each market: a few YES bid levels (NO asks = 1 - YES bids) and YES ask
    levels above them, around 'fair' probabilities whose sum is often off 1 (an arbitrage), with
    thin cheap top levels in front of deeper, dearer ones (where an order's limit price matters)."""
    fair = rng.dirichlet(np.ones(len(names))) * float(rng.uniform(0.92, 1.12))
    books = {}
    for name, p in zip(names, fair, strict=True):
        bid = min(0.95, max(0.03, float(p) + float(rng.uniform(-0.03, 0.03))))
        ask = min(0.98, bid + float(rng.choice([0.005, 0.01, 0.03])))
        sides = []
        for start, sign in ((bid, -1), (ask, 1)):
            levels, price = [], start
            for _ in range(int(rng.integers(1, 4))):
                if not 0.01 < price < 0.99:
                    break
                levels.append((round(price, 3), float(rng.choice([6, 20, 90, 150, 1000]))))
                price += sign * float(rng.choice([0.005, 0.01, 0.02, 0.05, 0.15]))
            sides.append(levels)
        books[name] = (sides[0], sides[1])
    return books


@pytest.mark.parametrize("seed", range(200))
async def test_every_accepted_fee_market_plan_books_at_least_min_profit(tmp_path, seed):
    rng = np.random.default_rng(seed)
    exactly_one = bool(seed % 2)
    names = ["A", "B", "C"] if seed % 3 else ["A", "B", "C", "D"]
    constraint = f"{'exactly_one' if exactly_one else 'at_most_one'}({', '.join(names)})"
    books = random_books(rng, names)
    rate = float(rng.choice([0.02, 0.04, 0.07, 0.1]))
    exponent = float(rng.choice([1.0, 1.0, 2.0, 0.5]))
    budget = float(rng.choice([30.0, 200.0, 1000.0]))
    min_profit = float(rng.choice([0.02, 0.1, 0.5]))
    for submission in ("batch", "sequential"):
        settings, markets, rel, store, ev = world(tmp_path, submission, books, constraint=constraint, rate=rate,
                                                  exponent=exponent, min_profit_usd=min_profit)
        opp = ev.evaluate(store, budget=budget, now_mono=1000.0, now_ms=NOW_MS).opportunity
        if opp is None:
            return
        assert opp.guaranteed_payout - opp.cost_at_limits >= min_profit - 1e-9
        out = await run_paper(settings, markets, rel, store, ev, opp, budget)
        result = out.guaranteed_payout - out.actual_cost
        assert out.status is ExecutionStatus.FILLED, (submission, out.notes)
        assert out.actual_cost <= opp.cost_at_limits + 1e-9, (submission, out.actual_cost, opp.cost_at_limits)
        assert result >= min_profit - 1e-9, (submission, result, out.notes)
