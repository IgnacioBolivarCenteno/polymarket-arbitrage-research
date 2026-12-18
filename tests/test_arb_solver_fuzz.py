"""Randomised cross-checks of the solver against brute force on small books.

Every plan the solver returns must keep its threshold when each leg fills entirely at its limit
price, fit the budget at those prices, respect minimum sizes / notional, never trade mirrored
liquidity twice, and be at least as good as the best plan in whole shares (brute force).
"""

import itertools

import numpy as np
import pytest

from apab.arb.solver import LadderLevel, TokenInput, find_entry, limit_unit_values, optimize, walk_ladder
from apab.logic.states import enumerate_states
from apab.models import Outcome

Y, N = Outcome.YES, Outcome.NO
TIME_LIMIT = 10.0  # generous: these tests check optimality, not speed
GAP = 1e-3  # the solver's relative optimality gap


def ladder(rng, n_levels, *, ascending, fee):
    """Up to ``n_levels`` levels with whole sizes; unit values incl. a fee of fee*p*(1-p).
    Gaps between levels are often wide: a thin cheap level in front of an expensive one is
    where an order's limit price matters most."""
    out = []
    p = round(float(rng.uniform(0.05, 0.9)), 2)
    for _ in range(n_levels):
        if not 0.01 <= p <= 0.99:
            break
        f = fee * p * (1 - p)
        out.append(LadderLevel(p, float(rng.integers(1, 4)), p + f if ascending else p - f))
        p = round(p + (0.05 if ascending else -0.05) * float(rng.integers(1, 8)), 2)
    return tuple(out)


def walk(levels, shares, *, buy):
    """(book value, value at the limit, notional) of ``shares`` taken best-first."""
    if shares == 0:
        return 0.0, 0.0, 0.0
    value, _, taken = walk_ladder(levels, shares)
    limit_unit = limit_unit_values(levels, buy=buy)[len(taken) - 1]
    return value, shares * limit_unit, sum(lv.price * lv.size for lv in taken)


def check_invariants(plan, tokens, space, *, budget, threshold, holdings):
    assert plan.worst_case_value_at_limits - plan.baseline_value >= threshold - 1e-9
    assert plan.improvement >= threshold - 1e-9
    assert plan.cost_at_limits <= budget + 1e-6
    sides = set()
    for leg in plan.legs:
        tok = leg.token
        buy = leg.side == "BUY"
        levels = [lv for lv in (tok.asks if buy else tok.bids) if lv.size > 1e-9]
        assert leg.shares == pytest.approx(round(leg.shares, 2), abs=1e-9)  # whole size steps
        assert leg.shares >= tok.min_order_size - 1e-9
        value, at_limit, notional = walk(levels, leg.shares, buy=buy)
        assert leg.value == pytest.approx(value)
        assert leg.worst_value == pytest.approx(at_limit)
        assert leg.limit_price == pytest.approx(leg.levels[-1].price)
        if buy:
            assert notional >= tok.min_buy_notional - 1e-9
        else:
            assert leg.shares <= holdings.get(tok.token_id, 0.0) + 1e-9
        sides.add((tok.alias, tok.outcome, leg.side))
    for alias, outcome, side in sides:  # mirrored liquidity is never used twice
        other = "BUY" if side == "SELL" else "SELL"
        assert (alias, outcome, other) not in sides
        if side == "SELL":
            assert (alias, outcome.other, "BUY") not in sides
    pay = np.column_stack([space.payoff_vector(t.alias, t.outcome) for t in tokens])
    final = np.array([plan.final_holdings.get(t.token_id, 0.0) for t in tokens])
    assert plan.worst_case_payout == pytest.approx(float((pay @ final).min()))


SPACES = [
    (["A", "B", "C"], ["exactly_one(A, B, C)"]),
    (["A", "B", "C"], ["at_most_one(A, B, C)"]),
    (["A", "B"], ["A -> B"]),
]


@pytest.mark.parametrize("seed", range(60))
def test_entry_against_brute_force(seed):
    rng = np.random.default_rng(seed)
    aliases, constraints = SPACES[seed % len(SPACES)]
    space = enumerate_states(aliases, constraints)
    fee = 0.05 if seed % 2 else 0.0
    tokens = []
    for alias in aliases:
        for outcome in (Y, N):
            if rng.random() < 0.6:
                tokens.append(TokenInput(
                    f"{alias}-{outcome}", alias, outcome, asks=ladder(rng, 2, ascending=True, fee=fee),
                    min_order_size=float(rng.choice([0, 2])), min_buy_notional=float(rng.choice([0, 0.5])),
                ))
    tokens = tokens[:4]
    if not tokens:
        return
    budget = float(rng.choice([2.0, 4.0, 100.0]))
    min_profit = float(rng.choice([1e-6, 0.05, 0.3]))
    plan = find_entry(space, tokens, budget, time_limit_s=TIME_LIMIT, min_profit=min_profit)
    if plan is not None:
        check_invariants(plan, tokens, space, budget=budget, threshold=min_profit, holdings={})

    pay = np.column_stack([space.payoff_vector(t.alias, t.outcome) for t in tokens])
    best = None
    ranges = [range(int(sum(lv.size for lv in t.asks)) + 1) for t in tokens]
    for qs in itertools.product(*ranges):
        cost = at_limits = 0.0
        ok = True
        for t, q in zip(tokens, qs, strict=True):
            if 0 < q < t.min_order_size:
                ok = False
                break
            value, limit_value, notional = walk(list(t.asks), q, buy=True)
            if q and notional < t.min_buy_notional - 1e-9:
                ok = False
                break
            cost += value
            at_limits += limit_value
        if not ok or not any(qs) or at_limits > budget + 1e-9:
            continue
        payout = float((pay @ np.array(qs, dtype=float)).min())
        if payout - at_limits < min_profit:
            continue
        best = max(best or -np.inf, payout - cost)
    if best is not None:
        assert plan is not None, f"brute force found {best}"
        assert plan.improvement >= best - GAP * abs(best) - 1e-6


@pytest.mark.parametrize("seed", range(30))
def test_recovery_against_brute_force(seed):
    rng = np.random.default_rng(1000 + seed)
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    fee = 0.05 if seed % 2 else 0.0
    tokens = [
        TokenInput("A-Y", "A", Y, asks=ladder(rng, 2, ascending=True, fee=fee),
                   bids=ladder(rng, 2, ascending=False, fee=fee), min_order_size=float(rng.choice([0, 2]))),
        TokenInput("A-N", "A", N, asks=ladder(rng, 2, ascending=True, fee=fee),
                   bids=ladder(rng, 2, ascending=False, fee=fee), min_order_size=float(rng.choice([0, 2]))),
        TokenInput("B-Y", "B", Y, asks=ladder(rng, 2, ascending=True, fee=fee),
                   bids=ladder(rng, 2, ascending=False, fee=fee), min_order_size=float(rng.choice([0, 2]))),
    ]
    holdings = {t.token_id: float(rng.choice([0, 3])) for t in tokens}
    budget = float(rng.choice([1.0, 100.0]))
    threshold = float(rng.choice([1e-4, 0.2]))
    plan = optimize(space, tokens, holdings, budget=budget, allow_buys=True, allow_sells=True,
                    time_limit_s=TIME_LIMIT, min_improvement=threshold)
    if plan is not None:
        check_invariants(plan, tokens, space, budget=budget, threshold=threshold, holdings=holdings)

    pay = np.column_stack([space.payoff_vector(t.alias, t.outcome) for t in tokens])
    hold = np.array([holdings[t.token_id] for t in tokens])
    baseline = float((pay @ hold).min())
    choices = []
    for t in tokens:  # per token: shares bought (+) or sold (-), never both
        buys = range(1, int(sum(lv.size for lv in t.asks)) + 1)
        sells = range(1, int(min(holdings[t.token_id], sum(lv.size for lv in t.bids))) + 1)
        choices.append([0] + [q for q in buys] + [-q for q in sells])
    best = None
    for qs in itertools.product(*choices):
        if not any(qs):
            continue
        if (qs[0] < 0 < qs[1]) or (qs[1] < 0 < qs[0]):  # sell one outcome of A, buy the other
            continue
        value = at_limits = spend = 0.0
        ok = True
        for t, q in zip(tokens, qs, strict=True):
            if 0 < abs(q) < t.min_order_size:
                ok = False
                break
            v, lim, _ = walk(list(t.asks if q > 0 else t.bids), abs(q), buy=q > 0)
            value += -v if q > 0 else v
            at_limits += -lim if q > 0 else lim
            spend += lim if q > 0 else 0.0
        if not ok or spend > budget + 1e-9:
            continue
        payout = float((pay @ (hold + np.array(qs, dtype=float))).min())
        if payout + at_limits - baseline < threshold:
            continue
        best = max(best or -np.inf, payout + value - baseline)
    if best is not None:
        assert plan is not None, f"brute force found {best}"
        assert plan.improvement >= best - GAP * abs(best + baseline) - 1e-6
