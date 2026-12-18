import itertools

import numpy as np
import pytest

from apab.arb.solver import (
    LadderLevel,
    TokenInput,
    evaluate_holdings,
    find_entry,
    optimize,
    void_stress,
    walk_ladder,
)
from apab.logic.states import enumerate_states
from apab.models import Outcome

Y, N = Outcome.YES, Outcome.NO


def lv(price, size, fee=0.0):
    return LadderLevel(price=price, size=size, unit_value=price + fee)


def tok(alias, outcome, asks=(), bids=(), min_size=0.0, cap=None):
    return TokenInput(
        token_id=f"{alias}:{outcome}", alias=alias, outcome=outcome,
        asks=tuple(asks), bids=tuple(bids), min_order_size=min_size, max_buy_shares=cap,
    )


def legs_by_token(plan):
    return {leg.token.token_id: leg for leg in plan.legs}


# ----------------------------------------------------------------------------- entry


def test_yes_basket_partition_arbitrage():
    space = enumerate_states(["A", "B", "C"], ["exactly_one(A, B, C)"])
    tokens = [tok("A", Y, [lv(0.30, 100)]), tok("B", Y, [lv(0.30, 100)]), tok("C", Y, [lv(0.35, 100)])]
    plan = find_entry(space, tokens, budget=1000)
    assert plan is not None
    for leg in plan.legs:
        assert leg.shares == pytest.approx(100)
    assert plan.cost == pytest.approx(95.0)
    assert plan.worst_case_payout == pytest.approx(100.0)
    assert plan.worst_case_value == pytest.approx(5.0)


def test_yes_basket_not_safe_when_outcome_list_may_be_incomplete():
    # at_most_one: "none of the listed outcomes" is a possible world -> the YES basket can pay 0.
    space = enumerate_states(["A", "B", "C"], ["at_most_one(A, B, C)"])
    tokens = [tok("A", Y, [lv(0.30, 100)]), tok("B", Y, [lv(0.30, 100)]), tok("C", Y, [lv(0.35, 100)])]
    assert find_entry(space, tokens, budget=1000) is None


def test_no_basket_partition_arbitrage_even_if_list_incomplete():
    # NO on every listed outcome pays >= n-1 whether or not an unlisted outcome wins.
    space = enumerate_states(["A", "B", "C"], ["at_most_one(A, B, C)"])
    tokens = [tok("A", N, [lv(0.60, 50)]), tok("B", N, [lv(0.60, 50)]), tok("C", N, [lv(0.70, 50)])]
    plan = find_entry(space, tokens, budget=1000)
    assert plan is not None
    assert plan.cost == pytest.approx(95.0)
    assert plan.worst_case_payout == pytest.approx(100.0)  # 2 per set x 50 sets
    assert plan.worst_case_value == pytest.approx(5.0)


def test_only_profitable_depth_is_taken():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [
        tok("A", Y, [lv(0.40, 10), lv(0.55, 100)]),
        tok("B", Y, [lv(0.50, 100)]),
    ]
    plan = find_entry(space, tokens, budget=1000)
    legs = legs_by_token(plan)
    # level 2 of A (0.55) + B (0.50) costs 1.05 > 1: only the first 10 sets are profitable
    assert legs["A:YES"].shares == pytest.approx(10)
    assert legs["B:YES"].shares == pytest.approx(10)
    assert legs["A:YES"].limit_price == pytest.approx(0.40)
    assert plan.worst_case_value == pytest.approx(1.0)


def test_budget_binds():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [tok("A", Y, [lv(0.40, 1000)]), tok("B", Y, [lv(0.50, 1000)])]
    plan = find_entry(space, tokens, budget=9.0)
    assert plan.cost <= 9.0 + 1e-9
    assert plan.legs[0].shares == pytest.approx(10.0)
    assert plan.worst_case_value == pytest.approx(1.0)


def test_minimum_order_size_blocks_shallow_leg():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [tok("A", Y, [lv(0.40, 3)], min_size=5), tok("B", Y, [lv(0.50, 100)], min_size=5)]
    assert find_entry(space, tokens, budget=100) is None
    tokens = [tok("A", Y, [lv(0.40, 6)], min_size=5), tok("B", Y, [lv(0.50, 100)], min_size=5)]
    plan = find_entry(space, tokens, budget=100)
    assert all(leg.shares >= 5 for leg in plan.legs)


def test_fees_can_kill_an_arbitrage():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [tok("A", Y, [lv(0.48, 100, fee=0.02)]), tok("B", Y, [lv(0.49, 100, fee=0.02)])]
    assert find_entry(space, tokens, budget=1000) is None


def test_implication_arbitrage():
    # A -> B, but A trades above B: buy YES B at 0.50 and NO A at 0.45 (A bid 0.55)
    space = enumerate_states(["A", "B"], ["A -> B"])
    tokens = [tok("A", N, [lv(0.45, 20)]), tok("B", Y, [lv(0.50, 20)]), tok("A", Y, [lv(0.56, 20)]), tok("B", N, [lv(0.51, 20)])]
    tokens[2].token_id = "A:YES"
    plan = find_entry(space, tokens, budget=100)
    legs = legs_by_token(plan)
    assert set(legs) == {"A:NO", "B:YES"}
    assert plan.worst_case_payout == pytest.approx(20.0)
    assert plan.best_case_payout == pytest.approx(40.0)
    assert plan.worst_case_value == pytest.approx(1.0)


def test_party_vs_candidates():
    aliases = ["T", "V", "H", "O", "REP"]
    space = enumerate_states(aliases, ["exactly_one(T, V, H, O)", "REP <-> (T or V)"])
    tokens = [tok("T", Y, [lv(0.30, 50)]), tok("V", Y, [lv(0.10, 50)]), tok("REP", N, [lv(0.55, 50)])]
    plan = find_entry(space, tokens, budget=100)
    assert plan.cost == pytest.approx(47.5)
    assert plan.worst_case_payout == pytest.approx(50.0)


def test_rounding_to_size_step():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [tok("A", Y, [lv(0.40, 33.33333)]), tok("B", Y, [lv(0.50, 100)])]
    plan = find_entry(space, tokens, budget=1000)
    for leg in plan.legs:
        assert leg.shares == pytest.approx(33.33)


def test_max_buy_shares_cap():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [tok("A", Y, [lv(0.40, 100), lv(0.41, 100)], cap=50), tok("B", Y, [lv(0.50, 1000)])]
    plan = find_entry(space, tokens, budget=1000)
    assert legs_by_token(plan)["A:YES"].shares == pytest.approx(50)


# ----------------------------------------------------------------------------- recovery / exit


def test_recovery_completes_basket_when_cheap():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [tok("A", Y, bids=[lv(0.40, 100)]), tok("B", Y, asks=[lv(0.58, 100)])]
    plan = optimize(space, tokens, holdings={"A:YES": 10}, budget=100, allow_buys=True, allow_sells=True)
    legs = legs_by_token(plan)
    assert set(legs) == {"B:YES"} and legs["B:YES"].side == "BUY"
    assert plan.worst_case_payout == pytest.approx(10.0)


def test_recovery_unwinds_when_completion_too_expensive():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [tok("A", Y, bids=[lv(0.40, 100)]), tok("B", Y, asks=[lv(0.65, 100)])]
    plan = optimize(space, tokens, holdings={"A:YES": 10}, budget=100, allow_buys=True, allow_sells=True)
    legs = legs_by_token(plan)
    # completing: worst 10 - 6.5 = 3.5 ; unwinding: 4.0 -> unwind wins
    assert legs["A:YES"].side == "SELL" and "B:YES" not in legs
    assert plan.worst_case_value == pytest.approx(4.0)


def test_exit_when_prices_correct_and_hold_otherwise():
    space = enumerate_states(["A", "B", "C"], ["exactly_one(A, B, C)"])
    hold = {"A:YES": 10, "B:YES": 10, "C:YES": 10}
    rich = [tok(a, Y, bids=[lv(p, 100)]) for a, p in (("A", 0.35), ("B", 0.35), ("C", 0.34))]
    plan = optimize(space, rich, holdings=hold, allow_buys=False, allow_sells=True)
    assert plan is not None and len(plan.sells) == 3
    assert plan.worst_case_value == pytest.approx(10.4)
    poor = [tok(a, Y, bids=[lv(p, 100)]) for a, p in (("A", 0.33), ("B", 0.33), ("C", 0.33))]
    assert optimize(space, poor, holdings=hold, allow_buys=False, allow_sells=True) is None


# ----------------------------------------------------------------------------- helpers & cross-checks


def test_walk_ladder():
    value, worst, taken = walk_ladder([lv(0.4, 5), lv(0.5, 5)], 7)
    assert value == pytest.approx(2 + 1.0) and worst == 0.5 and [t.size for t in taken] == [5, 2]
    with pytest.raises(ValueError):
        walk_ladder([lv(0.4, 5)], 6)


def test_void_stress():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [tok("A", Y), tok("B", Y)]
    assert evaluate_holdings(space, tokens, {"A:YES": 10, "B:YES": 10}).tolist() == [10, 10]
    # If A "wins" but resolves 50-50 instead, the full basket only pays 0.5 per set.
    assert void_stress(space, tokens, {"A:YES": 10, "B:YES": 10}) == pytest.approx(5.0)
    assert void_stress(space, tokens, {"A:YES": 10}) == pytest.approx(0.0)


def test_entry_matches_brute_force_on_small_grids():
    """Single-level books: compare the MILP with brute force over integer basket counts."""
    rng = np.random.default_rng(7)
    space = enumerate_states(["A", "B", "C"], ["at_most_one(A, B, C)", "C -> B or A"])
    for _ in range(30):
        tokens = []
        for alias, outcome in itertools.product("ABC", (Y, N)):
            p = round(float(rng.uniform(0.05, 0.95)), 2)
            tokens.append(tok(alias, outcome, [lv(p, 3)]))
        plan = find_entry(space, tokens, budget=1e9)
        got = plan.worst_case_value if plan else 0.0
        best = 0.0
        pay = np.column_stack([space.payoff_vector(t.alias, t.outcome) for t in tokens])
        price = np.array([t.asks[0].price for t in tokens])
        for q in itertools.product(range(4), repeat=len(tokens)):
            qa = np.array(q, dtype=float)
            best = max(best, float((pay @ qa).min() - price @ qa))
        assert got == pytest.approx(best, abs=1e-6)


def test_minimum_buy_notional():
    # Cheap YES legs need >= $1 notional each: 5 shares at 0.05 is not enough.
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    a = tok("A", Y, [lv(0.05, 100)], min_size=5)
    b = tok("B", Y, [lv(0.90, 100)], min_size=5)
    a.min_buy_notional = b.min_buy_notional = 1.0
    plan = find_entry(space, [a, b], budget=4.0)  # 20 sets would cost 19 > budget
    assert plan is None
    plan = find_entry(space, [a, b], budget=100.0)
    legs = legs_by_token(plan)
    assert legs["A:YES"].shares * 0.05 >= 1.0 - 1e-9
    assert legs["A:YES"].shares == pytest.approx(legs["B:YES"].shares)


# ----------------------------------------------------------------------------- limit safety
# Each leg is ONE limit order priced at the deepest level it walks (FOK BUY / FAK SELL), so it
# may fill every share at that limit - e.g. after a competitor takes the cheap levels first.


def test_lim2_no_plan_that_loses_money_if_legs_fill_at_their_limits():
    """A's cheap level (0.30 x 3) is smaller than the
    5-share minimum, so A's FOK has to be limited at 0.80. Walking the books, 5 A (2.50) + 5 B
    (2.00) cost 4.50 for a guaranteed 5.00 - but once the 0.30 level is gone both FOKs may fill
    at their limits: 6.00 for 5.00. No basket is safe here."""
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    a = tok("A", Y, [lv(0.30, 3), lv(0.80, 40)], min_size=5)
    b = tok("B", Y, [lv(0.40, 100)], min_size=5)
    a.min_buy_notional = b.min_buy_notional = 1.0
    assert find_entry(space, [a, b], budget=1000) is None
    # the same books with a 3-share minimum and no notional floor: the safe basket stays on
    # A's cheap level
    a.min_order_size = b.min_order_size = 3
    a.min_buy_notional = b.min_buy_notional = 0.0
    plan = find_entry(space, [a, b], budget=1000)
    assert legs_by_token(plan)["A:YES"].limit_price == pytest.approx(0.30)
    assert plan.cost_at_limits == pytest.approx(plan.cost) == pytest.approx(3 * 0.30 + 3 * 0.40)


def test_entry_keeps_min_profit_when_every_leg_fills_at_its_limit():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [tok("A", Y, [lv(0.30, 10), lv(0.69, 100)]), tok("B", Y, [lv(0.30, 1000)])]
    # Walking the books 110 sets earn 10 * 0.40 + 100 * 0.01 = 5.00, but if all 110 A shares fill
    # at the 0.69 limit the basket only guarantees 110 * 0.01 = 1.10 < the required 2.00.
    plan = find_entry(space, tokens, budget=1000, min_profit=2.0)
    legs = legs_by_token(plan)
    assert legs["A:YES"].shares == pytest.approx(10) and legs["A:YES"].limit_price == pytest.approx(0.30)
    assert plan.worst_case_value == pytest.approx(4.0)
    assert plan.worst_case_value_at_limits == pytest.approx(4.0)
    # when 1.10 at the limits is enough, the deeper (break-even) level is worth taking
    plan = find_entry(space, tokens, budget=1000, min_profit=1.0)
    assert legs_by_token(plan)["A:YES"].shares == pytest.approx(110)
    assert plan.worst_case_value == pytest.approx(5.0)
    assert plan.worst_case_value_at_limits == pytest.approx(1.1)


def test_leg_worst_value_is_every_share_at_the_limit_incl_fees():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [tok("A", Y, [lv(0.30, 4, fee=0.01), lv(0.40, 10, fee=0.012)]), tok("B", Y, [lv(0.40, 100, fee=0.012)])]
    plan = find_entry(space, tokens, budget=1000)
    a, b = legs_by_token(plan)["A:YES"], legs_by_token(plan)["B:YES"]
    assert a.shares == pytest.approx(14) and a.limit_price == pytest.approx(0.40)
    assert a.value == pytest.approx(4 * 0.31 + 10 * 0.412)
    assert a.worst_value == pytest.approx(14 * 0.412)
    assert b.worst_value == pytest.approx(b.value) == pytest.approx(14 * 0.412)
    assert plan.cost_at_limits == pytest.approx(a.worst_value + b.worst_value)
    assert plan.proceeds_at_limits == 0.0
    assert plan.worst_case_value_at_limits == pytest.approx(14 - 2 * 14 * 0.412)


def test_sell_worst_value_is_every_share_at_the_limit_net_of_fees():
    space = enumerate_states(["A", "B", "C"], ["exactly_one(A, B, C)"])
    hold = {"A:YES": 10, "B:YES": 10, "C:YES": 10}
    bids = {"A": [lv(0.40, 4, fee=-0.01), lv(0.36, 20, fee=-0.012)], "B": [lv(0.35, 100)], "C": [lv(0.34, 100)]}
    tokens = [tok(a, Y, bids=b) for a, b in bids.items()]
    plan = optimize(space, tokens, holdings=hold, allow_buys=False, allow_sells=True)
    a = legs_by_token(plan)["A:YES"]
    assert a.side == "SELL" and a.shares == pytest.approx(10) and a.limit_price == pytest.approx(0.36)
    assert a.value == pytest.approx(4 * 0.39 + 6 * 0.348)
    assert a.worst_value == pytest.approx(10 * 0.348)
    assert plan.proceeds_at_limits == pytest.approx(10 * 0.348 + 10 * 0.35 + 10 * 0.34)
    assert plan.worst_case_value_at_limits == pytest.approx(plan.proceeds_at_limits)


def test_budget_holds_at_limit_prices():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [tok("A", Y, [lv(0.10, 4), lv(0.40, 100)]), tok("B", Y, [lv(0.50, 100)])]
    # Walking the books, 6.88 sets cost 5.00 - but at the limits (0.40 + 0.50) they cost 6.19.
    plan = find_entry(space, tokens, budget=5.0)
    assert sum(leg.shares * leg.limit_price for leg in plan.buys) <= 5.0 + 1e-9
    assert plan.cost_at_limits <= 5.0 + 1e-9
    assert legs_by_token(plan)["A:YES"].shares == pytest.approx(5.55)
    assert plan.cost == pytest.approx(4 * 0.10 + 1.55 * 0.40 + 5.55 * 0.50)


def test_min_notional_survives_rounding_to_the_size_step():
    # B and C limit the basket to 5 sets, but A's BUY needs 1 USDC at 0.14 = 7.142857 shares.
    # Rounded down that is 7.14 shares = 0.9996 USDC (rejected); the plan must buy 7.15.
    space = enumerate_states(["A", "B", "C"], ["exactly_one(A, B, C)"])
    a = tok("A", Y, [lv(0.14, 100)], min_size=5)
    b = tok("B", Y, [lv(0.30, 5.0)], min_size=5)
    c = tok("C", Y, [lv(0.30, 5.0)], min_size=5)
    a.min_buy_notional = b.min_buy_notional = c.min_buy_notional = 1.0
    plan = find_entry(space, [a, b, c], budget=100)
    leg = legs_by_token(plan)["A:YES"]
    assert leg.shares == pytest.approx(7.15)
    assert sum(lvl.price * lvl.size for lvl in leg.levels) >= 1.0


# ----------------------------------------------------------------------------- ratio constraints


def roi_book():
    """ROI dilution: 20 sets at 0.90, then thousands at 0.995."""
    return [
        tok("A", Y, [lv(0.40, 20), lv(0.49, 2000)], min_size=5),
        tok("B", Y, [lv(0.50, 20), lv(0.505, 2000)], min_size=5),
    ]


def test_ratio_constraints_keep_the_high_roi_part_of_the_book():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    plan = find_entry(space, roi_book(), budget=100)
    profit = plan.worst_case_payout - plan.cost
    assert profit / plan.cost < 0.03  # the most profitable plan is diluted by the 0.995 sets
    plan = find_entry(space, roi_book(), budget=100, min_roi=0.05)
    profit = plan.worst_case_payout - plan.cost
    assert profit / plan.cost >= 0.05
    assert profit >= 2.0  # at least the 20 cheap sets, plus as many 0.995 sets as 5% ROI allows
    assert legs_by_token(plan)["A:YES"].shares == pytest.approx(44.58, abs=0.02)
    plan = find_entry(space, roi_book(), budget=100, min_edge=0.05)
    profit = plan.worst_case_payout - plan.cost
    assert profit / plan.worst_case_payout >= 0.05
    assert legs_by_token(plan)["A:YES"].shares == pytest.approx(42.22, abs=0.02)
    assert find_entry(space, roi_book(), budget=100, min_roi=0.12) is None


def test_ratio_constraints_are_for_entry_only():
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    tokens = [tok("A", Y, bids=[lv(0.40, 100)]), tok("B", Y, asks=[lv(0.58, 100)])]
    with pytest.raises(ValueError):
        optimize(space, tokens, holdings={"A:YES": 10}, budget=100, allow_sells=True, min_roi=0.01)


# ----------------------------------------------------------------------------- mirrored liquidity


def test_dbl_recovery_does_not_take_the_same_resting_orders_twice():
    """The only A liquidity is resting BUY YES_A
    orders 5 @ 0.50 and 5 @ 0.30, i.e. YES_A bids 0.50/0.30 and - the same orders - NO_A asks
    0.50/0.70. Selling 5 YES @ 0.50 AND buying 5 NO @ 0.50 would use the 0.50 order twice."""
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    ya = TokenInput("ya", "A", Y, asks=(), bids=(lv(0.50, 5), lv(0.30, 5)), min_order_size=5)
    na = TokenInput("na", "A", N, asks=(lv(0.50, 5), lv(0.70, 5)), bids=(), min_order_size=5)
    yb, nb = TokenInput("yb", "B", Y), TokenInput("nb", "B", N)
    plan = optimize(space, [ya, na, yb, nb], {"ya": 10}, budget=100, allow_buys=True, allow_sells=True)
    sides = {(leg.token.token_id, leg.side) for leg in plan.legs}
    assert not {("ya", "SELL"), ("na", "BUY")} <= sides
    assert plan.worst_case_value == pytest.approx(4.0)  # what the real book can deliver


def test_recovery_never_buys_and_sells_the_same_token():
    # A complete basket and a crossed (stale) YES_A book: selling the 10 held shares at 0.55 and
    # buying them back at 0.50 "earns" a spread the exchange would never leave resting.
    space = enumerate_states(["A", "B"], ["exactly_one(A, B)"])
    a = tok("A", Y, asks=[lv(0.50, 10)], bids=[lv(0.55, 20)])
    hold = {"A:YES": 10, "B:YES": 10}
    plan = optimize(space, [a, tok("B", Y)], holdings=hold, budget=100, allow_buys=True, allow_sells=True)
    assert plan is None  # holding the basket (worth 10 in every world) is all there is
