"""The legging risk of a dominating held exit.

While a member resolves without a final outcome on Gamma, an early exit is held, except one that
beats holding in EVERY world (any world may be the real one). That guarantee covers the whole
plan; its sells go out one by one and stop at the first under-fill, so a plan whose first leg
filled and whose second did not could end worse than holding in the very world the hold
protects, and the dominating recovery cannot repair it. Such an escape (and such a recovery
plan) goes out only while every prefix of its send order, filled at its limit prices with the
later legs filling nothing, leaves what is held at most ``risk.max_unwind_loss_usd`` worse than
holding in every world.
"""

from __future__ import annotations

from dataclasses import replace

import pytest
from test_positions import FakeGamma, gamma_market
from test_round4_m5 import Env, still_open, u12_scenario

from apab.arb.solver import LadderLevel, TokenInput, optimize
from apab.execution.base import ExecutionContext, Executor, _payout_by_world, _Run, legging_loss
from apab.logic.states import enumerate_states
from apab.models import Outcome


def disputed(cid):
    return gamma_market(cid, ("0", "1"), umaResolutionStatus="disputed")


def per_world(cash, holdings):
    """Value of ``holdings`` + ``cash`` in the worlds A, B, C of exactly_one(A, B, C)."""
    return {w: cash + holdings.get(f"{w}-Y", 0.0) for w in "ABC"}


def cash_of(fills):
    return sum((f.price * f.shares - f.fee) if f.side.value == "SELL" else -(f.price * f.shares + f.fee)
               for f in fills if f is not None)


async def test_a_dominating_held_exit_that_could_end_worse_than_holding_is_not_sent(tmp_path):
    """The verifier's probe: the position holds YES_A 50 + YES_B 50, C is 'disputed' (held). Bids
    of 0.60 x 100 on A and B: selling both for 60 beats the 50 the pair pays in worlds A and B.
    Sent leg by leg, A sold 50 @ 0.60, then B's bids shrank to 10 and B sold only 10: YES_B 40
    + 36 cash - 36 in world A where holding paid 50 (the world the hold protects if C resolved NO
    unseen). Selling either leg first could lose 50 x (1 - 0.60) = 20 there: not sent."""
    env = Env(tmp_path)
    stuck = FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": disputed("C")})
    pid, _ = await u12_scenario(env, stuck)
    await env.pm.learn_resolutions(stuck)
    env.book("A", bids=[(0.60, 100)], asks=[(0.65, 100)])
    env.book("B", bids=[(0.60, 100)], asks=[(0.65, 100)])
    fills = []
    sell, buy = env.gw.sell_fak, env.gw.buy_fok

    async def shrinking_sell(token_id, limit_price, shares, **kw):
        if len(fills) == 1:  # the second exit leg: its bids mostly vanished meanwhile
            env.book(token_id[0], bids=[(0.60, 10)], asks=[(0.65, 100)])
        fills.append(await sell(token_id, limit_price, shares, **kw))
        return fills[-1]

    async def recording_buy(token_id, limit_price, shares, **kw):
        fills.append(await buy(token_id, limit_price, shares, **kw))
        return fills[-1]

    env.gw.sell_fak, env.gw.buy_fok = shrinking_sell, recording_buy
    msgs = await env.review()
    pos = env.db.get_position(pid)
    held = {t: s for t, s in (pos.holdings or {}).items() if s > 1e-9}
    before, after = per_world(0.0, {"A-Y": 50.0, "B-Y": 50.0}), per_world(cash_of(fills), held)
    assert env.orders == [] and fills == [], (env.orders, msgs)
    assert all(after[w] >= before[w] - 1e-9 for w in "ABC"), (before, after)
    assert len(msgs) == 1 and "early exit held" in msgs[0]
    assert "beats holding in every world" in msgs[0] and "was not sent" in msgs[0]
    assert "20.0000 worse than holding" in msgs[0] and "max_unwind_loss_usd 0.5" in msgs[0]
    # reported once per hold, like the hold itself
    assert await env.review() == [] and env.orders == []


async def test_the_escape_goes_out_when_its_legging_loss_is_within_max_unwind_loss(tmp_path):
    """Same position and bids with max_unwind_loss_usd 20: selling either leg first loses at most
    20 in a world, so the dominating exit goes out (and fills in full here)."""
    env = Env(tmp_path)
    env.settings.risk.max_unwind_loss_usd = 20.0
    stuck = FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": disputed("C")})
    pid, _ = await u12_scenario(env, stuck)
    await env.pm.learn_resolutions(stuck)
    env.book("A", bids=[(0.60, 100)], asks=[(0.65, 100)])
    env.book("B", bids=[(0.60, 100)], asks=[(0.65, 100)])
    msgs = await env.review()
    assert sorted(env.orders) == [("SELL", "A-Y", 0.60, 50.0), ("SELL", "B-Y", 0.60, 50.0)]
    assert env.db.get_position(pid).exit_value == pytest.approx(60.0)
    assert "beats holding in every world" in msgs[-1]


def u12_tokens(bid_a, size_a, bid_b, size_b):
    return [TokenInput("A-Y", "A", Outcome.YES, "A", bids=(LadderLevel(bid_a, size_a, bid_a),), min_order_size=5.0),
            TokenInput("B-Y", "B", Outcome.YES, "B", bids=(LadderLevel(bid_b, size_b, bid_b),), min_order_size=5.0),
            TokenInput("C-Y", "C", Outcome.YES, "C")]


@pytest.mark.parametrize(("bid_a", "size_a", "bid_b", "size_b", "loss"), [
    (0.99, 100.0, 0.99, 100.0, 0.5),  # the existing escape: 0.5 in the first leg's world - still goes out
    (0.60, 100.0, 0.60, 100.0, 20.0),  # the probe
    (0.70, 100.0, 0.60, 60.0, 20.0),  # B (less depth left) goes first: 50 x 0.40 in world B, not A's 15
    (0.70, 60.0, 0.60, 100.0, 15.0),  # A goes first: 50 x 0.30 in world A
])
def test_legging_loss_bounds_every_prefix_of_the_send_order(tmp_path, bid_a, size_a, bid_b, size_b, loss):
    env = Env(tmp_path)
    space = enumerate_states(["A", "B", "C"], ["exactly_one(A, B, C)"])
    holdings = {"A-Y": 50.0, "B-Y": 50.0}
    plan = optimize(space, u12_tokens(bid_a, size_a, bid_b, size_b), holdings, allow_buys=False, allow_sells=True,
                    min_improvement=0.02, dominate=True)
    assert plan is not None and sorted(leg.token.token_id for leg in plan.sells) == ["A-Y", "B-Y"]
    ctx = ExecutionContext(env.rel, space, env.markets, env.store, env.settings, budget=0.0, dominate=True)
    assert legging_loss(ctx, plan, holdings) == pytest.approx(loss)


def test_legging_loss_is_measured_against_a_reference(tmp_path):
    """B goes first (less depth left): after it, world B is worth 30 (its cash; YES_A pays 0)."""
    env = Env(tmp_path)
    space = enumerate_states(["A", "B", "C"], ["exactly_one(A, B, C)"])
    holdings = {"A-Y": 50.0, "B-Y": 50.0}
    plan = optimize(space, u12_tokens(0.70, 100.0, 0.60, 60.0), holdings, allow_buys=False, allow_sells=True,
                    min_improvement=0.02, dominate=True)
    ctx = ExecutionContext(env.rel, space, env.markets, env.store, env.settings, budget=0.0, dominate=True)
    before = _payout_by_world(ctx, holdings) + 5.0  # what was held: these tokens and 5 USDC more
    assert legging_loss(ctx, plan, holdings, reference=before) == pytest.approx(25.0)
    assert legging_loss(ctx, plan, holdings, cash=5.0, reference=before) == pytest.approx(20.0)
    assert legging_loss(ctx, plan, holdings, cash=5.0) == pytest.approx(20.0)


async def test_a_dominating_recovery_that_could_end_worse_than_before_the_exit_is_not_sent(tmp_path):
    """Recovery after an under-filled held exit only sends a plan that beats what is held in every
    world - but its legs go out one by one too. Holding YES_A 50 + YES_B 50 (nothing sold yet)
    with bids 0.60 x 100 on both, the dominating recovery would sell both: either first could
    leave what is held 20 below what the position held before the exit, in that leg's world."""
    env = Env(tmp_path)
    env.book("A", bids=[(0.60, 100)], asks=[(0.65, 100)])
    env.book("B", bids=[(0.60, 100)], asks=[(0.65, 100)])
    env.book("C", bids=[(0.01, 100)], asks=[(0.02, 100)])
    markets = {c: replace(m, closed=True) if c == "C" else m for c, m in env.markets.items()}
    ctx = ExecutionContext(env.rel, env.ev.space, markets, env.store, env.settings, budget=0.0, dominate=True)
    basket = {"A-Y": 50.0, "B-Y": 50.0}
    run = _Run(holdings=dict(basket), settings=env.settings)
    await Executor(env.gw, "paper")._recover(ctx, run, 0.0, basket, careful_sells=True)
    assert env.orders == [], run.notes
    assert any(n.startswith("recovery round 1") and "20.0000" in n and "max_unwind_loss_usd" in n
               for n in run.notes), run.notes
    # an ordinary recovery (no member resolving) only needs to raise the worst case: it goes out
    run = _Run(holdings=dict(basket), settings=env.settings)
    await Executor(env.gw, "paper")._recover(replace(ctx, dominate=False), run, 0.0, basket, careful_sells=True)
    assert sorted(o[1] for o in env.orders) == ["A-Y", "B-Y"]
