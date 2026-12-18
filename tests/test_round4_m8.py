"""The held-exit legging bound over the whole hold, and the implicit budget.

* The legging cap of a held exit's escape covers the whole hold, not each review on its own
  (escapes that under-fill at consecutive reviews would add up past ``max_unwind_loss_usd``).
  Once an escape fills only in part, no further one goes out until the hold ends: an escape that
  fills in full beats what was held before it in every world, so the bound covers the whole hold.
* The escape's reach is deliberately small (holding to resolution is the safe default): with
  the default cap, 50 fee-free shares at 0.99 go out, 51 (or 50 on a fee-enabled market) wait for
  the resolution, and the hold and refusal messages say so.
* The comments of ``risk.max_unwind_loss_usd`` name both uses: the kill switch's recovery and
  the legging risk of the escape and of its recovery.
* Without ``ExecutionContext.budget`` the implicit budget is the plan's worst case at its limits,
  not the walked cost, so a sound detector-made fee-free basket (its worst case at its limits is
  above the walked cost) is accepted.
"""

from __future__ import annotations

import asyncio
import inspect
from pathlib import Path

import pytest
from test_positions import FakeGamma, gamma_market
from test_round4_m5 import Env, still_open
from test_round4_m6_fee_limits import PROBE, put_market, run_paper, world
from test_round4_m7_presend import NOW_MS, REFUSED, build

from apab.config import RiskSettings
from apab.models import ExecutionStatus

ROOT = Path(__file__).resolve().parent.parent


def disputed(cid):
    return gamma_market(cid, ("0", "1"), umaResolutionStatus="disputed")


async def held_position(env, holdings, cost):
    """exactly_one(A, B, C) holding ``holdings``; C then closes, 'disputed' on Gamma (exit held)."""
    stuck = FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": disputed("C")})
    env.book("A", bids=[], asks=[(0.50, 1000)])
    env.book("B", bids=[], asks=[(0.50, 1000)])
    env.book("C", bids=[(0.01, 100)], asks=[(0.02, 100)])
    pid = env.position(holdings, cost=cost, payout=0.0)
    assert await env.review() == []
    env.markets["C"].closed = True
    await env.pm.learn_resolutions(stuck)
    return pid, stuck


def recording_sells(env, *, pull_b_after_a=False):
    """Record the exit's fills; with ``pull_b_after_a`` B's bids vanish once A's sell filled."""
    fills = []
    orig = env.gw.sell_fak

    async def sell(token_id, limit_price, shares, **kw):
        if pull_b_after_a and token_id == "B-Y" and fills and fills[-1].token_id == "A-Y":
            env.book("B", bids=[], asks=[(0.995, 1000)])
        fill = await orig(token_id, limit_price, shares, **kw)
        if fill is not None:
            fills.append(fill)
        return fill

    env.gw.sell_fak = sell
    return fills


def per_world(env, pid, fills):
    """Value of what the position holds now plus the exit proceeds, in the worlds A, B, C."""
    cash = sum(f.price * f.shares - f.fee for f in fills)
    pos = env.db.get_position(pid)
    held = {t: s for t, s in (pos.holdings or {}).items() if s > 1e-9}
    return {w: cash + held.get(f"{w}-Y", 0.0) for w in "ABC"}


# ------------------------------------------------------------------------------------- the bound over the whole hold


async def test_escapes_that_under_fill_never_add_up_beyond_the_cap_over_a_hold(tmp_path):
    """The verifier's scenario: the position holds YES_A 100 + YES_B 100, C is 'disputed'. At each
    review bids of 0.99 x 50 (then 0.991 x 50) show on A and B; selling 50 + 50 beats holding in
    every world, and its prefix 'A sold, B not' loses 0.5 in world A (the cap). Both times B's bid
    is pulled once A's sell has filled. The second escape was checked only against what was held
    after the first, so it went out too: world A ended 0.95 below the start of the hold."""
    env = Env(tmp_path)
    cap = env.settings.risk.max_unwind_loss_usd
    pid, stuck = await held_position(env, {"A-Y": 100.0, "B-Y": 100.0}, cost=66.0)
    fills = recording_sells(env, pull_b_after_a=True)
    msgs = []
    for bid in (0.99, 0.991):
        env.book("A", bids=[(bid, 50)], asks=[(0.995, 1000)])
        env.book("B", bids=[(bid, 50)], asks=[(0.995, 1000)])
        await env.pm.learn_resolutions(stuck)
        msgs += await env.review()
    before, after = {"A": 100.0, "B": 100.0, "C": 0.0}, per_world(env, pid, fills)
    assert env.orders == [("SELL", "A-Y", 0.99, 50.0), ("SELL", "B-Y", 0.99, 50.0)], msgs
    worst = max(before[w] - after[w] for w in before)
    assert worst <= cap + 1e-6, f"world A ends {worst:.4f} below the start of the hold (cap {cap})"
    assert len(msgs) == 2
    assert "filled only in part" in msgs[0] and "no further exit goes out during this hold" in msgs[0]
    assert "was not sent" in msgs[1] and "an earlier one during this hold filled only in part" in msgs[1]
    assert "waits for the resolution" in msgs[1]
    # reported once per hold; the hold itself stays listed
    env.book("A", bids=[(0.992, 50)], asks=[(0.995, 1000)])
    env.book("B", bids=[(0.992, 50)], asks=[(0.995, 1000)])
    assert await env.review() == [] and len(env.orders) == 2
    assert set(env.pm.held_exits()) == {pid}


async def test_escapes_that_fill_in_full_may_follow_each_other_during_a_hold(tmp_path):
    """Narrowness: an escape that filled in full beats what was held before it in every world, so
    the next review's escape is still measured from there and goes out."""
    env = Env(tmp_path)
    pid, stuck = await held_position(env, {"A-Y": 100.0, "B-Y": 100.0}, cost=66.0)
    fills = recording_sells(env)
    for bid in (0.99, 0.991):
        env.book("A", bids=[(bid, 50)], asks=[(0.995, 1000)])
        env.book("B", bids=[(bid, 50)], asks=[(0.995, 1000)])
        await env.pm.learn_resolutions(stuck)
        await env.review()
    assert sorted(env.orders) == [("SELL", "A-Y", 0.99, 50.0), ("SELL", "A-Y", 0.991, 50.0),
                                  ("SELL", "B-Y", 0.99, 50.0), ("SELL", "B-Y", 0.991, 50.0)]
    after = per_world(env, pid, fills)
    assert all(after[w] >= {"A": 100.0, "B": 100.0, "C": 0.0}[w] for w in "ABC"), after
    assert env.pm.held_exits() == {}  # nothing left: the position is closed


async def test_an_escape_cancelled_after_a_fill_counts_as_under_filled(tmp_path):
    """Cancelled after A's sell filled (B never sent): the fills are booked, and no further escape
    of this hold goes out - what it sold may have been only part of the plan."""
    env = Env(tmp_path)
    pid, stuck = await held_position(env, {"A-Y": 100.0, "B-Y": 100.0}, cost=66.0)
    fills = recording_sells(env)
    recorded = env.gw.sell_fak

    async def cancelled_on_b(token_id, limit_price, shares, **kw):
        if token_id == "B-Y" and fills:
            raise asyncio.CancelledError
        return await recorded(token_id, limit_price, shares, **kw)

    env.gw.sell_fak = cancelled_on_b
    env.book("A", bids=[(0.99, 50)], asks=[(0.995, 1000)])
    env.book("B", bids=[(0.99, 50)], asks=[(0.995, 1000)])
    with pytest.raises(asyncio.CancelledError):
        await env.review()
    assert [f.token_id for f in fills] == ["A-Y"]
    assert env.db.get_position(pid).holdings.get("A-Y") == pytest.approx(50.0)  # booked
    env.gw.sell_fak = recorded
    env.book("A", bids=[(0.991, 50)], asks=[(0.995, 1000)])
    env.book("B", bids=[(0.991, 50)], asks=[(0.995, 1000)])
    await env.pm.learn_resolutions(stuck)
    msgs = await env.review()
    assert [f.token_id for f in fills] == ["A-Y"], msgs
    assert any("an earlier one during this hold filled only in part" in m for m in msgs), msgs


async def test_a_hold_that_ends_lets_the_next_hold_escape_again(tmp_path):
    """The under-fill bounds its own hold only: once C is reported open again the hold ends, and
    a later hold measures its escapes from what is held then."""
    env = Env(tmp_path)
    pid, stuck = await held_position(env, {"A-Y": 100.0, "B-Y": 100.0}, cost=66.0)
    recording_sells(env, pull_b_after_a=True)
    env.book("A", bids=[(0.99, 50)], asks=[(0.995, 1000)])
    env.book("B", bids=[(0.99, 50)], asks=[(0.995, 1000)])
    await env.review()
    assert len(env.orders) == 2  # A sold, B pulled
    env.markets["C"].closed = False
    await env.pm.learn_resolutions(FakeGamma({c: still_open(c) for c in "ABC"}))
    env.book("A", bids=[], asks=[(0.995, 1000)])
    env.book("B", bids=[], asks=[(0.995, 1000)])
    await env.review()
    assert env.pm.held_exits() == {} and len(env.orders) == 2
    env.markets["C"].closed = True
    await env.pm.learn_resolutions(stuck)
    env.book("A", bids=[(0.993, 50)], asks=[(0.995, 1000)])
    env.book("B", bids=[(0.993, 50)], asks=[(0.995, 1000)])
    msgs = await env.review()
    assert ("SELL", "B-Y", 0.993, 50.0) in env.orders[2:], msgs


# ------------------------------------------------------------------------------------- the reach of the escape


@pytest.mark.parametrize("n,fee,sent,loss", [
    (50, None, True, None),  # 50 x (1 - 0.99) = 0.5: exactly the default cap
    (51, None, False, "0.5100"),
    (100, None, False, "1.0000"),
    (50, (0.04, 1.0), False, "0.5198"),  # the fee on the sold leg adds to it
    (30, (0.04, 1.0), True, None),
])
async def test_the_escape_reach_is_bounded_by_max_unwind_loss(tmp_path, n, fee, sent, loss):
    """The verifier's boundary probe, now intended: with the default cap only a small position
    escapes a hold; a larger one, or 50 shares on a fee-enabled market, waits for the resolution,
    and the hold and refusal messages say so plainly."""
    env = Env(tmp_path)
    if fee is not None:
        for c in "AB":
            env.markets[c].fees_enabled, env.markets[c].fee_rate, env.markets[c].fee_exponent = True, *fee
    pid, _ = await held_position(env, {"A-Y": float(n), "B-Y": float(n)}, cost=0.66 * n)
    env.book("A", bids=[(0.99, 1000)], asks=[(0.995, 1000)])
    env.book("B", bids=[(0.99, 1000)], asks=[(0.995, 1000)])
    msgs = await env.review()
    assert len(msgs) == 1
    hold = msgs[0]
    assert "early exit held" in hold and "max_unwind_loss_usd (0.5)" in hold
    assert "a larger one waits for the resolution" in hold
    if sent:
        assert sorted(env.orders) == [("SELL", "A-Y", 0.99, float(n)), ("SELL", "B-Y", 0.99, float(n))]
    else:
        assert env.orders == [] and env.db.get_position(pid).exit_value is None
        assert f"{loss} worse than holding" in hold and "max_unwind_loss_usd 0.5" in hold
        assert "it waits for the resolution" in hold


# ------------------------------------------------------------------------------------- the comments of max_unwind_loss_usd


def test_max_unwind_loss_usd_is_documented_with_all_three_uses():
    """Raising it to stop kill-switch trips on bigger trades also loosens the legging risk held
    exits may take: its comments must say so."""
    src = inspect.getsource(RiskSettings)
    assert "recovery never uses it" not in src
    comment = src[:src.index("max_unwind_loss_usd:")].rsplit("daily_loss_limit_usd", 1)[1]
    for use in ("kill switch", "held", "escape", "recovery"):
        assert use in comment, use
    toml = (ROOT / "config.example.toml").read_text(encoding="utf-8")
    lines = toml[toml.index("max_unwind_loss_usd ="):].split("\n\n", 1)[0]
    for use in ("data/KILL", "held", "escape", "recovery"):
        assert use in lines, use


# ------------------------------------------------------------------------------------- the implicit budget

# exactly_one(A, B), fee-free: YES_A asks 10 @ 0.40 + 1000 @ 0.45, YES_B asks 1000 @ 0.50. With a
# budget of 95 the detector plans 100 + 100 for 94.5 (walked); at its limit prices it costs 95.
FEE_FREE = {"A": {"Y": ([(0.38, 100)], [(0.40, 10), (0.45, 1000)]), "N": ([(0.54, 100)], [(0.62, 100)])},
            "B": {"Y": ([(0.48, 100)], [(0.50, 1000)]), "N": ([(0.49, 100)], [(0.52, 100)])}}


@pytest.mark.parametrize("submission", ["batch", "sequential"])
async def test_a_sound_fee_free_basket_goes_out_without_a_budget(tmp_path, submission):
    """ExecutionContext(budget=None): the implicit budget is the plan's own worst case at its
    limits (cost_at_limits), which the detector held to min_profit and its budget. The walked
    94.5 as the budget would abort the basket ('costs up to 95.0000, over the budget 94.5000')."""
    built = build(tmp_path, submission, {"A": None, "B": None}, FEE_FREE, "exactly_one(A, B)", tick=0.01,
                  min_profit_usd=1.0)
    settings, markets, rel, store, ev, gw = built
    opp = ev.evaluate(store, budget=95.0, now_mono=1000.0, now_ms=NOW_MS, book_view=gw.view).opportunity
    assert opp is not None
    assert opp.total_cost == pytest.approx(94.5) and opp.cost_at_limits == pytest.approx(95.0)
    assert settings.risk.max_cost_per_trade_usd < opp.total_cost  # the per-trade cap does not cover it
    out = await run_paper(settings, markets, rel, store, ev, opp, None)
    assert out.status is ExecutionStatus.FILLED, out.notes
    assert out.actual_cost == pytest.approx(95.0)
    assert out.guaranteed_payout - out.actual_cost >= settings.strategy.min_profit_usd - 1e-9


@pytest.mark.parametrize("submission", ["batch", "sequential"])
async def test_without_a_budget_a_worst_case_above_the_planned_one_is_still_refused(tmp_path, submission):
    """The implicit budget is the plan's worst case as planned, not as re-priced: the all-fee
    PROBE basket (cost at limits 164.9903) whose worst case rose to 165.4348 after a cheaper ask
    is still refused before any order goes out."""
    settings, markets, rel, store, ev = world(tmp_path, submission, PROBE)
    opp = ev.evaluate(store, budget=165.0, now_mono=1000.0, now_ms=NOW_MS).opportunity
    assert opp is not None and opp.cost_at_limits == pytest.approx(164.9903, abs=1e-4)
    put_market(store, markets["A"], yes_bids=[(0.70, 1000), (0.55, 90), (0.388, 1000)], yes_asks=[(0.72, 1000)])
    out = await run_paper(settings, markets, rel, store, ev, opp, None)
    assert out.fills == [] and out.status is ExecutionStatus.FAILED, out.notes
    assert out.notes[0].startswith(REFUSED)
    assert "165.4348, over the budget 164.9903" in out.notes[0]
