"""Early exits held for a member's resolution, and 50-50 resolutions.

* A held exit has an escape: a member whose Gamma record never becomes final must not hold every
  exit of its relationship, even one that beats holding in every world. Such an exit still goes
  out when it beats holding in EVERY world (any world may be the real one), never trading the
  resolving members, and the hold is visible (``PositionManager.held_exits``, the monitor's
  status line) with a warning once it lasts ``hold_warn_s``.
* A partial or malformed Gamma record (no ``closed`` / status fields) does not count as "open":
  only an explicitly open record releases a hold Gamma caused.
* After a 50-50 resolution the tokens are valued at the 0.5 they pay in every world, not per
  world (1 or 0), so an exit around them cannot lower the real worst case.
"""

from __future__ import annotations

import logging
from dataclasses import replace

import numpy as np
import pytest
from test_e2e import FakePolymarket, monitor_for, seed
from test_positions import FakeGamma, gamma_market, market
from test_round4_m5 import Env, final, make_settings, still_open, u12_scenario

from apab.arb.solver import LadderLevel, TokenInput, TradeLeg, optimize
from apab.execution.base import ExecutionContext, _rest_improves, _Run
from apab.execution.positions import PositionManager, _gamma_resolutions, with_fifty_fifty
from apab.logic.states import enumerate_states
from apab.models import Outcome, Relationship, RelationshipKind, RelationshipMarket
from apab.polymarket.books import OrderBookStore


def disputed(cid):
    return gamma_market(cid, ("0", "1"), umaResolutionStatus="disputed")


# ------------------------------------------------------------------------------------- the escape of a held exit


async def test_held_exit_still_goes_out_when_it_beats_holding_in_every_world(tmp_path):
    """The verifier's probe: Gamma reports C closed with prices (0, 1) but UMA 'disputed' for
    good. 99 for a pair that pays at most 50 in any world was never sold."""
    env = Env(tmp_path)
    stuck = FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": disputed("C")})
    pid, _ = await u12_scenario(env, stuck)
    msgs = []
    for _ in range(5):
        await env.pm.learn_resolutions(stuck)
        msgs += await env.review()
    assert env.orders == [] and len(msgs) == 1 and "early exit held" in msgs[0]  # 45 < the 50 C=NO pays
    env.book("A", bids=[(0.99, 100)], asks=[(0.995, 100)])
    env.book("B", bids=[(0.99, 100)], asks=[(0.995, 100)])
    msgs = await env.review()
    assert sorted(env.orders) == [("SELL", "A-Y", 0.99, 50.0), ("SELL", "B-Y", 0.99, 50.0)]
    assert env.db.get_position(pid).exit_value == pytest.approx(99.0)
    assert "beats holding in every world" in msgs[0]
    assert env.pm.held_exits() == {}  # the position is closed


async def test_held_exit_refuses_what_does_not_beat_holding_in_every_world(tmp_path):
    """Selling A-Y alone at 0.99 raises the worst case over every world (0 -> 49.5), but loses
    0.5 in world A - the real one if C resolved NO."""
    env = Env(tmp_path)
    stuck = FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": disputed("C")})
    pid, _ = await u12_scenario(env, stuck)
    env.book("A", bids=[(0.99, 100)], asks=[(0.995, 100)])
    env.book("B", bids=[], asks=[(0.995, 100)])
    msgs = await env.review()
    assert env.orders == [] and env.db.get_position(pid).exit_value is None
    assert "early exit held" in msgs[0]


async def test_held_exit_never_trades_the_resolving_member(tmp_path):
    """Selling YES_A 50 @ 0.99 with YES_C 10 @ 0.50 beats holding in the A, B and C worlds, but
    loses 0.5 if C resolves 50-50 (YES_C then pays 5): a resolving member is never traded."""
    env = Env(tmp_path)
    stuck = FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": disputed("C")})
    env.book("A", bids=[], asks=[(0.50, 100)])
    env.book("B", bids=[], asks=[(0.50, 100)])
    env.book("C", bids=[], asks=[(0.60, 100)])
    pid = env.position({"A-Y": 50.0, "B-Y": 50.0, "C-Y": 10.0}, cost=40.0, payout=10.0)
    await env.pm.learn_resolutions(stuck)
    env.book("A", bids=[(0.99, 100)], asks=[(0.995, 100)])
    env.book("C", bids=[(0.50, 100)], asks=[(0.55, 100)])
    await env.review()
    assert env.orders == [] and env.db.get_position(pid).exit_value is None


async def test_a_long_hold_is_visible_and_warned_about_once(tmp_path, caplog):
    env = Env(tmp_path)
    now = [1000.0]
    env.pm = PositionManager(env.db, env.settings, "paper", clock=lambda: now[0], hold_warn_s=3600.0)
    stuck = FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": disputed("C")})
    pid, _ = await u12_scenario(env, stuck)
    assert "early exit held" in (await env.review())[0]
    now[0] += 1800.0
    assert await env.review() == []
    assert env.pm.held_exits() == {pid: (("C",), 1800.0)}
    now[0] += 1800.0
    with caplog.at_level(logging.WARNING, logger="apab.execution.positions"):
        msgs = await env.review()
    assert len(msgs) == 1 and "held for 1.0 h" in msgs[0] and "C" in msgs[0]
    assert any("held for 1.0 h" in r.getMessage() for r in caplog.records)
    now[0] += 7200.0
    assert await env.review() == []  # warned once per hold
    assert env.pm.held_exits()[pid][1] == pytest.approx(10800.0)
    # Gamma reports C final: the hold ends
    await env.pm.learn_resolutions(FakeGamma({"A": still_open("A"), "B": still_open("B"),
                                              "C": final("C", ("0", "1"))}))
    await env.review()
    assert env.pm.held_exits() == {}


async def test_held_exits_drop_positions_closed_elsewhere(tmp_path):
    env = Env(tmp_path)
    stuck = FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": disputed("C")})
    pid, _ = await u12_scenario(env, stuck)
    await env.review()
    assert set(env.pm.held_exits()) == {pid}
    env.db.close_position(pid, 50.0, "redeemed by hand")
    await env.review()
    assert env.pm.held_exits() == {}


async def test_the_status_line_shows_held_exits(tmp_path):
    settings, db = seed(tmp_path)[:2]
    mon, _ = monitor_for(settings, db, FakePolymarket())
    assert mon.status()["exits_held"] == {} and "exits_held=0 " in mon.status_line()
    mon.positions.held_exits = lambda: {7: (("C",), 2 * 3600.0), 8: (("D", "E"), 1800.0)}
    assert mon.status()["exits_held"] == {7: (("C",), 7200.0), 8: (("D", "E"), 1800.0)}
    assert "exits_held=2(longest 2.0h)" in mon.status_line()
    await mon.clob.aclose()
    await mon.gamma.aclose()


# ------------------------------------------------------------------------------------- partial Gamma records


PENDING_C = {"A": still_open("A"), "B": still_open("B"),
             "C": gamma_market("C", ("0", "1"), umaResolutionStatus="proposed")}


@pytest.mark.parametrize("record", [
    {"outcomes": '["Yes", "No"]', "outcomePrices": '["0", "1"]'},  # the verifier's partial record
    {"closed": "false", "outcomes": '["Yes", "No"]', "outcomePrices": '["0.5", "0.5"]'},
    {"closed": None},
    {"closed": False, "umaResolutionStatus": 5},
    {"closed": False, "umaResolutionStatus": ["proposed"]},
    {"closed": False, "resolutionStatus": "unheard-of"},
], ids=["no-closed-no-status", "closed-string", "closed-null", "uma-number", "uma-list", "v2-unknown"])
async def test_a_partial_or_malformed_gamma_record_keeps_a_gamma_hold(tmp_path, record):
    env = Env(tmp_path)
    pid, _ = await u12_scenario(env, FakeGamma(PENDING_C), feed_closes_c=False)
    assert "early exit held" in (await env.review())[0]
    await env.pm.learn_resolutions(FakeGamma({"A": still_open("A"), "B": still_open("B"),
                                              "C": {"conditionId": "C", **record}}))
    assert env.pm.pending_resolutions == {"C"}
    await env.review()
    assert env.orders == [] and env.db.get_position(pid).exit_value is None  # not: sold for 45


@pytest.mark.parametrize("statuses", [
    {}, {"umaResolutionStatus": None}, {"umaResolutionStatus": ""}, {"umaResolutionStatus": "requested"},
    {"resolutionStatus": "active"}, {"resolutionStatus": "inactive"}, {"resolutionStatus": None},
])
async def test_an_explicitly_open_gamma_record_releases_the_hold(tmp_path, statuses):
    env = Env(tmp_path)
    pid, _ = await u12_scenario(env, FakeGamma(PENDING_C), feed_closes_c=False)
    assert "early exit held" in (await env.review())[0]
    reopened = gamma_market("C", ("0.5", "0.5"), closed=False, **statuses)
    await env.pm.learn_resolutions(FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": reopened}))
    assert env.pm.pending_resolutions == set()
    await env.review()
    assert env.db.get_position(pid).exit_value == pytest.approx(45.0)  # unpinned: worst case 0


def test_gamma_resolutions_leave_unclear_records_out():
    """The parser both resolution paths share (check_resolutions, learn_resolutions): a record
    that is neither final, nor pending, nor explicitly open is not "seen" - its market keeps its
    state."""
    records = [
        final("F", ("1", "0")),
        gamma_market("P", ("0", "1"), umaResolutionStatus="proposed"),
        gamma_market("O", ("0.5", "0.5"), closed=False),
        {"conditionId": "U", "outcomes": '["Yes", "No"]', "outcomePrices": '["0", "1"]'},
        {"conditionId": "V", "closed": False, "umaResolutionStatus": 1},
    ]
    prices, seen, pending = _gamma_resolutions(records, {"F", "P", "O", "U", "V"})
    assert prices == {"F": (1.0, 0.0)} and pending == {"P"}
    assert seen == {"F", "P", "O"}


# ------------------------------------------------------------------------------------- 50-50 resolutions


def real_worst(h):
    """A resolved 50-50 (YES_A and NO_A pay 0.5); B, C: at most one YES (A's event annulled)."""
    worlds = [(False, False), (True, False), (False, True)]
    return min(0.5 * (h.get("A-Y", 0) + h.get("A-N", 0)) + (h.get("B-Y", 0) if b else h.get("B-N", 0))
               + (h.get("C-Y", 0) if c else h.get("C-N", 0)) for b, c in worlds)


async def test_an_exit_after_a_fifty_fifty_resolution_never_lowers_the_real_worst_case(tmp_path):
    """The verifier's probe: YES_A was valued 1 in the A world and 0 elsewhere, so selling NO_B
    and NO_C for 11 looked like +1; with A paying 0.5 the real worst case fell from 20 to 16."""
    env = Env(tmp_path)
    env.pm.resolved_even.add("A")
    env.book("A", bids=[(0.49, 100)], asks=[(0.51, 100)])
    env.book("B", bids=[(0.40, 100)], asks=[(0.45, 100)])  # B-N bids 0.55
    env.book("C", bids=[(0.40, 100)], asks=[(0.45, 100)])  # C-N bids 0.55
    held = {"A-Y": 10.0, "B-N": 10.0, "C-N": 10.0, "B-Y": 5.0, "C-Y": 5.0}
    pid = env.position(held, cost=20.0, payout=15.0)
    await env.review()
    pos = env.db.get_position(pid)
    proceeds = sum(s * p for side, _t, p, s in env.orders if side == "SELL")
    assert real_worst(pos.holdings) + proceeds >= real_worst(held)  # not: 16 < 20
    # what it does sell (5 NO_B + 5 NO_C for 5.50) raises the real worst case: 20 -> 20.50
    assert sorted(o[1] for o in env.orders) == ["B-N", "C-N"]
    assert real_worst(pos.holdings) + proceeds == pytest.approx(20.5)
    assert pos.guaranteed_payout == pytest.approx(15.0)  # 0.5 * 10 YES_A + 5 + 5


async def test_fifty_fifty_tokens_count_at_half_a_dollar_in_the_guaranteed_payout(tmp_path):
    env = Env(tmp_path)
    env.pm.resolved_even.add("A")
    env.book("A", bids=[(0.49, 100)], asks=[(0.51, 100)])
    env.book("B", bids=[(0.15, 100)], asks=[(0.20, 100)])  # B-N bids 0.80
    env.book("C", bids=[(0.15, 100)], asks=[(0.20, 100)])  # C-N bids 0.80
    pid = env.position({"A-Y": 10.0, "B-N": 10.0, "C-N": 10.0}, cost=12.0, payout=15.0)
    await env.review()
    assert sorted(o[:2] for o in env.orders) == [("SELL", "B-N"), ("SELL", "C-N")]  # 16 + 5 > 15
    pos = env.db.get_position(pid)
    assert pos.holdings == {"A-Y": 10.0}  # never offered to A's stale book
    assert pos.guaranteed_payout == pytest.approx(5.0)  # was 0: YES_A valued 0 in the B and C worlds


def test_fifty_fifty_space_pays_half_in_every_world():
    space = enumerate_states(["A", "B", "C"], ["exactly_one(A, B, C)"])
    rel = Relationship(id="r", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                       markets=[RelationshipMarket(c, c) for c in "ABC"], constraints=["exactly_one(A, B, C)"])
    assert with_fifty_fifty(space, rel, set()) is space
    even = with_fifty_fifty(space, rel, {"A"})
    assert even.states == space.states
    for outcome in (Outcome.YES, Outcome.NO):
        assert np.array_equal(even.payoff_vector("A", outcome), np.full(space.n_states, 0.5))
        assert np.array_equal(even.payoff_vector("B", outcome), space.payoff_vector("B", outcome))
    with pytest.raises(KeyError):
        even.payoff_vector("Z", Outcome.YES)


# ------------------------------------------------------------------- the escape: the solver and recovery side


def u12_tokens(bid_a, bid_b):
    def bids(p):
        return (LadderLevel(p, 100.0, p),) if p else ()
    return [TokenInput("A-Y", "A", Outcome.YES, "A", bids=bids(bid_a), min_order_size=5.0),
            TokenInput("B-Y", "B", Outcome.YES, "B", bids=bids(bid_b), min_order_size=5.0),
            TokenInput("C-Y", "C", Outcome.YES, "C")]


@pytest.mark.parametrize(("bid_a", "bid_b", "worst_case_sells", "dominating_sells"), [
    (0.99, 0.0, ["A-Y"], None),  # 0 -> 49.5 in the worst world, but 50 -> 49.5 in world A
    (0.99, 0.99, ["A-Y", "B-Y"], ["A-Y", "B-Y"]),  # 99 beats 50 / 50 / 0
    (0.45, 0.45, ["A-Y", "B-Y"], None),  # 45 < 50 in worlds A and B
])
def test_optimize_dominate_requires_beating_holding_in_every_world(bid_a, bid_b, worst_case_sells,
                                                                    dominating_sells):
    space = enumerate_states(["A", "B", "C"], ["exactly_one(A, B, C)"])
    holdings = {"A-Y": 50.0, "B-Y": 50.0}
    plain = optimize(space, u12_tokens(bid_a, bid_b), holdings, allow_buys=False, allow_sells=True,
                     min_improvement=0.02)
    assert sorted(leg.token.token_id for leg in plain.sells) == worst_case_sells
    plan = optimize(space, u12_tokens(bid_a, bid_b), holdings, allow_buys=False, allow_sells=True,
                    min_improvement=0.02, dominate=True)
    if dominating_sells is None:
        assert plan is None
        return
    assert sorted(leg.token.token_id for leg in plan.sells) == dominating_sells
    hold = np.array([50.0, 50.0, 0.0]) @ np.column_stack(
        [space.payoff_vector(a, Outcome.YES) for a in "ABC"]).T
    gain = plan.payout_by_world + plan.proceeds_at_limits - plan.cost_at_limits - hold
    assert gain.min() >= 0.02 - 1e-9


def test_recovery_rest_check_of_a_dominating_exit_is_per_world(tmp_path):
    space = enumerate_states(["A", "B", "C"], ["exactly_one(A, B, C)"])
    rel = Relationship(id="r", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                       markets=[RelationshipMarket(c, c) for c in "ABC"], constraints=["exactly_one(A, B, C)"])
    ctx = ExecutionContext(rel, space, {c: market(c) for c in "ABC"}, OrderBookStore(), make_settings(tmp_path),
                           budget=0.0, dominate=True)
    run = _Run(holdings={"A-Y": 50.0, "B-Y": 50.0})
    sell_a = TradeLeg(TokenInput("A-Y", "A", Outcome.YES, "A"), "SELL", 50.0, 49.5, 0.99, [], 49.5)
    assert not _rest_improves(ctx, run, [sell_a], [])  # world A: 50 -> 49.5
    assert _rest_improves(replace(ctx, dominate=False), run, [sell_a], [])  # worst case: 0 -> 49.5
    sell_b = TradeLeg(TokenInput("B-Y", "B", Outcome.YES, "B"), "SELL", 50.0, 49.5, 0.99, [], 49.5)
    assert _rest_improves(ctx, run, [sell_a, sell_b], [])  # 99 in every world
