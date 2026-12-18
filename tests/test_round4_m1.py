"""The recovery planner.

* Recovery restores the hedge, never adds exposure: every recovery BUY is capped at the
  shortfall to the basket it restores (entry: the planned legs; exit: what the exit sold),
  with or without the kill switch.
* After one of a recovery plan's SELLs under-fills, the rest of the plan goes out only
  while it still improves the worst case of what is held (every share at its limit price);
  otherwise the round stops and the next one re-plans from what is held.
"""

from __future__ import annotations

import pytest
from test_exec_positions import BASKET, Env
from test_exec_positions import Gateway as ExitGateway
from test_executor import NOW_MS, Clock, World, make_settings, market, no_sleep, put_market

from apab.arb.detector import RelationshipEvaluator
from apab.config import ExecutionSettings, GeneralSettings, Settings, StrategySettings
from apab.execution.base import ExecutionContext, Executor
from apab.execution.paper import PaperGateway
from apab.models import Relationship, RelationshipKind, RelationshipMarket, Side
from apab.polymarket.books import OrderBookStore


def write_kill(settings, text="human: emergency stop\n"):
    settings.kill_switch_path.parent.mkdir(parents=True, exist_ok=True)
    settings.kill_switch_path.write_text(text)


def holdings_of(result) -> dict[str, float]:
    out: dict[str, float] = {}
    for f in result.fills:
        out[f.token_id] = out.get(f.token_id, 0.0) + (f.shares if f.side is Side.BUY else -f.shares)
    return {t: round(s, 6) for t, s in out.items() if s > 1e-6}


class Hooked(PaperGateway):
    """Paper gateway that records every order and runs ``hooks[(side, token, n)]`` while the
    n-th such order (1-based) is in flight; ``fail[(side, token, n)]`` kills that order (a FOK
    that found nothing at its limit) after running its hook."""

    def __init__(self, store, by_token, hooks=None, fail=()):
        super().__init__(store, by_token, latency_ms=0.0, sleep=no_sleep)
        self.hooks, self.fail = dict(hooks or {}), set(fail)
        self.calls: list[tuple[str, str, float, float, bool]] = []

    def _in_flight(self, side, token_id) -> bool:
        n = sum(1 for c in self.calls if c[:2] == (side, token_id))
        if (hook := self.hooks.pop((side, token_id, n), None)) is not None:
            hook()
        return (side, token_id, n) in self.fail

    async def buy_fok(self, token_id, limit_price, shares, *, reduce_only=False):
        self.calls.append(("BUY", token_id, shares, limit_price, reduce_only))
        if self._in_flight("BUY", token_id):
            return None
        return await super().buy_fok(token_id, limit_price, shares, reduce_only=reduce_only)

    async def sell_fak(self, token_id, limit_price, shares, *, reduce_only=False):
        self.calls.append(("SELL", token_id, shares, limit_price, reduce_only))
        if self._in_flight("SELL", token_id):
            return None
        return await super().sell_fak(token_id, limit_price, shares, reduce_only=reduce_only)


def assert_within_plan(held: dict[str, float], planned: dict[str, float]) -> None:
    over = {t: s - planned.get(t, 0.0) for t, s in held.items() if s > planned.get(t, 0.0) + 1e-6}
    assert not over, f"recovery bought beyond the planned basket: {over} (planned {planned}, held {held})"


# --------------------------------------------------------------- recovery buys capped at the hedge


async def test_kill_switch_recovery_only_restores_the_planned_basket(tmp_path):
    """The opportunity is 50 sets (cost 95). Leg A-N fills, then a human creates the kill switch
    and the makers re-quote the same prices with more size. The remaining entry legs are not
    sent; reduce-only recovery re-hedges with B-N 50 and C-N 50 - and nothing more (not
    the rest of the 200 budget on 55 further sets, net cost 199.99)."""
    w = World(make_settings(tmp_path))
    opp = w.opportunity(budget=200.0)
    planned = {leg.token_id: leg.shares for leg in opp.legs}
    assert planned == pytest.approx({"A-N": 50, "B-N": 50, "C-N": 50})

    def kill_and_requote():
        write_kill(w.settings)
        put_market(w.store, w.markets["A"], yes_bids=[(0.40, 150), (0.35, 100)], yes_asks=[(0.42, 100)])
        put_market(w.store, w.markets["B"], yes_bids=[(0.40, 200), (0.35, 100)], yes_asks=[(0.42, 100)])
        put_market(w.store, w.markets["C"], yes_bids=[(0.30, 200), (0.20, 100)], yes_asks=[(0.33, 100)])

    gw = Hooked(w.store, w.by_token, hooks={("BUY", "A-N", 1): kill_and_requote})
    result = await Executor(gw, "paper").execute(opp, w.ctx(budget=200.0))
    assert gw.calls[0][:2] == ("BUY", "A-N")
    assert all(c[4] for c in gw.calls[1:]), gw.calls  # after the switch: reduce-only recovery orders only
    assert sum(c[2] for c in gw.calls[1:] if c[0] == "BUY") == pytest.approx(100.0)  # the hedge, no more
    assert holdings_of(result) == pytest.approx(planned)
    assert result.actual_cost == pytest.approx(95.0)
    assert result.guaranteed_payout == pytest.approx(100.0)


async def test_recovery_never_buys_depth_the_detector_rejected(tmp_path):
    """No kill switch and no book change: B-N's FOK is killed once. Deeper NO asks make a thin
    set (0.64 + 0.64 + 0.71 = 1.99 for 2.00) that the annualised-return gate kept out of the
    opportunity; recovery completes the planned basket instead of buying that depth too (old
    code: it spent the rest of the 400 budget on it). The cap applies always."""
    s = Settings(general=GeneralSettings(data_dir=str(tmp_path)),
                 strategy=StrategySettings(min_annualized_return=0.5),
                 execution=ExecutionSettings(paper_latency_ms=0.0))
    w = World(s)
    put_market(w.store, w.markets["A"], yes_bids=[(0.40, 50), (0.36, 300)], yes_asks=[(0.42, 100)])
    put_market(w.store, w.markets["B"], yes_bids=[(0.40, 50), (0.36, 300)], yes_asks=[(0.42, 100)])
    put_market(w.store, w.markets["C"], yes_bids=[(0.30, 50), (0.29, 300)], yes_asks=[(0.33, 100)])
    opp = w.opportunity(budget=400.0)
    planned = {leg.token_id: leg.shares for leg in opp.legs}
    assert set(planned) == {"A-N", "B-N", "C-N"}
    gw = Hooked(w.store, w.by_token, fail={("BUY", "B-N", 1)})
    result = await Executor(gw, "paper").execute(opp, w.ctx(budget=400.0))
    assert any(c[:2] == ("BUY", "B-N") and not c[4] for c in gw.calls)  # the entry leg that was killed
    held = holdings_of(result)
    assert_within_plan(held, planned)
    assert held == pytest.approx(planned)  # the basket was completed, not abandoned
    assert result.guaranteed_payout - result.actual_cost >= -1e-6


async def test_exit_recovery_buys_back_at_most_what_the_exit_sold(tmp_path):
    """The exit sells A-N 100 (75 USDC), then every NO bid vanishes and the NO asks turn cheap
    (0.50 / 0.60 / 0.60: a set for 1.70 that pays 2). Recovery buys A-N back with the proceeds -
    at most the 100 it sold - and adds no B-N or C-N on top (not ~14 more sets with the
    rest of the proceeds)."""
    env = Env(tmp_path)
    env.no_book("A", bids=[(0.75, 100)], asks=[(0.97, 100)])  # least liquid: sold first
    env.no_book("B", bids=[(0.75, 300)], asks=[(0.97, 100)])
    env.no_book("C", bids=[(0.75, 300)], asks=[(0.97, 100)])
    pid = env.position(BASKET, cost=190.0, payout=200.0)

    def bids_vanish_asks_cheap():
        env.no_book("A", bids=[], asks=[(0.50, 300)])
        env.no_book("B", bids=[], asks=[(0.60, 300)])
        env.no_book("C", bids=[], asks=[(0.60, 300)])

    gw = ExitGateway(env, after={1: bids_vanish_asks_cheap})
    await env.review(gw)
    assert gw.calls[0] == ("SELL", "A-N", 100.0)
    buys = [c for c in gw.calls if c[0] == "BUY"]
    assert buys and {c[1] for c in buys} == {"A-N"}, gw.calls
    assert sum(c[2] for c in buys) <= 100.0 + 1e-6
    pos = env.db.get_position(pid)
    assert_within_plan(pos.holdings, BASKET)
    assert pos.holdings == pytest.approx(BASKET)  # the hedge is restored
    assert pos.guaranteed_payout == pytest.approx(200.0)


# --------------------------------------------------------------- the rest of a plan after a failed sell


class _U11World:
    """negRisk at_most_one(A, B, C), NO asks A/B 0.60 x 50, C 0.70 x 50 (NO bids 0.58/0.58/0.67);
    the entry's C-N leg (sent last) is killed in flight."""

    def __init__(self, tmp_path):
        self.settings = make_settings(tmp_path)  # default leg_submission ("sequential")
        self.store = OrderBookStore(clock=Clock())
        self.markets = {c: market(c) for c in "ABC"}
        self.by_token = {t: m for m in self.markets.values() for t in (m.yes_token_id, m.no_token_id)}
        self.rel = Relationship(id="rel", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                                markets=[RelationshipMarket(c, c) for c in "ABC"],
                                constraints=["at_most_one(A, B, C)"])
        put_market(self.store, self.markets["A"], yes_bids=[(0.40, 50)], yes_asks=[(0.42, 100)])
        put_market(self.store, self.markets["B"], yes_bids=[(0.40, 50)], yes_asks=[(0.42, 100)])
        put_market(self.store, self.markets["C"], yes_bids=[(0.30, 50)], yes_asks=[(0.33, 100)])
        self.ev = RelationshipEvaluator(self.rel, self.markets, self.settings)

    def opportunity(self):
        res = self.ev.evaluate(self.store, budget=1000.0, now_mono=1000.0, now_ms=NOW_MS)
        assert res.opportunity is not None, res.reason
        return res.opportunity

    def ctx(self):
        return ExecutionContext(self.rel, self.ev.space, self.markets, self.store, self.settings, budget=200.0)


@pytest.mark.parametrize("kill_switch", [False, True])
async def test_entry_recovery_stops_when_a_failed_sell_was_the_plans_premise(tmp_path, kill_switch):
    """Recovery round 1 plans SELL 30 A-N, SELL 30 B-N, BUY 20 C-N (complete 20 sets, unwind 30). News on
    A kills the A-N sell. Selling B-N and buying C-N anyway would leave A-N 50 / B-N 20 / C-N 20,
    worth 40 in the worst case plus 3.40 cash instead of 50 (a final -4.60). The round
    stops and round 2 completes the basket instead - as reduce-only orders under the kill switch
    too."""
    w = _U11World(tmp_path)
    opp = w.opportunity()

    def c_shrinks():  # a competitor takes 30 of C's 50 NO asks @0.70 while our C-N leg is in flight
        if kill_switch:
            write_kill(w.settings)
        put_market(w.store, w.markets["C"], yes_bids=[(0.30, 20), (0.10, 50)], yes_asks=[(0.33, 100)])

    def news_on_a():  # A's NO bids drop to 0.40 while the recovery SELL A-N is in flight
        put_market(w.store, w.markets["A"], yes_bids=[(0.55, 100)], yes_asks=[(0.60, 100)])

    gw = Hooked(w.store, w.by_token, hooks={("BUY", "C-N", 1): c_shrinks, ("SELL", "A-N", 1): news_on_a})
    r = await Executor(gw, "paper").execute(opp, w.ctx())

    assert any(n.startswith("recovery round 1: plan SELL 30 A-N") and "SELL 30 B-N" in n and "BUY 20 C-N" in n
               for n in r.notes), r.notes
    assert any("no longer improves the worst case" in n for n in r.notes), r.notes
    assert not any(c[:2] == ("SELL", "B-N") for c in gw.calls)  # never sold out from under the failed A-N sell
    assert holdings_of(r) == pytest.approx({"A-N": 50.0, "B-N": 50.0, "C-N": 50.0})
    # Recovery round 2's BUY 30 C-N walks 20 @ 0.70 + 10 @ 0.90 and paper books it at its
    # 0.90 limit, all an exchange FOK BUY that fills below its limit may spend: -1.0 walked.
    assert r.guaranteed_payout - r.actual_cost == pytest.approx(-5.0)
    assert all(c[4] for c in gw.calls[3:])  # every recovery order is marked reduce-only


async def test_entry_recovery_still_hedges_after_a_failed_trim_sell(tmp_path):
    """Recovery round 1 plans SELL 5 A-N, SELL 5 B-N, BUY 45 C-N: mostly the hedge, plus a trim of the
    surplus. A's NO bids vanish during the A-N sell, but the rest of the plan still improves the
    worst case of what is held, so the hedge goes out in the same round (stopping at every
    failed sell would risk the hedge's liquidity while re-planning)."""
    w = _U11World(tmp_path)
    opp = w.opportunity()

    def c_shrinks():  # only 45 of C's NO asks @0.70 left; the next level is 0.95
        put_market(w.store, w.markets["C"], yes_bids=[(0.30, 45), (0.05, 50)], yes_asks=[(0.33, 100)])

    def a_bids_vanish():
        put_market(w.store, w.markets["A"], yes_bids=[(0.40, 50)], yes_asks=[])

    gw = Hooked(w.store, w.by_token, hooks={("BUY", "C-N", 1): c_shrinks, ("SELL", "A-N", 1): a_bids_vanish})
    r = await Executor(gw, "paper").execute(opp, w.ctx())

    assert any(n.startswith("recovery round 1: plan SELL 5 A-N") and "BUY 45 C-N" in n for n in r.notes), r.notes
    assert any(n.startswith("recovery 1 SELL 5 A-N") and "not filled" in n for n in r.notes), r.notes
    assert any(n.startswith("recovery 1 BUY 45 C-N") and "filled 45" in n for n in r.notes), r.notes
    assert r.guaranteed_payout >= 90.0 - 1e-9
