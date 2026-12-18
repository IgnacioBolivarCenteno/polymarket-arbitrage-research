"""Executor (leg ordering, submission, recovery) and PaperGateway tests.

Books are written as mirror images (YES bid p == NO ask 1-p) like the real CLOB presents them.
The standard scenario is a 3-question negRisk event whose NO basket costs 0.60+0.60+0.70 = 1.90
per set and pays at least 2 (at_most_one), 50 shares deep at those prices.
"""

from __future__ import annotations

import asyncio

import pytest

from apab.arb.detector import RelationshipEvaluator, parse_end_ms
from apab.config import ExecutionSettings, GeneralSettings, Settings, StrategySettings
from apab.execution.base import (
    ExecutionContext,
    Executor,
    OrderGateway,
    available_at_limit,
    guaranteed_payout,
    order_legs,
)
from apab.execution.paper import PaperGateway
from apab.models import (
    ExecutionStatus,
    Fill,
    LegPlan,
    Market,
    Opportunity,
    Outcome,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    Settlement,
    Side,
)
from apab.polymarket.books import OrderBookStore

NOW_MS = parse_end_ms("2026-11-03T00:00:00Z")
FAR = "2026-11-20T00:00:00Z"


class Clock:
    def __init__(self, t: float = 1000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t


async def no_sleep(_: float) -> None:
    return None


def market(cid, **kw):
    kw.setdefault("neg_risk", True)
    kw.setdefault("min_order_size", 5.0)
    return Market(condition_id=cid, question=f"Will {cid}?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
                  end_date=FAR, **kw)


def put_market(store, m, yes_bids=(), yes_asks=()):
    store.apply_snapshot(m.yes_token_id, list(yes_bids), list(yes_asks), min_order_size=5)
    store.apply_snapshot(m.no_token_id, [(round(1 - p, 6), s) for p, s in yes_asks],
                         [(round(1 - p, 6), s) for p, s in yes_bids], min_order_size=5)


def make_settings(tmp_path=None, **execution):
    ex = {"paper_latency_ms": 0.0}
    ex.update(execution)
    return Settings(
        general=GeneralSettings(data_dir=str(tmp_path or "data")),
        strategy=StrategySettings(min_annualized_return=0.0),
        execution=ExecutionSettings(**ex),
    )


class World:
    """Store + markets + relationship + evaluator for the standard negRisk scenario."""

    def __init__(self, settings: Settings):
        self.clock = Clock()
        self.store = OrderBookStore(clock=self.clock)
        self.markets = {c: market(c) for c in "ABC"}
        self.by_token = {t: m for m in self.markets.values() for t in (m.yes_token_id, m.no_token_id)}
        self.rel = Relationship(
            id="rel", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
            markets=[RelationshipMarket(c, c) for c in "ABC"], constraints=["at_most_one(A, B, C)"],
        )
        self.settings = settings
        put_market(self.store, self.markets["A"], yes_bids=[(0.40, 50), (0.35, 100)], yes_asks=[(0.42, 100)])
        put_market(self.store, self.markets["B"], yes_bids=[(0.40, 50), (0.35, 100)], yes_asks=[(0.42, 100)])
        put_market(self.store, self.markets["C"], yes_bids=[(0.30, 50), (0.20, 100)], yes_asks=[(0.33, 100)])
        self.ev = RelationshipEvaluator(self.rel, self.markets, settings)

    def opportunity(self, budget=1000.0, book_view=None) -> Opportunity:
        res = self.ev.evaluate(self.store, budget=budget, now_mono=self.clock(), now_ms=NOW_MS, book_view=book_view)
        assert res.opportunity is not None, res.reason
        return res.opportunity

    def ctx(self, budget=200.0) -> ExecutionContext:
        return ExecutionContext(self.rel, self.ev.space, self.markets, self.store, self.settings, budget=budget)


class ScriptedGateway(PaperGateway):
    """PaperGateway with scripted failures and hooks; records every call."""

    def __init__(self, world: World, *, fail: dict[str, int] | None = None, raise_on: set[str] | None = None,
                 on_fail=None, delay: float = 0.0):
        super().__init__(world.store, world.by_token, latency_ms=0.0, sleep=no_sleep)
        self.fail = dict(fail or {})
        self.raise_on = raise_on or set()
        self.on_fail = on_fail
        self.calls: list[tuple[str, str, float, float]] = []
        self.delay = delay
        self.in_flight = 0
        self.max_in_flight = 0

    async def _scripted(self, side, token_id, limit_price, shares, real):
        self.calls.append((side, token_id, limit_price, shares))
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        try:
            if self.delay:
                await asyncio.sleep(self.delay)
            if token_id in self.raise_on:
                raise ConnectionError("boom")
            if self.fail.get(token_id, 0) > 0:
                self.fail[token_id] -= 1
                if self.on_fail:
                    self.on_fail(token_id)
                return None
            return await real(token_id, limit_price, shares)
        finally:
            self.in_flight -= 1

    async def buy_fok(self, token_id, limit_price, shares):
        return await self._scripted("BUY", token_id, limit_price, shares, super().buy_fok)

    async def sell_fak(self, token_id, limit_price, shares):
        return await self._scripted("SELL", token_id, limit_price, shares, super().sell_fak)


def holdings_of(result):
    out: dict[str, float] = {}
    for f in result.fills:
        out[f.token_id] = out.get(f.token_id, 0.0) + (f.shares if f.side is Side.BUY else -f.shares)
    return {t: s for t, s in out.items() if s > 1e-6}


# ------------------------------------------------------------------------------------ executor


async def test_happy_path_sequential(tmp_path):
    w = World(make_settings(tmp_path))
    gw = ScriptedGateway(w)
    assert isinstance(gw, OrderGateway)
    opp = w.opportunity()
    assert opp.settlement is Settlement.CONVERT
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert result.status is ExecutionStatus.FILLED
    assert len(result.fills) == 3
    assert result.planned_cost == pytest.approx(95.0)
    assert result.actual_cost == pytest.approx(95.0)
    assert result.guaranteed_payout == pytest.approx(100.0)
    assert holdings_of(result) == pytest.approx({"A-N": 50, "B-N": 50, "C-N": 50})
    for side, _token, _limit, _shares in gw.calls:
        assert side == "BUY"
    for f in result.fills:  # never above the plan's limit
        leg = next(leg for leg in opp.legs if leg.token_id == f.token_id)
        assert f.price <= leg.limit_price + 1e-12
    assert any("sequential" in n for n in result.notes)
    # consumed liquidity: the same opportunity is no longer visible through the paper view
    res = w.ev.evaluate(w.store, budget=1000, now_mono=w.clock(), now_ms=NOW_MS, book_view=gw.view)
    assert res.opportunity is None


async def test_second_leg_fails_recovery_completes_basket(tmp_path):
    w = World(make_settings(tmp_path))
    gw = ScriptedGateway(w, fail={"B-N": 1})
    result = await Executor(gw, "paper").execute(w.opportunity(), w.ctx())
    # A filled, B killed -> stop (C never sent in the entry), then recovery buys B and C
    assert [c[1] for c in gw.calls[:2]] == ["A-N", "B-N"]
    assert result.status is ExecutionStatus.PARTIAL
    assert holdings_of(result) == pytest.approx({"A-N": 50, "B-N": 50, "C-N": 50})
    assert result.guaranteed_payout == pytest.approx(100.0)
    assert result.actual_cost == pytest.approx(95.0)
    assert any("recovery round 1: plan" in n for n in result.notes)
    assert not any(c[0] == "SELL" for c in gw.calls)


async def test_second_leg_fails_recovery_unwinds_when_completion_expensive(tmp_path):
    w = World(make_settings(tmp_path))

    def b_moves(_token):  # B's NO liquidity vanishes: only a NO ask at 0.95 is left
        put_market(w.store, w.markets["B"], yes_bids=[(0.05, 50)], yes_asks=[(0.42, 100)])

    gw = ScriptedGateway(w, fail={"B-N": 1}, on_fail=b_moves)
    result = await Executor(gw, "paper").execute(w.opportunity(), w.ctx())
    assert result.status is ExecutionStatus.UNWOUND
    assert holdings_of(result) == {}
    sells = [f for f in result.fills if f.side is Side.SELL]
    assert len(sells) == 1 and sells[0].token_id == "A-N"
    assert sells[0].price == pytest.approx(0.58)  # NO bid mirrors the 0.42 YES ask
    assert result.actual_cost == pytest.approx(30.0 - 29.0)
    assert result.guaranteed_payout == 0.0
    assert any("WARNING" in n for n in result.notes)  # 1.0 loss > max_unwind_loss 0.5


async def test_first_leg_fails_nothing_else_sent(tmp_path):
    w = World(make_settings(tmp_path))
    gw = ScriptedGateway(w, fail={"A-N": 1})
    result = await Executor(gw, "paper").execute(w.opportunity(), w.ctx())
    assert result.status is ExecutionStatus.FAILED
    assert result.fills == [] and len(gw.calls) == 1
    assert result.actual_cost == 0.0 and result.guaranteed_payout == 0.0


async def test_batch_mode_submits_concurrently(tmp_path):
    w = World(make_settings(tmp_path, leg_submission="batch"))
    gw = ScriptedGateway(w, delay=0.005)
    result = await Executor(gw, "paper").execute(w.opportunity(), w.ctx())
    assert result.status is ExecutionStatus.FILLED
    assert gw.max_in_flight == 3
    assert any("batch" in n for n in result.notes)


async def test_batch_mode_one_leg_fails_then_recovers(tmp_path):
    w = World(make_settings(tmp_path, leg_submission="batch"))
    gw = ScriptedGateway(w, fail={"B-N": 1})
    result = await Executor(gw, "paper").execute(w.opportunity(), w.ctx())
    assert len(gw.calls) >= 4  # 3 entry legs, then a recovery buy of B
    assert result.status is ExecutionStatus.PARTIAL
    assert holdings_of(result) == pytest.approx({"A-N": 50, "B-N": 50, "C-N": 50})
    assert result.guaranteed_payout == pytest.approx(100.0)


async def test_abort_when_books_moved_before_sending(tmp_path):
    w = World(make_settings(tmp_path))
    opp = w.opportunity()
    put_market(w.store, w.markets["B"], yes_bids=[(0.30, 50)], yes_asks=[(0.42, 100)])  # B-N ask now 0.70
    gw = ScriptedGateway(w)
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert result.status is ExecutionStatus.FAILED
    assert gw.calls == [] and result.fills == []
    assert "aborted before sending" in result.notes[0] and "B-N" in result.notes[0]


async def test_abort_on_stale_or_dirty_book(tmp_path):
    w = World(make_settings(tmp_path))
    opp = w.opportunity()
    w.store.mark_dirty("C-N", "hash mismatch")
    gw = ScriptedGateway(w)
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert result.status is ExecutionStatus.FAILED and gw.calls == []
    w2 = World(make_settings(tmp_path))
    opp2 = w2.opportunity()
    w2.clock.t += 10  # feed silent for 10 s > max_book_age_ms
    gw2 = ScriptedGateway(w2)
    assert (await Executor(gw2, "paper").execute(opp2, w2.ctx())).status is ExecutionStatus.FAILED
    assert gw2.calls == []


async def test_abort_when_plan_exceeds_budget_or_wrong_relationship(tmp_path):
    w = World(make_settings(tmp_path))
    opp = w.opportunity()
    gw = ScriptedGateway(w)
    result = await Executor(gw, "paper").execute(opp, w.ctx(budget=50.0))
    assert result.status is ExecutionStatus.FAILED and "exceeds budget" in result.notes[0]
    opp.relationship_id = "other"
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert result.status is ExecutionStatus.FAILED and gw.calls == []


async def test_gateway_exception_is_a_failed_leg(tmp_path):
    w = World(make_settings(tmp_path))
    gw = ScriptedGateway(w, raise_on={"B-N"})
    result = await Executor(gw, "paper").execute(w.opportunity(), w.ctx())
    assert any("gateway error" in n and "ConnectionError" in n for n in result.notes)
    # B can never be bought -> recovery unwinds A (selling at 0.58 beats holding A alone)
    assert result.status in (ExecutionStatus.UNWOUND, ExecutionStatus.PARTIAL)
    assert all(c[1] != "B-N" or c[0] == "BUY" for c in gw.calls)


async def test_recovery_rounds_are_bounded(tmp_path):
    w = World(make_settings(tmp_path))
    gw = ScriptedGateway(w, fail={"B-N": 99})
    result = await Executor(gw, "paper").execute(w.opportunity(), w.ctx())
    rounds = [n for n in result.notes if n.startswith("recovery round") and ": plan" in n]
    assert len(rounds) == 2
    # entry + round 1 failed on B -> round 2 no longer trusts B's asks and unwinds A
    assert [c[1] for c in gw.calls if c[1] == "B-N"] == ["B-N", "B-N"]
    assert any("ignores the asks of B-N" in n for n in result.notes)
    assert result.status is ExecutionStatus.UNWOUND
    assert holdings_of(result) == {}


async def test_recovery_gives_up_after_max_rounds(tmp_path):
    w = World(make_settings(tmp_path))
    gw = ScriptedGateway(w, fail={"B-N": 99, "C-N": 99, "A-N": 0})

    async def no_sells(token_id, limit_price, shares):
        gw.calls.append(("SELL", token_id, limit_price, shares))
        return None

    gw.sell_fak = no_sells  # nobody buys our A-N back either
    result = await Executor(gw, "paper", max_recovery_rounds=2).execute(w.opportunity(), w.ctx())
    assert result.status is ExecutionStatus.PARTIAL
    assert holdings_of(result) == pytest.approx({"A-N": 50})
    assert len([n for n in result.notes if ": plan" in n]) <= 2


async def test_recovery_respects_budget(tmp_path):
    w = World(make_settings(tmp_path))
    gw = ScriptedGateway(w, fail={"B-N": 1})
    # budget 95 = planned cost: after A (30) only 65 is left; completion costs exactly 65
    result = await Executor(gw, "paper").execute(w.opportunity(), w.ctx(budget=95.0))
    assert result.actual_cost <= 95.0 + 1e-6
    # B's NO ask moves to 0.65 when its leg fails: completing would cost 67.5 > 65 left
    w2 = World(make_settings(tmp_path))

    def b_up(_token):
        put_market(w2.store, w2.markets["B"], yes_bids=[(0.35, 100)], yes_asks=[(0.42, 100)])

    gw2 = ScriptedGateway(w2, fail={"B-N": 1}, on_fail=b_up)
    tight = await Executor(gw2, "paper").execute(w2.opportunity(), w2.ctx(budget=95.0))
    buys = sum(f.price * f.shares + f.fee for f in tight.fills if f.side is Side.BUY)
    assert buys <= 95.0 + 1e-6
    assert tight.status in (ExecutionStatus.PARTIAL, ExecutionStatus.UNWOUND)


class LyingGateway:
    """Fills above the limit (a broken gateway) - must be flagged, never hidden."""

    async def buy_fok(self, token_id, limit_price, shares):
        return Fill(token_id, Side.BUY, limit_price + 0.05, shares, 0.0)

    async def sell_fak(self, token_id, limit_price, shares):
        return None


async def test_limit_violation_is_flagged(tmp_path):
    w = World(make_settings(tmp_path))
    result = await Executor(LyingGateway(), "paper").execute(w.opportunity(), w.ctx())
    assert any("LIMIT VIOLATION" in n for n in result.notes)
    assert result.actual_cost > result.planned_cost


async def test_executor_rejects_unknown_mode():
    with pytest.raises(ValueError):
        Executor(LyingGateway(), "real")


def test_order_legs_most_fragile_first():
    store = OrderBookStore()
    store.apply_snapshot("X", [], [(0.50, 100)])
    store.apply_snapshot("Y", [], [(0.50, 12), (0.60, 100)])
    store.apply_snapshot("Z", [], [(0.40, 30), (0.45, 30)])

    def leg(t, limit, shares=10):
        return LegPlan(t, t, Outcome.YES, shares, limit, shares * limit)

    opp = Opportunity("r", [leg("X", 0.50), leg("Y", 0.50), leg("Z", 0.45), leg("W", 0.5)], 0, 0, 0, 0, 0,
                      Settlement.RESOLUTION, None, 0.0, 0, 0.0)
    order = [lg.token_id for lg in order_legs(opp, store)]
    assert order == ["W", "Y", "Z", "X"]  # no book, slack 2, slack 50, slack 90
    assert available_at_limit(store.get("Z"), Side.BUY, 0.40) == 30
    assert available_at_limit(None, Side.BUY, 0.40) == 0


def test_guaranteed_payout_of_holdings(tmp_path):
    w = World(make_settings(tmp_path))
    assert guaranteed_payout(w.ev.space, w.rel, w.markets, {}) == 0.0
    assert guaranteed_payout(w.ev.space, w.rel, w.markets, {"A-N": 10, "B-N": 10, "C-N": 10}) == pytest.approx(20)
    assert guaranteed_payout(w.ev.space, w.rel, w.markets, {"A-N": 10, "zzz": 5}) == 0.0


# ------------------------------------------------------------------------------------ paper gateway


async def test_paper_latency_then_book_change_kills_fok(tmp_path):
    w = World(make_settings(tmp_path))
    slept: list[float] = []

    async def sleep(seconds):
        slept.append(seconds)
        # during the latency a competitor lifts the A-N ask (YES bid at 0.40 removed)
        w.store.apply_level("A-Y", Side.BUY, 0.40, 0)
        w.store.apply_level("A-N", Side.SELL, 0.60, 0)

    gw = PaperGateway(w.store, w.by_token, latency_ms=250, sleep=sleep)
    assert await gw.buy_fok("A-N", 0.60, 50) is None
    assert slept == [0.25]
    # a higher limit fills at the next level (0.65)
    fill = await gw.buy_fok("A-N", 0.65, 50)
    assert fill is not None and fill.price == pytest.approx(0.65)


async def test_paper_executor_fails_when_book_moves_during_latency(tmp_path):
    w = World(make_settings(tmp_path))
    opp = w.opportunity()

    async def sleep(_):
        put_market(w.store, w.markets["A"], yes_bids=[(0.30, 50)], yes_asks=[(0.42, 100)])

    gw = PaperGateway(w.store, w.by_token, latency_ms=250, sleep=sleep)
    legs = order_legs(opp, w.store)
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert legs[0].token_id == "A-N"
    assert result.status is ExecutionStatus.FAILED and result.fills == []


async def test_consumed_liquidity_overlay_prevents_double_use(tmp_path):
    w = World(make_settings(tmp_path))
    gw = PaperGateway(w.store, w.by_token, latency_ms=0, sleep=no_sleep)
    f1 = await gw.buy_fok("A-N", 0.60, 30)
    assert f1 is not None and f1.shares == 30
    assert gw.view("A-N", w.store.get("A-N")).asks[0].size == pytest.approx(20)
    assert await gw.buy_fok("A-N", 0.60, 30) is None  # only 20 left at 0.60
    f2 = await gw.buy_fok("A-N", 0.65, 30)  # 20 @ 0.60 + 10 @ 0.65
    # booked at its limit: a live FOK BUY that fills below it may spend all of 30 x 0.65
    assert f2.shares == pytest.approx(30) and f2.price == pytest.approx(0.65)
    assert gw.view("A-N", w.store.get("A-N")).asks[0].price == pytest.approx(0.65)
    # the mirrored YES bid at 0.40 is consumed too (same resting orders)
    assert gw.view("A-Y", w.store.get("A-Y")).bids[0].price == pytest.approx(0.35)
    # the level grows to 80 (new orders joined it): the 50 shares we took are still gone
    w.store.apply_level("A-N", Side.SELL, 0.60, 80)
    assert gw.view("A-N", w.store.get("A-N")).asks[0].size == pytest.approx(80 - 50)
    assert gw.consumed()[("A-N", "ask", 0.6)] == pytest.approx(50)
    # it shrinks by 20: others are assumed to have taken OTHER orders, ours stay subtracted
    w.store.apply_level("A-N", Side.SELL, 0.60, 60)
    assert gw.view("A-N", w.store.get("A-N")).asks[0].size == pytest.approx(60 - 50)
    assert gw.consumed()[("A-N", "ask", 0.6)] == pytest.approx(50)
    # it shrinks below what we took: nothing is left at 0.60 (never a negative size), and the
    # record stays in case the level grows again
    w.store.apply_level("A-N", Side.SELL, 0.60, 25)
    view = gw.view("A-N", w.store.get("A-N"))
    # 0.65 x 100 less the 10 taken and the 1.54 that f2's spare 1.00 USDC buys there
    assert [(lv.price, lv.size) for lv in view.asks] == [(0.65, pytest.approx(90 - 1.0 / 0.65))]
    assert gw.consumed()[("A-N", "ask", 0.6)] == pytest.approx(50)
    w.store.apply_level("A-N", Side.SELL, 0.60, 70)
    assert gw.view("A-N", w.store.get("A-N")).asks[0].size == pytest.approx(70 - 50)
    # a level that disappears drops its record
    w.store.apply_level("A-N", Side.SELL, 0.65, 0)
    assert gw.view("A-N", w.store.get("A-N")).asks[0].price == pytest.approx(0.60)
    assert ("A-N", "ask", 0.65) not in gw.consumed()
    w.store.apply_level("A-N", Side.SELL, 0.60, 0)
    assert gw.view("A-N", w.store.get("A-N")).asks == ()
    assert ("A-N", "ask", 0.6) not in gw.consumed()
    # when the level comes back it is new liquidity: all of it is shown
    w.store.apply_level("A-N", Side.SELL, 0.60, 40)
    assert gw.view("A-N", w.store.get("A-N")).asks[0].size == pytest.approx(40)


async def test_paper_never_rebuys_consumed_liquidity_after_a_size_change(tmp_path):
    """Someone adding 1 share to a level we emptied must not make the
    50 shares we already took buyable again."""
    w = World(make_settings(tmp_path))
    gw = PaperGateway(w.store, w.by_token, latency_ms=0, sleep=no_sleep)
    f1 = await gw.buy_fok("A-N", 0.60, 50)  # takes the whole 0.60 x 50 level
    assert f1 is not None and f1.shares == 50
    w.store.apply_level("A-N", Side.SELL, 0.60, 51)  # the real level would hold 1 share now
    assert await gw.buy_fok("A-N", 0.60, 50) is None
    assert gw.view("A-N", w.store.get("A-N")).asks[0].size == pytest.approx(1)
    # the detector, through the same view, cannot plan on those 50 shares at 0.60 either
    res = w.ev.evaluate(w.store, budget=1000, now_mono=w.clock(), now_ms=NOW_MS, book_view=gw.view)
    a_legs = [leg for leg in (res.opportunity.legs if res.opportunity else []) if leg.token_id == "A-N"]
    assert all(leg.limit_price > 0.60 for leg in a_legs)


async def test_paper_sell_fak_partial_and_fees(tmp_path):
    w = World(make_settings(tmp_path))
    w.markets["A"].fees_enabled = True
    w.markets["A"].fee_rate = 0.04
    gw = PaperGateway(w.store, w.by_token, latency_ms=0, sleep=no_sleep)
    # A-N bids: 0.58 x 100 (mirror of YES ask 0.42); ask for 150 at >= 0.55 -> 100 filled
    fill = await gw.sell_fak("A-N", 0.55, 150)
    assert fill.shares == pytest.approx(100) and fill.price == pytest.approx(0.58)
    assert fill.fee == pytest.approx(100 * 0.04 * 0.58 * 0.42)
    assert await gw.sell_fak("A-N", 0.55, 10) is None  # consumed
    buy = await gw.buy_fok("A-N", 0.60, 10)
    assert buy.fee == pytest.approx(10 * 0.04 * 0.6 * 0.4)


async def test_paper_rejections(tmp_path):
    w = World(make_settings(tmp_path))
    gw = PaperGateway(w.store, w.by_token, latency_ms=0, sleep=no_sleep, min_buy_notional=1.0)
    assert await gw.buy_fok("A-N", 0.60, 4) is None  # below min order size 5
    assert await gw.buy_fok("nope", 0.60, 10) is None  # unknown token
    assert await gw.buy_fok("A-N", 1.2, 10) is None  # invalid limit
    assert await gw.buy_fok("A-N", 0.60, float("nan")) is None
    w.store.mark_dirty("B-N", "test")
    assert await gw.buy_fok("B-N", 0.60, 10) is None  # cannot simulate on a dirty book
    w.markets["C"].accepting_orders = False
    assert await gw.buy_fok("C-N", 0.70, 10) is None
    w.markets["A"].fees_enabled = True
    w.markets["A"].fee_rate = -1.0
    assert await gw.buy_fok("A-N", 0.60, 10) is None  # invalid fee schedule: fail closed
    with pytest.raises(ValueError):
        PaperGateway(w.store, w.by_token, latency_ms=-1)


async def test_paper_min_notional(tmp_path):
    w = World(make_settings(tmp_path))
    store = w.store
    store.apply_snapshot("A-N", [], [(0.05, 100)], min_order_size=5)
    gw = PaperGateway(store, w.by_token, latency_ms=0, sleep=no_sleep, min_buy_notional=1.0)
    assert await gw.buy_fok("A-N", 0.05, 10) is None  # $0.50 < $1
    assert (await gw.buy_fok("A-N", 0.05, 20)).shares == 20
