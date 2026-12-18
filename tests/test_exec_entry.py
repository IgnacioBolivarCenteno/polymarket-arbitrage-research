"""Executor entry: re-pricing before and during submission, unknown order states,
interruptions.

Opportunities are built by hand (like the detector builds them: one BUY leg per token, limit =
worst level touched) so these tests pin the executor's behaviour whatever the solver plans.
Books are written from the NO side; the YES book is the mirror image (NO ask p == YES bid 1-p).
"""

from __future__ import annotations

import asyncio

import pytest

from apab.arb.detector import RelationshipEvaluator, parse_end_ms
from apab.arb.fees import FeeSchedule
from apab.config import ExecutionSettings, GeneralSettings, Settings, StrategySettings
from apab.execution.base import (
    ExecutionContext,
    Executor,
    OrderStateUnknown,
    limit_cost,
    walk_book,
)
from apab.execution.paper import PaperGateway
from apab.models import (
    BookSnapshot,
    ExecutionResult,
    ExecutionStatus,
    LegPlan,
    Level,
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


async def no_sleep(_: float) -> None:
    return None


def market(cid: str) -> Market:
    return Market(condition_id=cid, question=f"Will {cid}?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
                  neg_risk=True, end_date=FAR, min_order_size=5.0)


class World:
    """negRisk A, B, C (at_most_one): 50 NO of each pays at least 100."""

    def __init__(self, tmp_path, **strategy):
        strategy.setdefault("min_annualized_return", 0.0)
        self.settings = Settings(
            general=GeneralSettings(data_dir=str(tmp_path)),
            strategy=StrategySettings(**strategy),
            execution=ExecutionSettings(paper_latency_ms=0.0),
        )
        self.store = OrderBookStore(clock=lambda: 1000.0)
        self.markets = {c: market(c) for c in "ABC"}
        self.by_token = {t: m for m in self.markets.values() for t in (m.yes_token_id, m.no_token_id)}
        self.rel = Relationship(id="rel", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                                markets=[RelationshipMarket(c, c) for c in "ABC"],
                                constraints=["at_most_one(A, B, C)"])
        self.space = RelationshipEvaluator(self.rel, self.markets, self.settings).space

    def no_book(self, cid: str, asks, bids=None) -> None:
        """Set market ``cid``'s NO asks/bids (by default one bid level 0.05 under the best ask, so
        no book is crossed); its YES book is the mirror image."""
        if bids is None:
            bids = [(max(0.01, round(min(p for p, _ in asks) - 0.05, 6)), 100)]
        m = self.markets[cid]
        self.store.apply_snapshot(m.no_token_id, list(bids), list(asks), min_order_size=5)
        self.store.apply_snapshot(m.yes_token_id, [(round(1 - p, 6), s) for p, s in asks],
                                  [(round(1 - p, 6), s) for p, s in bids], min_order_size=5)

    def lift(self, token: str, price: float, size_left: float = 0.0) -> None:
        """A competitor takes NO asks at ``price`` (the mirrored YES bid goes too)."""
        cid = token.split("-")[0]
        self.store.apply_level(token, Side.SELL, price, size_left)
        self.store.apply_level(f"{cid}-Y", Side.BUY, round(1 - price, 6), size_left)

    def ctx(self, budget: float = 1000.0) -> ExecutionContext:
        return ExecutionContext(self.rel, self.space, self.markets, self.store, self.settings, budget=budget)


def leg(token: str, levels: list[tuple[float, float]]) -> LegPlan:
    """BUY leg taking ``levels`` [(price, shares)]; limit = worst price touched (as the detector does)."""
    return LegPlan(token_id=token, condition_id=token.split("-")[0], outcome=Outcome.NO,
                   shares=sum(q for _, q in levels), limit_price=max(p for p, _ in levels),
                   expected_cost=sum(p * q for p, q in levels), levels=[Level(p, q) for p, q in levels])


def opportunity(legs: list[LegPlan], payout: float) -> Opportunity:
    cost = sum(lg.expected_cost for lg in legs)
    return Opportunity("rel", legs, cost, payout, payout - cost, (payout - cost) / cost, payout,
                       Settlement.CONVERT, FAR, 0.0, NOW_MS, 0.0)


class Gateway(PaperGateway):
    """PaperGateway that records calls and runs per-call hooks (competitors, failures)."""

    def __init__(self, world: World, *, before=None, unknown_on=(), unknown_call: int | None = None,
                 fail: dict[str, int] | None = None, hang_on_call: int | None = None):
        super().__init__(world.store, world.by_token, latency_ms=0.0, sleep=no_sleep)
        self.calls: list[tuple[str, str, float, float]] = []
        self.before = before or {}  # call number (1-based) -> hook run during that call's latency
        self.unknown_on = set(unknown_on)
        self.unknown_call = unknown_call
        self.fail = dict(fail or {})
        self.hang_on_call = hang_on_call

    async def _call(self, side, token_id, limit_price, shares, real):
        self.calls.append((side, token_id, limit_price, shares))
        n = len(self.calls)
        if n in self.before:
            self.before[n]()
        if n == self.hang_on_call:
            await asyncio.Event().wait()  # in flight until cancelled
        if token_id in self.unknown_on or n == self.unknown_call:
            raise _ReconciliationError(f"POST /order timed out for {token_id}")
        if self.fail.get(token_id, 0) > 0:
            self.fail[token_id] -= 1
            return None
        return await real(token_id, limit_price, shares)

    async def buy_fok(self, token_id, limit_price, shares):
        return await self._call("BUY", token_id, limit_price, shares, super().buy_fok)

    async def sell_fak(self, token_id, limit_price, shares):
        return await self._call("SELL", token_id, limit_price, shares, super().sell_fak)


class _ReconciliationError(OrderStateUnknown):
    """A gateway's own reconciliation error: a subclass must be handled too."""


def standard_books(w: World) -> Opportunity:
    """50 sets of NO at 0.60 + 0.60 + 0.70 = 95 for a guaranteed 100 (single-level legs)."""
    w.no_book("A", [(0.60, 50), (0.65, 100)])
    w.no_book("B", [(0.60, 50), (0.65, 100)])
    w.no_book("C", [(0.70, 50), (0.80, 100)])
    return opportunity([leg("A-N", [(0.60, 50)]), leg("B-N", [(0.60, 50)]), leg("C-N", [(0.70, 50)])], 100.0)


def two_level_books(w: World, a_asks=((0.50, 25), (0.70, 100))) -> Opportunity:
    """A-N needs two levels: 25 @ 0.50 + 25 @ 0.70. Planned 94 for 100; at the limits 99."""
    w.no_book("A", list(a_asks))
    w.no_book("B", [(0.60, 100)])
    w.no_book("C", [(0.68, 100)])
    return opportunity([leg("A-N", [(0.50, 25), (0.70, 25)]), leg("B-N", [(0.60, 50)]),
                        leg("C-N", [(0.68, 50)])], 100.0)


# ------------------------------------------------------------------ helpers


def test_walk_book_and_limit_cost():
    book = BookSnapshot("T", bids=(Level(0.40, 10), Level(0.35, 100)), asks=(Level(0.50, 10), Level(0.70, 100)))
    fees = FeeSchedule(rate=0.1)
    value, taken = walk_book(book, Side.BUY, 0.70, 30, fees)
    assert taken == 30
    assert value == pytest.approx(10 * (0.50 + 0.1 * 0.25) + 20 * (0.70 + 0.1 * 0.21))
    assert walk_book(book, Side.BUY, 0.60, 30, fees)[1] == 10  # only what the limit reaches
    value, taken = walk_book(book, Side.SELL, 0.35, 15, FeeSchedule())
    assert (value, taken) == (pytest.approx(10 * 0.40 + 5 * 0.35), 15)
    assert walk_book(None, Side.BUY, 0.7, 5, fees) == (0.0, 0.0)
    assert limit_cost(Side.BUY, 0.70, 10, fees) == pytest.approx(10 * (0.70 + 0.1 * 0.21))
    assert limit_cost(Side.SELL, 0.40, 10, FeeSchedule()) == pytest.approx(-4.0)


# ------------------------------------------------------------------ pre-send re-pricing


def min_size_forced_plan(w: World) -> Opportunity:
    """The review's case: min order size 5 forces 1 share of A-N at 0.95 next to 4 at 0.10.
    Planned 6.85 for a guaranteed 10; filled at the limits it costs 10.25."""
    w.no_book("A", [(0.10, 4), (0.95, 100)])
    w.no_book("B", [(0.55, 100)])
    w.no_book("C", [(0.55, 100)])
    return opportunity([leg("A-N", [(0.10, 4), (0.95, 1)]), leg("B-N", [(0.55, 5)]), leg("C-N", [(0.55, 5)])], 10.0)


async def test_cheap_level_taken_before_sending_aborts_instead_of_locking_in_a_loss(tmp_path):
    w = World(tmp_path)
    opp = min_size_forced_plan(w)
    assert opp.guaranteed_profit == pytest.approx(3.15)
    w.lift("A-N", 0.10)  # a competitor lifts the 4 cheap shares; 100 are still there at 0.95
    gw = Gateway(w)
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert gw.calls == [] and result.fills == []
    assert result.status is ExecutionStatus.FAILED
    assert result.notes[0].startswith("aborted before sending any order")
    assert result.actual_cost <= result.guaranteed_payout  # never a locked-in loss


async def test_plan_that_can_lose_at_its_limit_prices_is_never_sent(tmp_path):
    """Defense in depth: even on an unchanged book, a plan whose legs may legally fill at
    their limits for more than the guaranteed payout is refused (fills race the latency)."""
    w = World(tmp_path)
    opp = min_size_forced_plan(w)
    gw = Gateway(w)
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert gw.calls == [] and result.status is ExecutionStatus.FAILED
    assert "limit price could cost 10.2500" in result.notes[0]


async def test_basket_repriced_below_min_profit_is_not_sent(tmp_path):
    w = World(tmp_path, min_profit_usd=2.0)
    opp = two_level_books(w)
    assert opp.guaranteed_profit == pytest.approx(6.0)
    w.lift("A-N", 0.50)  # the basket now costs 99: profit 1 < min_profit 2
    gw = Gateway(w)
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert gw.calls == [] and result.status is ExecutionStatus.FAILED
    assert "re-priced on the current books costs 99.0000" in result.notes[0]


async def test_repricing_includes_taker_fees(tmp_path):
    w = World(tmp_path, min_profit_usd=2.5)
    opp = standard_books(w)  # 95 for 100 without fees
    w.markets["A"].fees_enabled = True
    w.markets["A"].fee_rate = 0.25  # 0.25 * 0.6 * 0.4 = 0.06 per share: +3 USDC on A-N
    gw = Gateway(w)
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert gw.calls == [] and result.status is ExecutionStatus.FAILED
    assert "costs 98.0000" in result.notes[0]


async def test_repriced_basket_over_budget_is_not_sent(tmp_path):
    w = World(tmp_path)
    opp = two_level_books(w)
    w.lift("A-N", 0.50, size_left=5)  # 20 of the cheap shares gone: the basket costs 98
    gw = Gateway(w)
    result = await Executor(gw, "paper").execute(opp, w.ctx(budget=95.0))
    assert gw.calls == [] and "over the budget" in result.notes[0]


# ------------------------------------------------------------------ re-pricing between legs


async def test_entry_stops_when_remaining_legs_reprice_below_min_profit(tmp_path):
    # Every BUY counts at its worst case before it is sent (fee-free: all of shares x limit), so
    # only a fee-enabled leg can reprice between legs. A-N's market charges 0.04: at
    # its limit it may cost 35 + fee(0.5) on the 70 shares a price-improved fill may receive,
    # 35.7, and the basket 99.7 - limit-safe for min_profit 0.25.
    w = World(tmp_path, min_profit_usd=0.25)
    w.markets["A"].fees_enabled, w.markets["A"].fee_rate = True, 0.04
    opp = two_level_books(w)
    # legs go B-N, C-N (slack 50) then A-N (slack 75); during B-N's latency 1000 A-N asks appear at
    # 0.30: A-N's FOK may now receive 116.7 shares and pay their fees (worst case 36.1667)
    gw = Gateway(w, before={1: lambda: w.no_book("A", [(0.30, 1000), (0.50, 25), (0.70, 100)])})
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert gw.calls[0][1] == "B-N"
    assert any(n.startswith("entry stopped before C-N") and "min_profit" in n for n in result.notes)
    # nothing else went out as an entry order: recovery decided on fresh books instead
    entry_orders = [n for n in result.notes if n.startswith("entry BUY")]
    assert len(entry_orders) == 1 and entry_orders[0].startswith("entry BUY 50 B-N")
    assert any(n.startswith("recovery round 1") for n in result.notes)
    assert result.status is not ExecutionStatus.FILLED


async def test_entry_stops_before_exceeding_the_budget(tmp_path):
    w = World(tmp_path)
    # C-N's market charges 0.04: its worst case is 34 + fee(0.68) x 50 = 34.4352 and the basket's
    # 35 + 30 + 34.4352 = 99.4352, within the budget 99.5. A-N goes first (slack 25); during its
    # latency 1000 C-N asks appear at 0.40: C-N's FOK may now receive 85 shares, each charged up to
    # fee(0.5) - worst case 34.85 - so finishing could cost 99.85 > budget 99.5.
    w.markets["C"].fees_enabled, w.markets["C"].fee_rate = True, 0.04
    opp = two_level_books(w, a_asks=((0.50, 25), (0.70, 50)))
    gw = Gateway(w, before={1: lambda: w.no_book("C", [(0.40, 1000), (0.68, 100)])})
    result = await Executor(gw, "paper").execute(opp, w.ctx(budget=99.5))
    assert gw.calls[0][1] == "A-N"
    assert any(n.startswith("entry stopped before B-N") and "budget" in n for n in result.notes)
    buys = sum(f.price * f.shares + f.fee for f in result.fills if f.side is Side.BUY)
    assert buys <= 99.5 + 1e-6
    assert result.actual_cost <= 99.5 + 1e-6


# ------------------------------------------------------------------ unknown order state


async def test_unknown_order_state_stops_everything(tmp_path):
    w = World(tmp_path)
    opp = standard_books(w)
    gw = Gateway(w, unknown_on={"B-N"})
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    # A-N filled, B-N's state is unknown: C-N is never sent and no recovery order goes out
    assert [c[1] for c in gw.calls] == ["A-N", "B-N"]
    assert result.state_unknown is True
    assert result.status is ExecutionStatus.PARTIAL
    assert [f.token_id for f in result.fills] == ["A-N"]
    assert any("ORDER STATE UNKNOWN" in n for n in result.notes)
    assert not any(n.startswith("recovery") for n in result.notes)


async def test_unknown_state_of_the_first_leg(tmp_path):
    w = World(tmp_path)
    opp = standard_books(w)
    gw = Gateway(w, unknown_on={"A-N"})
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert len(gw.calls) == 1
    assert result.status is ExecutionStatus.FAILED and result.state_unknown is True and result.fills == []


async def test_batch_keeps_known_fills_and_stops_on_unknown_state(tmp_path):
    w = World(tmp_path)
    w.settings.execution.leg_submission = "batch"
    opp = standard_books(w)
    gw = Gateway(w, unknown_on={"B-N"})
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert sorted(c[1] for c in gw.calls) == ["A-N", "B-N", "C-N"]  # no recovery orders
    assert sorted(f.token_id for f in result.fills) == ["A-N", "C-N"]  # both known fills kept
    assert result.state_unknown is True and result.status is ExecutionStatus.PARTIAL


async def test_unknown_state_during_recovery_stops_recovery(tmp_path):
    w = World(tmp_path)
    opp = standard_books(w)
    gw = Gateway(w, fail={"B-N": 1}, unknown_call=3)  # entry A-N ok, B-N killed, 1st recovery order unknown
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert len(gw.calls) == 3
    assert result.state_unknown is True and result.status is ExecutionStatus.PARTIAL
    assert any(n.startswith("recovery round 1: plan") for n in result.notes)
    assert not any(n.startswith("recovery round 2") for n in result.notes)


# ------------------------------------------------------------------ interruptions


async def test_cancellation_mid_execution_keeps_the_partial_result(tmp_path):
    w = World(tmp_path)
    opp = standard_books(w)
    gw = Gateway(w, hang_on_call=2)  # leg 2 is in flight when the task is cancelled
    executor = Executor(gw, "paper")
    task = asyncio.create_task(executor.execute(opp, w.ctx()))
    for _ in range(50):
        await asyncio.sleep(0)
        if len(gw.calls) == 2:
            break
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    partial = executor.interrupted
    assert isinstance(partial, ExecutionResult)
    assert [f.token_id for f in partial.fills] == ["A-N"]
    assert partial.status is ExecutionStatus.PARTIAL
    assert any("INTERRUPTED" in n for n in partial.notes)
    # a paper order in flight cannot have filled (fills follow the latency)
    assert partial.state_unknown is False


async def test_internal_error_returns_the_fills_made_so_far(tmp_path, monkeypatch):
    w = World(tmp_path)
    opp = standard_books(w)
    executor = Executor(Gateway(w), "paper")

    def broken(*args, **kwargs):
        raise KeyError("bug")

    monkeypatch.setattr(executor, "_recheck", broken)  # fails after the first leg filled
    result = await executor.execute(opp, w.ctx())
    assert [f.token_id for f in result.fills] == ["A-N"]
    assert result.status is ExecutionStatus.PARTIAL
    assert any(n.startswith("internal error KeyError") for n in result.notes)
