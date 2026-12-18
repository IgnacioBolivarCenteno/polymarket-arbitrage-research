"""Positions: early exits without leg risk, cost basis accounting, close races.

Books are written from the NO side unless stated; the YES book is the mirror image.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from apab.arb.detector import RelationshipEvaluator
from apab.config import ExecutionSettings, GeneralSettings, Settings, StrategySettings
from apab.execution.base import OrderStateUnknown
from apab.execution.paper import PaperGateway
from apab.execution.positions import PositionManager
from apab.models import (
    ExecutionResult,
    ExecutionStatus,
    Fill,
    LegPlan,
    Market,
    Opportunity,
    Outcome,
    Position,
    PositionStatus,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    Settlement,
    Side,
)
from apab.polymarket.books import OrderBookStore
from apab.storage.db import Database, utc_now_iso


async def no_sleep(_: float) -> None:
    return None


def market(cid: str) -> Market:
    return Market(condition_id=cid, question=f"Will {cid}?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
                  neg_risk=True, end_date="2026-11-20T00:00:00Z", min_order_size=5.0)


class Env:
    def __init__(self, tmp_path, constraints=("at_most_one(A, B, C)",), aliases="ABC", mode="paper"):
        self.settings = Settings(
            general=GeneralSettings(data_dir=str(tmp_path)),
            strategy=StrategySettings(min_annualized_return=0.0),
            execution=ExecutionSettings(exit_min_profit_usd=0.02),
        )
        self.db = Database(":memory:")
        self.markets = {c: market(c) for c in aliases}
        self.db.upsert_markets(self.markets.values())
        self.by_token = {t: m for m in self.markets.values() for t in (m.yes_token_id, m.no_token_id)}
        self.rel = Relationship(id="rel", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                                markets=[RelationshipMarket(c, c) for c in aliases], constraints=list(constraints))
        self.ev = RelationshipEvaluator(self.rel, self.markets, self.settings)
        self.store = OrderBookStore(clock=lambda: 1000.0)
        self.pm = PositionManager(self.db, self.settings, mode)
        self.mode = mode

    def no_book(self, cid: str, bids, asks=((0.97, 100),)) -> None:
        """Set market ``cid``'s NO bids/asks (never crossed); its YES book is the mirror image."""
        m = self.markets[cid]
        self.store.apply_snapshot(m.no_token_id, list(bids), list(asks), min_order_size=5)
        self.store.apply_snapshot(m.yes_token_id, [(round(1 - p, 6), s) for p, s in asks],
                                  [(round(1 - p, 6), s) for p, s in bids], min_order_size=5)

    def position(self, holdings, cost, payout) -> int:
        return self.db.open_position(Position(relationship_id="rel", mode=self.mode, holdings=dict(holdings),
                                              entry_cost=cost, guaranteed_payout=payout, opened_at=utc_now_iso()))

    async def review(self, gateway):
        return await self.pm.review(self.store, {"rel": self.ev}, gateway)


class Gateway(PaperGateway):
    """PaperGateway with per-token caps on each sell (liquidity that vanished during latency),
    hooks run right after a call filled, and order-state failures. Records every call."""

    def __init__(self, env: Env, *, sell_cap: dict[str, float] | None = None, after=None, unknown_call=None):
        super().__init__(env.store, env.by_token, latency_ms=0.0, sleep=no_sleep)
        self.sell_cap = dict(sell_cap or {})
        self.after = after or {}  # call number -> hook
        self.unknown_call = unknown_call
        self.calls: list[tuple[str, str, float]] = []

    async def sell_fak(self, token_id, limit_price, shares):
        self.calls.append(("SELL", token_id, shares))
        n = len(self.calls)
        if n == self.unknown_call:
            raise OrderStateUnknown("connection reset after the order was sent")
        fill = await super().sell_fak(token_id, limit_price, min(shares, self.sell_cap.get(token_id, shares)))
        if n in self.after:
            self.after[n]()
        return fill

    async def buy_fok(self, token_id, limit_price, shares):
        self.calls.append(("BUY", token_id, shares))
        if len(self.calls) == self.unknown_call:
            raise OrderStateUnknown("timeout")
        return await super().buy_fok(token_id, limit_price, shares)


BASKET = {"A-N": 100.0, "B-N": 100.0, "C-N": 100.0}  # pays >= 200 under at_most_one(A, B, C)


# ------------------------------------------------------------------ exit leg risk


async def test_partial_exit_fill_never_leaves_a_naked_leg(tmp_path):
    env = Env(tmp_path)
    # rich NO bids (0.75 > 2/3): selling the whole basket beats holding it. C-N is the least
    # liquid leg, and only 10 of it actually sell per order (its bids vanish during latency).
    env.no_book("A", bids=[(0.75, 200)])
    env.no_book("B", bids=[(0.75, 200)])
    env.no_book("C", bids=[(0.75, 100)])
    pid = env.position(BASKET, cost=190.0, payout=200.0)
    gw = Gateway(env, sell_cap={"C-N": 10})
    msgs = await env.review(gw)
    pos = env.db.get_position(pid)
    # least liquid leg first, so its failure costs no hedge; each attempt stopped at C-N's
    # partial fill, so A-N and B-N were never sold out from under it. After two failed sells
    # recovery stops trusting C-N's bids and only sells the A-N / B-N surplus over C-N.
    assert gw.calls == [("SELL", "C-N", 100.0), ("SELL", "C-N", 90.0), ("SELL", "A-N", 20.0), ("SELL", "B-N", 20.0)]
    assert pos.status is PositionStatus.OPEN, msgs
    assert pos.holdings == pytest.approx({"A-N": 80.0, "B-N": 80.0, "C-N": 80.0})
    assert pos.guaranteed_payout == pytest.approx(160.0)  # still hedged (not: 0 with 90 naked C-N)
    assert pos.entry_cost == pytest.approx(190.0 - 60 * 0.75)
    assert pos.entry_cost <= pos.guaranteed_payout  # no locked-in loss either
    assert "partial early exit" in msgs[0]


async def test_partial_fill_on_the_last_exit_leg_is_rehedged_not_left_naked(tmp_path):
    """Equal liquidity everywhere, so nothing marks C-N as fragile; A-N and B-N sell in full,
    then C-N fills only 10 of 100 - and keeps doing so although the book still shows its bids.
    Left as it is, that is 90 naked C-N, guaranteed payout 0."""
    env = Env(tmp_path)
    for c in "ABC":  # NO bids 0.75 x 100, NO asks 0.80 x 50
        env.no_book(c, bids=[(0.75, 100)], asks=[(0.80, 50)])
    pid = env.position(BASKET, cost=190.0, payout=200.0)
    gw = Gateway(env, sell_cap={"C-N": 10})
    msgs = await env.review(gw)
    pos = env.db.get_position(pid)
    assert [c[1] for c in gw.calls[:3]] == ["A-N", "B-N", "C-N"]
    # recovery tried C-N once more, then stopped trusting its bids and bought the hedge back
    assert [c for c in gw.calls if c[1] == "C-N"] == [("SELL", "C-N", 100.0), ("SELL", "C-N", 90.0)]
    assert pos.status is PositionStatus.OPEN, msgs
    assert pos.holdings == pytest.approx({"A-N": 50.0, "B-N": 50.0, "C-N": 80.0})
    assert pos.guaranteed_payout == pytest.approx(100.0)  # hedged again
    # worst case -5 (cost basis 190 - 165 + 80 = 105 for 100) instead of -25 with 80 naked C-N
    assert pos.entry_cost == pytest.approx(105.0)


async def test_partial_exit_rehedges_with_the_proceeds(tmp_path):
    env = Env(tmp_path)
    env.no_book("A", bids=[(0.75, 100)], asks=[(0.80, 100)])
    env.no_book("B", bids=[(0.75, 300)])
    env.no_book("C", bids=[(0.75, 300)])
    pid = env.position(BASKET, cost=190.0, payout=200.0)

    def bids_vanish():  # after this order every NO bid is gone: no more selling possible
        for c in "ABC":
            env.no_book(c, bids=[], asks=[(0.80, 100)])

    gw = Gateway(env, sell_cap={"A-N": 10}, after={1: bids_vanish})
    await env.review(gw)
    pos = env.db.get_position(pid)
    buys = [c for c in gw.calls if c[0] == "BUY"]
    assert gw.calls[0][:2] == ("SELL", "A-N") and buys and buys[0][1] == "A-N"
    # sold 10 A-N for 7.5, then bought A-N back with at most those proceeds (7.5 / 0.80)
    assert pos.holdings["A-N"] == pytest.approx(90.0 + 9.37)
    assert pos.guaranteed_payout == pytest.approx(199.37)
    assert pos.entry_cost == pytest.approx(190.0 - 7.5 + 9.37 * 0.80)


async def test_first_exit_order_unfilled_changes_nothing(tmp_path):
    env = Env(tmp_path)
    for c in "ABC":
        env.no_book(c, bids=[(0.75, 200)])
    pid = env.position(BASKET, cost=190.0, payout=200.0)
    gw = Gateway(env, sell_cap={"A-N": 0.0})
    msgs = await env.review(gw)
    assert len(gw.calls) == 1  # stopped at once; nothing filled, so no recovery either
    assert "nothing filled" in msgs[0]
    assert env.db.get_position(pid).holdings == BASKET


# ------------------------------------------------------------------ cost basis


def implies_env(tmp_path) -> tuple[Env, int]:
    """implies(A, B): 100 A-N + 200 B-Y (cost 50) pays at least 100; 100 B-Y are surplus and
    their bids (0.60) pay 60 - more than the whole cost basis."""
    env = Env(tmp_path, constraints=("implies(A, B)",), aliases="AB")
    m = env.markets
    env.store.apply_snapshot(m["B"].yes_token_id, [(0.60, 300)], [(0.65, 100)], min_order_size=5)
    env.store.apply_snapshot(m["B"].no_token_id, [(0.35, 100)], [(0.40, 300)], min_order_size=5)
    env.store.apply_snapshot(m["A"].no_token_id, [], [(0.70, 100)], min_order_size=5)  # no A-N bids
    env.store.apply_snapshot(m["A"].yes_token_id, [(0.30, 100)], [], min_order_size=5)
    return env, env.position({"A-N": 100.0, "B-Y": 200.0}, cost=50.0, payout=100.0)


async def test_profitable_partial_exit_realises_the_excess_instead_of_a_negative_cost(tmp_path):
    env, pid = implies_env(tmp_path)
    msgs = await env.review(Gateway(env))
    pos = env.db.get_position(pid)
    assert pos.status is PositionStatus.OPEN, msgs
    assert pos.holdings == pytest.approx({"A-N": 100.0, "B-Y": 100.0})  # sold the 100 surplus B-Y for 60
    assert pos.entry_cost == 0.0  # never negative (not: -10)
    assert env.db.exposure("paper") == 0.0
    assert env.db.realized_pnl_since("paper", "") == pytest.approx(10.0)  # 60 - 50 realised now
    (part,) = [p for p in env.db.list_positions(status=PositionStatus.CLOSED)]
    assert part.close_reason == f"partial early exit of position {pid}" and part.holdings == {"B-Y": 100.0}
    assert "realised +10.0000" in msgs[0]


async def test_partial_exit_below_cost_basis_realises_nothing(tmp_path):
    env = Env(tmp_path)
    for c, size in zip("ABC", (100, 100, 100), strict=True):
        env.no_book(c, bids=[(0.58, size)])
    pid = env.position({"A-N": 60.0, "B-N": 50.0, "C-N": 50.0}, cost=101.0, payout=100.0)
    await env.review(Gateway(env))
    pos = env.db.get_position(pid)
    assert pos.holdings == pytest.approx({"A-N": 50.0, "B-N": 50.0, "C-N": 50.0})
    assert pos.entry_cost == pytest.approx(101.0 - 10 * 0.58)
    assert env.db.list_positions(status=PositionStatus.CLOSED) == []


# ------------------------------------------------------------------ close races


class RacingGamma:
    """Gamma that lets something else happen to the positions while it is being awaited."""

    def __init__(self, prices: dict[str, tuple[str, str]], during):
        self.prices = prices
        self.during = during

    async def get_markets(self, *, condition_ids=(), **filters):
        self.during()
        return [{"conditionId": c, "closed": True, "outcomes": json.dumps(["Yes", "No"]),
                 "outcomePrices": json.dumps(list(self.prices[c]))} for c in condition_ids if c in self.prices]


A_WINS = {"A": ("1", "0"), "B": ("0", "1"), "C": ("0", "1")}


async def test_resolution_uses_the_holdings_left_after_a_concurrent_exit(tmp_path):
    env = Env(tmp_path)
    pid = env.position({"A-N": 50.0, "B-N": 50.0, "C-N": 50.0}, cost=95.0, payout=100.0)

    def exit_sells_ten_c():  # an early exit sells 10 C-N for 9 while Gamma is awaited
        assert env.db.update_position_holdings(pid, {"A-N": 50.0, "B-N": 50.0, "C-N": 40.0}, 86.0, 90.0)

    await env.pm.check_resolutions(RacingGamma(A_WINS, exit_sells_ten_c))
    pos = env.db.get_position(pid)
    assert pos.status is PositionStatus.CLOSED
    assert pos.exit_value == pytest.approx(90.0)  # B-N 50 + C-N 40, not the stale 100
    assert pos.realized_pnl == pytest.approx(4.0)


async def test_resolution_skips_a_position_closed_meanwhile(tmp_path):
    env = Env(tmp_path)
    pid = env.position({"A-N": 50.0, "B-N": 50.0, "C-N": 50.0}, cost=95.0, payout=100.0)

    def early_exit_closes_it():
        env.db.close_position(pid, 97.0, "early exit")

    msgs = await env.pm.check_resolutions(RacingGamma(A_WINS, early_exit_closes_it))
    pos = env.db.get_position(pid)
    assert pos.close_reason == "early exit" and pos.realized_pnl == pytest.approx(2.0)  # booked once
    assert msgs == []


async def test_exit_into_a_position_closed_meanwhile_is_not_booked(tmp_path):
    env = Env(tmp_path)
    for c in "ABC":
        env.no_book(c, bids=[(0.95, 200)])
    pid = env.position({"A-N": 50.0, "B-N": 50.0, "C-N": 50.0}, cost=95.0, payout=100.0)
    gw = Gateway(env, after={1: lambda: env.db.close_position(pid, 100.0, "resolved")})
    msgs = await env.review(gw)
    pos = env.db.get_position(pid)
    assert pos.close_reason == "resolved" and pos.realized_pnl == pytest.approx(5.0)  # untouched
    assert "already closed elsewhere" in msgs[0] and "not booked" in msgs[0]


async def test_partial_exit_into_a_position_closed_meanwhile_is_not_booked(tmp_path):
    env, pid = implies_env(tmp_path)  # the exit would also realise +10 as a closed row of its own
    gw = Gateway(env, after={1: lambda: env.db.close_position(pid, 100.0, "resolved")})
    msgs = await env.review(gw)
    pos = env.db.get_position(pid)
    assert pos.close_reason == "resolved" and pos.realized_pnl == pytest.approx(50.0)  # untouched
    assert pos.holdings == {"A-N": 100.0, "B-Y": 200.0} and pos.entry_cost == 50.0
    assert "already closed elsewhere" in msgs[0] and "not booked" in msgs[0]
    assert len(env.db.list_positions()) == 1  # the realised-part row was rolled back too


# ------------------------------------------------------------------ unknown order state during exits


async def test_unknown_state_during_an_exit_stops_the_review_and_trips_the_kill_switch(tmp_path):
    env = Env(tmp_path)
    for c in "ABC":
        env.no_book(c, bids=[(0.95, 400)])
    first = env.position(BASKET, cost=190.0, payout=200.0)
    second = env.position(BASKET, cost=190.0, payout=200.0)
    gw = Gateway(env, unknown_call=2)  # the first sell fills, the second one's fate is unknown
    msgs = await env.review(gw)
    assert len(gw.calls) == 2  # nothing more: no third sell, no recovery, no second position
    pos = env.db.get_position(first)
    assert gw.calls[0][1] == "A-N" and pos.holdings == {"B-N": 100.0, "C-N": 100.0}  # known fill booked
    assert pos.entry_cost == pytest.approx(190.0 - 95.0)
    assert env.db.get_position(second).holdings == BASKET
    assert env.settings.kill_switch_active()
    assert any("ORDER STATE UNKNOWN" in m for m in msgs) and "review stopped" in msgs[-1]
    # while the kill switch exists the review sends nothing at all
    assert (await env.review(gw))[0].startswith("review skipped: kill switch")
    assert len(gw.calls) == 2


async def test_review_waits_for_reconciliation_after_unknown_state(tmp_path):
    env = Env(tmp_path)
    for c in "ABC":
        env.no_book(c, bids=[(0.95, 200)])
    env.position(BASKET, cost=190.0, payout=200.0)
    gw = Gateway(env, unknown_call=1)
    msgs = await env.review(gw)
    assert len(gw.calls) == 1 and env.settings.kill_switch_active()
    assert "nothing filled" in msgs[0] and "ORDER STATE UNKNOWN" in msgs[0]


async def test_cancelled_exit_still_books_what_was_sold(tmp_path):
    env = Env(tmp_path)
    for c in "ABC":
        env.no_book(c, bids=[(0.95, 200)])
    pid = env.position(BASKET, cost=190.0, payout=200.0)
    gate = asyncio.Event()

    class Hanging(Gateway):
        async def sell_fak(self, token_id, limit_price, shares):
            if self.calls:  # the second sell hangs in flight until the review is cancelled
                self.calls.append(("SELL", token_id, shares))
                await gate.wait()
            return await super().sell_fak(token_id, limit_price, shares)

    gw = Hanging(env)
    task = asyncio.create_task(env.review(gw))
    for _ in range(50):
        await asyncio.sleep(0)
        if len(gw.calls) == 2:
            break
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    pos = env.db.get_position(pid)
    assert pos.holdings == {"B-N": 100.0, "C-N": 100.0}  # the A-N sale that did fill is recorded


def test_execution_that_sold_for_more_than_it_paid_opens_at_zero_cost(tmp_path):
    env = Env(tmp_path)
    # bought 100 A-N @ 0.60, recovery sold 80 back @ 0.90 (the bids jumped): net -12 with 20 left
    fills = [Fill("A-N", Side.BUY, 0.60, 100, 0.0), Fill("A-N", Side.SELL, 0.90, 80, 0.0)]
    result = ExecutionResult(ExecutionStatus.PARTIAL, fills, 60.0, -12.0, 0.0)
    opp = Opportunity("rel", [LegPlan("A-N", "A", Outcome.NO, 100, 0.6, 60.0)], 60.0, 100.0, 40.0, 0.66, 100.0,
                      Settlement.RESOLUTION, None, 0.0, 0, 0.0)
    pos = env.pm.open_from_execution(opp, result, execution_id=3)
    assert pos.status is PositionStatus.OPEN and pos.holdings == {"A-N": 20.0}
    assert pos.entry_cost == 0.0 and env.db.exposure("paper") == 0.0
    assert env.db.realized_pnl_since("paper", "") == pytest.approx(12.0)
