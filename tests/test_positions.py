from __future__ import annotations

import json

import pytest

from apab.arb.detector import RelationshipEvaluator
from apab.config import ExecutionSettings, GeneralSettings, Settings, StrategySettings
from apab.execution.paper import PaperGateway
from apab.execution.positions import PositionManager, resolved_prices
from apab.models import (
    ExecutionResult,
    ExecutionStatus,
    Fill,
    LegPlan,
    Market,
    Opportunity,
    Outcome,
    PositionStatus,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    Settlement,
    Side,
)
from apab.polymarket.books import OrderBookStore
from apab.storage.db import Database


async def no_sleep(_: float) -> None:
    return None


def market(cid):
    return Market(condition_id=cid, question=f"Will {cid}?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
                  neg_risk=True, end_date="2026-11-20T00:00:00Z", min_order_size=5.0)


def put_market(store, m, yes_bids=(), yes_asks=()):
    store.apply_snapshot(m.yes_token_id, list(yes_bids), list(yes_asks), min_order_size=5)
    store.apply_snapshot(m.no_token_id, [(round(1 - p, 6), s) for p, s in yes_asks],
                         [(round(1 - p, 6), s) for p, s in yes_bids], min_order_size=5)


class Env:
    def __init__(self, tmp_path, mode="paper"):
        self.settings = Settings(
            general=GeneralSettings(data_dir=str(tmp_path)),
            strategy=StrategySettings(min_annualized_return=0.0),
            execution=ExecutionSettings(exit_min_profit_usd=0.02),
        )
        self.db = Database(":memory:")
        self.markets = {c: market(c) for c in "ABC"}
        self.db.upsert_markets(self.markets.values())
        self.by_token = {t: m for m in self.markets.values() for t in (m.yes_token_id, m.no_token_id)}
        self.rel = Relationship(id="rel", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                                markets=[RelationshipMarket(c, c) for c in "ABC"],
                                constraints=["at_most_one(A, B, C)"])
        self.ev = RelationshipEvaluator(self.rel, self.markets, self.settings)
        self.store = OrderBookStore(clock=lambda: 1000.0)
        self.pm = PositionManager(self.db, self.settings, mode)
        self.gw = PaperGateway(self.store, self.by_token, latency_ms=0, sleep=no_sleep)

    def books(self, no_bids=(0.58, 0.58, 0.67), size=100):
        """NO bids per market via mirrored YES asks; NO asks at 0.60/0.60/0.70 (higher when the
        NO bid is above that, so no book is ever crossed)."""
        yes_bids = (0.40, 0.40, 0.30)
        for c, nb, yb in zip("ABC", no_bids, yes_bids, strict=True):
            yb = min(yb, round(1 - nb - 0.01, 6))  # YES bid below the YES ask (= NO ask above the NO bid)
            put_market(self.store, self.markets[c], yes_bids=[(yb, 50)], yes_asks=[(round(1 - nb, 6), size)])


def opportunity(settlement=Settlement.CONVERT, shares=50.0):
    legs = [LegPlan(f"{c}-N", c, Outcome.NO, shares, p, shares * p) for c, p in zip("ABC", (0.6, 0.6, 0.7), strict=True)]
    return Opportunity("rel", legs, 95.0, 100.0, 5.0, 5 / 95, 150.0, settlement, "2026-11-20T00:00:00Z",
                       0.0, 0, 0.0)


def result(status=ExecutionStatus.FILLED, holdings=None, cost=95.0, payout=100.0):
    holdings = holdings if holdings is not None else {"A-N": 50, "B-N": 50, "C-N": 50}
    fills = [Fill(t, Side.BUY, 0.6, s, 0.0) for t, s in holdings.items()]
    return ExecutionResult(status, fills, 95.0, cost, payout)


# ---------------------------------------------------------------------------- opening


def test_paper_convert_closes_immediately_with_onchain_settlement(tmp_path):
    env = Env(tmp_path)
    env.settings.execution.onchain_settlement = True
    pos = env.pm.open_from_execution(opportunity(), result(), execution_id=7)
    assert pos.status is PositionStatus.CLOSED
    assert pos.exit_value == pytest.approx(100.0) and pos.realized_pnl == pytest.approx(5.0)
    assert pos.execution_id == 7 and pos.settlement is Settlement.CONVERT
    assert env.db.exposure("paper") == 0.0


def test_paper_merge_closes_immediately_with_onchain_settlement(tmp_path):
    env = Env(tmp_path)
    env.settings.execution.onchain_settlement = True
    pos = env.pm.open_from_execution(opportunity(Settlement.MERGE), result(holdings={"A-Y": 10, "A-N": 10},
                                                                            cost=9.8, payout=10.0), 1)
    assert pos.status is PositionStatus.CLOSED and pos.realized_pnl == pytest.approx(0.2)


@pytest.mark.parametrize("settlement", [Settlement.CONVERT, Settlement.MERGE])
def test_paper_merge_convert_held_without_onchain_settlement(tmp_path, settlement):
    """No instant paper profit live could not realise (default setting)."""
    env = Env(tmp_path)
    assert env.settings.execution.onchain_settlement is False
    pos = env.pm.open_from_execution(opportunity(settlement), result(), execution_id=7)
    assert pos.status is PositionStatus.OPEN and pos.realized_pnl is None
    assert pos.settlement is Settlement.RESOLUTION  # held like any hold-to-resolution basket
    assert env.db.exposure("paper") == pytest.approx(95.0)
    assert env.db.realized_pnl_since("paper", "") == 0.0


def test_partial_execution_is_held_to_resolution(tmp_path):
    env = Env(tmp_path)
    pos = env.pm.open_from_execution(opportunity(), result(ExecutionStatus.PARTIAL, {"A-N": 50}, 30.0, 0.0), 2)
    assert pos.status is PositionStatus.OPEN
    assert pos.settlement is Settlement.RESOLUTION
    assert pos.holdings == {"A-N": 50}


def test_nothing_held_opens_nothing(tmp_path):
    env = Env(tmp_path)
    r = ExecutionResult(ExecutionStatus.UNWOUND, [Fill("A-N", Side.BUY, 0.6, 50, 0), Fill("A-N", Side.SELL, 0.58, 50, 0)],
                        95.0, 1.0, 0.0)
    assert env.pm.open_from_execution(opportunity(), r, 3) is None
    assert env.pm.open_from_execution(opportunity(), ExecutionResult(ExecutionStatus.FAILED, [], 95, 0, 0), 4) is None
    assert env.db.list_positions() == []


def test_invalid_mode(tmp_path):
    with pytest.raises(ValueError):
        PositionManager(Database(":memory:"), Settings(), "real")


# ---------------------------------------------------------------------------- early exits


def held_position(env, holdings=None, cost=95.0, payout=100.0):
    return env.pm.open_from_execution(opportunity(Settlement.RESOLUTION),
                                      result(ExecutionStatus.FILLED, holdings, cost, payout), 1)


async def test_early_exit_when_bids_are_rich(tmp_path):
    env = Env(tmp_path)
    env.books(no_bids=(0.95, 0.95, 0.95))
    pos = held_position(env)
    msgs = await env.pm.review(env.store, {"rel": env.ev}, env.gw)
    closed = env.db.get_position(pos.id)
    assert closed.status is PositionStatus.CLOSED, msgs
    assert closed.exit_value == pytest.approx(3 * 50 * 0.95)
    assert closed.realized_pnl == pytest.approx(142.5 - 95.0)
    assert closed.close_reason == "early exit"
    assert "closed by early exit" in msgs[0]


async def test_hold_when_bids_do_not_beat_payout(tmp_path):
    env = Env(tmp_path)
    env.books()  # selling everything pays 91.5 < 100 guaranteed
    pos = held_position(env)
    assert await env.pm.review(env.store, {"rel": env.ev}, env.gw) == []
    assert env.db.get_position(pos.id).status is PositionStatus.OPEN


async def test_partial_early_exit_sells_surplus(tmp_path):
    env = Env(tmp_path)
    env.books()
    pos = held_position(env, {"A-N": 60, "B-N": 50, "C-N": 50}, cost=101.0, payout=100.0)
    msgs = await env.pm.review(env.store, {"rel": env.ev}, env.gw)
    p = env.db.get_position(pos.id)
    assert p.status is PositionStatus.OPEN, msgs
    assert p.holdings == pytest.approx({"A-N": 50, "B-N": 50, "C-N": 50})
    assert p.entry_cost == pytest.approx(101.0 - 10 * 0.58)
    assert p.guaranteed_payout == pytest.approx(100.0)
    assert "partial early exit" in msgs[0]


async def test_exit_profit_threshold_respected(tmp_path):
    env = Env(tmp_path)
    env.settings.execution.exit_min_profit_usd = 10.0
    env.books()
    pos = held_position(env, {"A-N": 60, "B-N": 50, "C-N": 50}, cost=101.0, payout=100.0)
    assert await env.pm.review(env.store, {"rel": env.ev}, env.gw) == []  # 5.8 < 10
    assert env.db.get_position(pos.id).holdings["A-N"] == 60


async def test_review_skips_without_evaluator_or_fresh_books(tmp_path):
    env = Env(tmp_path)
    held_position(env)
    msgs = await env.pm.review(env.store, {}, env.gw)
    assert "no evaluator" in msgs[0]
    # no books at all: nothing can be sold, holdings are still counted, nothing happens
    assert await env.pm.review(env.store, {"rel": env.ev}, env.gw) == []


async def test_review_nothing_filled(tmp_path):
    env = Env(tmp_path)
    env.books(no_bids=(0.95, 0.95, 0.95))
    pos = held_position(env)

    class NoFills:
        async def sell_fak(self, *a):
            return None

        async def buy_fok(self, *a):
            return None

    msgs = await env.pm.review(env.store, {"rel": env.ev}, NoFills())
    assert "nothing filled" in msgs[0]
    assert env.db.get_position(pos.id).status is PositionStatus.OPEN


# ---------------------------------------------------------------------------- resolutions


class FakeGamma:
    def __init__(self, markets: dict[str, dict], fail: bool = False):
        self.markets = markets
        self.fail = fail
        self.calls: list[list[str]] = []

    async def get_markets(self, *, condition_ids=(), **filters):
        self.calls.append(list(condition_ids))
        if self.fail:
            raise ConnectionError("gamma down")
        return [self.markets[c] for c in condition_ids if c in self.markets]


def gamma_market(cid, prices, closed=True, outcomes=("Yes", "No"), **extra):
    return {"conditionId": cid, "closed": closed, "outcomes": json.dumps(list(outcomes)),
            "outcomePrices": json.dumps(list(prices)), **extra}


async def test_resolution_payout(tmp_path):
    env = Env(tmp_path)
    pos = held_position(env)
    gamma = FakeGamma({"A": gamma_market("A", ["1", "0"]), "B": gamma_market("B", ["0", "1"]),
                       "C": gamma_market("C", ["0", "1"])})
    msgs = await env.pm.check_resolutions(gamma)
    p = env.db.get_position(pos.id)
    assert p.status is PositionStatus.CLOSED and p.close_reason == "resolved"
    assert p.exit_value == pytest.approx(100.0)  # A-N pays 0, B-N and C-N pay 1
    assert p.realized_pnl == pytest.approx(5.0)
    assert sorted(gamma.calls[0]) == ["A", "B", "C"]
    assert "resolved" in msgs[0]


async def test_resolution_fifty_fifty(tmp_path):
    env = Env(tmp_path)
    pos = held_position(env)
    gamma = FakeGamma({"A": gamma_market("A", ["0.5", "0.5"]), "B": gamma_market("B", ["0", "1"]),
                       "C": gamma_market("C", ["0", "1"])})
    await env.pm.check_resolutions(gamma)
    assert env.db.get_position(pos.id).exit_value == pytest.approx(25 + 50 + 50)


async def test_unresolved_positions_stay_open(tmp_path):
    env = Env(tmp_path)
    pos = held_position(env)
    cases = [
        {"A": gamma_market("A", ["1", "0"]), "B": gamma_market("B", ["0", "1"])},  # C missing
        {"A": gamma_market("A", ["1", "0"]), "B": gamma_market("B", ["0", "1"]),
         "C": gamma_market("C", ["0", "1"], closed=False)},
        {"A": gamma_market("A", ["0.97", "0.03"]), "B": gamma_market("B", ["0", "1"]),
         "C": gamma_market("C", ["0", "1"])},
        {"A": gamma_market("A", ["1", "0"], umaResolutionStatus="proposed"), "B": gamma_market("B", ["0", "1"]),
         "C": gamma_market("C", ["0", "1"])},
    ]
    for markets in cases:
        await env.pm.check_resolutions(FakeGamma(markets))
        assert env.db.get_position(pos.id).status is PositionStatus.OPEN
    msgs = await env.pm.check_resolutions(FakeGamma({}, fail=True))
    assert "failed" in msgs[0]


async def test_unknown_tokens_and_no_positions(tmp_path):
    env = Env(tmp_path)
    assert await env.pm.check_resolutions(FakeGamma({})) == []
    held_position(env, {"zzz": 5}, cost=1.0, payout=0.0)
    msgs = await env.pm.check_resolutions(FakeGamma({}))
    assert "unknown" in msgs[0]


def test_resolved_prices_parsing():
    assert resolved_prices(gamma_market("A", ["1", "0"])) == (1.0, 0.0)
    assert resolved_prices(gamma_market("A", ["1", "0"], outcomes=("No", "Yes"))) == (0.0, 1.0)
    assert resolved_prices({"closed": True, "outcomes": ["Yes", "No"], "outcomePrices": ["0.5", "0.5"]}) == (0.5, 0.5)
    assert resolved_prices(gamma_market("A", ["1", "0"], umaResolutionStatus="resolved")) == (1.0, 0.0)
    assert resolved_prices(gamma_market("A", ["1", "0"], resolutionStatus="active")) is None
    assert resolved_prices(gamma_market("A", ["1", "0"], outcomes=("Up", "Down"))) is None
    assert resolved_prices(gamma_market("A", ["1"], outcomes=("Yes",))) is None
    assert resolved_prices(gamma_market("A", ["x", "0"])) is None
    assert resolved_prices(gamma_market("A", ["nan", "0"])) is None
    assert resolved_prices({"closed": True, "outcomes": "not json", "outcomePrices": "[]"}) is None
    assert resolved_prices(gamma_market("A", ["1", "0"], closed="true")) is None
