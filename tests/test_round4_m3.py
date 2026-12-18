"""Early exits after resolutions, delayed markets and the daily loss limit.

* Early exits (and their recovery) are valued only over the worlds that agree with the final
  resolutions of the relationship's markets, so a basket a resolution made certain is not sold
  below what it now pays.
* No gateway fills an order on a market that delays taker orders, so ladders never include
  one (not for entries, not for exits) whatever ``strategy.max_taker_delay_ms`` says.
* A daily loss limit that is not a finite amount > 0 refuses every new entry.
"""

from __future__ import annotations

import dataclasses
import logging
import math

import pytest
from test_executor import NOW_MS
from test_positions import Env, FakeGamma, gamma_market, held_position, market, no_sleep, put_market
from test_risk import make_settings, opp, unwound
from test_round4_m2_taker_delay import delayed_world

from apab.arb.detector import RelationshipEvaluator
from apab.arb.ladders import build_token_inputs
from apab.config import ExecutionSettings, GeneralSettings, Settings, StrategySettings
from apab.execution import positions
from apab.execution.paper import PaperGateway
from apab.execution.positions import PositionManager
from apab.execution.risk import RiskManager
from apab.models import (
    BookSnapshot,
    Level,
    Position,
    PositionStatus,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
)
from apab.polymarket.books import OrderBookStore
from apab.storage.db import Database, utc_now_iso

# ======================================================================== early exits after resolutions


class ExactlyOne:
    """exactly_one(A, B, C), saved in the database (the resolution check reads its members)."""

    def __init__(self, tmp_path, mode="paper"):
        self.settings = Settings(
            general=GeneralSettings(data_dir=str(tmp_path)),
            strategy=StrategySettings(min_annualized_return=0.0),
            execution=ExecutionSettings(exit_min_profit_usd=0.02),
        )
        self.db = Database(":memory:")
        self.markets = {c: market(c) for c in "ABC"}
        self.db.upsert_markets(self.markets.values())
        self.rel = Relationship(id="rel", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                                markets=[RelationshipMarket(c, c) for c in "ABC"],
                                constraints=["exactly_one(A, B, C)"])
        self.db.save_relationship(self.rel)
        self.ev = RelationshipEvaluator(self.rel, self.markets, self.settings)
        self.store = OrderBookStore(clock=lambda: 1000.0)
        self.pm = PositionManager(self.db, self.settings, mode)
        by_token = {t: m for m in self.markets.values() for t in (m.yes_token_id, m.no_token_id)}
        self.gw = PaperGateway(self.store, by_token, latency_ms=0, sleep=no_sleep)

    def yes_bids(self, a: float, b: float) -> None:
        for cid, bid in (("A", a), ("B", b)):
            put_market(self.store, self.markets[cid], yes_bids=[(bid, 100)], yes_asks=[(bid + 0.05, 100)])

    def hold(self, holdings=None) -> int:
        """YES A + YES B: the C leg of an exactly-one basket failed and recovery held the rest
        (worth 0 in the world 'C wins' while C is open)."""
        holdings = holdings or {"A-Y": 50.0, "B-Y": 50.0}
        return self.db.open_position(Position(relationship_id="rel", mode=self.pm.mode, holdings=holdings,
                                              entry_cost=33.0, guaranteed_payout=0.0, opened_at=utc_now_iso()))

    async def resolve(self, resolved: dict[str, tuple[str, str]]) -> FakeGamma:
        """The resolution check, with ``resolved`` (cid -> Gamma outcome prices) closed for good."""
        for cid in resolved:
            self.markets[cid].closed = True  # what the monitor does on the feed's market_resolved
        gamma = FakeGamma({cid: gamma_market(cid, list(prices)) for cid, prices in resolved.items()})
        await self.pm.check_resolutions(gamma)
        await self.pm.learn_resolutions(gamma)  # what the monitor runs outside its execution lock
        return gamma

    async def review(self) -> list[str]:
        return await self.pm.review(self.store, {"rel": self.ev}, self.gw)


async def test_exit_does_not_sell_a_basket_a_resolution_made_certain_below_its_payout(tmp_path):
    """The claim: C resolved NO, so YES A + YES B now pays 50 for sure. An exit that still valued
    the world 'C wins' (worth 0) would sell both legs at 0.45 for 45."""
    env = ExactlyOne(tmp_path)
    pid = env.hold()
    gamma = await env.resolve({"C": ("0", "1")})
    assert ["C"] in [sorted(set(c) - {"A", "B"}) for c in gamma.calls]  # asked about C, which it does not hold
    env.yes_bids(0.45, 0.45)
    assert await env.review() == []
    pos = env.db.get_position(pid)
    assert pos.status is PositionStatus.OPEN and pos.holdings == {"A-Y": 50.0, "B-Y": 50.0}  # not: sold for 45
    env.yes_bids(0.55, 0.50)  # 52.5 beats the certain 50: still sold
    msgs = await env.review()
    pos = env.db.get_position(pid)
    assert pos.status is PositionStatus.CLOSED and pos.exit_value == pytest.approx(52.5), msgs


@pytest.mark.parametrize("resolved", [
    {},  # C still open: the risk-averse unwind is unchanged
    {"C": ("0.5", "0.5")},  # 50-50 is no world: nothing pinned
    {"C": ("1", "0")},  # C won: YES A + YES B is worthless, sold at any bid
])
async def test_exit_unchanged_when_no_resolution_pins_the_remainder(tmp_path, resolved):
    env = ExactlyOne(tmp_path)
    pid = env.hold()
    await env.resolve(resolved)
    env.yes_bids(0.45, 0.45)
    msgs = await env.review()
    pos = env.db.get_position(pid)
    assert pos.status is PositionStatus.CLOSED and pos.exit_value == pytest.approx(45.0), msgs


async def test_exit_and_its_result_use_the_resolved_worlds(tmp_path):
    """With C resolved NO only the 10 surplus YES B are sold, and the payout recorded for what is
    left (the exit's guaranteed payout) is the certain 50, not the 0 of the world 'C wins'."""
    env = ExactlyOne(tmp_path)
    pid = env.hold({"A-Y": 50.0, "B-Y": 60.0})
    await env.resolve({"C": ("0", "1")})
    env.yes_bids(0.45, 0.50)
    msgs = await env.review()
    pos = env.db.get_position(pid)
    assert pos.status is PositionStatus.OPEN, msgs  # not: everything sold for 52.5 < 55
    assert pos.holdings == pytest.approx({"A-Y": 50.0, "B-Y": 50.0})
    assert pos.guaranteed_payout == pytest.approx(50.0)
    assert pos.entry_cost == pytest.approx(33.0 - 5.0)


def test_resolutions_that_contradict_the_logic_keep_every_world(tmp_path, caplog, monkeypatch):
    monkeypatch.setattr(positions, "_CONTRADICTIONS_LOGGED", set())  # logged once per process
    env = ExactlyOne(tmp_path)
    space = env.ev.space
    restrict_to_resolved = positions.restrict_to_resolved
    assert restrict_to_resolved(space, env.rel, {}) is space
    assert {s for s in restrict_to_resolved(space, env.rel, {"C": False}).states} == {
        s for s in space.states if not s[space.index("C")]}
    with caplog.at_level(logging.ERROR):
        assert restrict_to_resolved(space, env.rel, {"A": True, "C": True}) is space
    assert "no feasible world" in caplog.text



# ======================================================================== markets that delay taker orders


def two_markets(delay_ms: int):
    delayed = dataclasses.replace(market("A"), taker_delay_ms=delay_ms)
    other = market("B")
    rel = Relationship(id="r", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                       markets=[RelationshipMarket("A", "A"), RelationshipMarket("B", "B")],
                       constraints=["at_most_one(A, B)"])
    books = {t: BookSnapshot(t, (Level(0.4, 10),), (Level(0.5, 10),))
             for m in (delayed, other) for t in (m.yes_token_id, m.no_token_id)}
    return rel, {"A": delayed, "B": other}, books


@pytest.mark.parametrize("max_delay", [0, 250, 10_000])
def test_ladders_never_include_a_market_that_delays_taker_orders(max_delay):
    rel, markets, books = two_markets(250)
    settings = Settings(strategy=StrategySettings(max_taker_delay_ms=max_delay))
    assert {t.alias for t in build_token_inputs(rel, markets, books, settings)} == {"B"}  # not: A too (>= 250)
    assert {t.alias for t in build_token_inputs(rel, markets, books, settings, include_bids=True)} == {"B"}
    rel, markets, books = two_markets(0)
    assert {t.alias for t in build_token_inputs(rel, markets, books, settings)} == {"A", "B"}


async def test_the_detector_proposes_no_basket_on_delayed_markets(tmp_path):
    w = delayed_world(tmp_path, {"A": 1000, "B": 1000, "C": 1000})  # max_taker_delay_ms raised to 1000
    res = w.ev.evaluate(w.store, budget=1000.0, now_mono=w.clock(), now_ms=NOW_MS)
    assert res.opportunity is None and res.reason == "no ask liquidity"  # not: the A/B/C NO basket,
    # which the executor then aborts


class Recording:
    """A paper gateway that records every order it is sent."""

    def __init__(self, inner: PaperGateway):
        self.inner = inner
        self.calls: list[tuple[str, str]] = []

    def __getattr__(self, name):
        return getattr(self.inner, name)

    async def buy_fok(self, token_id, limit_price, shares, **kw):
        self.calls.append(("BUY", token_id))
        return await self.inner.buy_fok(token_id, limit_price, shares, **kw)

    async def sell_fak(self, token_id, limit_price, shares, **kw):
        self.calls.append(("SELL", token_id))
        return await self.inner.sell_fak(token_id, limit_price, shares, **kw)


async def test_an_exit_plans_no_sell_on_a_market_that_started_delaying_after_entry(tmp_path):
    """Rich bids would sell the whole NO basket, but C now delays taker orders: no order there
    would ever fill, and selling only A and B leaves C's NO worth 0 in the world 'C wins' - so
    the basket is held to resolution and no order is sent."""
    env = Env(tmp_path)
    env.settings.strategy.max_taker_delay_ms = 1000
    env.books(no_bids=(0.95, 0.95, 0.95))
    pos = held_position(env)
    env.markets["C"] = dataclasses.replace(env.markets["C"], taker_delay_ms=1000)
    env.ev = RelationshipEvaluator(env.rel, env.markets, env.settings)
    gw = Recording(env.gw)
    msgs = await env.pm.review(env.store, {"rel": env.ev}, gw)
    assert gw.calls == [], msgs  # not: a sell of C-N that never fills (on the exchange: cancelled)
    p = env.db.get_position(pos.id)
    assert p.status is PositionStatus.OPEN and p.holdings == {"A-N": 50, "B-N": 50, "C-N": 50}


# ======================================================================== the daily loss limit


@pytest.mark.parametrize("limit", [math.nan, math.inf, 0.0, -1.0, None])
def test_an_invalid_daily_loss_limit_refuses_every_entry(tmp_path, limit, caplog):
    """Settings built in code or changed after loading skip the config validator. NaN and inf
    never tripped (every comparison with them is false or never reached); 0 wrote the kill switch
    every UTC day with nothing lost."""
    s = make_settings(tmp_path)
    s.risk.daily_loss_limit_usd = limit
    db = Database(":memory:")
    risk = RiskManager(s, db, "paper")
    with caplog.at_level(logging.CRITICAL):
        decision = risk.entry_budget()
        assert not decision.ok and "daily_loss_limit_usd" in decision.reason, decision
        assert risk.entry_budget().reason == decision.reason
    assert caplog.text.count("daily_loss_limit_usd") == 1  # logged once, not at every evaluation
    check = risk.check_entry(opp())
    assert not check.ok and "daily_loss_limit_usd" in check.reason
    assert risk.realised_loss_breach() is None and risk.check_realised_loss() is None  # no comparison
    risk.on_execution(unwound(10.0, 9.8))  # never raises (a 0.2 loss: no unwind stop); no comparison either
    assert not s.kill_switch_active()  # a configuration error, not a trading loss: exits go on
    assert not risk.entry_budget().ok
    db.close()


def test_a_valid_daily_loss_limit_is_unchanged(tmp_path):
    s = make_settings(tmp_path)
    db = Database(":memory:")
    assert RiskManager(s, db, "paper").entry_budget().ok
    db.close()
