"""Paper FOK semantics and early exits around resolutions.

* A paper FOK BUY is never more optimistic than the exchange's semantics. On the exchange,
  a FOK BUY that fills below its limit may spend its whole makerAmount (shares x limit)
  and receive more shares; the extra shares sit on one leg and do not raise the basket's
  guaranteed payout. Paper therefore books exactly ``shares`` at the limit price (the most such
  an order may spend for the fewest shares it may receive), consumes the liquidity a
  price-improved fill would take, and books a fee no fill of the order could exceed.
* An early exit (and its recovery) never trades a market Gamma reported resolved: its
  book is closed on the exchange, so the store's last book is stale; its tokens are held to
  redemption and valued at their resolved payout.
* While a member market of the relationship is closed or in resolution but Gamma has not
  reported its resolution final, that relationship's early exits are held: the resolution may
  already have ruled out the worlds the exit would be valued over.
"""

from __future__ import annotations

import pytest
from test_executor import NOW_MS
from test_positions import FakeGamma, gamma_market, market, no_sleep, put_market

from apab.arb.detector import RelationshipEvaluator
from apab.config import ExecutionSettings, GeneralSettings, Settings, StrategySettings
from apab.execution.base import ExecutionContext, Executor
from apab.execution.paper import PaperGateway
from apab.execution.positions import PositionManager
from apab.models import (
    ExecutionStatus,
    Market,
    Position,
    PositionStatus,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
)
from apab.polymarket.books import OrderBookStore
from apab.storage.db import Database, utc_now_iso


def make_settings(tmp_path) -> Settings:
    return Settings(general=GeneralSettings(data_dir=str(tmp_path)),
                    strategy=StrategySettings(min_annualized_return=0.0),
                    execution=ExecutionSettings(paper_latency_ms=0.0, exit_min_profit_usd=0.02))


# ------------------------------------------------------------------------------------- paper FOK BUYs


def fee_market(cid: str, rate: float) -> Market:
    m = market(cid)
    m.fees_enabled, m.fee_rate, m.fee_exponent = True, rate, 1.0
    return m


def paper(markets, books):
    """A paper gateway over ``books`` (token -> (bids, asks))."""
    store = OrderBookStore(clock=lambda: 1000.0)
    for token, (bids, asks) in books.items():
        store.apply_snapshot(token, list(bids), list(asks), min_order_size=5)
    by_token = {t: m for m in markets for t in (m.yes_token_id, m.no_token_id)}
    return store, PaperGateway(store, by_token, latency_ms=0.0, sleep=no_sleep)


async def test_fok_buy_walking_below_its_limit_is_booked_at_the_limit():
    # A FOK BUY of 50.26 @ <= 0.60 walks 20 @ 0.58 + 30.26 @ 0.60 (29.756 USDC). The exchange may spend its
    # whole makerAmount, 50.26 x 0.60 = 30.156, for ~50.93 shares: paper books that spend for
    # exactly the shares ordered.
    _, gw = paper([market("A")], {"A-N": ([], [(0.58, 20), (0.60, 100)])})
    fill = await gw.buy_fok("A-N", 0.60, 50.26)
    assert fill is not None
    assert fill.shares == pytest.approx(50.26)  # never more shares than ordered
    assert fill.price == pytest.approx(0.60)  # was 0.59204, the walked average
    assert fill.shares * fill.price == pytest.approx(30.156)


async def test_price_improved_fok_buy_consumes_what_a_live_fill_could_take():
    store, gw = paper([market("A")], {"A-N": ([], [(0.58, 20), (0.60, 100)])})
    await gw.buy_fok("A-N", 0.60, 50.26)
    surplus = 50.26 * 0.60 - (20 * 0.58 + 30.26 * 0.60)  # 0.40 USDC buys 0.6667 more shares at 0.60
    assert gw.consumed()[("A-N", "ask", 0.58)] == pytest.approx(20)
    assert gw.consumed()[("A-N", "ask", 0.6)] == pytest.approx(30.26 + surplus / 0.60)  # was 30.26
    # so paper cannot buy again the shares an exchange fill may already have taken
    assert gw.view("A-N", store.get("A-N")).asks[0].size == pytest.approx(100 - 30.26 - surplus / 0.60)


async def test_price_improved_fok_buy_fee_covers_both_live_semantics():
    rate = 0.04
    _, gw = paper([fee_market("A", rate)], {"A-N": ([], [(0.58, 20), (0.60, 100)])})
    fill = await gw.buy_fok("A-N", 0.60, 50.26)

    def f(p: float) -> float:
        return rate * p * (1 - p)

    walked = 20 * f(0.58) + 30.26 * f(0.60)  # the fee paper booked before (exactly the shares ordered)
    improved_shares = 20 + (50.26 * 0.60 - 20 * 0.58) / 0.60  # spends the whole makerAmount
    improved = 20 * f(0.58) + (improved_shares - 20) * f(0.60)
    live_booked = improved_shares * f(50.26 * 0.60 / improved_shares)  # an exchange fill's fee at its average price
    assert fill.fee >= walked and fill.fee >= improved - 1e-12
    assert fill.fee >= live_booked - 1e-12  # was 0.48538 < 0.49197
    assert fill.fee <= improved_shares * f(0.58) + 1e-12  # the bound: the highest fee per share in range


async def test_fok_buy_filled_at_its_limit_is_unchanged():
    rate = 0.04
    _, gw = paper([fee_market("A", rate)], {"A-N": ([], [(0.60, 100)])})
    fill = await gw.buy_fok("A-N", 0.60, 50)
    assert fill.shares == pytest.approx(50) and fill.price == pytest.approx(0.60)
    assert fill.fee == pytest.approx(50 * rate * 0.6 * 0.4)
    assert gw.consumed()[("A-N", "ask", 0.6)] == pytest.approx(50)


async def test_fok_buy_without_enough_liquidity_is_still_killed():
    _, gw = paper([market("A")], {"A-N": ([], [(0.58, 20), (0.60, 10)])})
    assert await gw.buy_fok("A-N", 0.60, 50) is None
    assert gw.consumed() == {}


async def test_paper_basket_is_not_more_optimistic_than_a_price_improved_live_fill(tmp_path):
    """The verifier's t05b basket: an exchange fill (spending each FOK BUY's whole makerAmount) books a
    guaranteed +5.0260 for 95.494; paper booked +5.4260 for 95.094."""
    settings = make_settings(tmp_path)
    markets = {c: market(c) for c in "ABC"}
    rel = Relationship(id="rel", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                       markets=[RelationshipMarket(c, c) for c in "ABC"], constraints=["at_most_one(A, B, C)"])
    store = OrderBookStore(clock=lambda: 1000.0)
    put_market(store, markets["A"], yes_bids=[(0.42, 20), (0.40, 40)], yes_asks=[(0.44, 100)])
    put_market(store, markets["B"], yes_bids=[(0.40, 200)], yes_asks=[(0.42, 100)])
    put_market(store, markets["C"], yes_bids=[(0.30, 200)], yes_asks=[(0.33, 100)])
    ev = RelationshipEvaluator(rel, markets, settings)
    opp = ev.evaluate(store, budget=95.5, now_mono=1000.0, now_ms=NOW_MS).opportunity
    assert opp is not None
    by_token = {t: m for m in markets.values() for t in (m.yes_token_id, m.no_token_id)}
    gw = PaperGateway(store, by_token, latency_ms=0.0, sleep=no_sleep)
    res = await Executor(gw, "paper").execute(opp, ExecutionContext(rel, ev.space, markets, store, settings,
                                                                    budget=95.5))
    assert res.status is ExecutionStatus.FILLED
    assert res.guaranteed_payout == pytest.approx(100.52)
    assert res.actual_cost == pytest.approx(95.494)  # was 95.094
    assert res.guaranteed_payout - res.actual_cost <= 5.026 + 1e-6  # was +5.4260


# ------------------------------------------------------------------------------- resolved and resolving markets


class Env:
    """exactly_one(A, B, C) on negRisk markets, with a paper gateway that records its orders."""

    def __init__(self, tmp_path):
        self.settings = make_settings(tmp_path)
        self.db = Database(":memory:")
        self.markets = {c: market(c) for c in "ABC"}
        self.db.upsert_markets(self.markets.values())
        self.by_token = {t: m for m in self.markets.values() for t in (m.yes_token_id, m.no_token_id)}
        self.rel = Relationship(id="rel", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                                markets=[RelationshipMarket(c, c) for c in "ABC"],
                                constraints=["exactly_one(A, B, C)"])
        assert self.db.save_relationship(self.rel)
        self.ev = RelationshipEvaluator(self.rel, self.markets, self.settings)
        self.store = OrderBookStore(clock=lambda: 1000.0)
        self.pm = PositionManager(self.db, self.settings, "paper")
        self.orders: list[tuple[str, str, float, float]] = []
        env = self

        class Recording(PaperGateway):
            async def buy_fok(self, token_id, limit_price, shares, **kw):
                env.orders.append(("BUY", token_id, limit_price, shares))
                return await super().buy_fok(token_id, limit_price, shares, **kw)

            async def sell_fak(self, token_id, limit_price, shares, **kw):
                env.orders.append(("SELL", token_id, limit_price, shares))
                return await super().sell_fak(token_id, limit_price, shares, **kw)

        self.gw = Recording(self.store, self.by_token, latency_ms=0.0, sleep=no_sleep)

    def book(self, cid, bids, asks):
        put_market(self.store, self.markets[cid], yes_bids=bids, yes_asks=asks)

    def position(self, holdings, cost, payout) -> int:
        return self.db.open_position(Position(relationship_id="rel", mode="paper", holdings=holdings,
                                              entry_cost=cost, guaranteed_payout=payout, opened_at=utc_now_iso()))

    async def review(self):
        return await self.pm.review(self.store, {"rel": self.ev}, self.gw)


def final(cid, prices, **extra):
    return gamma_market(cid, prices, umaResolutionStatus="resolved", **extra)


def still_open(cid):
    return gamma_market(cid, ("0.5", "0.5"), closed=False)


async def test_exit_never_sells_a_token_of_a_market_gamma_reported_resolved(tmp_path):
    """The verifier's paper-honesty scenario: A resolved YES on Gamma (A-NO is worthless) but the
    feed never closed A, so the store still shows A-NO's last bids. Selling 10 A-NO at 0.58 booked
    +5.80 that could never be received (A's book is closed on the exchange)."""
    env = Env(tmp_path)
    env.book("A", bids=[(0.40, 50)], asks=[(0.42, 100)])  # A-N bids 0.58 (stale)
    env.book("B", bids=[(0.30, 50)], asks=[(0.33, 100)])
    env.book("C", bids=[(0.20, 50)], asks=[(0.25, 100)])
    pid = env.position({"A-N": 10.0, "B-N": 10.0, "C-N": 10.0}, cost=19.0, payout=20.0)
    gamma = FakeGamma({"A": final("A", ("1", "0")), "B": still_open("B"), "C": still_open("C")})
    assert await env.pm.learn_resolutions(gamma) == {"A": True}
    assert env.ev.markets["A"].tradeable  # what the monitor's markets still say
    msgs = await env.review()
    assert env.orders == [], msgs  # not: SELL 10 A-N @ 0.58
    pos = env.db.get_position(pid)
    assert pos.status is PositionStatus.OPEN and pos.exit_value is None
    assert pos.holdings == {"A-N": 10.0, "B-N": 10.0, "C-N": 10.0}


async def test_exit_still_sells_the_open_markets_of_a_partly_resolved_relationship(tmp_path):
    """The resolved market's tokens are held to redemption, valued at their payout; the others
    still trade when their bids beat what they now pay."""
    env = Env(tmp_path)
    env.book("A", bids=[(0.40, 50)], asks=[(0.42, 100)])  # stale: A resolved NO
    env.book("B", bids=[(0.60, 50)], asks=[(0.62, 100)])
    env.book("C", bids=[(0.20, 50)], asks=[(0.25, 100)])
    pid = env.position({"A-Y": 10.0, "B-Y": 10.0}, cost=8.0, payout=0.0)
    gamma = FakeGamma({"A": final("A", ("0", "1")), "B": still_open("B"), "C": still_open("C")})
    assert await env.pm.learn_resolutions(gamma) == {"A": False}
    await env.review()
    # A-Y pays 0 for certain and is never offered to A's stale bids; B-Y sells at its live bid,
    # since holding it pays 10 only in the world B wins (worst case 0).
    assert [o[:2] for o in env.orders] == [("SELL", "B-Y")]
    pos = env.db.get_position(pid)
    assert pos.holdings.get("A-Y") == pytest.approx(10.0)


async def test_exit_never_sells_a_token_of_a_market_that_resolved_fifty_fifty(tmp_path):
    """A 50-50 resolution pins no world, but its book is closed too: A-NO pays 0.50 per share
    whatever the stale bids say."""
    env = Env(tmp_path)
    env.book("A", bids=[(0.02, 50)], asks=[(0.05, 100)])  # A-N bids 0.95 (stale)
    env.book("B", bids=[(0.30, 50)], asks=[(0.33, 100)])
    env.book("C", bids=[(0.20, 50)], asks=[(0.25, 100)])
    pid = env.position({"A-N": 10.0}, cost=5.0, payout=0.0)
    gamma = FakeGamma({"A": final("A", ("0.5", "0.5")), "B": still_open("B"), "C": still_open("C")})
    assert await env.pm.learn_resolutions(gamma) == {}  # a 50-50 one pins no world
    await env.review()
    assert env.orders == []  # not: SELL 10 A-N @ 0.95
    assert env.db.get_position(pid).holdings == {"A-N": 10.0}
    assert env.pm.resolved_outcomes == {}
    # learned once: not asked again
    await env.pm.learn_resolutions(gamma)
    assert "A" not in gamma.calls[-1]


async def u12_scenario(env, gamma, *, feed_closes_c=True):
    """exactly_one(A, B, C); the position holds YES_A 50 + YES_B 50 (C leg missing). C resolves NO:
    the feed closes C at once; Gamma answers with ``gamma``. Then bids of 0.45 appear on A and B -
    45 for a pair certain to pay 50 once C's NO is final."""
    env.book("A", bids=[], asks=[(0.50, 100)])
    env.book("B", bids=[], asks=[(0.50, 100)])
    env.book("C", bids=[(0.01, 100)], asks=[(0.02, 100)])
    pid = env.position({"A-Y": 50.0, "B-Y": 50.0}, cost=33.0, payout=0.0)
    assert await env.review() == []
    if feed_closes_c:
        env.markets["C"].closed = True
    learned = await env.pm.learn_resolutions(gamma)
    env.book("A", bids=[(0.45, 100)], asks=[(0.50, 100)])
    env.book("B", bids=[(0.45, 100)], asks=[(0.50, 100)])
    return pid, learned


@pytest.mark.parametrize("status", ["proposed", "disputed"])
async def test_exit_is_held_while_a_closed_member_is_not_final_on_gamma(tmp_path, status):
    env = Env(tmp_path)
    gamma = FakeGamma({"A": still_open("A"), "B": still_open("B"),
                       "C": gamma_market("C", ("0", "1"), umaResolutionStatus=status)})
    pid, learned = await u12_scenario(env, gamma)
    assert learned == {}
    msgs = await env.review()
    assert env.orders == []  # not: sold for 45 what pays 50 for certain
    assert env.db.get_position(pid).exit_value is None
    assert len(msgs) == 1 and "early exit held" in msgs[0] and "C" in msgs[0]
    assert await env.review() == []  # reported once, not at every review
    assert env.orders == []


async def test_exit_is_held_while_gamma_has_not_closed_a_feed_resolved_member_yet(tmp_path):
    env = Env(tmp_path)
    gamma = FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": still_open("C")})
    pid, learned = await u12_scenario(env, gamma)
    assert learned == {}
    msgs = await env.review()
    assert env.orders == [] and env.db.get_position(pid).exit_value is None
    assert "early exit held" in msgs[0]


async def test_exit_is_held_when_only_gamma_reports_a_member_closed(tmp_path):
    """The feed missed C's market_resolved: Gamma's closed (not final) answer holds the exit."""
    env = Env(tmp_path)
    gamma = FakeGamma({"A": still_open("A"), "B": still_open("B"),
                       "C": gamma_market("C", ("0", "1"), umaResolutionStatus="proposed")})
    pid, learned = await u12_scenario(env, gamma, feed_closes_c=False)
    assert learned == {} and env.ev.markets["C"].tradeable
    msgs = await env.review()
    assert env.orders == [] and env.db.get_position(pid).exit_value is None
    assert "early exit held" in msgs[0]


async def test_exit_is_held_while_a_member_is_in_uma_resolution(tmp_path):
    env = Env(tmp_path)
    gamma = FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": still_open("C")})
    pid, _ = await u12_scenario(env, gamma, feed_closes_c=False)
    env.markets["C"].resolution_status = "proposed"  # as the catalog stores Gamma's umaResolutionStatus
    msgs = await env.review()
    assert env.orders == [] and "early exit held" in msgs[0]


async def test_held_exit_resumes_with_pinned_worlds_once_gamma_reports_the_resolution_final(tmp_path):
    env = Env(tmp_path)
    pending = FakeGamma({"A": still_open("A"), "B": still_open("B"),
                         "C": gamma_market("C", ("0", "1"), umaResolutionStatus="proposed")})
    pid, _ = await u12_scenario(env, pending)
    assert "early exit held" in (await env.review())[0]
    resolved = FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": final("C", ("0", "1"))})
    assert await env.pm.learn_resolutions(resolved) == {"C": False}
    assert await env.review() == []  # pinned: the pair pays 50 for certain, 45 is not enough
    assert env.orders == []
    env.book("A", bids=[(0.55, 100)], asks=[(0.60, 100)])
    env.book("B", bids=[(0.55, 100)], asks=[(0.60, 100)])
    await env.review()
    assert env.db.get_position(pid).exit_value == pytest.approx(55.0)  # 55 beats the certain 50


async def test_gamma_reopened_member_releases_the_hold(tmp_path):
    """A pending status comes only from Gamma's latest answer about that market."""
    env = Env(tmp_path)
    pending = FakeGamma({"A": still_open("A"), "B": still_open("B"),
                         "C": gamma_market("C", ("0", "1"), umaResolutionStatus="proposed")})
    pid, _ = await u12_scenario(env, pending, feed_closes_c=False)
    assert "early exit held" in (await env.review())[0]
    await env.pm.learn_resolutions(FakeGamma({"A": still_open("A"), "B": still_open("B"), "C": still_open("C")}))
    await env.review()
    assert env.db.get_position(pid).exit_value == pytest.approx(45.0)  # unpinned again: worst case 0
    # an answer that leaves C out does not release a hold
    env2 = Env(tmp_path)
    pid2, _ = await u12_scenario(env2, pending, feed_closes_c=False)
    await env2.pm.learn_resolutions(FakeGamma({"A": still_open("A"), "B": still_open("B")}))
    assert "early exit held" in (await env2.review())[0]
    assert env2.orders == [] and env2.db.get_position(pid2).exit_value is None


async def test_resolution_check_of_held_markets_records_pending_ones_too(tmp_path):
    env = Env(tmp_path)
    env.book("A", bids=[(0.45, 100)], asks=[(0.50, 100)])
    env.book("B", bids=[(0.45, 100)], asks=[(0.50, 100)])
    env.book("C", bids=[(0.01, 100)], asks=[(0.02, 100)])
    env.position({"A-Y": 50.0, "B-Y": 50.0, "C-Y": 1.0}, cost=33.0, payout=1.0)
    gamma = FakeGamma({"A": still_open("A"), "B": still_open("B"),
                       "C": gamma_market("C", ("0", "1"), umaResolutionStatus="proposed")})
    await env.pm.check_resolutions(gamma)
    msgs = await env.review()
    assert env.orders == [] and "early exit held" in msgs[0]
