"""Observe mode, evaluation side: RelationshipEvaluator.gate_failures / best_plan / token_inputs /
with_settings, and the negRisk quick filter (incl. its randomized soundness property)."""

import random
from datetime import UTC, datetime

import pytest

from apab.arb.detector import RelationshipEvaluator, parse_end_ms
from apab.arb.fees import FeeSchedule
from apab.config import ExecutionSettings, Settings, StrategySettings
from apab.models import (
    BookSnapshot,
    Level,
    Market,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    Settlement,
)
from apab.observe.quickfilter import partition_shape, quick_filter
from apab.observe.recorder import relaxed_settings
from apab.polymarket.books import OrderBookStore

NOW_MS = parse_end_ms("2026-11-03T00:00:00Z")
DAY_MS = 86_400_000
FAR = "2026-11-20T00:00:00Z"  # 17 days out


class Clock:
    def __init__(self, t: float = 1000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t


def iso_in(ms: int) -> str:
    return datetime.fromtimestamp((NOW_MS + ms) / 1000, tz=UTC).isoformat()


def market(cid, *, end_date=FAR, **kw):
    kw.setdefault("neg_risk", True)
    return Market(condition_id=cid, question=f"Will {cid}?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
                  end_date=end_date, min_order_size=kw.pop("min_order_size", 5.0), **kw)


def relationship(cids, constraints=None, rid="rel"):
    return Relationship(
        id=rid, kind=RelationshipKind.NEGRISK_PARTITION, title="t",
        markets=[RelationshipMarket(alias=c, condition_id=c) for c in cids],
        constraints=constraints if constraints is not None else [f"at_most_one({', '.join(cids)})"],
    )


def put_market(store, m, yes_bids=(), yes_asks=()):
    """The YES book and its mirrored NO view (a NO ask at 1-p is a YES bid at p)."""
    store.apply_snapshot(m.yes_token_id, list(yes_bids), list(yes_asks), min_order_size=5)
    store.apply_snapshot(m.no_token_id, [(round(1 - p, 6), s) for p, s in yes_asks],
                         [(round(1 - p, 6), s) for p, s in yes_bids], min_order_size=5)


def settings(**strategy):
    base = {"min_annualized_return": 0.15, "max_days_to_resolution": 90.0}
    base.update(strategy)
    return Settings(strategy=StrategySettings(**base), execution=ExecutionSettings())


@pytest.fixture
def negrisk():
    """3-question negRisk event: NO asks 0.60/0.60/0.70 (50 shares) cost 1.90 per set paying >= 2."""
    clock = Clock()
    store = OrderBookStore(clock=clock)
    mk = {c: market(c) for c in ("A", "B", "C")}
    put_market(store, mk["A"], yes_bids=[(0.40, 50), (0.35, 100)], yes_asks=[(0.42, 100)])
    put_market(store, mk["B"], yes_bids=[(0.40, 50), (0.35, 100)], yes_asks=[(0.42, 100)])
    put_market(store, mk["C"], yes_bids=[(0.30, 50), (0.20, 100)], yes_asks=[(0.33, 100)])
    return store, clock, mk, relationship(["A", "B", "C"])


# ----------------------------------------------------------------------------- detector additions


def test_with_settings_twin_shares_markets_and_worlds(negrisk):
    store, clock, mk, rel = negrisk
    ev = RelationshipEvaluator(rel, mk, settings())
    twin = ev.with_settings(relaxed_settings(ev.settings))
    assert twin is not ev and twin.space is ev.space and twin.markets is ev.markets
    assert twin.token_ids == ev.token_ids
    assert twin.settings.strategy.min_profit_usd == 0.001 and ev.settings.strategy.min_profit_usd == 0.02
    assert twin.settings.strategy.max_book_age_ms == ev.settings.strategy.max_book_age_ms
    mk["A"].closed = True  # the runtime closes a market: both see it
    assert twin.token_inputs(store)[0] and all(t.condition_id != "A" for t in twin.token_inputs(store)[0])


def test_best_plan_applies_no_gate_but_min_profit(negrisk):
    store, clock, mk, rel = negrisk
    strict = RelationshipEvaluator(rel, mk, settings(min_roi=0.5, max_days_to_resolution=1.0))
    res = strict.evaluate(store, budget=1000.0, now_mono=clock(), now_ms=NOW_MS)
    assert res.opportunity is None
    found = strict.best_plan(store, 1000.0, now_ms=NOW_MS)
    assert found is not None
    plan, settlement = found
    assert settlement is Settlement.CONVERT
    assert plan.cost == pytest.approx(95.0) and plan.worst_case_payout == pytest.approx(100.0)
    assert strict.gate_failures(plan, settlement, NOW_MS) == ["max_days", "min_roi"]
    # the same plan evaluate() finds when the gates pass
    loose = RelationshipEvaluator(rel, mk, settings())
    ok = loose.evaluate(store, budget=1000.0, now_mono=clock(), now_ms=NOW_MS)
    assert ok.reason == "ok" and ok.opportunity.total_cost == pytest.approx(plan.cost)
    assert loose.gate_failures(plan, settlement, NOW_MS) == []
    # min_profit is the one gate best_plan keeps
    assert RelationshipEvaluator(rel, mk, settings(min_profit_usd=6.0)).best_plan(store, 1000.0) is None


def test_best_plan_budgets_and_reused_inputs(negrisk):
    store, clock, mk, rel = negrisk
    ev = RelationshipEvaluator(rel, mk, settings())
    tokens, reason = ev.token_inputs(store)
    assert reason == "ok" and len(tokens) == 6
    small = ev.best_plan(OrderBookStore(), 50.0, tokens=tokens)  # inputs given: the store is not read
    assert small is not None and small[0].cost_at_limits <= 50.0 + 1e-9
    assert ev.best_plan(store, 0.0) is None and ev.best_plan(store, float("nan")) is None
    assert ev.best_plan(store, 1.0) is None  # under the minimum order size


def test_token_inputs_reasons(negrisk):
    store, clock, mk, rel = negrisk
    ev = RelationshipEvaluator(rel, mk, settings())
    clock.t += 10.0  # every book older than max_book_age_ms
    assert ev.token_inputs(store) == ([], "no fresh books")
    assert ev.best_plan(store, 1000.0) is None
    closed = {c: market(c, closed=True) for c in "ABC"}
    assert RelationshipEvaluator(rel, closed, settings()).token_inputs(store) == ([], "no tradeable markets")
    bare = OrderBookStore()
    for m in mk.values():
        put_market(bare, m, yes_asks=[(0.5, 10)])  # NO books get no asks, YES ones do...
        bare.apply_snapshot(m.yes_token_id, [(0.4, 10)], [], min_order_size=5)  # ...then lose them
    assert RelationshipEvaluator(rel, mk, settings()).token_inputs(bare) == ([], "no ask liquidity")


def test_deadline_ms_is_latest_open_end_date_or_unknown():
    mk = {"A": market("A", end_date=iso_in(DAY_MS)), "B": market("B", end_date=iso_in(5 * DAY_MS)),
          "C": market("C", end_date=iso_in(9 * DAY_MS), closed=True)}
    ev = RelationshipEvaluator(relationship(["A", "B", "C"]), mk, settings())
    assert ev.deadline_ms() == NOW_MS + 5 * DAY_MS
    mk["A"].end_date = None
    assert ev.deadline_ms() is None


GATE_CASES = [
    ({}, {}, []),
    ({"min_profit_usd": 10.0}, {}, ["min_profit", "profit_at_limits"]),
    ({"exclude_ending_within_minutes": 60.0}, {"end_date": iso_in(30 * 60_000)}, ["ending_soon"]),
    ({"max_days_to_resolution": 10.0}, {}, ["max_days"]),
    ({}, {"end_date": None}, ["unknown_deadline"]),
    ({"min_roi": 0.1}, {}, ["min_roi"]),
    ({"min_edge": 0.1}, {}, ["min_edge"]),
    ({"min_annualized_return": 5.0}, {}, ["annualized"]),
    ({"min_profit_usd": 10.0, "min_roi": 0.1, "min_edge": 0.1, "max_days_to_resolution": 1.0,
      "min_annualized_return": 5.0, "exclude_ending_within_minutes": 1e6}, {},
     ["ending_soon", "min_profit", "profit_at_limits", "max_days", "min_roi", "min_edge", "annualized"]),
]


@pytest.mark.parametrize("strategy, market_kw, expected", GATE_CASES)
def test_gate_failures_lists_every_failing_gate(negrisk, strategy, market_kw, expected):
    store, clock, _mk, rel = negrisk
    mk = {c: market(c, **market_kw) if c == "C" else market(c) for c in "ABC"}
    relaxed = RelationshipEvaluator(rel, mk, relaxed_settings(settings()))
    plan, settlement = relaxed.best_plan(store, 1000.0)
    real = RelationshipEvaluator(rel, mk, settings(**strategy))
    failures = real.gate_failures(plan, settlement, NOW_MS)
    assert failures == expected
    # empty exactly when evaluate()'s gates accept the plan
    assert (failures == []) == (real._gate(plan, settlement, NOW_MS, real.deadline_ms()) == "ok")


def test_lockup_gates_do_not_apply_to_simulated_instant_settlement(negrisk):
    store, clock, mk, rel = negrisk
    s = settings(max_days_to_resolution=1.0)
    s = s.model_copy(update={"execution": ExecutionSettings(onchain_settlement=True)})
    ev = RelationshipEvaluator(rel, {c: market(c, end_date=None) for c in "ABC"}, s)
    plan, settlement = ev.best_plan(store, 1000.0)
    assert settlement is Settlement.CONVERT
    assert ev.gate_failures(plan, settlement, NOW_MS) == []


# ----------------------------------------------------------------------------- quick filter: shapes, gaps


def shape_of(constraints, cids=("A", "B", "C")):
    mk = {c: market(c) for c in cids}
    return partition_shape(RelationshipEvaluator(relationship(list(cids), constraints), mk, settings()))


def test_partition_shapes_from_the_enumerated_worlds():
    assert shape_of(["exactly_one(A, B, C)"]).kind == "exactly_one"
    assert shape_of(["at_most_one(A, B, C)"]).kind == "at_most_one"
    assert shape_of(["exactly_one(A, B, C)", "at_most_one(A, B)"]).kind == "exactly_one"  # redundant
    assert shape_of(["at_most_one(A, B)"]) is None  # C is free
    assert shape_of(["A -> B", "at_most_one(A, B, C)"]) is None
    assert shape_of(["exactly_one(A, B, C)", "not C"]) is None  # fewer worlds: always solve


def fresh(store, ev):
    return lambda t: store.get_fresh(t, ev.settings.strategy.max_book_age_ms)


def test_gaps_on_a_known_book(negrisk):
    store, clock, mk, rel = negrisk
    ev = RelationshipEvaluator(rel, mk, relaxed_settings(settings()))
    gap_yes, gap_no, maybe = quick_filter(ev, partition_shape(ev), fresh(store, ev))
    assert gap_yes is None  # at_most_one: a YES basket is not risk-free
    assert gap_no == pytest.approx(0.60 + 0.60 + 0.70 - 2)
    assert maybe
    exact = RelationshipEvaluator(relationship(["A", "B", "C"], ["exactly_one(A, B, C)"]), mk, ev.settings)
    gap_yes, gap_no, maybe = quick_filter(exact, partition_shape(exact), fresh(store, exact))
    assert gap_yes == pytest.approx(0.42 + 0.42 + 0.33 - 1) and gap_no == pytest.approx(-0.1) and maybe


def test_gaps_include_the_taker_fee_and_skip_untradeable_members():
    store = OrderBookStore(clock=Clock())
    fee = {"fees_enabled": True, "fee_rate": 0.25, "fee_exponent": 1.0}
    mk = {"A": market("A", **fee), "B": market("B"), "C": market("C", closed=True)}
    put_market(store, mk["A"], yes_bids=[(0.30, 50)], yes_asks=[(0.35, 50)])
    put_market(store, mk["B"], yes_bids=[(0.50, 50)], yes_asks=[(0.55, 50)])
    put_market(store, mk["C"], yes_bids=[(0.10, 50)], yes_asks=[(0.12, 50)])
    ev = RelationshipEvaluator(relationship(["A", "B", "C"], ["exactly_one(A, B, C)"]), mk, settings())
    gap_yes, gap_no, maybe = quick_filter(ev, partition_shape(ev), fresh(store, ev))
    b_a = 0.70 + FeeSchedule(rate=0.25).taker_fee_per_share(0.70)
    assert gap_yes is None  # C cannot be bought: its world pays no YES basket
    assert gap_no == pytest.approx(b_a + 0.50 - 1)  # over the tradeable subset {A, B}
    assert not maybe  # 1.2525 for a guaranteed 1: no NO basket either


def test_members_without_no_asks_leave_the_no_basket():
    store = OrderBookStore(clock=Clock())
    mk = {c: market(c) for c in "ABCD"}
    put_market(store, mk["A"], yes_bids=[(0.55, 50)], yes_asks=[(0.57, 50)])
    put_market(store, mk["B"], yes_bids=[(0.52, 50)], yes_asks=[(0.54, 50)])
    put_market(store, mk["C"], yes_asks=[(0.02, 50)])  # no YES bid: no NO ask
    put_market(store, mk["D"], yes_bids=[(0.004, 50)], yes_asks=[(0.01, 50)])  # NO ask 0.996 > max_price
    ev = RelationshipEvaluator(relationship(list("ABCD")), mk, relaxed_settings(settings()))
    gap_yes, gap_no, maybe = quick_filter(ev, partition_shape(ev), fresh(store, ev))
    assert gap_no == pytest.approx(0.45 + 0.48 - 1)  # NO_A + NO_B pays 1 in every world
    assert maybe
    plan, _ = ev.best_plan(store, 1000.0)
    assert {leg.token.token_id for leg in plan.buys} == {"A-N", "B-N"}


def test_inconsistent_books_defer_to_the_solver():
    store = OrderBookStore(clock=Clock())
    mk = {c: market(c) for c in "AB"}
    put_market(store, mk["A"], yes_bids=[(0.30, 50)], yes_asks=[(0.35, 50)])
    put_market(store, mk["B"], yes_bids=[(0.30, 50)], yes_asks=[(0.35, 50)])
    ev = RelationshipEvaluator(relationship(["A", "B"]), mk, relaxed_settings(settings()))
    assert not quick_filter(ev, partition_shape(ev), fresh(store, ev)).may_have_plan
    store.apply_snapshot("A-Y", [(0.36, 50)], [(0.35, 50)], min_order_size=5)  # crossed YES book
    assert quick_filter(ev, partition_shape(ev), fresh(store, ev)).may_have_plan


def test_non_monotone_fee_cost_uses_the_cheapest_level():
    """With exponent < 1 the fee falls faster than the price rises near 1, so a deeper ask can be
    cheaper per share than the best one: the filter must use the cheapest level."""
    fees = FeeSchedule(rate=1.0, exponent=0.5)
    store = OrderBookStore(clock=Clock())
    mk = {"A": market("A", fees_enabled=True, fee_rate=1.0, fee_exponent=0.5)}
    store.apply_snapshot("A-N", [], [(0.90, 10), (0.99, 10)], min_order_size=5)
    store.apply_snapshot("A-Y", [], [], min_order_size=5)
    ev = RelationshipEvaluator(relationship(["A"]), mk, relaxed_settings(settings()))
    expected = min(p + fees.taker_fee_per_share(p) for p in (0.90, 0.99))
    assert expected < 0.90 + fees.taker_fee_per_share(0.90)
    gap_yes, gap_no, _ = quick_filter(ev, partition_shape(ev), fresh(store, ev))
    assert gap_no == pytest.approx(1.0) and gap_yes is None  # b >= 1: no NO basket at all
    from apab.observe.quickfilter import _ask_stats

    assert _ask_stats(store.get("A-N").asks, fees, 0.995)[1] == pytest.approx(expected)
    shuffled = (Level(0.99, 10), Level(0.90, 10), Level(float("nan"), 3), Level(0.5, 0.0))
    assert _ask_stats(shuffled, fees, 0.995) == (0.90, pytest.approx(expected))


# ----------------------------------------------------------------------------- quick filter: soundness


FEE_CHOICES = [(0.02, 1.0), (0.05, 1.0), (0.25, 1.0), (0.1, 2.0), (0.3, 0.5), (1.0, 0.5)]


def _ladder(rng, top, *, up):
    """1-4 levels starting at ``top``, moving away from the spread (0.001 grid)."""
    levels, price = [], top
    for i in range(rng.randint(1, 4)):
        p = round(price, 3)
        if 0.001 <= p <= 0.999:
            size = rng.choice([1.0, 3.0, 6.0, 12.0, 40.0, 150.0, 900.0]) if i else rng.choice([3.0, 8.0, 40.0, 300.0])
            levels.append((p, size))
        price += (1 if up else -1) * rng.choice([0.001, 0.005, 0.01, 0.03])
    return levels


def _raw_price(target, fees):
    """The book price x whose cost per share x + fee(x) is ``target`` (bisection, 0.001 grid)."""
    lo, hi = 0.001, 0.999
    if lo + fees.taker_fee_per_share(lo) >= target:
        return lo
    if hi + fees.taker_fee_per_share(hi) <= target:
        return hi
    for _ in range(40):
        mid = (lo + hi) / 2
        if mid + fees.taker_fee_per_share(mid) < target:
            lo = mid
        else:
            hi = mid
    return round(hi, 3)


def random_case(rng):
    """A random negRisk partition whose top-of-book gaps straddle 0: fee and fee-free markets,
    k in 2..12, exactly_one / at_most_one, sometimes an untradeable or stale member, deeper
    levels and sizes under the minimum order, missing sides."""
    k = rng.randint(2, 12)
    exact = rng.random() < 0.5
    cids = [f"M{i}" for i in range(k)]
    weights = [rng.random() ** 2 + 0.02 for _ in cids]
    fair = [w / sum(weights) for w in weights]
    gap_no, gap_yes = rng.uniform(-0.05, 0.03), rng.uniform(-0.05, 0.03)
    store = OrderBookStore(clock=Clock())
    markets = {}
    for cid, q in zip(cids, fair, strict=True):
        rate, exponent = rng.choice(FEE_CHOICES) if rng.random() < 0.4 else (0.0, 1.0)
        fees = FeeSchedule(rate=rate, exponent=exponent)
        markets[cid] = market(cid, fees_enabled=rate > 0, fee_rate=rate, fee_exponent=exponent)
        no_ask = _raw_price(1.0 - q + gap_no / k, fees)  # the NO ask is the mirror of the YES bid
        yes_bid = round(1.0 - no_ask, 3)
        if exact:
            yes_ask = _raw_price(q + gap_yes / k, fees)
        else:
            yes_ask = yes_bid + rng.choice([0.001, 0.005, 0.01, 0.03])
        yes_ask = round(min(0.999, max(yes_ask, yes_bid + 0.001)), 3)
        bids = _ladder(rng, yes_bid, up=False) if rng.random() > 0.05 else []
        asks = _ladder(rng, yes_ask, up=True) if rng.random() > 0.05 else []
        put_market(store, markets[cid], yes_bids=bids, yes_asks=asks)
    mode = rng.choice(["none", "none", "none", "closed_before", "closed_after", "delay", "stale"])
    victim = rng.choice(cids)
    if mode == "closed_before":
        markets[victim].closed = True
    elif mode == "delay":
        markets[victim].taker_delay_ms = 3000
    constraint = f"{'exactly_one' if exact else 'at_most_one'}({', '.join(cids)})"
    ev = RelationshipEvaluator(relationship(cids, [constraint]), markets, relaxed_settings(settings()))
    if mode == "closed_after":
        markets[victim].closed = True
    elif mode == "stale":
        store.mark_dirty(markets[victim].no_token_id if rng.random() < 0.5 else markets[victim].yes_token_id, "t")
    return store, ev


@pytest.mark.parametrize("seed", [11, 22, 33, 44])
def test_quick_filter_never_hides_a_plan(seed):
    """Whenever the quick filter says "no plan", the relaxed solver at the probe budget finds none."""
    rng = random.Random(seed)
    said_no = near_boundary = found = 0
    for _ in range(150):
        store, ev = random_case(rng)
        shape = partition_shape(ev)
        assert shape is not None
        gap_yes, gap_no, maybe = quick_filter(ev, shape, fresh(store, ev))
        plan = ev.best_plan(store, 1000.0)
        if not maybe:
            said_no += 1
            gaps = [g for g in (gap_yes, gap_no) if g is not None]
            near_boundary += any(0 <= g < 0.02 for g in gaps)
            assert plan is None, (seed, gap_yes, gap_no, plan and plan[0].legs)
        elif plan is not None:
            found += 1
            assert plan[0].worst_case_payout - plan[0].cost_at_limits >= 0.001 - 1e-9
    # the generator covers both sides of the boundary (600 cases over the 4 seeds)
    assert said_no >= 60 and near_boundary >= 5 and found >= 5, (said_no, near_boundary, found)


def test_quick_filter_with_book_snapshots_out_of_order():
    """The filter does not rely on level order (books built by hand need not be sorted)."""
    mk = {c: market(c) for c in "AB"}
    ev = RelationshipEvaluator(relationship(["A", "B"]), mk, relaxed_settings(settings()))
    books = {
        "A-Y": BookSnapshot("A-Y", bids=(Level(0.2, 10), Level(0.3, 10)), asks=(Level(0.5, 9), Level(0.35, 9))),
        "A-N": BookSnapshot("A-N", bids=(Level(0.5, 9), Level(0.65, 9)), asks=(Level(0.8, 10), Level(0.7, 10))),
        "B-Y": BookSnapshot("B-Y", bids=(Level(0.3, 10),), asks=(Level(0.35, 9),)),
        "B-N": BookSnapshot("B-N", bids=(Level(0.65, 9),), asks=(Level(0.7, 10),)),
    }
    gap_yes, gap_no, maybe = quick_filter(ev, partition_shape(ev), books.get)
    assert gap_no == pytest.approx(0.7 + 0.7 - 1) and not maybe
