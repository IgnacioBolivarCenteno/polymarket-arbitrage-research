import dataclasses

import pytest

from apab.arb import detector as detector_module
from apab.arb.detector import (
    Evaluation,
    RelationshipError,
    RelationshipEvaluator,
    classify_settlement,
    parse_end_ms,
)
from apab.arb.solver import LadderLevel, TokenInput, find_entry
from apab.config import ExecutionSettings, Settings, StrategySettings
from apab.logic.states import enumerate_states
from apab.models import (
    BookSnapshot,
    Market,
    Outcome,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    Settlement,
)
from apab.polymarket.books import OrderBookStore

NOW_ISO = "2026-11-03T00:00:00Z"
NOW_MS = parse_end_ms(NOW_ISO)
DAY_MS = 86_400_000
FAR = "2026-11-20T00:00:00Z"  # 17 days out


class Clock:
    def __init__(self, t: float = 1000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t


def iso_in(ms: int) -> str:
    from datetime import UTC, datetime

    return datetime.fromtimestamp((NOW_MS + ms) / 1000, tz=UTC).isoformat()


def market(cid, *, neg_risk=True, end_date=FAR, **kw):
    return Market(
        condition_id=cid, question=f"Will {cid}?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
        neg_risk=neg_risk, end_date=end_date, min_order_size=5.0, **kw,
    )


def relationship(cids, constraints=None, kind=RelationshipKind.NEGRISK_PARTITION, rid="rel"):
    return Relationship(
        id=rid, kind=kind, title="t",
        markets=[RelationshipMarket(alias=c, condition_id=c) for c in cids],
        constraints=constraints if constraints is not None else [f"at_most_one({', '.join(cids)})"],
    )


def put_market(store, m, yes_bids=(), yes_asks=()):
    """Write the YES book and its mirrored NO view (NO ask 1-p mirrors a YES bid p)."""
    store.apply_snapshot(m.yes_token_id, list(yes_bids), list(yes_asks), min_order_size=5)
    no_bids = [(round(1 - p, 6), s) for p, s in yes_asks]
    no_asks = [(round(1 - p, 6), s) for p, s in yes_bids]
    store.apply_snapshot(m.no_token_id, no_bids, no_asks, min_order_size=5)


def settings(onchain=False, **strategy):
    base = {"min_annualized_return": 0.15, "max_days_to_resolution": 90.0}
    base.update(strategy)
    return Settings(strategy=StrategySettings(**base), execution=ExecutionSettings(onchain_settlement=onchain))


def evaluate(ev, store, budget=1000.0, **kw):
    return ev.evaluate(store, budget=budget, now_mono=store._clock(), now_ms=NOW_MS, **kw)


@pytest.fixture
def negrisk():
    """A 3-question negRisk event whose NO basket costs 1.90 per set but pays >= 2."""
    clock = Clock()
    store = OrderBookStore(clock=clock)
    mk = {c: market(c) for c in ("A", "B", "C")}
    # YES bids 0.40/0.40/0.30 -> NO asks 0.60/0.60/0.70 (sum 1.90 for a guaranteed 2.00)
    put_market(store, mk["A"], yes_bids=[(0.40, 50), (0.35, 100)], yes_asks=[(0.42, 100)])
    put_market(store, mk["B"], yes_bids=[(0.40, 50), (0.35, 100)], yes_asks=[(0.42, 100)])
    put_market(store, mk["C"], yes_bids=[(0.30, 50), (0.20, 100)], yes_asks=[(0.33, 100)])
    return store, clock, mk, relationship(["A", "B", "C"])


# ----------------------------------------------------------------------------- happy path


def test_finds_planted_negrisk_no_basket(negrisk):
    store, clock, mk, rel = negrisk
    ev = RelationshipEvaluator(rel, mk, settings())
    assert ev.token_ids == {f"{c}-{o}" for c in "ABC" for o in "YN"}
    clock.t += 0.5  # books are 500 ms old
    res = evaluate(ev, store)
    assert isinstance(res, Evaluation)
    assert res.reason == "ok", res.reason
    opp = res.opportunity
    assert opp is not None and res.plan is not None
    legs = {leg.token_id: leg for leg in opp.legs}
    assert set(legs) == {"A-N", "B-N", "C-N"}
    for leg in opp.legs:
        assert leg.outcome is Outcome.NO
        assert leg.shares == pytest.approx(50)
        assert leg.condition_id == leg.token_id[0]
        assert sum(lv.size for lv in leg.levels) == pytest.approx(50)
    assert legs["C-N"].limit_price == pytest.approx(0.70)
    assert legs["A-N"].expected_cost == pytest.approx(30.0)
    assert opp.total_cost == pytest.approx(95.0)
    assert opp.guaranteed_payout == pytest.approx(100.0)
    assert opp.guaranteed_profit == pytest.approx(5.0)
    assert opp.roi == pytest.approx(5 / 95)
    assert opp.max_payout == pytest.approx(150.0)  # no listed outcome wins
    assert opp.settlement is Settlement.CONVERT
    assert opp.resolution_deadline == FAR
    assert opp.detected_ms == NOW_MS and opp.detected_mono == clock.t
    assert opp.max_book_age_ms == pytest.approx(500.0)
    assert any(n.startswith("void_stress=") for n in opp.notes)
    assert opp.relationship_id == "rel"


def test_yes_basket_under_at_most_one_is_not_an_opportunity():
    store = OrderBookStore(clock=Clock())
    mk = {c: market(c) for c in ("A", "B", "C")}
    # YES asks sum to 0.90 but "no listed outcome wins" is a feasible world -> pays 0.
    for c, ask in zip("ABC", (0.30, 0.30, 0.30), strict=True):
        put_market(store, mk[c], yes_bids=[(ask - 0.05, 50)], yes_asks=[(ask, 50)])
    res = evaluate(RelationshipEvaluator(relationship(list("ABC")), mk, settings()), store)
    assert res.opportunity is None
    assert res.reason == "no arbitrage"


def test_yes_basket_under_exactly_one_is_an_opportunity():
    store = OrderBookStore(clock=Clock())
    mk = {c: market(c) for c in ("A", "B", "C")}
    for c in "ABC":
        put_market(store, mk[c], yes_bids=[(0.25, 50)], yes_asks=[(0.30, 50)])
    rel = relationship(list("ABC"), ["exactly_one(A, B, C)"])
    res = evaluate(RelationshipEvaluator(rel, mk, settings()), store)
    assert res.reason == "ok"
    assert {leg.outcome for leg in res.opportunity.legs} == {Outcome.YES}
    assert res.opportunity.settlement is Settlement.RESOLUTION  # held to resolution


# ----------------------------------------------------------------------------- book availability


def test_stale_books_give_no_opportunity(negrisk):
    store, clock, mk, rel = negrisk
    ev = RelationshipEvaluator(rel, mk, settings(max_book_age_ms=3000))
    clock.t += 3.5
    res = evaluate(ev, store)
    assert res.opportunity is None and res.plan is None
    assert res.reason == "no fresh books"


def test_one_stale_token_breaks_the_basket(negrisk):
    store, clock, mk, rel = negrisk
    ev = RelationshipEvaluator(rel, mk, settings(max_book_age_ms=3000))
    clock.t += 3.5
    store.mark_feed_alive(["A-Y", "A-N", "B-Y", "B-N"])  # C's feed went quiet
    res = evaluate(ev, store)
    assert res.opportunity is None
    assert res.reason == "no arbitrage"  # NO A + NO B alone cost 1.20 for a guaranteed 1


def test_missing_book_gives_no_opportunity(negrisk):
    store, clock, mk, rel = negrisk
    store.forget(["C-N"])
    res = evaluate(RelationshipEvaluator(rel, mk, settings()), store)
    assert res.opportunity is None


def test_dirty_book_is_unavailable(negrisk):
    store, clock, mk, rel = negrisk
    store.mark_dirty("B-N", "sequence gap")
    res = evaluate(RelationshipEvaluator(rel, mk, settings()), store)
    assert res.opportunity is None


def test_empty_store():
    mk = {c: market(c) for c in "AB"}
    res = evaluate(RelationshipEvaluator(relationship(["A", "B"]), mk, settings()), OrderBookStore(Clock()))
    assert res == Evaluation(None, "no fresh books")


def test_non_tradeable_market_excluded_but_still_constrains(negrisk):
    store, clock, mk, rel = negrisk
    mk["C"] = dataclasses.replace(mk["C"], is_placeholder=True)
    ev = RelationshipEvaluator(rel, mk, settings())
    assert ev.token_ids == {"A-Y", "A-N", "B-Y", "B-N"}
    assert ev.space.aliases == ("A", "B", "C")
    res = evaluate(ev, store)
    # Without C's NO the basket is NO A + NO B at 1.20 for a guaranteed 1.00 (C may win).
    assert res.opportunity is None
    assert all(leg.token.token_id != "C-N" for leg in (res.plan.legs if res.plan else []))


def test_no_tradeable_markets():
    mk = {c: market(c, closed=True) for c in "AB"}
    ev = RelationshipEvaluator(relationship(["A", "B"]), mk, settings())
    assert ev.token_ids == set()
    assert evaluate(ev, OrderBookStore(Clock())).reason == "no tradeable markets"


def test_zero_budget(negrisk):
    store, clock, mk, rel = negrisk
    res = evaluate(RelationshipEvaluator(rel, mk, settings()), store, budget=0.0)
    assert res.reason == "no budget"


# ----------------------------------------------------------------------------- budget / book_view


def test_budget_respected(negrisk):
    store, clock, mk, rel = negrisk
    res = evaluate(RelationshipEvaluator(rel, mk, settings()), store, budget=20.0)
    opp = res.opportunity
    assert opp is not None
    assert opp.total_cost <= 20.0 + 1e-9
    shares = {leg.shares for leg in opp.legs}
    assert len(shares) == 1 and next(iter(shares)) >= 5.0  # min order size respected
    assert opp.settlement is Settlement.CONVERT


def test_book_view_is_applied(negrisk):
    store, clock, mk, rel = negrisk
    seen = []

    def view(token_id: str, book: BookSnapshot) -> BookSnapshot:
        seen.append(token_id)
        if token_id == "A-N":  # paper trading already consumed 40 of A-N's 50 shares at 0.60
            asks = tuple(dataclasses.replace(lv, size=lv.size - 40) if lv.price == 0.6 else lv
                         for lv in book.asks)
            return dataclasses.replace(book, asks=asks)
        return book

    res = evaluate(RelationshipEvaluator(rel, mk, settings()), store, book_view=view)
    assert set(seen) == {f"{c}-{o}" for c in "ABC" for o in "YN"}
    assert res.opportunity is not None
    legs = {leg.token_id: leg for leg in res.opportunity.legs}
    assert all(leg.shares == pytest.approx(50) for leg in legs.values())
    # only 10 shares remain at 0.60; the other 40 come from the next level (0.65)
    assert [(lv.price, lv.size) for lv in legs["A-N"].levels] == [(0.6, pytest.approx(10)), (0.65, pytest.approx(40))]
    assert legs["A-N"].limit_price == pytest.approx(0.65)
    assert res.opportunity.total_cost == pytest.approx(97.0)
    # A-N's FOK, limited at 0.65, may fill all 50 shares there: 32.50 instead of 32.00
    assert res.opportunity.cost_at_limits == pytest.approx(97.5)
    assert "cost_at_limits=97.500000" in res.opportunity.notes
    assert "profit_at_limits=2.500000" in res.opportunity.notes


def test_book_view_can_remove_all_liquidity(negrisk):
    store, clock, mk, rel = negrisk
    res = evaluate(
        RelationshipEvaluator(rel, mk, settings()), store,
        book_view=lambda t, b: dataclasses.replace(b, asks=()),
    )
    assert res.opportunity is None and res.reason == "no ask liquidity"


def test_fees_can_remove_the_edge(negrisk):
    store, clock, mk, rel = negrisk
    for c in "ABC":
        mk[c] = dataclasses.replace(mk[c], fees_enabled=True, fee_rate=0.15, fee_exponent=1.0)
    # fee per share ~0.036 on each NO leg -> 1.90 + 0.10 > 2.00
    res = evaluate(RelationshipEvaluator(rel, mk, settings()), store)
    assert res.opportunity is None


# ----------------------------------------------------------------------------- gates


def test_ending_soon_gate(negrisk):
    store, clock, mk, rel = negrisk
    mk["B"] = dataclasses.replace(mk["B"], end_date=iso_in(30 * 60_000))
    res = evaluate(RelationshipEvaluator(rel, mk, settings(exclude_ending_within_minutes=60)), store)
    assert res.opportunity is None
    assert res.plan is not None  # the raw plan is still reported
    assert "ending within" in res.reason and "B" in res.reason


def test_past_end_date_on_open_market_blocks(negrisk):
    store, clock, mk, rel = negrisk
    mk["A"] = dataclasses.replace(mk["A"], end_date="2026-11-01T00:00:00Z")
    res = evaluate(RelationshipEvaluator(rel, mk, settings()), store)
    assert "ending within" in res.reason


def test_unparseable_end_date_blocks_convert_until_onchain_settlement(negrisk):
    store, clock, mk, rel = negrisk
    mk["A"] = dataclasses.replace(mk["A"], end_date="soon-ish")
    # Without on-chain convert the basket is held to resolution: its lock-up is unknown.
    res = evaluate(RelationshipEvaluator(rel, mk, settings()), store)
    assert res.opportunity is None and res.reason == "unknown resolution date"
    assert res.plan is not None
    # Converted on-chain at once, the end date does not matter.
    res = evaluate(RelationshipEvaluator(rel, mk, settings(onchain=True)), store)
    assert res.reason == "ok"
    assert res.opportunity.settlement is Settlement.CONVERT
    assert res.opportunity.resolution_deadline is None


def test_roi_and_edge_gates(negrisk):
    store, clock, mk, rel = negrisk
    res = evaluate(RelationshipEvaluator(rel, mk, settings(min_roi=0.10)), store)
    assert res.opportunity is None and res.reason.startswith("roi")
    res = evaluate(RelationshipEvaluator(rel, mk, settings(min_edge=0.06)), store)
    assert res.opportunity is None and res.reason.startswith("edge")  # 5/100 = 0.05


def test_min_profit_threshold(negrisk):
    store, clock, mk, rel = negrisk
    res = evaluate(RelationshipEvaluator(rel, mk, settings(min_profit_usd=10.0)), store)
    assert res.opportunity is None


@pytest.fixture
def implication():
    """A -> B: NO A (0.50) + YES B (0.48) costs 0.98 and pays >= 1 (held to resolution)."""
    store = OrderBookStore(clock=Clock())
    mk = {"A": market("A", neg_risk=False), "B": market("B", neg_risk=False)}
    put_market(store, mk["A"], yes_bids=[(0.50, 100)], yes_asks=[(0.55, 100)])
    put_market(store, mk["B"], yes_bids=[(0.44, 100)], yes_asks=[(0.48, 100)])
    rel = relationship(["A", "B"], ["A -> B"], kind=RelationshipKind.CROSS_EVENT)
    return store, mk, rel


def _with_end(mk, days):
    return {c: dataclasses.replace(m, end_date=iso_in(int(days * DAY_MS))) for c, m in mk.items()}


def test_resolution_basket_within_limits(implication):
    store, mk, rel = implication
    res = evaluate(RelationshipEvaluator(rel, _with_end(mk, 30), settings()), store)
    assert res.reason == "ok", res.reason
    opp = res.opportunity
    assert opp.settlement is Settlement.RESOLUTION
    assert {(leg.token_id, leg.outcome) for leg in opp.legs} == {("A-N", Outcome.NO), ("B-Y", Outcome.YES)}
    assert opp.roi == pytest.approx(0.02 / 0.98)


def test_annualized_return_gate(implication):
    store, mk, rel = implication
    # roi 2.04% over 60 days -> 12.4% annualised < 15%
    res = evaluate(RelationshipEvaluator(rel, _with_end(mk, 60), settings()), store)
    assert res.opportunity is None and res.reason.startswith("annualized")
    assert res.plan is not None


def test_max_days_gate(implication):
    store, mk, rel = implication
    res = evaluate(
        RelationshipEvaluator(rel, _with_end(mk, 120), settings(min_annualized_return=0.0)), store
    )
    assert res.opportunity is None and res.reason.startswith("days_to_resolution")


def test_resolution_deadline_is_latest_end_date(implication):
    store, mk, rel = implication
    mk = _with_end(mk, 10)
    mk["B"] = dataclasses.replace(mk["B"], end_date=iso_in(20 * DAY_MS))
    res = evaluate(RelationshipEvaluator(rel, mk, settings()), store)
    assert res.reason == "ok"
    assert res.opportunity.resolution_deadline == mk["B"].end_date


def test_unknown_resolution_date_rejects_resolution_basket(implication):
    store, mk, rel = implication
    mk = _with_end(mk, 30)
    mk["A"] = dataclasses.replace(mk["A"], end_date=None)
    res = evaluate(RelationshipEvaluator(rel, mk, settings()), store)
    assert res.opportunity is None and res.reason == "unknown resolution date"


# ----------------------------------------------------------------------------- settlement


def _tok(alias, outcome, price, size=100, cid=None):
    return TokenInput(
        token_id=f"{alias}-{outcome.value[0]}", alias=alias, outcome=outcome, condition_id=cid or alias,
        asks=(LadderLevel(price, size, price),),
    )


def test_classify_merge():
    rel = relationship(["A"], ["A or not A"], kind=RelationshipKind.INTRA_EVENT)
    mk = {"A": market("A")}
    space = enumerate_states(["A"], rel.constraints)
    plan = find_entry(space, [_tok("A", Outcome.YES, 0.45), _tok("A", Outcome.NO, 0.50)], budget=1000)
    assert plan is not None
    assert classify_settlement(rel, mk, plan) is Settlement.MERGE


def test_classify_convert_and_its_conditions():
    rel = relationship(["A", "B", "C"])
    mk = {c: market(c) for c in "ABC"}
    space = enumerate_states(["A", "B", "C"], rel.constraints)
    tokens = [_tok("A", Outcome.NO, 0.6), _tok("B", Outcome.NO, 0.6), _tok("C", Outcome.NO, 0.7)]
    plan = find_entry(space, tokens, budget=1000)
    assert classify_settlement(rel, mk, plan) is Settlement.CONVERT
    # Not a negRisk partition -> no convertPositions
    other = dataclasses.replace(rel, kind=RelationshipKind.INTRA_EVENT)
    assert classify_settlement(other, mk, plan) is Settlement.RESOLUTION
    # A market that is not negRisk on-chain -> hold
    mk2 = dict(mk, C=dataclasses.replace(mk["C"], neg_risk=False))
    assert classify_settlement(rel, mk2, plan) is Settlement.RESOLUTION
    # A convert fee (negRiskFeeBips) cuts the immediate payout; holding pays in full -> hold
    mk3 = dict(mk, B=dataclasses.replace(mk["B"], neg_risk_fee_bips=50))
    assert classify_settlement(rel, mk3, plan) is Settlement.RESOLUTION


def test_classify_partial_no_basket_is_resolution():
    rel = relationship(["A", "B", "C"])
    mk = {c: market(c) for c in "ABC"}
    space = enumerate_states(["A", "B", "C"], ["exactly_one(A, B, C)"])
    # NO A + NO B under exactly_one pays >= 1: 0.45 + 0.45 < 1 -> buys only two of three NOs
    plan = find_entry(space, [_tok("A", Outcome.NO, 0.45), _tok("B", Outcome.NO, 0.45)], budget=1000)
    assert plan is not None and len(plan.legs) == 2
    assert classify_settlement(rel, mk, plan) is Settlement.RESOLUTION


def test_classify_unequal_no_sizes_is_resolution():
    rel = relationship(["A", "B"])
    mk = {c: market(c) for c in "AB"}
    space = enumerate_states(["A", "B"], ["at_most_one(A, B)"])
    plan = find_entry(space, [_tok("A", Outcome.NO, 0.4, 100), _tok("B", Outcome.NO, 0.4, 100)], budget=1000)
    assert plan is not None
    plan.legs[0].shares += 5  # simulate an unbalanced basket
    assert classify_settlement(rel, mk, plan) is Settlement.RESOLUTION


def test_classify_yes_basket_is_resolution():
    rel = relationship(["A", "B"], ["exactly_one(A, B)"])
    mk = {c: market(c) for c in "AB"}
    space = enumerate_states(["A", "B"], rel.constraints)
    plan = find_entry(space, [_tok("A", Outcome.YES, 0.4), _tok("B", Outcome.YES, 0.4)], budget=1000)
    assert classify_settlement(rel, mk, plan) is Settlement.RESOLUTION


# ----------------------------------------------------------------------------- invalid input


def test_invalid_relationships_raise():
    mk = {c: market(c) for c in "AB"}
    with pytest.raises(RelationshipError):
        RelationshipEvaluator(relationship(["A", "B"], ["at_most_one(A, B"]), mk, settings())
    with pytest.raises(RelationshipError):
        RelationshipEvaluator(relationship(["A", "B"], ["A", "not A"]), mk, settings())  # infeasible
    with pytest.raises(RelationshipError):
        RelationshipEvaluator(relationship(["A", "Z"]), mk, settings())  # unknown market
    with pytest.raises(RelationshipError):
        RelationshipEvaluator(relationship(["A", "B"], ["at_most_one(A, B, C)"]), mk, settings())
    dup = relationship(["A", "B"])
    dup.markets[1].condition_id = "A"
    with pytest.raises(RelationshipError):
        RelationshipEvaluator(dup, mk, settings())
    with pytest.raises(RelationshipError):
        RelationshipEvaluator(relationship([], []), mk, settings())
    with pytest.raises(RelationshipError):
        RelationshipEvaluator(relationship(["A", "B"], []), mk, settings())  # no constraints


def test_too_many_states_raises():
    cids = [f"M{i}" for i in range(12)]
    mk = {c: market(c) for c in cids}
    with pytest.raises(RelationshipError):
        RelationshipEvaluator(relationship(cids, ["M0 or not M0"]), mk, settings(max_states=100))


@pytest.mark.parametrize(
    "text,expected",
    [
        ("2026-11-03T00:00:00Z", NOW_MS),
        ("2026-11-03T00:00:00+00:00", NOW_MS),
        ("2026-11-03", NOW_MS),
        ("2026-11-03T01:00:00+01:00", NOW_MS),
        ("garbage", None),
        ("", None),
        (None, None),
    ],
)
def test_parse_end_ms(text, expected):
    assert parse_end_ms(text) == expected


# ----------------------------------------------------------------------------- cost, ROI and settlement edge cases


def test_basket_that_loses_if_legs_fill_at_their_limits_is_not_an_opportunity():
    """NegRisk A, B, C (at_most_one), 5-share minimum.
    NO asks: A 0.10 x 4 then 0.95 x 100, B 0.55, C 0.55. Walking the books, 5 sets cost 6.85
    for a guaranteed 10.00 - but A-N's FOK has to be limited at 0.95 and may fill all 5 shares
    there once a competitor lifts the 4 cheap ones: 10.25 for 10.00, a locked-in loss."""
    store = OrderBookStore(clock=Clock())
    mk = {c: market(c) for c in "ABC"}
    put_market(store, mk["A"], yes_bids=[(0.90, 4), (0.05, 100)], yes_asks=[(0.92, 100)])
    put_market(store, mk["B"], yes_bids=[(0.45, 100)], yes_asks=[(0.47, 100)])
    put_market(store, mk["C"], yes_bids=[(0.45, 100)], yes_asks=[(0.47, 100)])
    res = evaluate(RelationshipEvaluator(relationship(list("ABC")), mk, settings()), store)
    assert res.opportunity is None and res.reason == "no arbitrage"


def test_gate_rejects_a_plan_that_loses_at_limit_prices(negrisk, monkeypatch):
    """Belt and braces: even if the solver returned such a plan, the detector rejects it."""
    store, clock, mk, rel = negrisk
    ev = RelationshipEvaluator(rel, mk, settings())
    plan = evaluate(ev, store).plan
    plan.legs[0].worst_value += 10.0  # as if that leg's limit were far above what it walks
    monkeypatch.setattr(detector_module, "find_entry", lambda *a, **k: plan)
    res = evaluate(ev, store)
    assert res.opportunity is None and res.reason.startswith("profit at limit prices")


def test_thin_edge_depth_does_not_hide_a_good_basket():
    """ROI dilution: exactly_one(A, B), YES asks A 0.40 x 20
    then 0.49 x 2000, B 0.50 x 20 then 0.505 x 2000, resolving in 60 days. With 100 USDC the
    most profitable basket adds ~80 sets at 0.995 and earns 2.4% (14.7%/yr < 15%); the best
    basket that passes the gates is still well worth taking."""
    store = OrderBookStore(clock=Clock())
    mk = _with_end({c: market(c, neg_risk=False) for c in "AB"}, 60)
    put_market(store, mk["A"], yes_bids=[(0.38, 100)], yes_asks=[(0.40, 20), (0.49, 2000)])
    put_market(store, mk["B"], yes_bids=[(0.48, 100)], yes_asks=[(0.50, 20), (0.505, 2000)])
    rel = relationship(["A", "B"], ["exactly_one(A, B)"], kind=RelationshipKind.CROSS_EVENT)
    res = evaluate(RelationshipEvaluator(rel, mk, settings()), store, budget=100.0)
    assert res.reason == "ok", res.reason
    opp = res.opportunity
    assert opp.settlement is Settlement.RESOLUTION
    assert opp.roi * 365 / 60 >= 0.15
    assert opp.guaranteed_profit >= 2.0  # at least the 20 sets at 0.90
    assert opp.total_cost <= 100.0


def test_lockup_gates_apply_to_convert_until_onchain_settlement(negrisk):
    """On-chain convert is not implemented, so a CONVERT basket is held to
    resolution like any other - the lock-up gates must apply to it."""
    store, clock, mk, rel = negrisk
    far = {c: dataclasses.replace(m, end_date=iso_in(400 * DAY_MS)) for c, m in mk.items()}
    res = evaluate(RelationshipEvaluator(rel, far, settings()), store)
    assert res.opportunity is None and res.reason.startswith("days_to_resolution")
    assert classify_settlement(rel, far, res.plan) is Settlement.CONVERT
    res = evaluate(RelationshipEvaluator(rel, far, settings(onchain=True)), store)
    assert res.reason == "ok" and res.opportunity.settlement is Settlement.CONVERT
    # 5.26% over 80 days is 24%/yr: below a 50% minimum unless converted at once
    near = {c: dataclasses.replace(m, end_date=iso_in(80 * DAY_MS)) for c, m in mk.items()}
    res = evaluate(RelationshipEvaluator(rel, near, settings(min_annualized_return=0.5)), store)
    assert res.opportunity is None and res.reason.startswith("annualized")
    res = evaluate(RelationshipEvaluator(rel, near, settings(onchain=True, min_annualized_return=0.5)), store)
    assert res.reason == "ok"


def test_lockup_gates_apply_to_merge_until_onchain_settlement():
    rel = relationship(["A"], ["A or not A"], kind=RelationshipKind.INTRA_EVENT)
    mk = {"A": market("A", end_date=iso_in(400 * DAY_MS))}
    plan = find_entry(enumerate_states(["A"], rel.constraints),
                      [_tok("A", Outcome.YES, 0.45), _tok("A", Outcome.NO, 0.50)], budget=1000)
    assert classify_settlement(rel, mk, plan) is Settlement.MERGE
    deadline = NOW_MS + 400 * DAY_MS
    gate = RelationshipEvaluator(rel, mk, settings())._gate(plan, Settlement.MERGE, NOW_MS, deadline)
    assert gate.startswith("days_to_resolution")
    assert RelationshipEvaluator(rel, mk, settings(onchain=True))._gate(plan, Settlement.MERGE, NOW_MS, deadline) == "ok"


def test_inconsistent_mirror_books_are_not_a_merge(caplog):
    """After a trade the YES book shows its new best ask 0.48 while the NO
    book still holds a stale ask at 0.50. YES + NO for 0.98 looks like a MERGE arbitrage, but it
    cannot exist on the exchange (the orders would have matched): the market is skipped and both
    books are marked dirty, so a re-snapshot comes before they are used again."""
    store = OrderBookStore(clock=Clock())
    mk = {"A": market("A", neg_risk=False)}
    store.apply_snapshot("A-Y", [(0.46, 100)], [(0.48, 100)], min_order_size=5)
    store.apply_snapshot("A-N", [(0.45, 100)], [(0.50, 100)], min_order_size=5)
    rel = relationship(["A"], ["A or not A"], kind=RelationshipKind.INTRA_EVENT)
    ev = RelationshipEvaluator(rel, mk, settings())
    res = evaluate(ev, store)
    assert res.opportunity is None
    assert store.is_dirty("A-Y") and store.is_dirty("A-N")
    assert "inconsistent books" in caplog.text
    # Re-snapshotted consistently (NO ask 0.54 mirrors the YES bid 0.46) there is no arbitrage.
    store.apply_snapshot("A-N", [(0.52, 100)], [(0.54, 100)], min_order_size=5)
    store.apply_snapshot("A-Y", [(0.46, 100)], [(0.48, 100)], min_order_size=5)
    res = evaluate(ev, store)
    assert res.opportunity is None and res.reason == "no arbitrage"
    assert not store.is_dirty("A-Y") and not store.is_dirty("A-N")
