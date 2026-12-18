import math

import pytest

from apab.arb.fees import FeeSchedule
from apab.arb.ladders import SIZE_STEP, ask_ladder, bid_ladder, book_inconsistency, build_token_inputs
from apab.config import Settings, StrategySettings
from apab.models import (
    BookSnapshot,
    Level,
    Market,
    Outcome,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
)

ZERO = FeeSchedule()


def book(token="T", bids=(), asks=(), min_order_size=None):
    return BookSnapshot(
        token_id=token,
        bids=tuple(Level(p, s) for p, s in bids),
        asks=tuple(Level(p, s) for p, s in asks),
        min_order_size=min_order_size,
    )


def market(cid, **kw):
    return Market(condition_id=cid, question=cid, yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N", **kw)


# ----------------------------------------------------------------------------- fees


def test_fee_formula_linear_exponent():
    fs = FeeSchedule(rate=0.07, exponent=1.0)
    assert fs.taker_fee_per_share(0.30) == pytest.approx(0.07 * 0.21)
    # research worked example: BUY 100 @ 0.30 on r=0.07 -> 1.47 USDC fee
    assert fs.taker_fee(0.30, 100) == pytest.approx(1.47)


def test_fee_formula_other_exponent_and_symmetry():
    fs = FeeSchedule(rate=0.05, exponent=2.0)
    assert fs.taker_fee_per_share(0.5) == pytest.approx(0.05 * 0.25**2)
    assert fs.taker_fee_per_share(0.2) == pytest.approx(fs.taker_fee_per_share(0.8))
    assert fs.taker_fee_per_share(0.5) > fs.taker_fee_per_share(0.2)


@pytest.mark.parametrize("price", [-0.5, 0.0, 1.0, 1.7])
def test_fee_price_clamped_to_unit_interval(price):
    assert FeeSchedule(rate=0.1).taker_fee_per_share(price) == 0.0


def test_fee_rejects_non_finite_price():
    with pytest.raises(ValueError):
        FeeSchedule(rate=0.1).taker_fee_per_share(math.nan)


def test_zero_schedule_has_no_fee():
    assert ZERO.is_zero
    assert ZERO.taker_fee_per_share(0.5) == 0.0
    assert ZERO.taker_fee(0.5, -3) == 0.0


def test_for_market_zero_unless_fees_enabled():
    m = market("A", fees_enabled=False, fee_rate=0.07, fee_exponent=1.0)
    assert FeeSchedule.for_market(m) == FeeSchedule()
    m.fees_enabled = True
    fs = FeeSchedule.for_market(m)
    assert fs.rate == 0.07 and fs.exponent == 1.0 and fs.taker_only is True


@pytest.mark.parametrize("rate,exp", [(-0.01, 1.0), (math.inf, 1.0), (0.05, math.nan), (0.05, -1.0)])
def test_invalid_fee_parameters_rejected(rate, exp):
    with pytest.raises(ValueError):
        FeeSchedule(rate=rate, exponent=exp)
    with pytest.raises(ValueError):
        FeeSchedule.for_market(market("A", fees_enabled=True, fee_rate=rate, fee_exponent=exp))


# ----------------------------------------------------------------------------- ladders


def test_ask_ladder_best_first_and_drops_invalid_levels():
    b = book(asks=[(0.55, 10), (0.50, 5), (0.60, 7), (0.52, 0), (1.0, 3), (0.0, 4), (math.nan, 2)])
    lad = ask_ladder(b, ZERO, max_price=0.995, max_levels=10)
    assert [lv.price for lv in lad] == [0.50, 0.55, 0.60]
    assert [lv.size for lv in lad] == [5, 10, 7]
    assert all(lv.unit_value == lv.price for lv in lad)


def test_ask_ladder_max_price_and_max_levels():
    b = book(asks=[(0.90, 1), (0.95, 1), (0.99, 1), (0.996, 1), (0.998, 1)])
    assert [lv.price for lv in ask_ladder(b, ZERO, max_price=0.995, max_levels=10)] == [0.90, 0.95, 0.99]
    assert [lv.price for lv in ask_ladder(b, ZERO, max_price=0.995, max_levels=2)] == [0.90, 0.95]
    assert ask_ladder(b, ZERO, max_price=0.995, max_levels=0) == []
    assert ask_ladder(b, ZERO, max_price=0.5, max_levels=5) == []


def test_ask_ladder_includes_fee():
    fs = FeeSchedule(rate=0.07)
    lad = ask_ladder(book(asks=[(0.30, 10), (0.50, 10)]), fs, max_price=0.995, max_levels=5)
    assert lad[0].unit_value == pytest.approx(0.30 + 0.07 * 0.21)
    assert lad[1].unit_value == pytest.approx(0.50 + 0.07 * 0.25)


def test_bid_ladder_descending_net_of_fees():
    fs = FeeSchedule(rate=0.07)
    b = book(bids=[(0.40, 5), (0.45, 6), (0.30, 7)])
    lad = bid_ladder(b, fs, max_levels=10)
    assert [lv.price for lv in lad] == [0.45, 0.40, 0.30]
    assert lad[0].unit_value == pytest.approx(0.45 - 0.07 * 0.45 * 0.55)
    assert [lv.price for lv in bid_ladder(b, fs, max_levels=2)] == [0.45, 0.40]
    assert [lv.price for lv in bid_ladder(b, fs, min_price=0.35, max_levels=10)] == [0.45, 0.40]


def test_bid_ladder_skips_levels_with_non_positive_proceeds():
    fs = FeeSchedule(rate=5.0)  # absurd rate: fee at 0.01 is 0.0495 > price
    lad = bid_ladder(book(bids=[(0.01, 100), (0.5, 1)]), fs, max_levels=10)
    assert [lv.price for lv in lad] == []  # 0.5 - 5*0.25 < 0 as well
    lad = bid_ladder(book(bids=[(0.01, 100), (0.95, 1)]), FeeSchedule(rate=2.0), max_levels=10)
    assert [lv.price for lv in lad] == [0.95]


# ----------------------------------------------------------------------------- token inputs


def rel_of(*cids, kind=RelationshipKind.NEGRISK_PARTITION):
    return Relationship(
        id="r1", kind=kind, title="t",
        markets=[RelationshipMarket(alias=c, condition_id=c) for c in cids],
        constraints=[f"at_most_one({', '.join(cids)})"],
    )


def test_build_token_inputs_basic_fields():
    settings = Settings(strategy=StrategySettings(min_buy_notional_usd=1.25, max_levels_per_token=2))
    mk = {"A": market("A", min_order_size=5.0), "B": market("B", min_order_size=5.0)}
    books = {
        "A-Y": book("A-Y", bids=[(0.3, 10)], asks=[(0.32, 10), (0.33, 10), (0.34, 10)], min_order_size=15),
        "A-N": book("A-N", bids=[(0.66, 10)], asks=[(0.70, 10)], min_order_size=None),
        "B-N": book("B-N", asks=[(0.80, 10)], min_order_size=2),
    }
    toks = build_token_inputs(rel_of("A", "B"), mk, books, settings)
    by = {t.token_id: t for t in toks}
    assert set(by) == {"A-Y", "A-N", "B-N"}  # B-Y has no book -> unavailable
    a_yes = by["A-Y"]
    assert a_yes.alias == "A" and a_yes.outcome is Outcome.YES and a_yes.condition_id == "A"
    assert [lv.price for lv in a_yes.asks] == [0.32, 0.33]  # max_levels_per_token
    assert a_yes.bids == ()  # include_bids defaults to False
    assert a_yes.min_order_size == 15  # book's minimum is larger
    assert by["A-N"].min_order_size == 5.0
    assert by["B-N"].min_order_size == 5.0
    assert all(t.size_step == SIZE_STEP == 0.01 for t in toks)
    assert all(t.min_buy_notional == 1.25 for t in toks)


def test_build_token_inputs_with_bids_and_fees():
    settings = Settings()
    mk = {"A": market("A", fees_enabled=True, fee_rate=0.07)}
    books = {"A-Y": book("A-Y", bids=[(0.5, 10)], asks=[(0.52, 10)])}
    (t,) = build_token_inputs(rel_of("A"), mk, books, settings, include_bids=True)
    assert t.asks[0].unit_value == pytest.approx(0.52 + 0.07 * 0.52 * 0.48)
    assert t.bids[0].unit_value == pytest.approx(0.5 - 0.07 * 0.25)


def test_build_token_inputs_never_adds_complement_liquidity():
    # Only the NO book has asks; the YES token gets nothing derived from the NO book's bids.
    mk = {"A": market("A")}
    books = {
        "A-Y": book("A-Y", bids=[(0.30, 10)], asks=[]),
        "A-N": book("A-N", bids=[(0.20, 50)], asks=[(0.70, 10)]),
    }
    by = {t.token_id: t for t in build_token_inputs(rel_of("A"), mk, books, Settings())}
    assert by["A-Y"].asks == ()
    assert [(lv.price, lv.size) for lv in by["A-N"].asks] == [(0.70, 10)]


@pytest.mark.parametrize(
    "flags",
    [{"closed": True}, {"accepting_orders": False}, {"enable_order_book": False}, {"is_placeholder": True},
     {"active": False}],
)
def test_non_tradeable_markets_contribute_no_tokens(flags):
    mk = {"A": market("A", **flags), "B": market("B")}
    books = {t: book(t, asks=[(0.5, 10)]) for t in ("A-Y", "A-N", "B-Y", "B-N")}
    toks = build_token_inputs(rel_of("A", "B"), mk, books, Settings())
    assert {t.token_id for t in toks} == {"B-Y", "B-N"}


def test_missing_market_and_invalid_fees_are_skipped():
    mk = {"B": market("B", fees_enabled=True, fee_rate=-1.0)}
    books = {t: book(t, asks=[(0.5, 10)]) for t in ("A-Y", "A-N", "B-Y", "B-N")}
    assert build_token_inputs(rel_of("A", "B"), mk, books, Settings()) == []


# ----------------------------------------------------------------------------- mirror consistency


def test_book_inconsistency_detects_pairs_the_exchange_cannot_show():
    yes = book("Y", bids=[(0.46, 10)], asks=[(0.48, 10)])
    assert book_inconsistency(yes, book("N", bids=[(0.52, 10)], asks=[(0.54, 10)])) is None  # mirrored
    assert book_inconsistency(yes, None) is None
    assert book_inconsistency(None, None) is None
    # the NO book still shows a pre-trade ask at 0.50: YES + NO for 0.98 cannot exist
    assert "asks" in book_inconsistency(yes, book("N", bids=[(0.45, 10)], asks=[(0.50, 10)]))
    # a stale NO bid at 0.56: selling YES + NO for 1.02 cannot exist either
    assert "bids" in book_inconsistency(yes, book("N", bids=[(0.56, 10)], asks=[(0.60, 10)]))
    # a crossed (or locked) book is inconsistent on its own
    assert "crossed" in book_inconsistency(book("Y", bids=[(0.50, 1)], asks=[(0.49, 1)]), None)
    assert "crossed" in book_inconsistency(None, book("N", bids=[(0.50, 1)], asks=[(0.50, 1)]))
    # exactly 1 is consistent; unsorted and invalid levels are handled like the ladders do
    assert book_inconsistency(book("Y", asks=[(0.6, 1), (0.5, 1), (1.5, 3)]), book("N", asks=[(0.5, 2)])) is None


def test_build_token_inputs_skips_a_market_whose_books_contradict_each_other(caplog):
    mk = {"A": market("A"), "B": market("B")}
    books = {
        "A-Y": book("A-Y", bids=[(0.46, 10)], asks=[(0.48, 10)]),
        "A-N": book("A-N", bids=[(0.45, 10)], asks=[(0.50, 10)]),  # stale
        "B-Y": book("B-Y", bids=[(0.30, 10)], asks=[(0.32, 10)]),
        "B-N": book("B-N", bids=[(0.68, 10)], asks=[(0.70, 10)]),
    }
    seen = []
    toks = build_token_inputs(
        rel_of("A", "B"), mk, books, Settings(), include_bids=True,
        on_inconsistent=lambda m, why: seen.append((m.condition_id, why)),
    )
    assert {t.token_id for t in toks} == {"B-Y", "B-N"}
    assert [cid for cid, _ in seen] == ["A"] and "asks" in seen[0][1]
    assert "inconsistent books" in caplog.text
    # without a callback the market is skipped all the same
    assert {t.token_id for t in build_token_inputs(rel_of("A", "B"), mk, books, Settings())} == {"B-Y", "B-N"}
