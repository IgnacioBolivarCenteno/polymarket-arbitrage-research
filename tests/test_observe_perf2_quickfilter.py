"""The quick filter's memo (per relationship, on its PartitionShape) gives exactly the results of
a fresh computation, whatever changes between evaluations: book levels on either side,
snapshots, dirty / pending / feed-down books, markets closed or stopped in place, fee fields
merged in place."""

from __future__ import annotations

import random

import pytest
from test_observe_core_eval import Clock, fresh, market, put_market, random_case, relationship, settings

import apab.observe.quickfilter as qf
from apab.arb.detector import RelationshipEvaluator
from apab.models import Level, Side
from apab.observe.quickfilter import PartitionShape, _best_bid, partition_shape, quick_filter
from apab.observe.recorder import relaxed_settings
from apab.polymarket.books import OrderBookStore


def _mutate(rng: random.Random, store: OrderBookStore, ev: RelationshipEvaluator) -> str:
    """One random change of the books or markets, as the feed and the runtimes make them."""
    markets = list(ev.markets.values())
    m = rng.choice(markets)
    token = rng.choice([m.yes_token_id, m.no_token_id])
    book = store.get(token)
    what = rng.choice(["level", "level", "level", "level", "remove", "snapshot", "dirty", "pending",
                       "clear", "feed_down", "closed", "stopped", "fees", "nothing"])
    if what in ("level", "remove") and book is not None:
        side = rng.choice([Side.BUY, Side.SELL])
        levels = book.bids if side is Side.BUY else book.asks
        if what == "remove" and levels:
            store.apply_level(token, side, rng.choice(levels).price, 0)
        else:
            price = round(rng.uniform(0.01, 0.99), 3)
            store.apply_level(token, side, price, rng.choice([1.0, 5.0, 40.0, 300.0]))
    elif what == "snapshot":
        mid = rng.uniform(0.05, 0.95)
        store.apply_snapshot(token, [(round(mid - 0.01 * i - 0.005, 3), 10.0) for i in range(rng.randint(0, 4))],
                             [(round(mid + 0.01 * i + 0.005, 3), 10.0) for i in range(rng.randint(0, 4))],
                             mark_alive=rng.random() < 0.8)
    elif what == "dirty":
        store.mark_dirty(token, "test")
    elif what == "pending":
        store.mark_pending(token, "test")
    elif what == "clear":
        store.clear_pending(token)
    elif what == "feed_down":
        store.mark_feed_down([token])
    elif what == "closed":
        m.closed = True
    elif what == "stopped":
        m.accepting_orders = False
    elif what == "fees":  # a CLOB record merged in place (reconcile.merge_fee_schedule)
        m.fees_enabled = True
        m.fee_rate, m.fee_exponent = rng.choice([(0.02, 1.0), (0.25, 1.0), (0.3, 0.5), (float("nan"), 1.0)])
    return what


@pytest.mark.parametrize("seed", [5, 6, 7, 8])
def test_memoized_results_equal_fresh_ones_across_book_changes(seed):
    rng = random.Random(seed)
    compared = changed = 0
    for _ in range(40):
        store, ev = random_case(rng)
        shape = partition_shape(ev)  # kept: its memo carries over between evaluations
        assert shape is not None
        for _ in range(30):
            got = quick_filter(ev, shape, fresh(store, ev))
            want = quick_filter(ev, partition_shape(ev), fresh(store, ev))  # a fresh memo
            assert got == want or (repr(got) == repr(want)), (seed, got, want)
            compared += 1
            again = quick_filter(ev, shape, fresh(store, ev))  # nothing changed: same answer
            assert repr(again) == repr(got)
            changed += _mutate(rng, store, ev) != "nothing"
    assert compared == 1200 and changed > 1000


def test_memo_rescans_only_the_side_that_changed(monkeypatch):
    store = OrderBookStore(clock=Clock())
    mk = {c: market(c) for c in "AB"}
    put_market(store, mk["A"], yes_bids=[(0.30, 50), (0.29, 10)], yes_asks=[(0.35, 50), (0.36, 10)])
    put_market(store, mk["B"], yes_bids=[(0.50, 50)], yes_asks=[(0.55, 50)])
    ev = RelationshipEvaluator(relationship(["A", "B"]), mk, relaxed_settings(settings()))
    shape = partition_shape(ev)
    asks: list[tuple] = []
    bids: list[tuple] = []
    real_asks, real_bid = qf._ask_stats, qf._best_bid
    monkeypatch.setattr(qf, "_ask_stats", lambda lv, f, mp: asks.append(lv) or real_asks(lv, f, mp))
    monkeypatch.setattr(qf, "_best_bid", lambda lv: bids.append(lv) or real_bid(lv))
    first = quick_filter(ev, shape, fresh(store, ev))
    assert len(asks) == 4 and len(bids) == 4  # every token's two sides once
    asks.clear(), bids.clear()
    assert quick_filter(ev, shape, fresh(store, ev)) == first
    assert asks == [] and bids == []  # nothing changed: nothing scanned
    store.apply_level("A-Y", Side.BUY, 0.31, 5)  # only A-Y's bids change
    quick_filter(ev, shape, fresh(store, ev))
    assert asks == [] and [len(b) for b in bids] == [3]
    bids.clear()
    store.apply_snapshot("B-N", [(0.40, 5)], [(0.52, 5)])  # a snapshot: both sides of B-N anew
    quick_filter(ev, shape, fresh(store, ev))
    assert len(asks) == 1 and len(bids) == 1
    asks.clear(), bids.clear()
    mk["A"].fee_rate, mk["A"].fees_enabled = 0.25, True  # fee fields merged in place: A's asks again
    quick_filter(ev, shape, fresh(store, ev))
    assert len(asks) == 2 and bids == []


def test_memo_follows_markets_closed_in_place_and_rebinds_to_another_evaluator():
    store = OrderBookStore(clock=Clock())
    mk = {c: market(c) for c in "ABC"}
    for c in "ABC":
        put_market(store, mk[c], yes_bids=[(0.30, 50)], yes_asks=[(0.32, 50)])
    ev = RelationshipEvaluator(relationship(list("ABC"), ["exactly_one(A, B, C)"]), mk, relaxed_settings(settings()))
    shape = partition_shape(ev)
    gap_yes, _, maybe = quick_filter(ev, shape, fresh(store, ev))
    assert gap_yes == pytest.approx(0.96 - 1) and maybe  # three YES at 0.32: a YES basket
    mk["C"].closed = True  # the runtime closes a resolved market in place
    gap_yes, gap_no, _ = quick_filter(ev, shape, fresh(store, ev))
    assert gap_yes is None and gap_no == pytest.approx(0.70 + 0.70 - 1)
    # one shape used with another evaluator (other markets, other max_price): bound afresh
    pair = relationship(list("AB"), ["exactly_one(A, B)"])
    first = RelationshipEvaluator(pair, mk, ev.settings)
    shape2 = partition_shape(first)
    assert shape2 == PartitionShape(True, ("A", "B"))  # the memo takes no part in equality
    quick_filter(first, shape2, fresh(store, first))
    fee_mk = {c: market(c, fees_enabled=True, fee_rate=0.25) for c in "AB"}
    second = RelationshipEvaluator(pair, fee_mk, relaxed_settings(settings(max_price=0.5)))
    got = quick_filter(second, shape2, fresh(store, second))
    assert shape2.memo.ev is second and got == quick_filter(second, partition_shape(second), fresh(store, second))
    assert got != quick_filter(first, partition_shape(first), fresh(store, first))


def test_best_bid_is_the_first_valid_level_of_bids_sorted_best_first():
    nan = float("nan")
    assert _best_bid((Level(0.5, 0.0), Level(1.2, 3), Level(0.45, nan), Level(0.40, 2), Level(0.39, 5))) == 0.40
    assert _best_bid(()) is None and _best_bid((Level(0.4, 0.0),)) is None
