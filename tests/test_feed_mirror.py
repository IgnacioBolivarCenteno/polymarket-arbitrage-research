"""single_token_per_market: the NO book derived from the YES book (no network)."""

from __future__ import annotations

import asyncio
import json

import pytest

from apab.config import Settings
from apab.models import Market, Side
from apab.polymarket.books import OrderBookStore
from apab.polymarket.ws import MarketFeed
from apab.runtime.core import RuntimeCore


def levels(snap_levels):
    return [(lv.price, lv.size) for lv in snap_levels]


def test_mirror_book_swaps_sides_and_prices_on_the_tick_grid():
    store = OrderBookStore()
    store.set_mirrors({"N": "Y"})
    store.apply_snapshot("Y", [(0.47, 10), (0.123, 5)], [(0.49, 7), (0.999, 1)], exchange_ts_ms=42, tick_size=0.001,
                         min_order_size=5)
    store.mark_feed_alive(["Y"])
    n = store.get("N")
    assert levels(n.bids) == [(0.51, 7), (0.001, 1)]  # Y asks ascending -> N bids descending
    assert levels(n.asks) == [(0.53, 10), (0.877, 5)]  # 1 - 0.123 is exactly 0.877 on the grid, not 0.8770000000000001
    assert (n.token_id, n.exchange_ts_ms, n.tick_size, n.min_order_size) == ("N", 42, 0.001, 5)
    assert store.top("N") == (0.51, 0.53)
    assert store.get("N") is n  # cached while the source does not change
    for p in (0.01, 0.02, 0.33, 0.47, 0.5, 0.67, 0.99, 0.001, 0.0005):  # every tick size's grid maps onto itself
        mirrored = round(1 - p, 6)
        assert round(1 - mirrored, 6) == p


def test_mirror_follows_its_source_for_freshness_usability_meta_load_and_trades():
    t = [100.0]
    store = OrderBookStore(clock=lambda: t[0])
    store.set_mirrors({"N": "Y"})
    store.join_feed_group(["Y"], "conn")
    store.set_group_up("conn", True)
    seen: list[str] = []
    store.add_listener(seen.append)
    store.apply_snapshot("Y", [(0.4, 1)], [(0.6, 1)])
    store.mark_group_alive("conn")
    assert seen == ["Y", "N"]  # the derived book's readers are woken too
    assert store.get_fresh("N", 3000) is not None and store.usable("N") and store.meta("N").state == "ok"
    assert store.meta("N").token_id == "N" and store.meta("N").updated_ms == store.meta("Y").updated_ms
    store.set_group_lag("conn", 2000.0, True)
    assert not store.usable("N") and store.unusable_reason("N") == "lagging" and store.get_fresh("N", 3000) is None
    store.set_group_lag("conn", 10.0, False)
    store.mark_dirty("N", "the evaluator found it inconsistent")  # dirties the source
    assert store.is_dirty("Y") and store.is_dirty("N")
    store.apply_snapshot("N", [(0.1, 1)], [(0.2, 1)], mark_alive=False)  # a REST copy of N: ignored
    store.apply_snapshot("Y", [(0.4, 1)], [(0.6, 1)])
    assert levels(store.get("N").bids) == [(0.4, 1)]
    store.load_acc["Y"] = [3, 4, 500.0]
    assert store.token_load("N") == store.token_load("Y") != (0.0, 0.0, 0.0)  # counted once, on Y
    store.set_last_trade("Y", 0.3, 10.0, "BUY", 5, received_ms=6)
    tr = store.last_trade("N")
    assert (tr.price, tr.size, tr.side, tr.exchange_ts_ms) == (0.7, 10.0, "SELL", 5)
    store.drain_usability_changes()
    store.mark_dirty("Y", "x")
    assert store.drain_usability_changes() == {"Y", "N"}
    store.apply_level("N", Side.BUY, 0.5, 1)  # never applied to a derived book
    assert store.get("N").asks[0].price == 0.6


def test_unmirrored_tokens_cost_nothing_extra_and_mirrors_can_be_replaced():
    store = OrderBookStore()
    store.apply_snapshot("N", [(0.5, 1)], [(0.6, 1)])
    store.set_mirrors({"N": "Y"})
    assert store.get("N") is None  # its own book is dropped: it is Y's from now on
    store.set_mirrors({})
    assert store.mirrors() == {} and store.get("N") is None


def test_feed_subscribes_one_token_per_market_and_readers_see_both(tmp_path):
    settings = Settings.model_validate({"general": {"data_dir": str(tmp_path)},
                                        "polymarket": {"single_token_per_market": True}})

    class Core(RuntimeCore):
        pass

    core = Core(settings, db=None, gamma=None, clob=None)
    m = Market(condition_id="c1", question="q", yes_token_id="Y1", no_token_id="N1")
    m2 = Market(condition_id="c2", question="q", yes_token_id="Y2", no_token_id="N2")
    core.markets_by_token = {"Y1": m, "N1": m, "Y2": m2, "N2": m2}
    tokens = core._feed_tokens({"Y1", "N1", "N2"})  # c2: only its NO is wanted -> subscribed itself
    assert tokens == ["Y1", "N2"] and core.store.mirrors() == {"N1": "Y1"}
    core.subscribed = {"Y1", "N1", "N2"}
    assert core._rest_tokens() == ["N2", "Y1"]
    feed = MarketFeed("wss://t", core.store, monitor_loop=False)
    asyncio.run(feed.set_assets(tokens))
    shard = feed._shards[0]
    feed._process_frame(shard, json.dumps({"event_type": "book", "asset_id": "Y1", "timestamp": "1",
                                           "bids": [{"price": "0.30", "size": "4"}], "asks": [{"price": "0.35", "size": "2"}]}))
    assert core.store.top("N1") == (0.65, 0.7) and core.store.usable("N1")
    off = Settings.model_validate({"general": {"data_dir": str(tmp_path)}})
    core2 = Core(off, db=None, gamma=None, clob=None)
    core2.markets_by_token = core.markets_by_token
    assert core2._feed_tokens({"Y1", "N1"}) == ["Y1", "N1"] and core2.store.mirrors() == {}


def test_settings_defaults():
    pm = Settings().polymarket
    assert (pm.max_feed_lag_ms, pm.feed_lag_recover_s, pm.feed_lag_recycle_s, pm.feed_lag_window_s) == (1500, 5, 20, 3)
    assert pm.single_token_per_market is False and pm.ws_compact_below == 0 and pm.ws_opens_per_s == 10
    assert pm.tokens_per_socket == pm.ws_max_assets_per_connection == 500
    with pytest.raises(ValueError):
        Settings.model_validate({"polymarket": {"ws_compact_below": 2}})


# every test above with the fake connection as it is and through the core's sockets (conftest)
pytestmark = pytest.mark.usefixtures("feed_sockets")
