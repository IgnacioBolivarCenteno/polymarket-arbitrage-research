from apab.models import Side
from apab.polymarket.books import OrderBookStore


class Clock:
    def __init__(self):
        self.t = 100.0

    def __call__(self):
        return self.t


def test_snapshot_sorts_and_filters():
    s = OrderBookStore()
    s.apply_snapshot("t", bids=[(0.40, 5), (0.45, 3), (0.10, 0)], asks=[(0.60, 2), (0.55, 4), (1.2, 1)])
    b = s.get("t")
    assert [lv.price for lv in b.bids] == [0.45, 0.40]
    assert [lv.price for lv in b.asks] == [0.55, 0.60]


def test_snapshot_replaces_and_levels_are_absolute():
    s = OrderBookStore()
    s.apply_snapshot("t", bids=[(0.40, 5)], asks=[(0.60, 2)])
    s.apply_level("t", Side.SELL, 0.60, 7)  # new total, not +7
    s.apply_level("t", Side.BUY, 0.40, 0)  # removes
    b = s.get("t")
    assert b.asks[0].size == 7 and b.bids == ()
    s.apply_snapshot("t", bids=[(0.30, 1)], asks=[])
    b = s.get("t")
    assert [lv.price for lv in b.bids] == [0.30] and b.asks == ()


def test_delta_before_snapshot_marks_dirty():
    s = OrderBookStore()
    s.apply_level("t", Side.BUY, 0.4, 1)
    assert s.get("t") is None and s.is_dirty("t")


def test_freshness_depends_on_feed_life_not_changes():
    c = Clock()
    s = OrderBookStore(clock=c)
    s.apply_snapshot("t", bids=[(0.4, 1)], asks=[(0.6, 1)])
    c.t += 5  # 5 s of silence on the book...
    assert s.get_fresh("t", max_silence_ms=3000) is None
    s.mark_feed_alive(["t"])  # ...but the feed is alive (PONG)
    assert s.get_fresh("t", max_silence_ms=3000) is not None
    s.mark_feed_down(["t"])
    assert s.get_fresh("t", max_silence_ms=3000) is None
    assert s.get("t") is not None  # still readable for diagnostics
    s.apply_snapshot("t", bids=[(0.4, 1)], asks=[(0.6, 1)])  # re-snapshot after reconnect
    assert s.get_fresh("t", max_silence_ms=3000) is not None


def test_dirty_until_next_snapshot_and_listeners():
    seen = []
    s = OrderBookStore()
    s.add_listener(seen.append)
    s.apply_snapshot("t", bids=[(0.4, 1)], asks=[(0.6, 1)])
    s.mark_dirty("t", "hash mismatch")
    assert s.get_fresh("t", 10_000) is None
    s.apply_snapshot("t", bids=[(0.4, 1)], asks=[(0.6, 1)])
    assert s.get_fresh("t", 10_000) is not None
    assert seen == ["t", "t", "t"]


def test_invalid_level_marks_dirty():
    s = OrderBookStore()
    s.apply_snapshot("t", bids=[(0.4, 1)], asks=[(0.6, 1)])
    s.apply_level("t", Side.BUY, float("nan"), 1)
    assert s.is_dirty("t")


def test_rest_snapshot_does_not_vouch_for_the_feed():
    c = Clock()
    s = OrderBookStore(clock=c)
    s.apply_snapshot("t", bids=[(0.4, 1)], asks=[(0.6, 1)], mark_alive=False)  # REST, no WS yet
    assert s.get("t") is not None and not s.is_dirty("t")
    assert s.get_fresh("t", max_silence_ms=3000) is None and s.silence_ms("t") is None
    s.mark_feed_alive(["t"])  # the WebSocket connection carrying it is alive
    assert s.get_fresh("t", max_silence_ms=3000) is not None
    # an alive book keeps its liveness clock when REST replaces it
    c.t += 2.5
    s.apply_snapshot("t", bids=[(0.42, 1)], asks=[(0.6, 1)], mark_alive=False)
    assert s.silence_ms("t") == 2500.0 and s.get_fresh("t", max_silence_ms=3000).bids[0].price == 0.42
    c.t += 1
    assert s.get_fresh("t", max_silence_ms=3000) is None


def test_after_a_disconnect_only_the_feeds_own_snapshot_makes_a_book_usable():
    c = Clock()
    s = OrderBookStore(clock=c)
    s.apply_snapshot("t", bids=[(0.4, 1)], asks=[(0.6, 1)])
    s.mark_feed_down(["t", "never-seen"])  # the shard disconnects
    # a REST resync during the outage replaces the levels but cannot clear "feed disconnected"
    s.apply_snapshot("t", bids=[(0.41, 1)], asks=[(0.6, 1)], mark_alive=False)
    s.apply_snapshot("never-seen", bids=[(0.3, 1)], asks=[(0.7, 1)], mark_alive=False)
    assert s.get("t").bids[0].price == 0.41
    assert s.is_dirty("t") and s.is_dirty("never-seen")
    c.t += 50
    s.mark_feed_alive(["t", "never-seen"])  # reconnected: another asset's frame or a PONG arrived
    assert s.get_fresh("t", max_silence_ms=3000) is None  # not: the 50 s old REST copy counted
    assert s.get_fresh("never-seen", max_silence_ms=3000) is None
    s.apply_level("t", Side.BUY, 0.42, 1)  # a delta does not end the wait either
    assert s.get_fresh("t", max_silence_ms=3000) is None
    s.apply_snapshot("t", bids=[(0.43, 1)], asks=[(0.6, 1)])  # the feed's own snapshot
    assert s.get_fresh("t", max_silence_ms=3000).bids[0].price == 0.43 and not s.is_dirty("t")
    # other dirty reasons are still healed by REST once the feed is alive
    s.mark_dirty("t", "gap")
    s.apply_snapshot("t", bids=[(0.44, 1)], asks=[(0.6, 1)], mark_alive=False)
    assert s.get_fresh("t", max_silence_ms=3000).bids[0].price == 0.44


def test_update_age_is_per_asset_and_informational():
    c = Clock()
    s = OrderBookStore(clock=c)
    assert s.update_age_ms("a") is None
    s.apply_snapshot("a", bids=[(0.4, 1)], asks=[(0.6, 1)])
    s.apply_snapshot("b", bids=[(0.4, 1)], asks=[(0.6, 1)])
    c.t += 10
    s.apply_level("a", Side.BUY, 0.41, 2)  # "a" keeps updating, "b" is quiet
    s.mark_feed_alive(["a", "b"])  # and the shard answers (PONG)
    assert s.update_age_ms("a") == 0.0 and s.update_age_ms("b") == 10_000.0
    assert s.get_fresh("b", max_silence_ms=3000) is not None  # a quiet book on a live feed is valid
    s.mark_validated(["b", "unknown"])  # a REST audit matched it
    assert s.update_age_ms("b") == 0.0 and s.update_age_ms("unknown") is None
    assert s.silence_ms("b") == 0.0
