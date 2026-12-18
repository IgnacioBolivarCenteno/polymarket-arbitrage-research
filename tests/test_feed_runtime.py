"""The observe runtime's feed wiring: lag and per-socket gap rows, the one usability drain shared
by the coverage tracker and the observer, status figures (no network: fakes from
test_observe_runtime)."""

from __future__ import annotations

import pytest
from test_observe_runtime import FakeFeed, gap_runtime, gaps


class HealthFeed(FakeFeed):
    """A fake feed whose per-connection health (connected, lagging, lag) the test sets."""

    def __init__(self, store, on_event):
        super().__init__(store, on_event)
        self.shards = [{"index": i, "assets": 10, "connected": True, "lagging": False, "lag_ms": 20.0}
                       for i in range(3)]

    def health(self) -> dict:
        return {"connections": len(self.shards), "connected": sum(1 for s in self.shards if s["connected"]),
                "shards": [dict(s) for s in self.shards]}

    def stats(self) -> dict:
        return {**self.health(), "frames": 0, "lagging": sum(1 for s in self.shards if s["lagging"]), "mbit_s": 1.5}


def lag_runtime(tmp_path):
    box, clocks = gap_runtime(tmp_path)
    box.rt.feed = HealthFeed(box.rt.store, box.rt._on_feed_event)
    box.rt.tick()  # every connection up: seen up
    return box, clocks


def test_a_lagging_connection_opens_a_lag_gap_with_sockets_tokens_and_peak(tmp_path):
    box, clocks = lag_runtime(tmp_path)
    rt, feed = box.rt, box.rt.feed
    assert gaps(box, "lag") == []
    feed.shards[1].update(lagging=True, lag_ms=2400.0)
    clocks.advance(1)
    rt.tick()
    start = clocks.wall
    feed.shards[2].update(lagging=True, lag_ms=9000.0)
    clocks.advance(1)
    rt.tick()
    feed.shards[1].update(lagging=False, lag_ms=30.0)
    clocks.advance(1)
    rt.tick()
    (gap,) = gaps(box, "lag")
    assert gap["start_ms"] == start and gap["end_ms"] is None and "lag" in rt.status()["gaps_open"]
    feed.shards[2].update(lagging=False, lag_ms=30.0)
    clocks.advance(1)
    rt.tick()
    assert gap["end_ms"] == clocks.wall
    assert gap["detail"]["sockets"] == [1, 2] and gap["detail"]["tokens"] == 20
    assert gap["detail"]["peak_lag_ms"] == 9000.0 and gap["detail"]["max_sockets"] == 2


def test_each_connection_outage_is_its_own_socket_down_gap_next_to_the_global_one(tmp_path):
    box, clocks = lag_runtime(tmp_path)
    rt, feed = box.rt, box.rt.feed
    feed.shards[0]["connected"] = False
    clocks.advance(1)
    rt.tick()
    first = clocks.wall
    feed.shards[2]["connected"] = False
    clocks.advance(1)
    rt.tick()
    feed.shards[0]["connected"] = True
    clocks.advance(1)
    rt.tick()
    (g0, g2) = sorted(gaps(box, "socket_down"), key=lambda g: g["detail"]["socket"])
    assert (g0["start_ms"], g0["end_ms"], g0["detail"]["socket"], g0["detail"]["assets"]) == (first, clocks.wall, 0, 10)
    assert g2["end_ms"] is None
    (glob,) = gaps(box, "feed_down")  # the global gap, as before
    assert glob["start_ms"] == first and glob["end_ms"] is None
    rt._close_session("stopped")  # open per-socket gaps end with the session
    assert g2["end_ms"] is not None and g2["detail"]["open_at_end"] is True


def test_one_drain_feeds_the_coverage_tracker_and_the_observer(tmp_path):
    box, clocks = lag_runtime(tmp_path)
    rt = box.rt
    store = rt.store
    marked: list[set] = []
    rt._mark_dirty = lambda rids: marked.append(set(rids))
    rt.observer.relationships_of = lambda tokens: {f"rel-{t}" for t in tokens}
    tracker = rt._coverage_tracker()
    assert tracker.use.native
    store.drain_usability_changes()  # whatever came before
    store.apply_snapshot("101", [(0.4, 1)], [(0.6, 1)])
    store.mark_dirty("102", "test")
    rt._fan_out_usability()
    assert marked == [{"rel-101", "rel-102"}]
    assert tracker.use.drain(1.0) == {"101", "102"}  # the coverage tracker's share of the same drain
    assert tracker.use.drain(1.0) == set() and store.drain_usability_changes() == set()


def test_status_shows_the_feed_load_lag_and_backlog(tmp_path):
    box, clocks = lag_runtime(tmp_path)
    s = box.rt.status()
    assert s["feed"]["mbit_s"] == 1.5 and "eval_backlog" in s and s["feed_lagging"] == 0
    assert "lagging=0" in box.rt.status_line() and "mbit=1.5" in box.rt.status_line()


# every test above with the fake connection as it is and through the core's sockets (conftest)
pytestmark = pytest.mark.usefixtures("feed_sockets")
