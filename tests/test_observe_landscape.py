"""Hourly landscape (apab.observe.landscape): per-relationship aggregates, hour rollover, open time
split across hours, bounded reservoir medians, shutdown flush. Offline, real observe.db."""

import random
import statistics

import pytest

from apab.arb.detector import parse_end_ms
from apab.observe.landscape import HOUR_MS, GapStats, Landscape, hour_of
from apab.observe.store import ObservationStore

T0 = parse_end_ms("2026-11-03T10:15:00Z")
H0 = parse_end_ms("2026-11-03T10:00:00Z")
H1 = H0 + HOUR_MS


@pytest.fixture
def store(tmp_path):
    s = ObservationStore(tmp_path / "observe.db")
    yield s
    s.close()


OLD_COLUMNS = ("evaluations", "book_updates", "opportunity_ms", "best_profit", "min_gap_yes", "med_gap_yes",
               "n_gap_yes", "min_gap_no", "med_gap_no", "n_gap_no")


def rows(store):
    """The schema-2 columns of every row (the gap columns of every kind are tested in
    test_observe_landscape_gaps.py)."""
    store.flush()
    out = {}
    for r in store.query("SELECT * FROM obs_landscape ORDER BY id"):
        r = dict(r)
        out[(r["relationship_id"], r["hour_ms"])] = {c: r[c] for c in OLD_COLUMNS}
    return out


def test_hour_of():
    assert hour_of(T0) == H0 and hour_of(H1) == H1 and hour_of(H1 - 1) == H0


def test_hourly_aggregates_are_written_when_the_hour_is_over(store):
    land = Landscape(store)
    land.on_evaluation("rel", T0, -0.02, 0.05, True, 1.5)
    land.on_evaluation("rel", T0 + 1000, 0.01, -0.03, False, None)
    land.on_evaluation("rel", T0 + 2000, None, 0.02, True, 2.5)
    land.on_evaluation("rel", T0 + 3000, float("nan"), None, False, 9.9)  # no opportunity: not a profit
    land.on_evaluation("ai", T0 + 3000, None, None, True, 0.7)  # not a partition: no gaps
    for rid in ["rel"] * 5 + ["ai"] * 2 + ["quiet"]:
        land.on_book_update(rid)
    land.on_window_time("rel", T0, T0 + 2000)
    land.tick(T0 + 10_000)
    land.tick(H1 - 1)
    assert rows(store) == {}  # the hour is not over
    land.tick(H1 + 500)
    got = rows(store)
    assert got[("rel", H0)] == {
        "evaluations": 4, "book_updates": 5, "opportunity_ms": 2000, "best_profit": 2.5,
        "min_gap_yes": -0.02, "med_gap_yes": pytest.approx(-0.005), "n_gap_yes": 2,
        "min_gap_no": -0.03, "med_gap_no": 0.02, "n_gap_no": 3,
    }
    assert got[("ai", H0)] == {
        "evaluations": 1, "book_updates": 2, "opportunity_ms": 0, "best_profit": 0.7, "min_gap_yes": None,
        "med_gap_yes": None, "n_gap_yes": 0, "min_gap_no": None, "med_gap_no": None, "n_gap_no": 0,
    }
    assert got[("quiet", H0)]["book_updates"] == 1 and got[("quiet", H0)]["evaluations"] == 0
    assert len(got) == 3 and land.counters()["landscape_rows"] == 3
    land.tick(H1 + 1500)
    assert len(rows(store)) == 3  # nothing new: a relationship without activity has no row


def test_open_time_is_split_across_hours_and_the_partial_hour_is_written_at_shutdown(store):
    land = Landscape(store)
    land.tick(T0)
    land.on_window_time("rel", H1 - 500, H1 + 1500)
    land.on_evaluation("rel", H1 + 1500, -0.01, None, True, 0.3)
    land.tick(H1 + 2000)
    assert rows(store) == {("rel", H0): {
        "evaluations": 0, "book_updates": 0, "opportunity_ms": 500, "best_profit": None, "min_gap_yes": None,
        "med_gap_yes": None, "n_gap_yes": 0, "min_gap_no": None, "med_gap_no": None, "n_gap_no": 0}}
    land.on_book_update("rel")
    land.close(H1 + 3000)
    got = rows(store)[("rel", H1)]
    assert (got["opportunity_ms"], got["evaluations"], got["book_updates"], got["min_gap_yes"]) == (1500, 1, 1, -0.01)
    land.on_evaluation("rel", H1 + 4000, -0.5, None, True, 1.0)  # after shutdown: ignored
    land.close(H1 + 5000)
    assert len(rows(store)) == 2


def test_a_long_open_slice_fills_every_hour_it_spans(store):
    land = Landscape(store)
    land.tick(T0)
    land.on_window_time("rel", T0, T0 + 2 * HOUR_MS)  # e.g. the machine slept with a window open
    land.tick(T0 + 2 * HOUR_MS)
    got = rows(store)
    assert [got[("rel", h)]["opportunity_ms"] for h in (H0, H1)] == [45 * 60_000, HOUR_MS]
    land.close(T0 + 2 * HOUR_MS)
    assert rows(store)[("rel", H1 + HOUR_MS)]["opportunity_ms"] == 15 * 60_000


def test_book_updates_count_in_the_hour_of_the_next_tick(store):
    land = Landscape(store)
    land.tick(H1 - 2000)
    land.on_book_update("rel")
    land.on_book_update("rel")
    land.tick(H1 + 100)  # they arrived before this tick: the hour that just ended
    land.on_book_update("rel")
    land.close(H1 + 200)
    got = rows(store)
    assert (got[("rel", H0)]["book_updates"], got[("rel", H1)]["book_updates"]) == (2, 1)


def test_the_wall_clock_going_back_counts_in_the_current_hour(store):
    land = Landscape(store)
    land.tick(H1 + 10)
    land.on_evaluation("rel", H1 - 5000, -0.2, None, False, None)  # into an hour already written
    land.on_window_time("rel", H1 - 5000, H1 + 1000)
    land.close(H1 + 2000)
    got = rows(store)
    assert list(got) == [("rel", H1)]
    assert (got[("rel", H1)]["evaluations"], got[("rel", H1)]["opportunity_ms"]) == (1, 1000)
    assert land.counters()["landscape_late"] == 2


def test_medians_are_exact_up_to_the_reservoir_then_sampled(store):
    small = GapStats()
    for v in (0.3, -0.1, 0.2, 0.0, 0.1):
        small.add(v, random.Random(0), size=8)
    assert (small.n, small.min, small.median()) == (5, -0.1, 0.1)
    land = Landscape(store, reservoir=16, seed=3)
    rng = random.Random(11)
    values = [rng.uniform(-0.5, 0.5) for _ in range(1000)]
    values[500] = -0.9
    for i, v in enumerate(values):
        land.on_evaluation("rel", T0 + i, v, v + 1.0, False, None)
    agg = land._hours[H0]["rel"]
    assert len(agg.yes.sample) == 16 and len(agg.no.sample) == 16  # memory stays bounded
    land.close(T0 + 2000)
    got = rows(store)[("rel", H0)]
    assert (got["n_gap_yes"], got["min_gap_yes"], got["n_gap_no"]) == (1000, -0.9, 1000)
    assert abs(got["med_gap_yes"] - statistics.median(values)) < 0.3
    assert got["min_gap_no"] == pytest.approx(0.1)
