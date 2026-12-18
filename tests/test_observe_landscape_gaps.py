"""The landscape's distance to profit for every kind (apab.observe.landscape): time-weighted gap
statistics, time below thresholds and episodes, the hourly / daily row policy, checkpoints that
update the same row, continuation across a restart, sleeps; and the schema-2 -> 3 migration."""

from __future__ import annotations

import json
import os
import sqlite3

import pytest

from apab.arb.detector import parse_end_ms
from apab.observe.landscape import DAY_MS, HOUR_MS, Landscape, merge_rows
from apab.observe.store import RECORDING_COLUMNS, SCHEMA_VERSION, ObservationStore

H0 = parse_end_ms("2026-11-03T10:00:00Z")
H1 = H0 + HOUR_MS
D0 = H0 - H0 % DAY_MS
TH = (0.0, 0.01, 0.05)


@pytest.fixture
def store(tmp_path):
    s = ObservationStore(tmp_path / "observe.db")
    yield s
    s.close()


def hourly(store):
    store.flush()
    return {(r["relationship_id"], r["hour_ms"]): dict(r) for r in store.query("SELECT * FROM obs_landscape")}


def daily(store):
    store.flush()
    return {(r["relationship_id"], r["day_ms"]): dict(r) for r in store.query("SELECT * FROM obs_landscape_daily")}


def test_time_weighted_gap_statistics_and_time_below_thresholds(store):
    land = Landscape(store, thresholds=TH)
    land.tick(H0)
    land.on_gap("r", H0 + 0, 0.03, 10.0)  # 0.03 for 1 s
    land.on_gap("r", H0 + 1000, 0.005, 4.0)  # 0.005 for 3 s
    land.on_gap("r", H0 + 4000, None, None)  # unusable for 2 s: counts nowhere
    land.on_gap("r", H0 + 6000, -0.01, 7.0)  # -0.01 for 4 s
    land.on_gap("r", H0 + 10_000, float("inf"), 0.0)  # no cover for 5 s
    land.on_gap("r", H0 + 15_000, 0.002, 1.0)  # until the hour ends
    land.on_evaluation("r", H0, None, None, False, None)
    land.tick(H1 + 10)
    row = hourly(store)[("r", H0)]
    rest = HOUR_MS - 15_000
    assert (row["usable_ms"], row["gap_ms"], row["nocover_ms"]) == (HOUR_MS - 2000, HOUR_MS - 2000 - 5000, 5000)
    expect_mean = (0.03 * 1000 + 0.005 * 3000 - 0.01 * 4000 + 0.002 * rest) / (HOUR_MS - 7000)
    assert row["gap_mean"] == pytest.approx(expect_mean)
    assert (row["gap_min"], row["gap_size_at_min"], row["gap_last"]) == (-0.01, 7.0, 0.002)
    below = json.loads(row["below"])
    # < 0: 4 s, one episode; < 0.01: 3 s + 4 s + rest, two episodes (the unusable spell breaks it);
    # < 0.05: everything usable and finite, three episodes (start, after unusable, after no cover)
    assert below == {"0": [4000, 1], "0.01": [7000 + rest, 3], "0.05": [8000 + rest, 3]}
    assert row["sessions"] == 1 and row["evaluations"] == 1


def test_hours_without_activity_go_to_one_daily_row(store):
    land = Landscape(store, thresholds=TH)
    land.tick(H0)
    land.on_evaluation("quiet", H0 + 100, None, None, False, None)
    land.on_gap("quiet", H0 + 100, 0.2, 5.0)  # far from profit, never moves again
    land.on_gap("near", H0 + 100, 0.03, 5.0)  # below the largest threshold: an hourly row every hour
    for h in range(1, 4):
        land.tick(H0 + h * HOUR_MS + 5)
    rows = hourly(store)
    assert set(rows) == {("quiet", H0), ("near", H0), ("near", H1), ("near", H1 + HOUR_MS)}
    assert rows[("near", H1)]["usable_ms"] == HOUR_MS and rows[("near", H1)]["evaluations"] == 0
    # the day row is written (updated) at each hour end and checkpoint
    assert daily(store)[("quiet", D0)]["hours"] == 2
    land.close(H0 + 3 * HOUR_MS + 1000)
    day = daily(store)[("quiet", D0)]
    assert (day["hours"], day["usable_ms"], day["gap_mean"], day["gap_last"]) == (3, 2 * HOUR_MS + 1000,
                                                                                  pytest.approx(0.2), 0.2)
    assert ("near", D0) not in daily(store)


def test_checkpoints_update_the_same_row_and_a_restart_continues_it(tmp_path):
    path = tmp_path / "observe.db"
    store = ObservationStore(path)
    land = Landscape(store, thresholds=TH, flush_s=300)
    land.tick(H0 + 1000)
    land.on_evaluation("r", H0 + 1000, -0.02, None, True, 1.5)
    land.on_gap("r", H0 + 1000, -0.02, 3.0)
    land.on_gap("q", H0 + 1000, 0.3, 3.0)  # silent
    land.tick(H0 + 200_000)
    assert hourly(store) == {}  # no checkpoint before flush_s
    land.tick(H0 + 301_000)  # checkpoint: the hour in progress, and the silent one's day row
    first = hourly(store)[("r", H0)]
    assert first["usable_ms"] == 300_000 and first["evaluations"] == 1
    assert daily(store)[("q", D0)]["usable_ms"] == 300_000
    land.on_evaluation("r", H0 + 400_000, -0.03, None, True, 2.0)
    land.on_gap("r", H0 + 400_000, -0.03, 2.0)
    land.tick(H0 + 602_000)  # second checkpoint: the same row, updated
    store.flush()
    rows = store.query("SELECT * FROM obs_landscape")
    assert len(rows) == 1 and rows[0]["usable_ms"] == 601_000 and rows[0]["evaluations"] == 2
    store.flush()
    del land  # a crash: nothing more is written by this run
    store.close()
    # the next run in the same hour continues the rows (no duplicates; counters added)
    store = ObservationStore(path)
    land = Landscape(store, thresholds=TH, flush_s=300)
    land.tick(H0 + 700_000)
    land.on_evaluation("r", H0 + 700_000, -0.01, None, False, None)
    land.on_gap("r", H0 + 700_000, 0.004, 1.0)
    land.on_gap("q", H0 + 700_000, 0.3, 3.0)
    land.close(H0 + 800_000)
    store.flush()
    rows = store.query("SELECT * FROM obs_landscape")
    assert len(rows) == 1
    r = dict(rows[0])
    assert (r["evaluations"], r["usable_ms"], r["sessions"]) == (3, 601_000 + 100_000, 2)
    assert (r["gap_min"], r["gap_size_at_min"], r["best_profit"], r["min_gap_yes"]) == (-0.03, 2.0, 2.0, -0.03)
    assert r["gap_mean"] == pytest.approx((-0.02 * 399_000 - 0.03 * 202_000 + 0.004 * 100_000) / 701_000)
    below = json.loads(r["below"])
    assert below["0"] == [601_000, 1] and below["0.01"] == [701_000, 2]  # an episode again after the restart
    assert len(store.query("SELECT * FROM obs_landscape_daily")) == 1
    day = dict(store.query("SELECT * FROM obs_landscape_daily")[0])
    assert (day["usable_ms"], day["sessions"], day["hours"]) == (601_000 + 100_000, 2, 2)
    store.close()


def test_a_sleep_makes_every_gap_unknown_until_the_next_evaluation(store):
    land = Landscape(store, thresholds=TH)
    land.tick(H0)
    land.on_gap("r", H0, -0.01, 1.0)
    land.on_unknown(None, H0 + 10_000)  # slept from here
    land.on_gap("r", H0 + 50_000, -0.01, 1.0)  # first evaluation after waking
    land.close(H0 + 60_000)
    row = hourly(store)[("r", H0)]
    assert row["usable_ms"] == 20_000 and json.loads(row["below"])["0"] == [20_000, 2]


def test_the_wall_clock_going_back_does_not_count_time_twice(store):
    land = Landscape(store, thresholds=TH)
    land.tick(H0)
    land.on_gap("r", H0 + 10_000, -0.01, 1.0)
    land.on_gap("r", H0 + 5_000, -0.02, 1.0)  # 5 s earlier
    land.close(H0 + 20_000)
    assert hourly(store)[("r", H0)]["usable_ms"] == 10_000


def test_merge_rows_combines_two_runs():
    a = {"evaluations": 2, "book_updates": 1, "opportunity_ms": 0, "best_profit": None, "min_gap_no": -0.1,
         "med_gap_no": 0.0, "n_gap_no": 1, "gap_ms": 100, "gap_mean": 0.1, "gap_min": 0.05, "gap_size_at_min": 3.0,
         "usable_ms": 100, "below": '{"0.05": [10, 1]}', "sessions": 1, "gap_last": 0.1}
    b = {"evaluations": 1, "book_updates": 0, "opportunity_ms": 5, "best_profit": 0.5, "min_gap_no": 0.2,
         "med_gap_no": 0.3, "n_gap_no": 3, "gap_ms": 300, "gap_mean": 0.2, "gap_min": 0.06, "gap_size_at_min": 1.0,
         "usable_ms": 300, "below": {"0.05": [20, 1], "0.1": [5, 1]}, "sessions": 1, "gap_last": None}
    m = merge_rows(a, b)
    assert (m["evaluations"], m["opportunity_ms"], m["best_profit"], m["min_gap_no"]) == (3, 5, 0.5, -0.1)
    assert m["med_gap_no"] == pytest.approx((0.0 * 1 + 0.3 * 3) / 4) and m["n_gap_no"] == 4
    assert (m["gap_min"], m["gap_size_at_min"], m["gap_mean"]) == (0.05, 3.0, pytest.approx(0.175))
    assert m["below"] == {"0.05": [30, 2], "0.1": [5, 1]} and m["sessions"] == 2 and m["gap_last"] is None


# ----------------------------------------------------------------------------- migration


SCHEMA_2 = """
CREATE TABLE obs_meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE obs_windows (id INTEGER PRIMARY KEY, session_id INTEGER, relationship_id TEXT NOT NULL, kind TEXT,
    stratum TEXT, k INTEGER, opened_ms INTEGER NOT NULL, last_seen_ms INTEGER NOT NULL, closed_ms INTEGER,
    close_reason TEXT, observations INTEGER NOT NULL DEFAULT 1, basket_sig TEXT, basket_changes INTEGER NOT NULL
    DEFAULT 0, settlement TEXT, deadline_ms INTEGER, open_cost REAL, open_payout REAL, open_profit REAL, open_roi REAL,
    open_edge REAL, open_profit_at_limits REAL, open_book_age_ms REAL, peak_profit REAL, peak_roi REAL,
    peak_ms INTEGER, gate_failures TEXT, strategy_ok INTEGER, strategy_reason TEXT, fee_checked INTEGER,
    fee_info_age_s REAL, vp_id INTEGER, traits TEXT);
CREATE TABLE obs_landscape (id INTEGER PRIMARY KEY, relationship_id TEXT NOT NULL, hour_ms INTEGER NOT NULL,
    evaluations INTEGER, book_updates INTEGER, opportunity_ms INTEGER, best_profit REAL, min_gap_yes REAL,
    med_gap_yes REAL, min_gap_no REAL, med_gap_no REAL, n_gap_yes INTEGER, n_gap_no INTEGER);
INSERT INTO obs_meta VALUES ('schema_version', '2');
INSERT INTO obs_windows (relationship_id, opened_ms, last_seen_ms, closed_ms, close_reason, open_profit)
    VALUES ('old', 1, 2, 3, 'gone', 0.5);
INSERT INTO obs_landscape (relationship_id, hour_ms, evaluations, min_gap_no, n_gap_no) VALUES ('old', 0, 7, -0.1, 7);
"""


def test_a_schema_2_file_gets_the_new_columns_and_tables_and_keeps_its_rows(tmp_path):
    path = tmp_path / "old.db"
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA_2)
    conn.close()
    for _ in range(2):  # idempotent: opening it again changes nothing
        store = ObservationStore(path)
        for table, column, _decl in RECORDING_COLUMNS:
            assert column in store.columns[table], (table, column)
        assert "obs_landscape_daily" in store.columns and "obs_landscape_daily" in store.id_tables
        assert store.query("SELECT value FROM obs_meta WHERE key = 'schema_version'")[0][0] == str(SCHEMA_VERSION)
        w = dict(store.query("SELECT * FROM obs_windows")[0])
        assert (w["relationship_id"], w["close_reason"], w["open_profit"], w["p_100ms"]) == ("old", "gone", 0.5, None)
        land = dict(store.query("SELECT * FROM obs_landscape")[0])
        assert (land["evaluations"], land["min_gap_no"], land["usable_ms"]) == (7, -0.1, None)
        indexes = {r[0] for r in store.query("SELECT name FROM sqlite_master WHERE type = 'index'")}
        assert "obs_landscape_hour" in indexes
        store.close()


def test_landscape_bytes_per_row(tmp_path):
    """Measures the on-disk size of landscape rows (for the MB/day estimate): a realistic hourly row
    stays under 400 bytes, a daily row under 200 (indexes included)."""
    path = tmp_path / "size.db"
    store = ObservationStore(path)
    base = os.path.getsize(path)
    n = 5000
    for i in range(n):
        store.insert("obs_landscape", {
            "relationship_id": f"rel-{i:08x}-0123456789abcdef", "hour_ms": H0, "evaluations": 120 + i % 50,
            "book_updates": 400, "opportunity_ms": 0, "best_profit": None, "min_gap_yes": None, "med_gap_yes": None,
            "n_gap_yes": 0, "min_gap_no": 0.0213, "med_gap_no": 0.0345, "n_gap_no": 120, "usable_ms": 3_600_000,
            "gap_ms": 3_600_000, "nocover_ms": 0, "gap_min": 0.0123456, "gap_size_at_min": 123.0,
            "gap_mean": 0.034567891, "gap_last": 0.031, "below": {"0.02": [1234, 2], "0.05": [3_600_000, 1]},
            "sessions": 1})
    store.flush()
    store.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    hourly_bytes = (os.path.getsize(path) - base) / n
    base = os.path.getsize(path)
    for i in range(n):
        store.insert("obs_landscape_daily", {
            "relationship_id": f"rel-{i:08x}-0123456789abcdef", "day_ms": D0, "hours": 23, "usable_ms": 82_800_000,
            "gap_ms": 82_800_000, "nocover_ms": 0, "gap_min": 0.21, "gap_mean": 0.2345678, "gap_last": 0.22,
            "sessions": 1})
    store.flush()
    store.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    daily_bytes = (os.path.getsize(path) - base) / n
    print(f"landscape bytes per row: hourly {hourly_bytes:.0f}, daily {daily_bytes:.0f}")
    assert hourly_bytes < 400 and daily_bytes < 200
    store.close()
