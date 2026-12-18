"""ObservationStore (observe.db): schema, buffered writes, failures, size guard, caches."""

import json
import sqlite3

import pytest

from apab.observe.store import ObservationStore

# The columns of the design spec (OBSERVE_SPEC "Tables in observe.db"); extra columns allowed.
SPEC_COLUMNS = {
    "obs_sessions": "id started_ms ended_ms end_reason apab_version settings universe counters",
    "obs_universe": "session_id relationship_id kind stratum k event_id event_liquidity event_volume loaded_ms",
    "obs_windows": (
        "id session_id relationship_id kind k opened_ms last_seen_ms closed_ms close_reason observations "
        "basket_sig basket_changes settlement deadline_ms open_cost open_payout open_profit open_roi open_edge "
        "open_profit_at_limits open_book_age_ms peak_profit peak_roi peak_ms gate_failures strategy_ok "
        "strategy_reason fee_checked fee_info_age_s vp_id traits"
    ),
    "obs_samples": "window_id ts_ms cost payout profit roi book_age_ms",
    "obs_ladders": "window_id ts_ms ladder",
    "obs_vpositions": (
        "id session_id relationship_id basket_sig opened_ms window_id holdings entry_cost entry_cost_at_limits "
        "guaranteed_payout deadline_ms max_exit_value max_exit_ms ms_to_breakeven ms_to_25 ms_to_50 ms_to_75 "
        "ms_to_90 ms_to_full closed_ms close_reason final_payout resolved_ms"
    ),
    "obs_vp_marks": "vp_id ts_ms exit_value sellable_fraction",
    "obs_landscape": (
        "relationship_id hour_ms evaluations book_updates opportunity_ms best_profit min_gap_yes med_gap_yes "
        "min_gap_no med_gap_no"
    ),
    "obs_gaps": "session_id kind start_ms end_ms detail",
    "market_info": "condition_id fetched_ms payload error",
}


def window_row(rid="rel", opened=1000, **kw):
    row = {"session_id": 1, "relationship_id": rid, "kind": "negrisk_partition", "k": 3, "opened_ms": opened,
           "last_seen_ms": opened, "basket_sig": "A-N,B-N", "gate_failures": ["min_roi"], "traits": {"x": 1}}
    row.update(kw)
    return row


@pytest.fixture
def path(tmp_path):
    return tmp_path / "data" / "observe.db"


def rows(store, sql, *params):
    return [dict(r) for r in store.query(sql, params)]


def test_creates_every_table_of_the_spec_with_wal(path):
    store = ObservationStore(path)
    for table, cols in SPEC_COLUMNS.items():
        have = {r["name"] for r in store.query(f"PRAGMA table_info({table})")}
        assert set(cols.split()) <= have, (table, set(cols.split()) - have)
    assert store.query("PRAGMA journal_mode")[0][0] == "wal"
    assert store.query("PRAGMA busy_timeout")[0][0] == 5000
    assert {"obs_sessions", "obs_windows", "obs_vpositions", "obs_gaps", "obs_landscape"} <= store.id_tables
    store.close()
    ObservationStore(path).close()  # reopening an existing file is fine


def test_inserts_are_buffered_until_flush_and_ids_are_usable_at_once(path):
    store = ObservationStore(path)
    wid = store.insert("obs_windows", window_row())
    assert wid == 1
    assert store.insert("obs_samples", {"window_id": wid, "ts_ms": 1000, "cost": 9.5, "profit": 0.5}) is None
    store.update("obs_windows", wid, {"observations": 3, "last_seen_ms": 1500})  # merged into the pending row
    assert rows(store, "SELECT * FROM obs_windows") == []
    assert store.pending_rows() == 2
    store.flush()
    (w,) = rows(store, "SELECT * FROM obs_windows")
    assert (w["id"], w["observations"], w["last_seen_ms"]) == (1, 3, 1500)
    assert json.loads(w["gate_failures"]) == ["min_roi"] and json.loads(w["traits"]) == {"x": 1}
    assert rows(store, "SELECT window_id, cost FROM obs_samples") == [{"window_id": 1, "cost": 9.5}]
    # later updates coalesce into one UPDATE per row and flush
    for n in range(4, 9):
        store.update("obs_windows", wid, {"observations": n})
    store.update("obs_windows", wid, {"closed_ms": 2000, "close_reason": "gone"})
    assert store.pending_rows() == 1
    store.flush()
    (w,) = rows(store, "SELECT observations, closed_ms, close_reason FROM obs_windows")
    assert w == {"observations": 8, "closed_ms": 2000, "close_reason": "gone"}
    c = store.counters()
    assert c["flushes"] == 2 and c["rows_written"] == 3 and c["pending_rows"] == 0
    store.close()


def test_ids_continue_after_reopening(path):
    store = ObservationStore(path)
    assert [store.insert("obs_windows", window_row(opened=i)) for i in range(3)] == [1, 2, 3]
    store.close()  # close flushes
    store = ObservationStore(path)
    assert store.insert("obs_windows", window_row()) == 4
    assert store.insert("obs_gaps", {"session_id": 1, "kind": "sleep", "start_ms": 5}) == 1
    store.close()


def test_rejects_unknown_tables_columns_and_missing_required_columns(path):
    store = ObservationStore(path)
    with pytest.raises(ValueError):
        store.insert("nope", {})
    with pytest.raises(ValueError):
        store.insert("obs_samples", {"window_id": 1, "ts_ms": 1, "bogus": 2})
    with pytest.raises(ValueError):
        store.insert("obs_samples", {"window_id": 1})  # ts_ms is required
    with pytest.raises(ValueError):
        store.update("obs_samples", 1, {"cost": 1.0})  # no id column
    with pytest.raises(ValueError):
        store.update("obs_windows", 1, {"id": 2})
    store.close()


def test_failed_flush_keeps_rows_and_never_raises(path):
    store = ObservationStore(path, busy_timeout_ms=20)
    wid = store.insert("obs_windows", window_row())
    other = sqlite3.connect(path, isolation_level=None)
    other.execute("BEGIN IMMEDIATE")  # another writer holds the lock
    store.flush()
    assert store.counters()["flush_errors"] == 1 and store.pending_rows() == 1
    store.update("obs_windows", wid, {"observations": 7})  # buffered after the failure: applied in order
    store.insert("obs_samples", {"window_id": wid, "ts_ms": 2})
    other.execute("ROLLBACK")
    other.close()
    store.flush()
    assert rows(store, "SELECT id, observations FROM obs_windows") == [{"id": 1, "observations": 7}]
    assert len(rows(store, "SELECT * FROM obs_samples")) == 1
    assert store.pending_rows() == 0
    store.close()


def test_a_row_sqlite_refuses_is_dropped_alone(path):
    store = ObservationStore(path)
    store.insert("obs_windows", window_row())
    store.flush()
    store.insert("obs_windows", {**window_row(), "id": 1})  # duplicate id: IntegrityError
    store.insert("obs_windows", window_row(rid="other"))
    store.insert("obs_samples", {"window_id": 1, "ts_ms": 3})
    store.flush()
    assert [r["relationship_id"] for r in rows(store, "SELECT relationship_id FROM obs_windows ORDER BY id")] == [
        "rel", "other"]
    assert len(rows(store, "SELECT * FROM obs_samples")) == 1
    c = store.counters()
    assert c["dropped_bad_rows"] == 1 and c["pending_rows"] == 0
    store.close()


def test_size_guard_drops_samples_and_marks_but_not_windows(path):
    store = ObservationStore(path)
    base = store.size_bytes()
    assert base > 0
    store.close()
    store = ObservationStore(path, max_db_bytes=base + 20_000)
    assert not store.over_limit
    wid = store.insert("obs_windows", window_row())
    for i in range(2000):
        store.insert("obs_samples", {"window_id": wid, "ts_ms": i, "cost": 1.0, "payout": 1.1, "profit": 0.1})
    store.flush()
    assert store.over_limit
    n_samples = rows(store, "SELECT COUNT(*) AS n FROM obs_samples")[0]["n"]
    assert store.insert("obs_samples", {"window_id": wid, "ts_ms": 9}) is None
    assert store.insert("obs_vp_marks", {"vp_id": 1, "ts_ms": 9, "exit_value": 1.0}) is None
    assert store.insert("obs_windows", window_row(rid="still")) == 2  # windows go on
    assert store.insert("obs_ladders", {"window_id": wid, "ts_ms": 9, "ladder": []}) is None  # dropped too
    store.flush()
    assert rows(store, "SELECT COUNT(*) AS n FROM obs_samples")[0]["n"] == n_samples
    assert len(rows(store, "SELECT * FROM obs_windows")) == 2
    assert len(rows(store, "SELECT * FROM obs_ladders")) == 0  # ladders are under the guard too (chunk 2)
    c = store.counters()
    assert (c["dropped_samples"], c["dropped_marks"], c["db_over_limit"]) == (1, 1, 1)
    assert c["dropped_ladders"] == 1
    store.close()


def test_pending_cap_sheds_samples_while_flushes_fail(path):
    store = ObservationStore(path, max_pending_rows=5)
    for i in range(5):
        store.insert("obs_samples", {"window_id": 1, "ts_ms": i})
    store.insert("obs_samples", {"window_id": 1, "ts_ms": 6})  # 5 rows wait: shed
    assert store.insert("obs_windows", window_row()) == 1  # never shed
    assert store.counters()["dropped_unflushed"] == 1 and store.pending_rows() == 6
    store.flush()
    store.insert("obs_samples", {"window_id": 1, "ts_ms": 7})  # accepted again
    assert store.counters()["dropped_unflushed"] == 1 and store.pending_rows() == 1
    store.close()
    assert len(rows(ObservationStore(path), "SELECT * FROM obs_samples")) == 6


def test_market_info_cache_round_trip(path):
    store = ObservationStore(path)
    store.save_market_info("0xa", 1000, {"fee_rate": 0.02, "tick": "0.01"}, None)
    store.save_market_info("0xb", 2000, None, "404 not found")
    store.save_market_info("0xa", 3000, {"fee_rate": 0.03}, None)  # newest wins
    assert store.load_market_infos() == {"0xa": (3000, {"fee_rate": 0.03}, None), "0xb": (2000, None, "404 not found")}
    store.close()
    store = ObservationStore(path)
    assert store.load_market_infos() == {"0xa": (3000, {"fee_rate": 0.03}, None), "0xb": (2000, None, "404 not found")}
    store.conn.execute("INSERT INTO market_info VALUES ('0xc', 5, 'not json', NULL)")
    assert store.load_market_infos()["0xc"] == (5, None, "unreadable cached payload")
    store.close()


def test_sessions_universe_and_gaps(path):
    store = ObservationStore(path)
    sid = store.start_session(apab_version="0.1.0", settings={"observe": {"max_markets": 8000}}, started_ms=100)
    assert rows(store, "SELECT id, started_ms, apab_version FROM obs_sessions") == [
        {"id": sid, "started_ms": 100, "apab_version": "0.1.0"}]  # written at once
    universe = [
        {"relationship_id": "r1", "kind": "negrisk_partition", "stratum": "top", "k": 9, "event_id": "e1",
         "event_liquidity": 5e4, "event_volume": 1e6},
        {"relationship_id": "r2", "kind": "intra_event", "stratum": "ai", "k": 2, "event_id": "e2"},
    ]
    assert store.record_universe(sid, universe, 200, extra={"skipped_budget": 3}) == 2
    assert store.record_universe(sid, [dict(r, event_liquidity=1.0) for r in universe], 300) == 0  # unchanged
    assert store.record_universe(sid, [dict(universe[0], stratum="sample")], 400) == 1
    gid = store.open_gap(sid, "feed_down", 500, {"connections": [3]})
    store.close_gap(gid, 900, {"connections": [3], "markets": 40})
    store.end_session(sid, ended_ms=1000, reason="stopped", counters={"dropped_samples": 0, "evals": 12})
    (s,) = rows(store, "SELECT * FROM obs_sessions")
    assert (s["ended_ms"], s["end_reason"]) == (1000, "stopped")
    assert json.loads(s["counters"]) == {"dropped_samples": 0, "evals": 12}
    counts = json.loads(s["universe"])
    assert counts["relationships"] == 1 and counts["by_stratum"] == {"sample": 1} and counts["loaded_ms"] == 400
    u = rows(store, "SELECT relationship_id, stratum, loaded_ms, session_id FROM obs_universe ORDER BY rowid")
    assert [(r["relationship_id"], r["stratum"], r["loaded_ms"]) for r in u] == [
        ("r1", "top", 200), ("r2", "ai", 200), ("r1", "sample", 400)]
    assert all(r["session_id"] == sid for r in u)
    (g,) = rows(store, "SELECT * FROM obs_gaps")
    assert (g["kind"], g["start_ms"], g["end_ms"]) == ("feed_down", 500, 900)
    assert json.loads(g["detail"]) == {"connections": [3], "markets": 40}
    assert store.start_session(apab_version="x", settings={}, started_ms=2) == sid + 1
    store.close()


def test_close_open_windows_at_their_last_sighting(path):
    store = ObservationStore(path)
    store.insert("obs_windows", window_row(opened=10, last_seen_ms=50))
    store.insert("obs_windows", window_row(rid="done", opened=10, last_seen_ms=20, closed_ms=30, close_reason="gone"))
    assert store.close_open_windows("restart") == 1  # flushes first
    got = rows(store, "SELECT relationship_id, closed_ms, close_reason FROM obs_windows ORDER BY id")
    assert got == [{"relationship_id": "rel", "closed_ms": 50, "close_reason": "restart"},
                   {"relationship_id": "done", "closed_ms": 30, "close_reason": "gone"}]
    # like every other close: the end was seen (0), not unknown (NULL)
    assert rows(store, "SELECT end_unseen FROM obs_windows WHERE close_reason = 'restart'") == [{"end_unseen": 0}]
    store.close()
    store.flush()  # after close: a no-op, never raises
