"""What a coverage interval costs the disk. No index on (relationship_id, start_ms), the index
on the end holds the open intervals only (schema 15), and what read through them gives the same
result; the statements of the running processes still go through an index; a dead session's
universe rows end at its latest covered instant even when its intervals have rolled off; the row
with a detail table's largest rowid stays, so no rowid of a file is ever given to another row."""

import json
import sqlite3

import pytest

from apab.observe import archive_ship, detail
from apab.observe.coverage import coverage_bulk, coverage_ms
from apab.observe.dashboard import Dashboard
from apab.observe.store import SCHEMA_VERSION, ObservationStore

DAY = 86_400_000
HOUR = 3_600_000
D0 = 20780 * DAY  # a UTC midnight (2026-11-23)
NOW = D0 + 4 * DAY + HOUR


def _no_sleep(_s):
    return None


def ship(arch, dest):
    res = archive_ship.ship(arch, str(dest), allow_same_drive=True)
    assert res.unreachable is None and not res.failed


def roll(db, arch, **kw):
    kw.setdefault("keep_days", 1)
    kw.setdefault("now_ms", NOW)
    kw.setdefault("sleep", _no_sleep)
    return detail.roll(db, arch, **kw)


@pytest.fixture
def dirs(tmp_path):
    arch, dest = tmp_path / "archive", tmp_path / "share"
    arch.mkdir()
    dest.mkdir()
    return tmp_path / "observe.db", arch, dest


def indexes(db):
    conn = sqlite3.connect(db)
    try:
        return dict(conn.execute("SELECT name, sql FROM sqlite_master WHERE type = 'index' AND tbl_name = 'obs_coverage'"))
    finally:
        conn.close()


def put(conn, rid, start, end, *, session=1, worker=0, alive=None, reason="lag"):
    cur = conn.execute("INSERT INTO obs_coverage (session_id, relationship_id, start_ms, end_ms, last_alive_ms, blip_ms, "
                       "end_reason, worker) VALUES (?, ?, ?, ?, ?, 0, ?, ?)",
                       (session, rid, start, end, end if end is not None else alive, reason if end is not None else None,
                        worker))
    return cur.lastrowid


# ------------------------------------------------------------------------------ schema 15: the indexes
def test_a_new_file_has_no_index_on_the_relationship_and_one_on_the_open_intervals_only(dirs):
    db, _arch, _dest = dirs
    ObservationStore(db).close()
    idx = indexes(db)
    assert set(idx) == {"obs_coverage_open"} and idx["obs_coverage_open"].endswith("WHERE end_ms IS NULL")
    assert SCHEMA_VERSION == 15


def test_a_schema_14_file_keeps_its_intervals_until_the_start_drops_the_indexes(dirs):
    db, arch, dest = dirs
    ObservationStore(db).close()
    conn = sqlite3.connect(db, isolation_level=None)
    # ... as schema 14 has it: both indexes over every interval, no summary_ms
    conn.execute("DROP INDEX obs_coverage_open")
    conn.execute("CREATE INDEX obs_coverage_rel ON obs_coverage (relationship_id, start_ms)")
    conn.execute("CREATE INDEX obs_coverage_open ON obs_coverage (end_ms)")
    conn.execute("ALTER TABLE obs_detail_days DROP COLUMN summary_ms")
    conn.execute("UPDATE obs_meta SET value = '14' WHERE key = 'schema_version'")
    conn.execute("INSERT INTO obs_sessions (id, started_ms) VALUES (1, ?)", (D0,))
    ids = [put(conn, f"r{k % 3}", D0 + k * HOUR, D0 + k * HOUR + 60_000) for k in range(30)]
    still_open = put(conn, "r1", D0 + 40 * HOUR, None, alive=NOW)
    conn.execute("INSERT INTO obs_samples (window_id, ts_ms, cost) VALUES (1, ?, 1.5)", (D0 + 5,))
    conn.execute("INSERT INTO obs_samples (window_id, ts_ms, cost) VALUES (1, ?, 1.5)", (NOW,))
    whole = coverage_bulk(db, D0, D0 + 4 * DAY)
    r = roll(db, arch)
    assert [e["rows"] for e in r["exported"]] == [{"obs_samples": 1}]  # the roll-off does not alter a schema
    assert coverage_bulk(db, D0, D0 + 4 * DAY) == whole  # (a reader of such a file)
    assert Dashboard(db.parent, wall_ms=lambda: NOW).relationship("r1")["coverage"]["intervals"][0]["id"] == still_open
    ObservationStore(db).close()  # the observer's next start
    idx = indexes(db)
    assert set(idx) == {"obs_coverage_open"} and idx["obs_coverage_open"].endswith("WHERE end_ms IS NULL")
    assert conn.execute("SELECT value FROM obs_meta WHERE key = 'schema_version'").fetchone()[0] == "15"
    assert [r[0] for r in conn.execute("SELECT id FROM obs_coverage ORDER BY id")] == [*ids, still_open]
    assert [r[0] for r in conn.execute("SELECT id FROM obs_coverage WHERE end_ms IS NULL")] == [still_open]
    ObservationStore(db).close()  # idempotent
    assert set(indexes(db)) == {"obs_coverage_open"}
    exported = []
    for _night in range(4):  # (day 0's first file, the sample, must be shipped and deleted before its second)
        exported += [e["rows"] for e in roll(db, arch)["exported"]]
        ship(arch, dest)
    assert sorted(e["obs_coverage"] for e in exported) == [6, 24]
    assert conn.execute("SELECT count(*) FROM obs_coverage").fetchone()[0] == 1  # the open one
    assert coverage_bulk(db, D0, D0 + 4 * DAY) == pytest.approx(whole)
    conn.close()


def test_a_file_with_intervals_waits_while_the_database_is_not_migrated(dirs):
    """The code is updated, the daily job runs before the observer has started: a file that the
    code before exported with coverage intervals must not be marked deleted with them still here."""
    db, arch, dest = dirs
    ObservationStore(db).close()
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("INSERT INTO obs_sessions (id, started_ms) VALUES (1, ?)", (D0,))
    for k in range(10):
        put(conn, "r0", D0 + k * HOUR, D0 + k * HOUR + 60_000)
    put(conn, "r0", D0 + 3 * DAY, None, alive=NOW)
    conn.execute("INSERT INTO obs_samples (window_id, ts_ms, cost) VALUES (1, ?, 1.5)", (D0 + 5,))
    conn.execute("INSERT INTO obs_samples (window_id, ts_ms, cost) VALUES (1, ?, 1.5)", (NOW,))
    r = roll(db, arch)
    assert r["exported"][0]["rows"] == {"obs_samples": 1, "obs_coverage": 10}
    ship(arch, dest)
    conn.execute("ALTER TABLE obs_detail_days DROP COLUMN summary_ms")  # ... as the code before left the file
    conn.execute("UPDATE obs_meta SET value = '14' WHERE key = 'schema_version'")
    r = roll(db, arch)
    assert not r["deleted"] and r["waiting"] == [r["waiting"][0]] and not r["errors"]
    assert conn.execute("SELECT count(*) FROM obs_coverage").fetchone()[0] == 11
    assert conn.execute("SELECT count(*) FROM obs_samples").fetchone()[0] == 2  # nothing of the file left
    assert conn.execute("SELECT deleted_ms, deleted_rows FROM obs_detail_days").fetchone() == (None, None)
    ObservationStore(db).close()  # the start
    r = roll(db, arch)
    assert r["deleted"] == [{"file": r["deleted"][0]["file"], "rows": 11}]
    assert conn.execute("SELECT count(*) FROM obs_coverage").fetchone()[0] == 1
    assert coverage_bulk(db, D0, D0 + 4 * DAY)["r0"] == pytest.approx(10 * 60_000 + DAY)  # (the open one: a day of the range)
    conn.close()


def test_what_read_through_the_dropped_index_gives_the_same_result(dirs):
    db, _arch, _dest = dirs
    ObservationStore(db).close()
    conn = sqlite3.connect(db, isolation_level=None)
    rows = {}
    for k in range(400):  # ids not in the order of the starts (several processes give ids in their own slots)
        rid = f"r{k % 4}"
        start = D0 + ((k * 37) % 400) * 600_000
        rows.setdefault(rid, []).append((start, put(conn, rid, start, start + 300_000)))
    conn.close()
    page = Dashboard(db.parent, wall_ms=lambda: NOW).relationship("r2")["coverage"]
    want = sorted(rows["r2"], reverse=True)
    assert [(r["start_ms"], r["id"]) for r in page["intervals"]] == want[:50]  # the last 50 by their start
    assert page["covered_ms_7d"] == 300_000 * 100
    assert coverage_ms(db, "r2", D0, D0 + 4 * DAY) == 300_000 * 100
    assert coverage_bulk(db, D0, D0 + 4 * DAY, ["r0", "r3"]) == {"r0": 300_000 * 100, "r3": 300_000 * 100}
    assert Dashboard(db.parent, wall_ms=lambda: NOW).relationship("nobody")["coverage"]["intervals"] == []


# ------------------------------------------------------------------------------ the running processes' statements
START_ONLY = ("GROUP BY session_id",)  # read once at a start, over the whole table with any schema


def test_every_statement_of_the_running_processes_on_the_intervals_goes_through_an_index(dirs):
    """EXPLAIN QUERY PLAN of what ObservationStore really executes on obs_coverage (traced): opening
    and closing intervals, the 60 s checkpoint (one process, and a worker), what a dead worker or
    session left open. None reads the table whole, with the two indexes that went."""
    db, _arch, _dest = dirs
    seen: list[str] = []

    def use(store):
        store.conn.set_trace_callback(lambda sql: seen.append(sql) if "obs_coverage" in sql else None)
        sid = store.insert("obs_sessions", {"started_ms": D0})
        ids = [store.insert("obs_coverage", {"session_id": sid, "relationship_id": f"r{k}", "start_ms": D0 + k,
                                             "last_alive_ms": D0 + k, "blip_ms": 0}) for k in range(6)]
        store.flush()
        store.update("obs_coverage", ids[0], {"end_ms": D0 + 500, "last_alive_ms": D0 + 500, "blip_ms": 0,
                                              "end_reason": "lag"})
        store.flush()
        store.checkpoint_coverage(sid, D0 + 60_000, [(ids[1], D0 + 50_000, 1500)])
        return sid

    one = ObservationStore(db)
    use(one)
    one.conn.close()  # it dies
    one._closed = True
    nxt = ObservationStore(db)
    nxt.conn.set_trace_callback(lambda sql: seen.append(sql) if "obs_coverage" in sql else None)
    assert nxt.close_crashed_coverage() == 5
    nxt.close_unfinished_sessions()
    nxt.close()
    worker = ObservationStore(db, worker=1, id_slot=1, id_stride=4, migrate=False)
    sid = use(worker)
    assert worker.close_worker_leftovers(sid, 1, D0 + 70_000)["coverage"] == 5
    worker.close()
    conn = sqlite3.connect(db)
    checked = 0
    for sql in dict.fromkeys(seen):
        if sql.lstrip().upper().startswith(("PRAGMA", "CREATE", "BEGIN", "COMMIT")):
            continue
        plan = " | ".join(r[3] for r in conn.execute("EXPLAIN QUERY PLAN " + sql))
        if any(mark in sql for mark in START_ONLY):
            continue
        assert "SCAN obs_coverage" not in plan and "SCAN c" not in plan, (sql, plan)
        if "INSERT" not in sql.upper():
            assert "obs_coverage_open" in plan or "INTEGER PRIMARY KEY" in plan or "MAX(id)" in sql, (sql, plan)
        checked += 1
    conn.close()
    assert checked >= 8
    kinds = " ".join(seen)
    for part in ("INSERT INTO obs_coverage", "WHERE id = ", "SET last_alive_ms = ", "end_reason = 'crash'", "AND worker = "):
        assert part in kinds, part


# ------------------------------------------------------------------------------ a dead session's universe rows
def test_a_dead_sessions_universe_rows_end_at_its_latest_covered_instant_even_when_that_rolled_off(dirs):
    db, arch, dest = dirs
    ObservationStore(db).close()
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("INSERT INTO obs_sessions (id, started_ms, ended_ms) VALUES (1, ?, ?)", (D0 - DAY, D0 - HOUR))
    conn.execute("INSERT INTO obs_sessions (id, started_ms) VALUES (2, ?)", (D0,))  # never ended: the process died
    for rid in ("r0", "r1"):
        conn.execute("INSERT INTO obs_universe (session_id, relationship_id, kind, stratum, k, loaded_ms, valid_from_ms, "
                     "tracked) VALUES (2, ?, 'implies', 's', 2, ?, ?, 1)", (rid, D0, D0))
    put(conn, "r0", D0 - 20 * HOUR, D0 - 2 * HOUR, session=1)
    for k in range(20):
        put(conn, "r0", D0 + k * HOUR, D0 + k * HOUR + 30 * 60_000, session=2)
    latest = D0 + DAY + 9 * HOUR  # the session's latest covered instant ...
    put(conn, "r1", D0 + DAY + 2 * HOUR, latest, session=2)
    put(conn, "r1", D0 + DAY + 3 * HOUR, D0 + DAY + 4 * HOUR, session=2)  # ... is not the end of its last row
    conn.close()
    # the observer stays down for days, the daily job goes on: every closed interval but the last row leaves
    now = D0 + 6 * DAY
    assert len(roll(db, arch, now_ms=now)["exported"]) == 3
    ship(arch, dest)
    assert not roll(db, arch, now_ms=now)["errors"]
    conn = sqlite3.connect(db)
    assert conn.execute("SELECT count(*), max(end_ms) FROM obs_coverage").fetchone() == (1, D0 + DAY + 4 * HOUR)
    conn.close()
    store = ObservationStore(db)  # the next start
    store.close_crashed_coverage()
    ends = {r[0] for r in store.query("SELECT valid_to_ms FROM obs_universe WHERE session_id = 2")}
    store.close()
    assert ends == {latest}  # (from the intervals still here alone: 5 hours too early; with none: the session's start)


def test_a_dead_session_without_any_coverage_ends_its_universe_rows_at_its_start(dirs):
    db, _arch, _dest = dirs
    ObservationStore(db).close()
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("INSERT INTO obs_sessions (id, started_ms) VALUES (7, ?)", (D0 + 5,))
    conn.execute("INSERT INTO obs_universe (session_id, relationship_id, kind, stratum, k, loaded_ms, valid_from_ms, "
                 "tracked) VALUES (7, 'r0', 'implies', 's', 2, ?, ?, 1)", (D0 + 9, D0 + 9))
    conn.close()
    store = ObservationStore(db)
    store.close_crashed_coverage()
    assert [r[0] for r in store.query("SELECT valid_to_ms FROM obs_universe")] == [D0 + 5]
    store.close()


# ------------------------------------------------------------------------------ the largest rowid of a detail table
def all_rows(db, table):
    conn = sqlite3.connect(db)
    try:
        cur = conn.execute(f"SELECT * FROM {table} ORDER BY id")
        cols = [d[0] for d in cur.description]
        return [json.dumps(dict(zip(cols, r, strict=True)), sort_keys=True) for r in cur]
    finally:
        conn.close()


def test_a_detail_table_is_never_emptied_so_an_import_brings_back_every_row_ever_written(dirs, tmp_path):
    """obs_sweep and obs_controller are written rarely: with keep days 0 a night would hold all
    their rows, and the next rows written would get the ids of rows that are in files."""
    db, arch, dest = dirs
    written: dict[str, list[str]] = {"obs_sweep": [], "obs_controller": []}

    def write(times):
        store = ObservationStore(db)  # (a start: it reads the largest id of each table)
        for t in times:
            store.record_sweep(1, t, "r0", 0.01, 5.0, 100)
            store.record_controller(1, [{"ts_ms": t, "action": "level", "level": "normal", "reason": "recover"}])
        store.flush()
        store.close()
        for table in written:
            written[table] = sorted(set(written[table]) | set(all_rows(db, table)))

    write([D0 + HOUR, D0 + 2 * HOUR, D0 + 3 * HOUR])
    night1 = D0 + DAY + HOUR
    r = roll(db, arch, keep_days=0, now_ms=night1)
    assert r["exported"][0]["rows"] == {"obs_sweep": 2, "obs_controller": 2}  # the last row of each stays
    ship(arch, dest)
    assert roll(db, arch, keep_days=0, now_ms=night1)["deleted"][0]["rows"] == 4
    assert len(all_rows(db, "obs_sweep")) == 1 and len(all_rows(db, "obs_controller")) == 1
    assert not roll(db, arch, keep_days=0, now_ms=night1)["exported"]  # ... night after night, until a later row
    st = detail.status(db, arch)
    assert st["held_from"] == {} and st["held_from_day"] is None  # (it is not "detail held": the doctor does not warn)
    write([D0 + DAY + 2 * HOUR, D0 + DAY + 3 * HOUR])  # new rows after a start: ids 4 and 5, not 1 and 2 again
    assert [json.loads(x)["id"] for x in all_rows(db, "obs_sweep")] == [3, 4, 5]
    night2 = D0 + 2 * DAY + HOUR
    r = roll(db, arch, keep_days=0, now_ms=night2)
    assert [(e["file"].rsplit("/", 1)[1], e["rows"]) for e in r["exported"]] == [
        ("23.1.detail.jsonl.zst", {"obs_sweep": 1, "obs_controller": 1}),  # the row that stayed, with a later file of its day
        ("24.detail.jsonl.zst", {"obs_sweep": 1, "obs_controller": 1})]
    ship(arch, dest)
    roll(db, arch, keep_days=0, now_ms=night2)
    assert [json.loads(x)["id"] for x in all_rows(db, "obs_sweep")] == [5]
    # the other machine: a later copy + the files: every row ever written, each once
    other = tmp_path / "other.db"
    a, b = sqlite3.connect(db), sqlite3.connect(other)
    a.backup(b)
    a.close()
    b.close()
    res = detail.import_files(other, dest)
    assert len(res["imported"]) == 3 and not res["errors"]
    for table, rows in written.items():
        assert all_rows(other, table) == rows and len(rows) == 5, table
