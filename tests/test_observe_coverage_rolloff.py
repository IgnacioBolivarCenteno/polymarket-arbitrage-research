"""The closed coverage intervals roll off like the detail (export whole by the day they ended
in, verified delete with the daily summary in the same transaction, import row for row), an open
interval and one closed after the export stay, every reader gives the same figure or says which
days left, the first night on a large table, the doctor's projection by table."""

import json
import random
import sqlite3

import pytest

from apab.observe import archive_ship, dbsize, detail
from apab.observe import estimate_report as er
from apab.observe.coverage import CoverageRolledOff, coverage_bulk
from apab.observe.dashboard import Dashboard
from apab.observe.doctor import check_observe_db, roll_projection
from apab.observe.store import SCHEMA_VERSION, ObservationStore

DAY = 86_400_000
HOUR = 3_600_000
D0 = 20780 * DAY  # a UTC midnight (2026-11-23)
NOW = D0 + 4 * DAY + HOUR  # keep 1 day: the days 0, 1 and 2 ended more than a day ago, day 3 stays
RIDS = [f"r{i}" for i in range(12)]
REASONS = ("lag", "lag", "lag", "feed_down", "shed", "stale", "sleep")
COLS = "id, session_id, relationship_id, start_ms, end_ms, last_alive_ms, blip_ms, end_reason, worker"


def _no_sleep(_s):
    return None


def put(conn, rid, start, end, blip=0, reason="lag", alive=None):
    cur = conn.execute("INSERT INTO obs_coverage (session_id, relationship_id, start_ms, end_ms, last_alive_ms, blip_ms, "
                       "end_reason, worker) VALUES (1, ?, ?, ?, ?, ?, ?, 0)",
                       (rid, start, end, end if end is not None else alive, blip, reason if end is not None else None))
    return cur.lastrowid


def build(path, *, per_day=30, seed=3):
    """Three and a half days of intervals: many short ones per relationship and day, one over a
    midnight, one over two, one ending exactly at a midnight, one of no length, two open ones, and
    a panel so that the estimates have members."""
    ObservationStore(path).close()
    conn = sqlite3.connect(path, isolation_level=None)
    rng = random.Random(seed)
    conn.execute("BEGIN")
    conn.execute("INSERT INTO obs_sessions (id, started_ms) VALUES (1, ?)", (D0,))
    for i, rid in enumerate(RIDS):
        conn.execute("INSERT INTO obs_panel (relationship_id, stratum, u, panel_key, first_ms, session_id) "
                     "VALUES (?, 's', ?, ?, ?, 1)", (rid, i / 100.0, "k" + rid, D0))
        conn.execute("INSERT INTO obs_universe (session_id, relationship_id, kind, stratum, k, loaded_ms, valid_from_ms, "
                     "tracked) VALUES (1, ?, 'implies', 's', 2, ?, ?, 1)", (rid, D0, D0))
    conn.execute("INSERT INTO obs_panel_rates (stratum, pi, set_ms, session_id) VALUES ('s', 1.0, ?, 1)", (D0,))
    special = {}
    slot = DAY // per_day
    for d in range(4):
        for k in range(per_day if d < 3 else per_day // 2):
            for rid in RIDS[:8]:
                s = D0 + d * DAY + k * slot + rng.randrange(0, 20_000)
                e = D0 + d * DAY + (k + 1) * slot - rng.randrange(6_000, 90_000)
                put(conn, rid, s, e, rng.choice((0, 0, 1500, 4000)), rng.choice(REASONS))
        if d == 0:
            special["midnight"] = put(conn, "r8", D0 + 23 * HOUR, D0 + DAY + 2 * HOUR, 600_000, "lag")
            special["two_midnights"] = put(conn, "r9", D0 + 20 * HOUR, D0 + 2 * DAY + HOUR, 90_000, "shed")
            special["ends_at_midnight"] = put(conn, "r10", D0 + 22 * HOUR, D0 + DAY, 0, "feed_down")
            special["open_long"] = put(conn, "r11", D0 + 5 * HOUR, None, alive=NOW - 60_000)
        if d == 1:
            special["no_length"] = put(conn, "r10", D0 + DAY + 7 * HOUR, D0 + DAY + 7 * HOUR, 0, "stale")
    special["open_new"] = put(conn, "r8", D0 + 3 * DAY + 13 * HOUR, None, alive=NOW - 60_000)
    conn.execute("COMMIT")
    conn.close()
    return special


def rows_of(db, where="1"):
    conn = sqlite3.connect(db)
    try:
        return conn.execute(f"SELECT {COLS} FROM obs_coverage WHERE {where} ORDER BY id").fetchall()
    finally:
        conn.close()


def summary_of(db):
    conn = sqlite3.connect(db)
    try:
        return conn.execute("SELECT relationship_id, day_ms, file_id, covered_ms, blip_ms, intervals, ends, first_ms, "
                            "last_ms FROM obs_coverage_days ORDER BY 1, 2, 3").fetchall()
    finally:
        conn.close()


def copy_db(src, dst):
    a, b = sqlite3.connect(src), sqlite3.connect(dst)
    try:
        a.backup(b)
    finally:
        a.close()
        b.close()


def ship(arch, dest):
    res = archive_ship.ship(arch, str(dest), allow_same_drive=True)
    assert res.unreachable is None and not res.failed
    return res


def close_to(a, b):
    assert a.keys() == b.keys()
    for k in a:
        assert a[k] == pytest.approx(b[k], rel=1e-12, abs=1e-6), k


@pytest.fixture
def work(tmp_path):
    db = tmp_path / "observe.db"
    special = build(db)
    arch, dest = tmp_path / "archive", tmp_path / "share"
    arch.mkdir()
    dest.mkdir()
    return db, arch, dest, special


def roll(db, arch, **kw):
    kw.setdefault("keep_days", 1)
    kw.setdefault("now_ms", NOW)
    kw.setdefault("sleep", _no_sleep)
    return detail.roll(db, arch, **kw)


def test_closed_intervals_leave_whole_by_the_day_they_ended_and_come_back_row_for_row(work, tmp_path):
    db, arch, dest, sp = work
    before = rows_of(db)
    whole = coverage_bulk(db, D0, D0 + 4 * DAY)
    per_day = [coverage_bulk(db, D0 + d * DAY, D0 + (d + 1) * DAY) for d in range(4)]
    r1 = roll(db, arch)
    assert [e["day"] for e in r1["exported"]] == ["2026-11-23", "2026-11-24", "2026-11-25"]
    assert not r1["deleted"] and rows_of(db) == before  # no receipt: nothing is deleted
    assert not summary_of(db)
    files = {e["day"]: detail.read_file(arch / e["file"]) for e in r1["exported"]}
    assert files["2026-11-23"]["header"]["version"] == detail.VERSION == 2
    ids = {day: {r[0] for r in f["tables"]["obs_coverage"]["rows"]} for day, f in files.items()}
    # an interval is in the file of the day it ENDED in, whole: never cut at a midnight
    assert sp["midnight"] in ids["2026-11-24"] and sp["two_midnights"] in ids["2026-11-25"]
    assert sp["ends_at_midnight"] in ids["2026-11-24"] and sp["no_length"] in ids["2026-11-24"]
    row = next(r for r in files["2026-11-25"]["tables"]["obs_coverage"]["rows"] if r[0] == sp["two_midnights"])
    assert row[3:5] == [D0 + 20 * HOUR, D0 + 2 * DAY + HOUR]
    assert not any(sp["open_long"] in s or sp["open_new"] in s for s in ids.values())
    ship(arch, dest)
    r2 = roll(db, arch)
    assert len(r2["deleted"]) == 3 and not r2["errors"] and not r2["waiting"]
    left = rows_of(db)
    assert sum(d["rows"] for d in r2["deleted"]) == len(before) - len(left) == sum(len(s) for s in ids.values())
    assert {r[0] for r in left} == {r[0] for r in before} - set().union(*ids.values())
    assert all(r[4] is None or r[4] >= D0 + 3 * DAY for r in left)  # open ones, and the day that stays
    assert {sp["open_long"], sp["open_new"]} <= {r[0] for r in left}
    # the summary gives the same covered time as the intervals did, per whole UTC day and over the run
    for d in range(4):
        close_to(coverage_bulk(db, D0 + d * DAY, D0 + (d + 1) * DAY), per_day[d])
    close_to(coverage_bulk(db, D0, D0 + 4 * DAY), whole)
    close_to(coverage_bulk(db, D0 + DAY, D0 + 4 * DAY, ["r8", "r9", "nobody"]),
             {"r8": per_day[1]["r8"] + per_day[3]["r8"], "r9": per_day[1]["r9"] + per_day[2]["r9"], "nobody": 0.0})
    with pytest.raises(CoverageRolledOff, match="2026-11-24"):  # a day that left cannot be cut: said, not guessed
        coverage_bulk(db, D0 + DAY + HOUR, D0 + 4 * DAY)
    close_to(coverage_bulk(db, D0 + 3 * DAY + HOUR, D0 + 4 * DAY), _from_rows(before, D0 + 3 * DAY + HOUR, D0 + 4 * DAY))
    st = detail.status(db, arch, count_summary=True)
    assert st["intervals_rolled_off_days"] == ["2026-11-23", "2026-11-24", "2026-11-25"] and st["intervals_summary_rows"]
    assert detail.status(db, arch)["intervals_summary_rows"] is None  # (the observer's status does not count a table)
    assert st["held_from"]["obs_coverage"] == "2026-11-26"
    assert "obs_coverage" not in detail.status(db, arch)["held_from"]  # (no index on the end of a closed one)
    # the other machine: a copy of the database + the share's files
    other = tmp_path / "other.db"
    copy_db(db, other)
    res = detail.import_files(other, dest)
    assert len(res["imported"]) == 3 and not res["errors"]
    assert rows_of(other) == before  # row for row, ids included
    assert not summary_of(other)  # ... and their summary is gone with the import: nothing counts twice
    close_to(coverage_bulk(other, D0 + DAY + HOUR, D0 + 4 * DAY), _from_rows(before, D0 + DAY + HOUR, D0 + 4 * DAY))
    assert detail.import_files(other, dest)["skipped"] and rows_of(other) == before


def _from_rows(rows, t0, t1):
    out = {}
    for r in rows:
        start, end, blip = r[3], r[4] if r[4] is not None else r[5], r[6]
        lo, hi = max(start, t0), min(end, t1)
        if start < t1 and end > t0:  # (as coverage_bulk: an interval of no length still names its relationship)
            out.setdefault(r[2], 0.0)
        if hi > lo and end > start:
            out[r[2]] += (hi - lo) * (1.0 - min(blip, end - start) / (end - start))
    return out


def test_the_summary_says_what_left_per_relationship_and_day(work):
    db, arch, dest, sp = work
    before = rows_of(db)
    roll(db, arch)
    ship(arch, dest)
    roll(db, arch)
    gone = {r[0] for r in before} - {r[0] for r in rows_of(db)}
    rows = {(r[0], r[1]): r for r in summary_of(db) if r[0] in ("r8", "r9", "r10")}
    # r8: 23:00 -> 02:00 with 10 minutes of blips (pro rata: a third in day 0)
    a, b = rows[("r8", D0)], rows[("r8", D0 + DAY)]
    assert a[3] == pytest.approx(HOUR - 200_000) and a[4] == pytest.approx(200_000) and a[5] == 0 and a[6] is None
    assert (a[7], a[8]) == (D0 + 23 * HOUR, D0 + DAY)
    assert b[3] == pytest.approx(2 * HOUR - 400_000) and b[5] == 1 and json.loads(b[6]) == {"lag": 1}
    assert (b[7], b[8]) == (D0 + DAY, D0 + DAY + 2 * HOUR)
    # r9: over two midnights: three rows, the end counted in the last
    assert [rows[("r9", D0 + d * DAY)][5] for d in range(3)] == [0, 0, 1]
    assert rows[("r9", D0 + DAY)][3] + rows[("r9", D0 + DAY)][4] == pytest.approx(DAY)
    # r10: ended exactly at the midnight: its time in day 0, its end (and the one of no length) in day 1
    assert rows[("r10", D0)][3] == pytest.approx(2 * HOUR) and rows[("r10", D0)][5] == 0
    assert rows[("r10", D0 + DAY)][5] == 2 and json.loads(rows[("r10", D0 + DAY)][6]) == {"feed_down": 1, "stale": 1}
    # every interval that left is counted once, by its reason
    ends = {}
    for r in summary_of(db):
        for k, n in json.loads(r[6] or "{}").items():
            ends[k] = ends.get(k, 0) + n
    want = {}
    for r in before:
        if r[0] in gone:
            want[r[7]] = want.get(r[7], 0) + 1
    assert ends == want and sum(r[5] for r in summary_of(db)) == len(gone)


def test_a_crash_between_the_steps_loses_nothing_and_no_interval_leaves_without_its_summary(work, tmp_path):
    """The file's whole summary is written first and put in force in one transaction with
    "its delete began"; only then the intervals go. At every stop: nothing lost, nothing counted
    twice, the next run continues."""
    db, arch, dest, _sp = work
    before = rows_of(db)
    whole = coverage_bulk(db, D0, D0 + 4 * DAY)
    page = Dashboard(tmp_path, wall_ms=lambda: NOW).relationship("r3")["coverage"]["covered_ms_7d"]
    roll(db, arch)
    ship(arch, dest)
    conn = sqlite3.connect(db, isolation_level=None)
    entry = detail._ledger(conn)[0]
    in_file = entry["rows"]["obs_coverage"]

    def stop_at_once(_s):
        raise KeyboardInterrupt

    # 1. stopped while the summary is being written: its rows are there, and not in force
    with pytest.raises(KeyboardInterrupt):
        detail.delete_day(conn, entry, now_ms=NOW, sleep=stop_at_once, chunk=3)
    assert rows_of(db) == before and len(summary_of(db)) == 3
    assert conn.execute("SELECT deleted_rows, summary_ms FROM obs_detail_days WHERE id = ?", (entry["id"],)).fetchone() == (None, None)
    close_to(coverage_bulk(db, D0, D0 + 4 * DAY), whole)  # (counted with the 3 rows it would be more)
    assert detail.status(db, arch)["intervals_rolled_off_days"] == []
    assert Dashboard(tmp_path, wall_ms=lambda: NOW).relationship("r3")["coverage"]["covered_ms_7d"] == pytest.approx(page)
    assert "days" not in Dashboard(tmp_path, wall_ms=lambda: NOW).relationship("r0")["coverage"]

    # 2. the next run writes the same rows again, puts them in force, and is stopped in the deletes
    def stop_in_the_deletes(_s):
        if len(rows_of(db)) <= len(before) - 100:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        detail.delete_day(conn, detail._ledger(conn)[0], now_ms=NOW, sleep=stop_in_the_deletes, chunk=50)
    left = rows_of(db)
    assert 100 <= len(before) - len(left) < in_file  # some of the file's intervals are gone, some still here
    mine = [r for r in summary_of(db) if r[2] == entry["id"]]
    assert sum(r[5] for r in mine) == in_file  # the summary of ALL the file's intervals, the ones still here included
    assert conn.execute("SELECT deleted_rows, summary_ms, deleted_ms FROM obs_detail_days WHERE id = ?",
                        (entry["id"],)).fetchone() == (0, NOW, None)
    assert len(detail.under_way(conn)) == 1
    close_to(coverage_bulk(db, D0, D0 + 4 * DAY), whole)  # half-way: no interval twice, none missing
    assert Dashboard(tmp_path, wall_ms=lambda: NOW).relationship("r3")["coverage"]["covered_ms_7d"] == pytest.approx(page)
    assert detail.status(db, arch)["intervals_rolled_off_days"] == ["2026-11-23"]  # a reader is told already
    conn.close()
    # 3. the next run continues
    r = roll(db, arch)
    assert not r["errors"] and len(r["deleted"]) == 3
    close_to(coverage_bulk(db, D0, D0 + 4 * DAY), whole)
    assert sum(r[5] for r in summary_of(db)) == len(before) - len(rows_of(db))
    assert Dashboard(tmp_path, wall_ms=lambda: NOW).relationship("r3")["coverage"]["covered_ms_7d"] == pytest.approx(page)
    other = tmp_path / "other.db"
    copy_db(db, other)
    detail.import_files(other, dest)
    assert rows_of(other) == before and not summary_of(other)


def test_a_delete_that_the_code_before_w5b_began_is_continued_without_counting_twice(work, tmp_path):
    """A delete in the older per-piece form (the summary of each piece in the piece's own
    transaction), stopped half-way, leaves "deleted_rows" set, no "summary_ms", and summary rows for
    exactly the intervals gone; it must be continued without counting twice."""
    db, arch, dest, _sp = work
    before = rows_of(db)
    whole = coverage_bulk(db, D0, D0 + 4 * DAY)
    roll(db, arch)
    ship(arch, dest)
    conn = sqlite3.connect(db, isolation_level=None)
    entry = detail._ledger(conn)[0]
    piece = conn.execute("SELECT id, relationship_id, start_ms, end_ms, blip_ms, end_reason FROM obs_coverage WHERE "
                         "end_ms >= ? AND end_ms < ? ORDER BY end_ms, id LIMIT 60", (D0, D0 + DAY)).fetchall()
    acc = {}
    detail.summarize(acc, piece)
    conn.execute("BEGIN")
    conn.execute("UPDATE obs_detail_days SET deleted_rows = 0 WHERE id = ?", (entry["id"],))
    conn.executemany("INSERT INTO obs_coverage_days VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                     [(k[0], k[1], entry["id"], a[0], a[1], a[2], json.dumps(a[3]), a[4], a[5]) for k, a in acc.items()])
    conn.executemany("DELETE FROM obs_coverage WHERE id = ?", [(r[0],) for r in piece])
    conn.execute("COMMIT")
    close_to(coverage_bulk(db, D0, D0 + 4 * DAY), whole)  # that state: the summary of the 60 + the others still here
    assert not detail.under_way(conn)
    r = roll(db, arch)
    assert not r["errors"] and len(r["deleted"]) == 3
    close_to(coverage_bulk(db, D0, D0 + 4 * DAY), whole)
    assert sum(r[5] for r in summary_of(db)) == len(before) - len(rows_of(db))
    assert conn.execute("SELECT count(*) FROM obs_detail_days WHERE summary_ms IS NULL").fetchone()[0] == 0
    conn.close()
    other = tmp_path / "other.db"
    copy_db(db, other)
    detail.import_files(other, dest)
    assert rows_of(other) == before and not summary_of(other)


def test_an_interval_closed_after_the_export_with_an_end_in_the_day_is_not_deleted(work, tmp_path):
    db, arch, dest, sp = work
    conn = sqlite3.connect(db, isolation_level=None)
    # a dead process's interval: open, its last checkpoint in day 1 (the next start will close it there)
    dead, alive = conn.execute("SELECT id, end_ms FROM obs_coverage WHERE relationship_id = 'r3' AND end_ms >= ? "
                               "AND end_ms < ? ORDER BY id LIMIT 1", (D0 + DAY, D0 + 2 * DAY)).fetchone()
    conn.execute("UPDATE obs_coverage SET end_ms = NULL, end_reason = NULL WHERE id = ?", (dead,))
    before_export = rows_of(db)
    r1 = roll(db, arch)
    entry = next(e for e in detail._ledger(conn) if e["file"] == r1["exported"][1]["file"])
    assert dead in entry["hold"]["obs_coverage"] and sp["open_long"] in entry["hold"]["obs_coverage"]
    # ... the next start closes it at its last sign of life: an end inside the day already in a file
    conn.execute("UPDATE obs_coverage SET end_ms = last_alive_ms, end_reason = 'crash' WHERE id = ?", (dead,))
    ship(arch, dest)
    r2 = roll(db, arch)
    assert len(r2["deleted"]) == 3
    assert dead in {r[0] for r in rows_of(db)}  # not in the file: not deleted
    assert all(e["hold"] == {} for e in detail._ledger(conn))  # the lists have done their work
    whole = coverage_bulk(db, D0, D0 + 4 * DAY)
    r3 = roll(db, arch)  # the day's next file takes it
    assert [(e["file"], e["rows"]) for e in r3["exported"]] == [("detail/2026/11/24.1.detail.jsonl.zst", {"obs_coverage": 1})]
    ship(arch, dest)
    r4 = roll(db, arch)
    assert r4["deleted"] == [{"file": "detail/2026/11/24.1.detail.jsonl.zst", "rows": 1}]
    assert dead not in {r[0] for r in rows_of(db)}
    close_to(coverage_bulk(db, D0, D0 + 4 * DAY), whole)
    conn.close()
    other = tmp_path / "other.db"
    copy_db(db, other)
    assert len(detail.import_files(other, dest)["imported"]) == 4
    want = [r if r[0] != dead else (*r[:4], alive, r[5], r[6], "crash", r[8]) for r in before_export]
    assert rows_of(other) == want


def test_the_row_with_the_largest_id_stays_so_no_id_is_ever_given_twice(tmp_path):
    db, arch, dest = tmp_path / "observe.db", tmp_path / "archive", tmp_path / "share"
    arch.mkdir()
    dest.mkdir()
    ObservationStore(db).close()
    conn = sqlite3.connect(db, isolation_level=None)
    ids = [put(conn, "r0", D0 + k * HOUR, D0 + k * HOUR + 60_000) for k in range(5)]  # a stopped observer: all closed
    r = roll(db, arch)
    assert r["exported"][0]["rows"] == {"obs_coverage": 4}
    ship(arch, dest)
    roll(db, arch)
    assert [x[0] for x in rows_of(db)] == [ids[-1]]
    assert not roll(db, arch)["exported"]  # the last one waits for a later row, night after night
    new = put(conn, "r0", D0 + 3 * DAY + 20 * HOUR, D0 + 3 * DAY + 21 * HOUR)
    assert new == ids[-1] + 1  # (with every row gone it would have been 1 again: an id of the first file)
    r = roll(db, arch)
    assert r["exported"][0]["rows"] == {"obs_coverage": 1} and r["exported"][0]["file"].endswith("23.1.detail.jsonl.zst")
    conn.close()


def test_nothing_is_deleted_without_a_matching_receipt(work):
    db, arch, dest, _sp = work
    before = rows_of(db)
    r = roll(db, arch)
    f = r["exported"][0]["file"]
    (arch / "receipts.jsonl").write_text(json.dumps({"file": f, "sha256": "0" * 64, "size": 1, "dest": str(dest),
                                                     "shipped_ms": NOW}) + "\n")
    r = roll(db, arch)
    assert not r["deleted"] and f in r["waiting"]
    assert rows_of(db) == before and not summary_of(db)


def test_a_database_before_schema_14_keeps_its_intervals_until_it_is_migrated(work):
    db, arch, _dest, _sp = work
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("DROP TABLE obs_coverage_days")
    conn.execute("ALTER TABLE obs_detail_days DROP COLUMN hold")
    conn.execute("UPDATE obs_meta SET value = '13' WHERE key = 'schema_version'")
    conn.execute("INSERT INTO obs_samples (window_id, ts_ms, cost) VALUES (1, ?, 1.5)", (D0 + 5,))
    conn.execute("INSERT INTO obs_samples (window_id, ts_ms, cost) VALUES (1, ?, 1.5)", (NOW,))  # (the last row stays)
    r = roll(db, arch)
    assert [e["rows"] for e in r["exported"]] == [{"obs_samples": 1}]  # the detail as before, no interval
    assert "obs_coverage" not in detail.status(db, arch)["held_from"]
    assert coverage_bulk(db, D0, D0 + DAY)  # (a reader of such a file: every interval is in obs_coverage)
    ObservationStore(db).close()  # the observer's next start
    assert conn.execute("SELECT value FROM obs_meta WHERE key = 'schema_version'").fetchone()[0] == str(SCHEMA_VERSION)
    assert conn.execute("SELECT count(*) FROM obs_coverage_days").fetchone()[0] == 0
    conn.close()
    assert "obs_coverage" in detail.status(db, arch, count_summary=True)["held_from"]


def test_a_cut_file_imports_nothing(work, tmp_path):
    db, arch, dest, _sp = work
    roll(db, arch)
    ship(arch, dest)
    roll(db, arch)
    left = rows_of(db)
    summary = summary_of(db)
    bad = tmp_path / "bad"
    for f in dest.rglob("*.detail.jsonl.zst"):
        target = bad / f.relative_to(dest)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(f.read_bytes()[: f.stat().st_size * 2 // 3])
    other = tmp_path / "other.db"
    copy_db(db, other)
    res = detail.import_files(other, bad)
    assert len(res["errors"]) == 3 and not res["imported"]
    assert rows_of(other) == left and summary_of(other) == summary  # undone: neither rows nor summary changed


# ------------------------------------------------------------------------------ the readers
def test_the_estimates_say_which_days_left_and_are_the_same_for_a_period_after_them(work, tmp_path):
    db, arch, dest, _sp = work
    full = er.estimates(db)
    late = er.estimates(db, since_ms=D0 + 3 * DAY)
    assert "rolled_off" not in full and "COVERAGE ROLLED OFF" not in er.format_estimates(full)
    assert full["exposure"]["relationship_days"] > late["exposure"]["relationship_days"] > 0
    roll(db, arch)
    ship(arch, dest)
    roll(db, arch)
    after = er.estimates(db)
    assert after["rolled_off"]["coverage_days"] == ["2026-11-23", "2026-11-24", "2026-11-25"]
    assert after["rolled_off"]["affects_period"] and after["rolled_off"]["until_ms"] == D0 + 3 * DAY
    text = er.format_estimates(after)
    assert text.splitlines()[1].startswith("COVERAGE ROLLED OFF") and "INCOMPLETE" in text.splitlines()[1]
    assert "--since 2026-11-26" in text
    assert after["exposure"]["relationship_days"] < full["exposure"]["relationship_days"]  # ... which is why it says so
    # a period that begins where the rolled-off days end: every interval it needs is here, the same figures
    late_after = er.estimates(db, since_ms=D0 + 3 * DAY)
    assert not late_after["rolled_off"]["affects_period"] and "INCOMPLETE" not in er.format_estimates(late_after)
    assert late_after["exposure"] == late["exposure"] and late_after["episodes"] == late["episodes"]
    # the whole run: on a copy with the files imported, unmarked and equal
    other = tmp_path / "other.db"
    copy_db(db, other)
    detail.import_files(other, dest)
    back = er.estimates(other)
    assert "rolled_off" not in back and back["exposure"] == full["exposure"] and back["episodes"] == full["episodes"]


def test_the_dashboard_page_adds_the_days_that_left(work, tmp_path):
    db, arch, dest, _sp = work
    app = Dashboard(tmp_path, wall_ms=lambda: NOW)
    before = app.relationship("r8")["coverage"]
    assert "days" not in before and "note" not in before
    roll(db, arch)
    ship(arch, dest)
    roll(db, arch)
    cov = Dashboard(tmp_path, wall_ms=lambda: NOW).relationship("r8")["coverage"]
    assert [d["day_ms"] for d in cov["days"]] == [D0 + DAY, D0]
    assert "2026-11-24" in cov["note"] and "detail files" in cov["note"]
    assert cov["covered_ms_7d"] == pytest.approx(before["covered_ms_7d"])  # the same figure (whole days inside the week)
    assert cov["covered_ms_7d_from_days"] > 0


def test_db_size_marks_what_rolls_off_and_the_doctor_projects_with_what_stays(work):
    db, _arch, _dest, _sp = work
    rep = dbsize.table_sizes(db)
    assert rep["tables"]["obs_coverage"]["rolls_off"] and rep["tables"]["obs_universe"]["rolls_off"]
    assert not rep["tables"]["obs_windows"]["rolls_off"]
    assert not rep["tables"]["obs_coverage_days"]["rolls_off"] and rep["tables"]["obs_coverage_days"]["class"] == "results"
    g = rep["growth"]
    if rep["tables"]["obs_coverage"]["bytes"] is None:  # a SQLite built without dbstat (python.org's Windows build): rows only
        pytest.skip("this SQLite has no dbstat: no sizes in bytes")
    assert g["rolls_off_mb_per_day"] > 0 and g["rolled_bytes"] >= rep["tables"]["obs_coverage"]["bytes"]
    assert any("rolls off to files" in line for line in dbsize.render(rep))
    assert any(line.lstrip().startswith("obs_coverage*") for line in dbsize.render(rep))

    class Obs:
        max_db_gb = 5.0
        db_detail_keep_days = 2.0

    # the laptop's morning: 3.0 GB in use, 1.155 GB a day written, of which 0.95 rolls off
    sizes = {"growth": {"rolls_off_mb_per_day": 950.0, "stays_mb_per_day": 205.0, "rolled_bytes": 2_300_000_000,
                        "kept_bytes": 700_000_000}}
    (plain,) = check_observe_db(int(3.24e9), Obs(), 1.155, "measured, last 24.0 h", used_bytes=int(3.0e9))
    assert plain.level == "WARN" and plain.data["days_to_max"] == pytest.approx(1.7, abs=0.05)
    calls = []

    def read_sizes():
        calls.append(1)
        return sizes

    (c,) = check_observe_db(int(3.24e9), Obs(), 1.155, "measured, last 24.0 h", used_bytes=int(3.0e9), sizes=read_sizes)
    # what stays: 0.7 GB now + 0.205 a day, under 0.95 x 3.5 days waiting to leave -> (5 - 0.7 - 3.325) / 0.205
    assert c.data["days_to_max"] == pytest.approx(4.8, abs=0.1) and c.data["projection"] == "by table"
    assert c.data["stays_gb_per_day"] == 0.205 and "rolls off to files" in c.detail and c.level == "WARN"
    sizes["growth"].update(rolls_off_mb_per_day=650.0, stays_mb_per_day=30.0)
    (c,) = check_observe_db(int(3.24e9), Obs(), 0.68, "measured, last 24.0 h", used_bytes=int(3.0e9), sizes=read_sizes)
    assert c.level == "OK" and c.data["days_to_max"] > 60
    # the table sizes walk the file: read only when the plain projection says the limit is near
    n = len(calls)
    (c,) = check_observe_db(int(1e9), Obs(), 0.01, "measured, last 24.0 h", used_bytes=int(1e9), sizes=read_sizes)
    assert c.level == "OK" and len(calls) == n
    assert roll_projection({}, 3.0, 5.0, 2.0) is None and roll_projection(None, 3.0, 5.0, 2.0) is None
    # no room left under the rows waiting to leave: now
    assert roll_projection({"growth": {"rolls_off_mb_per_day": 2000.0, "stays_mb_per_day": 10.0, "rolled_bytes": 0}},
                           3.0, 5.0, 2.0)["days"] == 0.0


# ------------------------------------------------------------------------------ the first night
def test_the_first_night_takes_a_large_table_in_small_transactions_and_the_freed_pages_are_reused(tmp_path, monkeypatch):
    db, arch, dest = tmp_path / "observe.db", tmp_path / "archive", tmp_path / "share"
    arch.mkdir()
    dest.mkdir()
    ObservationStore(db).close()
    conn = sqlite3.connect(db, isolation_level=None)
    rng = random.Random(1)
    rids = [f"llm-{i:016x}" for i in range(400)]
    conn.execute("BEGIN")
    n = 0
    for k in range(150):  # 2.5 days, 60,000 intervals, written before the update: no file, no summary
        for rid in rids:
            s = D0 + k * 1_440_000 + rng.randrange(0, 20_000)
            put(conn, rid, s, s + 1_400_000 - rng.randrange(0, 60_000), rng.choice((0, 2000)), rng.choice(REASONS))
            n += 1
    for rid in rids:
        put(conn, rid, D0 + 3 * DAY + 1000, None, alive=NOW)
    conn.execute("COMMIT")
    whole = coverage_bulk(db, D0, D0 + 4 * DAY)
    r = roll(db, arch)
    assert sum(e["rows"]["obs_coverage"] for e in r["exported"]) == n
    ship(arch, dest)
    sleeps = []
    # what the delete writes: with no checkpoint of its own in between, the log's size afterwards is
    # what one day's file wrote (the log starts again after each file's last checkpoint)
    monkeypatch.setattr(detail, "CHECKPOINT_EVERY", 10**9)
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    r = roll(db, arch, sleep=sleeps.append)
    assert sum(d["rows"] for d in r["deleted"]) == n and not r["errors"]
    per_file = max(e["rows"]["obs_coverage"] for e in detail._ledger(conn))
    assert (db.parent / "observe.db-wal").stat().st_size < per_file * 400  # (a page per interval: 4,096; a checkpoint per piece: about 14,800)
    assert r["delete_transactions"] >= n // detail.DELETE_CHUNK and len(sleeps) == r["delete_transactions"]
    files = r["delete_files"]  # how each file's delete went: the daily file keeps it (a slow night shows as many small pieces)
    assert sum(f["transactions"] for f in files) == r["delete_transactions"] and sum(f["rows"] for f in files) == n
    assert all(f["lock_hold_ms_median"] <= f["lock_hold_ms_max"] and f["seconds"] >= 0 for f in files)
    assert r["lock_hold_ms_median"] <= r["lock_hold_ms_max"] and r["holds_over_target"] >= 0
    assert all(s == detail.DELETE_PAUSE_S for s in sleeps)  # a pause after each: the observer's writes get the lock
    assert r["lock_hold_ms_max"] < 1000
    assert conn.execute("SELECT count(*) FROM obs_coverage").fetchone()[0] == len(rids)
    close_to(coverage_bulk(db, D0, D0 + 4 * DAY), whole)
    # the file does not shrink (no VACUUM), the freed pages are reused by what is written next
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    pages, free = (conn.execute(f"PRAGMA {p}").fetchone()[0] for p in ("page_count", "freelist_count"))
    assert free > pages // 2
    conn.execute("BEGIN")
    for k in range(20):
        for rid in rids:
            put(conn, rid, D0 + 4 * DAY + k * 1000, D0 + 4 * DAY + k * 1000 + 500)
    conn.execute("COMMIT")
    assert conn.execute("PRAGMA page_count").fetchone()[0] == pages
    assert conn.execute("PRAGMA freelist_count").fetchone()[0] < free
    conn.close()


# ------------------------------------------------------------------------------ the universe change log
UCOLS = ("session_id, relationship_id, kind, stratum, k, loaded_ms, valid_from_ms, valid_to_ms, tracked, worker, "
         "provenance, event_id")


def urow(conn, rid, start, end, *, session=1, tracked=1, kind="implies"):
    conn.execute("INSERT INTO obs_universe (session_id, relationship_id, kind, stratum, k, loaded_ms, valid_from_ms, "
                 "valid_to_ms, tracked, worker) VALUES (?, ?, ?, 's', 2, ?, ?, ?, ?, 0)",
                 (session, rid, kind, start, start, end, tracked))


def universe_history(db):
    """u0: changed twice; u1: one row, in force; u2: left for good on day 0 (its last row stays);
    u3: left on day 0, back on day 2; u4: shed and re-added on day 1; all but u2 closed at the
    session's end on day 2 and loaded again by session 2."""
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("DELETE FROM obs_universe")  # (the fixture's own rows: one per relationship, in force)
    end1, start2 = D0 + 2 * DAY + 20 * HOUR, D0 + 2 * DAY + 21 * HOUR
    conn.execute("BEGIN")
    urow(conn, "u0", D0, D0 + 10 * HOUR)
    urow(conn, "u1", D0, end1)
    urow(conn, "u2", D0, D0 + 8 * HOUR)
    urow(conn, "u3", D0, D0 + 8 * HOUR)
    urow(conn, "u4", D0, D0 + DAY + 2 * HOUR)
    urow(conn, "u0", D0 + 10 * HOUR, D0 + DAY + 5 * HOUR, kind="partition")
    urow(conn, "u4", D0 + DAY + 2 * HOUR, D0 + DAY + 3 * HOUR, tracked=0)
    urow(conn, "u4", D0 + DAY + 3 * HOUR, end1)
    urow(conn, "u0", D0 + DAY + 5 * HOUR, end1)
    urow(conn, "u3", D0 + 2 * DAY + 3 * HOUR, end1)
    for rid in ("u0", "u1", "u3", "u4"):
        urow(conn, rid, start2, None, session=2)
    conn.execute("INSERT INTO obs_sessions (id, started_ms) VALUES (2, ?)", (start2,))
    conn.execute("COMMIT")
    conn.close()


def universe_rows(db, where="1"):
    conn = sqlite3.connect(db)
    try:
        return sorted(conn.execute(f"SELECT {UCOLS} FROM obs_universe WHERE {where}").fetchall(), key=repr)
    finally:
        conn.close()


def latest(db):
    """What the report, the dashboard and the panel commands read: each relationship's latest row."""
    conn = sqlite3.connect(db)
    try:
        return sorted(conn.execute(f"SELECT {UCOLS}, MAX(loaded_ms) FROM obs_universe GROUP BY relationship_id").fetchall())
    finally:
        conn.close()


def test_superseded_universe_rows_leave_and_the_row_in_force_and_the_last_row_stay(work, tmp_path):
    from apab.observe.coverage import UniverseRolledOff, universe_at
    from apab.observe.panel_cli import _read_panel

    db, arch, dest, _sp = work
    universe_history(db)
    before, last, panel = universe_rows(db), latest(db), _read_panel(db)
    at_late = universe_at(db, 2, NOW)
    r1 = roll(db, arch)
    assert [e["rows"].get("obs_universe") for e in r1["exported"]] == [2, 3, 4]
    assert universe_rows(db) == before
    ship(arch, dest)
    roll(db, arch)
    left = universe_rows(db)
    # gone: u0's first two rows, u3's first, u4's first two, and session 1's rows that session 2 superseded
    assert len(before) - len(left) == 9
    assert [r[1] for r in left] == ["u2", "u0", "u1", "u3", "u4"]  # u2's last row (it never came back), the rows in force
    assert all(r[7] is None for r in left[1:]) and left[0][7] == D0 + 8 * HOUR
    assert latest(db) == last and _read_panel(db) == panel  # "the latest row of a relationship": the same
    assert universe_at(db, 2, NOW) == at_late
    with pytest.raises(UniverseRolledOff, match="2026-11-25"):
        universe_at(db, 1, D0 + DAY)
    st = detail.status(db, arch)
    assert st["universe_rolled_off_days"] == ["2026-11-23", "2026-11-24", "2026-11-25"]
    assert "obs_universe" not in st["held_from"]  # (u2's row of day 0 stays for good: it is not "detail held")
    assert not roll(db, arch)["exported"]  # ... and it does not make a file night after night
    other = tmp_path / "other.db"
    copy_db(db, other)
    assert len(detail.import_files(other, dest)["imported"]) == 3
    assert universe_rows(other) == before  # row for row
    assert universe_at(other, 1, D0 + DAY).keys() == {"u0", "u1", "u4"}
    assert not detail.status(other, arch)["universe_rolled_off_days"]


def test_a_universe_row_superseded_or_closed_after_the_export_is_not_deleted(work, tmp_path):
    db, arch, dest, _sp = work
    universe_history(db)
    conn = sqlite3.connect(db, isolation_level=None)
    urow(conn, "u5", D0, D0 + 9 * HOUR)  # left on day 0: not superseded when the day's file is written
    urow(conn, "u6", D0 + 2 * HOUR, None)  # a dead worker's row: in force when the file is written
    urow(conn, "u7", D0, D0 + HOUR)  # (written after them, superseded on day 0: the two above are below the
    urow(conn, "u7", D0 + HOUR, None)  # file's largest rowid)
    before = universe_rows(db)
    r1 = roll(db, arch)
    entry = detail._ledger(conn)[0]
    assert r1["exported"][0]["rows"]["obs_universe"] == 3 and len(entry["hold"]["obs_universe"]) >= 2
    # after the export: u5 comes back (its old row is superseded now), the next start closes u6's row on day 0
    urow(conn, "u5", D0 + 3 * DAY + 2 * HOUR, None, session=2)
    conn.execute("UPDATE obs_universe SET valid_to_ms = ? WHERE relationship_id = 'u6'", (D0 + 11 * HOUR,))
    urow(conn, "u6", D0 + 3 * DAY + 2 * HOUR, None, session=2)
    now = universe_rows(db)
    ship(arch, dest)
    roll(db, arch)
    old = universe_rows(db, f"relationship_id IN ('u5', 'u6') AND valid_to_ms < {D0 + DAY}")
    assert len(old) == 2  # closed on day 0 and superseded, but NOT in the file: still here
    r3 = roll(db, arch)  # the day's next file takes them
    assert [(e["file"], e["rows"]) for e in r3["exported"]] == [("detail/2026/11/23.1.detail.jsonl.zst", {"obs_universe": 2})]
    ship(arch, dest)
    roll(db, arch)
    assert not universe_rows(db, f"relationship_id IN ('u5', 'u6') AND valid_to_ms < {D0 + DAY}")
    conn.close()
    other = tmp_path / "other.db"
    copy_db(db, other)
    detail.import_files(other, dest)
    assert universe_rows(other) == now and len(now) == len(before) + 2


def test_the_estimates_say_that_universe_rows_left_from_the_moment_their_delete_begins(work):
    db, arch, dest, _sp = work
    conn = sqlite3.connect(db, isolation_level=None)
    for rid in RIDS[:4]:  # a change on day 0: the first row is superseded
        conn.execute("UPDATE obs_universe SET valid_to_ms = ? WHERE relationship_id = ?", (D0 + 6 * HOUR, rid))
        urow(conn, rid, D0 + 6 * HOUR, None)
    late = er.estimates(db, since_ms=D0 + 3 * DAY)
    roll(db, arch)
    ship(arch, dest)
    assert "rolled_off" not in er.estimates(db)

    entry = detail._ledger(conn)[0]

    def stop_once_begun(_s):  # (the coverage summary is written before "its delete began")
        if conn.execute("SELECT deleted_rows FROM obs_detail_days WHERE id = ?", (entry["id"],)).fetchone()[0] is not None:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        detail.delete_day(conn, entry, now_ms=NOW, sleep=stop_once_begun, chunk=50)
    conn.close()
    rep = er.estimates(db)
    assert rep["rolled_off"]["universe_days"] == ["2026-11-23"] and rep["rolled_off"]["affects_period"]
    assert "the universe rows superseded" in er.format_estimates(rep).splitlines()[1]
    roll(db, arch)
    after = er.estimates(db, since_ms=D0 + 3 * DAY)
    assert not after["rolled_off"]["affects_period"]
    assert after["exposure"] == late["exposure"] and after["episodes"] == late["episodes"]


def test_the_csv_export_says_what_is_not_in_its_files(work, tmp_path):
    from apab.observe.analysis import export_tables

    db, arch, dest, _sp = work
    export_tables(db, tmp_path / "a")
    assert "NOT IN THESE FILES" not in (tmp_path / "a" / "README.txt").read_text()
    roll(db, arch)
    ship(arch, dest)
    roll(db, arch)
    export_tables(db, tmp_path / "b")
    text = (tmp_path / "b" / "README.txt").read_text()
    assert "NOT IN THESE FILES" in text and "the closed coverage intervals" in text
    assert "3 UTC day(s), 2026-11-23 .. 2026-11-25" in text and (tmp_path / "b" / "obs_coverage_days.csv").is_file()


@pytest.mark.parametrize("seed", range(6))
def test_random_histories_lose_no_row_and_no_covered_time(tmp_path, seed):
    """Intervals and universe rows opened, closed now or in the past (as the closing of a dead
    process does), superseded early or late, with exports, ships and deletes in between at random:
    in the end every row ever written is in the database or comes back from the files, exactly,
    and the covered time per relationship never changed on the way."""
    rng = random.Random(seed)
    db, arch, dest = tmp_path / "observe.db", tmp_path / "archive", tmp_path / "share"
    arch.mkdir()
    dest.mkdir()
    ObservationStore(db).close()
    conn = sqlite3.connect(db, isolation_level=None)
    rids = [f"r{i}" for i in range(9)]
    now = D0 + HOUR
    open_cov: dict[str, tuple[int, int]] = {}  # rid -> (id, start)
    open_uni: set[str] = set()

    def covered_now():
        days = (now - D0) // DAY + 2
        return coverage_bulk(db, D0 - DAY, D0 + days * DAY)

    for _step in range(60):
        now += rng.randrange(20 * 60_000, 9 * HOUR)
        for rid in rids:
            if rid in open_cov and rng.random() < 0.6:
                i, start = open_cov.pop(rid)
                # an end now, or (a dead process) at a checkpoint long ago: possibly in a day already in a file
                end = now if rng.random() < 0.7 else rng.randrange(start, now + 1)
                conn.execute("UPDATE obs_coverage SET end_ms = ?, last_alive_ms = ?, blip_ms = ?, end_reason = ? WHERE id = ?",
                             (end, end, rng.choice((0, 0, min(900, end - start))), rng.choice(REASONS), i))
            if rid not in open_cov and rng.random() < 0.7:
                open_cov[rid] = (put(conn, rid, now, None, alive=now), now)
            if rid in open_uni and rng.random() < 0.3:
                conn.execute("UPDATE obs_universe SET valid_to_ms = ? WHERE relationship_id = ? AND valid_to_ms IS NULL",
                             (now if rng.random() < 0.7 else now - rng.randrange(0, 2 * DAY), rid))
                open_uni.discard(rid)
            if rid not in open_uni and rng.random() < 0.5:
                urow(conn, rid, now, None, tracked=rng.randrange(2))
                open_uni.add(rid)
        before = covered_now()
        act = rng.random()
        if act < 0.35:
            detail.roll(db, arch, keep_days=rng.choice((0, 0, 1)), now_ms=now, sleep=_no_sleep, delete=False)
        elif act < 0.55:
            ship(arch, dest)
        elif act < 0.8:
            r = detail.roll(db, arch, keep_days=rng.choice((0, 1)), now_ms=now, sleep=_no_sleep, export=False)
            assert not r["errors"]
        close_to(covered_now(), before)  # whatever left, its time is in the summary
    truth_cov, truth_uni = None, None
    other = tmp_path / "other.db"
    for _ in range(8):  # settle: what is still waiting is exported, shipped, deleted (a day's later file: a night later)
        r = detail.roll(db, arch, keep_days=0, now_ms=now + 3 * DAY, sleep=_no_sleep)
        assert not r["errors"]
        ship(arch, dest)
    assert not detail.status(db, arch)["waiting_delete"]
    whole = covered_now()
    copy_db(db, other)
    res = detail.import_files(other, dest)
    assert not res["errors"]
    # the truth: this database's rows + every row a shipped file holds (nothing twice, nothing missing)
    truth_cov = {r[0]: r for r in rows_of(db)}
    n_files = 0
    for f in detail.find_files(dest):
        t = detail.read_file(f)["tables"].get("obs_coverage")
        for r in (t["rows"] if t else ()):
            row = tuple(dict(zip(t["columns"], r, strict=True))[c.strip()] for c in COLS.split(","))
            assert row[0] not in truth_cov  # a row that left is in ONE file and no longer here
            truth_cov[row[0]] = row
            n_files += 1
    assert n_files > 0 and len(truth_cov) == conn.execute("SELECT max(id) FROM obs_coverage").fetchone()[0]  # every id ever given
    assert rows_of(other) == [truth_cov[i] for i in sorted(truth_cov)]
    assert not summary_of(other)
    close_to(coverage_bulk(other, D0 - DAY, D0 + ((now - D0) // DAY + 2) * DAY), whole)
    truth_uni = universe_rows(db)
    for f in detail.find_files(dest):
        t = detail.read_file(f)["tables"].get("obs_universe")
        for r in (t["rows"] if t else ()):
            truth_uni.append(tuple(dict(zip(t["columns"], r, strict=True))[c.strip()] for c in UCOLS.split(",")))
    assert universe_rows(other) == sorted(truth_uni, key=repr)
    # every relationship's latest universe row never left this database
    assert len(latest(db)) == len(latest(other)) and latest(db) == latest(other)
    conn.close()
