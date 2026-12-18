"""The detail roll-off (export, ship, verified delete, import), crash safety, the size guard's
tiers and gaps, the study's span, the schema-13 migration."""

import json
import sqlite3

import pytest

from apab.observe import archive_ship, detail
from apab.observe.analysis import build_report
from apab.observe.archive import closed_files, read_index, verify
from apab.observe.dbday_bench import build_day
from apab.observe.store import DROP_TIERS, LIMIT_GAP_KIND, SCHEMA_VERSION, ObservationStore

DAY = 86_400_000
START = 20780 * DAY - 2 * 3_600_000  # two hours before a UTC midnight: three days touched in 50 h
NOW = START + 5 * DAY
KEEP_ROWS = ("obs_windows", "obs_vpositions", "obs_gaps", "obs_universe", "obs_landscape_daily",
             "obs_sessions", "obs_panel")  # (the closed coverage intervals roll off too: test_observe_coverage_rolloff)
COVERAGE = ("obs_coverage",)


def _no_sleep(_s):
    return None


def content(db, tables=tuple(detail.DETAIL_TABLES)):
    """Every row of these tables (no rowid), sorted: what was recorded."""
    conn = sqlite3.connect(db)
    try:
        out = {}
        for t in tables:
            cur = conn.execute(f"SELECT * FROM {t}")
            cols = [d[0] for d in cur.description]
            out[t] = sorted(json.dumps(dict(zip(cols, r, strict=True)), sort_keys=True) for r in cur)
        return out
    finally:
        conn.close()


def copy_db(src, dst):
    """A consistent copy (the WAL's pages included), as `sqlite3 .backup` makes it."""
    a, b = sqlite3.connect(src), sqlite3.connect(dst)
    try:
        a.backup(b)
    finally:
        a.close()
        b.close()


@pytest.fixture(scope="module")
def day_db(tmp_path_factory):
    path = tmp_path_factory.mktemp("day") / "observe.db"
    build_day(path, relationships=300, hours=50, start_ms=START)
    return path


def add_running_day(db):
    """One row per detail table in the running UTC day, as a live observer has: the row with
    a table's largest rowid never leaves, so that no rowid of a file is given to another row."""
    conn = sqlite3.connect(db, isolation_level=None)
    for t, col in detail.DETAIL_TABLES.items():
        cols = [r[1] for r in conn.execute(f"PRAGMA table_info({t})") if r[1] != "id"]
        vals = ", ".join("?" if c == col else c for c in cols)
        conn.execute(f"INSERT INTO {t} ({', '.join(cols)}) SELECT {vals} FROM {t} ORDER BY rowid DESC LIMIT 1",
                     (NOW - NOW % (DAY if col == "day_ms" else 3_600_000),))
    conn.close()


def running_day(db):
    """Those rows (what stays of the detail tables after every closed day has left)."""
    conn = sqlite3.connect(db)
    try:
        out = {}
        for t, col in detail.DETAIL_TABLES.items():
            cur = conn.execute(f"SELECT * FROM {t} WHERE {col} >= ?", (NOW - NOW % DAY,))
            cols = [d[0] for d in cur.description]
            out[t] = sorted(json.dumps(dict(zip(cols, r, strict=True)), sort_keys=True) for r in cur)
        return out
    finally:
        conn.close()


@pytest.fixture
def work(tmp_path, day_db):
    db = tmp_path / "observe.db"
    db.write_bytes(day_db.read_bytes())
    add_running_day(db)
    arch, dest = tmp_path / "archive", tmp_path / "share"
    arch.mkdir()
    dest.mkdir()
    return db, arch, dest


def ship(arch, dest):
    res = archive_ship.ship(arch, str(dest), allow_same_drive=True)
    assert res.unreachable is None and not res.failed
    return res


def test_round_trip_export_ship_delete_import_gives_the_same_rows(work, tmp_path):
    db, arch, dest = work
    before = content(db)
    kept_before = content(db, KEEP_ROWS)
    coverage_before = content(db, COVERAGE)
    copy = tmp_path / "copy.db"
    copy_db(db, copy)
    r1 = detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=_no_sleep)
    assert [e["day"] for e in r1["exported"]] == ["2026-11-22", "2026-11-23", "2026-11-24"]
    assert not r1["deleted"] and len(r1["waiting"]) == 3  # no receipt: nothing deleted
    assert content(db) == before
    idx = read_index(arch)
    assert all(idx[e["file"]]["kind"] == "detail" and idx[e["file"]]["sha256"] for e in r1["exported"])
    assert {f.rel for f, _e in closed_files(arch)} == {e["file"] for e in r1["exported"]}
    assert not verify(arch)["errors"]  # the raw archive's verify does not take them for missing hourly files
    ship(arch, dest)
    r2 = detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=_no_sleep)
    assert len(r2["deleted"]) == 3 and not r2["waiting"] and not r2["errors"]
    intervals_gone = len(coverage_before["obs_coverage"]) - len(content(db, COVERAGE)["obs_coverage"])
    assert intervals_gone > 0  # the closed coverage intervals of those days left with the detail
    live = running_day(db)
    assert all(len(v) == 1 for v in live.values())
    assert sum(d["rows"] for d in r2["deleted"]) == sum(len(v) for v in before.values()) - len(live) + intervals_gone
    assert content(db) == live  # every detail row of the exported days is gone
    assert content(db, KEEP_ROWS) == kept_before  # summaries untouched
    assert r2["lock_hold_ms_max"] < 1000
    st = detail.status(db, arch)
    assert st["rolled_off_days"] == ["2026-11-22", "2026-11-23", "2026-11-24"] and not st["waiting_ship"]
    # the other machine: a copy of the database (after the delete) + the share's files
    other = tmp_path / "other.db"
    copy_db(db, other)
    res = detail.import_files(other, dest)
    assert len(res["imported"]) == 3 and not res["errors"]
    assert content(other) == before
    assert content(other, COVERAGE) == coverage_before
    assert detail.import_files(other, dest)["skipped"]  # twice: nothing doubles
    assert content(other) == before
    # the copy taken before the roll still has the rows: importing into it adds nothing
    res = detail.import_files(copy, dest)
    assert content(copy) == before


def test_keep_zero_takes_every_closed_day_and_never_the_running_one(work):
    db, arch, _dest = work
    now = START + 10 * 3_600_000  # eight hours after the first midnight: one day is closed
    r = detail.roll(db, arch, keep_days=0, now_ms=now, sleep=_no_sleep)
    assert [e["day"] for e in r["exported"]] == ["2026-11-22"]
    r = detail.roll(db, arch, keep_days=0, now_ms=START + 40 * 3_600_000, sleep=_no_sleep, dry_run=True)
    assert r["would_export"] == ["2026-11-23"]  # the 22nd waits for its receipt, the 24th is not closed


def test_recent_days_stay_and_unshipped_or_wrong_receipts_delete_nothing(work):
    db, arch, dest = work
    before = content(db)
    r = detail.roll(db, arch, keep_days=4, now_ms=NOW, sleep=_no_sleep)  # only the first day ended > 4 days ago
    assert [e["day"] for e in r["exported"]] == ["2026-11-22"]
    f = r["exported"][0]["file"]
    (arch / "receipts.jsonl").write_text(json.dumps({"file": f, "sha256": "0" * 64, "size": 1, "dest": str(dest),
                                                     "shipped_ms": NOW}) + "\n")
    r = detail.roll(db, arch, keep_days=4, now_ms=NOW, sleep=_no_sleep)
    assert not r["deleted"] and r["waiting"] == [f]
    assert content(db) == before


def test_a_crash_between_any_two_steps_loses_nothing(work, monkeypatch):
    db, arch, dest = work
    before = content(db)
    # 1. crash after the file is written, before it is indexed: not shipped, not in the ledger
    real = detail.append_line

    def boom(*a, **k):
        raise OSError("crash")

    monkeypatch.setattr(detail, "append_line", boom)
    conn = sqlite3.connect(db, isolation_level=None)
    with pytest.raises(OSError):
        detail.export_day(conn, arch, START - START % DAY, now_ms=NOW)
    conn.close()
    monkeypatch.setattr(detail, "append_line", real)
    assert not closed_files(arch) and not detail.status(db, arch)["files"]
    ship(arch, dest)
    assert not list(dest.rglob("*.detail.jsonl.zst"))
    # 2. the next run writes another name and goes on
    r = detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=_no_sleep)
    assert r["exported"][0]["file"].endswith("22.1.detail.jsonl.zst")
    ship(arch, dest)
    # 3. crash in the middle of the deletes
    calls = {"n": 0}

    def stop_after_two(_s):
        calls["n"] += 1
        if calls["n"] == 2:
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=stop_after_two)
    left = sum(len(v) for v in content(db).values())
    assert 0 < left < sum(len(v) for v in before.values())
    r = detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=_no_sleep)  # continues
    assert not r["errors"] and content(db) == running_day(db)
    other = db.with_name("other.db")
    copy_db(db, other)
    detail.import_files(other, dest)
    assert content(other) == before


def test_rows_that_come_after_the_export_get_a_second_file(work):
    db, arch, dest = work
    detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=_no_sleep)
    ship(arch, dest)
    detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=_no_sleep)
    day = START - START % DAY + DAY
    conn = sqlite3.connect(db, isolation_level=None)
    conn.execute("INSERT INTO obs_samples (window_id, ts_ms, cost) VALUES (1, ?, 1.5)", (day + 5,))
    assert not detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=_no_sleep)["exported"]  # the table's last row waits
    conn.execute("INSERT INTO obs_samples (window_id, ts_ms, cost) VALUES (1, ?, 1.5)", (NOW,))  # ... for a later one
    conn.close()
    r = detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=_no_sleep)
    assert [e["file"] for e in r["exported"]] == ["detail/2026/11/23.1.detail.jsonl.zst"]
    assert r["exported"][0]["rows"] == {"obs_samples": 1}
    ship(arch, dest)
    r = detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=_no_sleep)
    assert r["deleted"] == [{"file": "detail/2026/11/23.1.detail.jsonl.zst", "rows": 1}]


def test_a_cut_file_is_refused(work, tmp_path):
    db, arch, _dest = work
    r = detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=_no_sleep)
    path = arch / r["exported"][1]["file"]
    cut = tmp_path / "cut.detail.jsonl.zst"
    cut.write_bytes(path.read_bytes()[: path.stat().st_size // 2])
    with pytest.raises(detail.DetailError):
        detail.read_file(cut)
    rows = detail.read_file(path)
    assert rows["header"]["format"] == detail.FORMAT and rows["rows"] == r["exported"][1]["rows"]


def test_the_study_says_which_days_were_rolled_off(work):
    db, arch, dest = work
    detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=_no_sleep)
    assert build_report(db, now_ms=NOW)["detail"]["complete"]
    ship(arch, dest)
    detail.roll(db, arch, keep_days=1, now_ms=NOW, sleep=_no_sleep)
    rep = build_report(db, now_ms=NOW)
    assert rep["detail"]["rolled_off_days"] == ["2026-11-22", "2026-11-23", "2026-11-24"]
    assert not rep["detail"]["complete"] and rep["detail"]["files"]


# ------------------------------------------------------------------------------ the size guard
def _sample(store, i):
    return store.insert("obs_samples", {"window_id": 1, "ts_ms": i, "cost": 1.0, "payout": 1.1, "profit": 0.1})


def test_the_limit_drops_tier_by_tier_each_under_a_gap_and_ends_when_space_is_back(tmp_path):
    path = tmp_path / "observe.db"
    store = ObservationStore(path)
    sid = store.start_session(apab_version="t", settings={}, started_ms=1)
    base = store.used_bytes()
    store.close()
    store = ObservationStore(path, max_db_bytes=base + 200_000)
    store.gap_session_id = sid
    i = 0
    while store.drop_tier == 0:  # a page at a time
        for _ in range(40):
            _sample(store, i)
            i += 1
        store.flush()
    assert store.drop_tier == 1  # over the limit, under 3 % above it: telemetry, ladders, marks only
    assert store.insert("obs_ladders", {"window_id": 1, "ts_ms": 1, "ladder": []}) is None
    assert store.insert("obs_controller", {"ts_ms": 1, "action": "level"}) is None
    n1 = store.query("SELECT count(*) FROM obs_samples")[0][0]
    while store.drop_tier == 1:  # samples still written
        for _ in range(40):
            _sample(store, i)
            i += 1
        store.flush()
    assert store.drop_tier == 2
    n2 = store.query("SELECT count(*) FROM obs_samples")[0][0]
    for k in range(100):
        _sample(store, 10**7 + k)
    store.flush()
    assert store.query("SELECT count(*) FROM obs_samples")[0][0] == n2 > n1
    store.flush()
    gaps = store.query("SELECT kind, start_ms, end_ms, detail, session_id FROM obs_gaps ORDER BY id")
    assert [g["kind"] for g in gaps] == [LIMIT_GAP_KIND, LIMIT_GAP_KIND]
    assert json.loads(gaps[0]["detail"])["tables"] == sorted(DROP_TIERS[0][1])
    assert json.loads(gaps[1]["detail"])["tables"] == ["obs_samples"] and gaps[0]["session_id"] == sid
    assert all(g["end_ms"] is None for g in gaps)
    c = store.counters()
    assert c["dropped_ladders"] == 1 and c["dropped_telemetry"] == 1 and c["dropped_samples"] == 100
    assert c["db_drop_tier"] == 2
    # space is back (the roll-off deleted rows): both tiers end, their gaps close
    store.query("DELETE FROM obs_samples")
    store.query("PRAGMA wal_checkpoint(TRUNCATE)")
    store.flush()
    assert store.drop_tier == 0
    store.flush()  # the gaps' ends (buffered by the check after the previous flush)
    gaps = store.query("SELECT end_ms FROM obs_gaps ORDER BY id")
    assert all(g["end_ms"] is not None for g in gaps)
    store.insert("obs_ladders", {"window_id": 1, "ts_ms": 2, "ladder": []})
    store.flush()
    assert store.query("SELECT count(*) FROM obs_ladders")[0][0] == 1
    store.close()


def test_a_stop_while_dropping_closes_the_gap(tmp_path):
    path = tmp_path / "observe.db"
    store = ObservationStore(path)
    base = store.used_bytes()
    store.close()
    store = ObservationStore(path, max_db_bytes=base + 30_000)
    for i in range(1500):
        _sample(store, i)
    store.flush()
    assert store.over_limit
    store.close()
    conn = sqlite3.connect(path)
    rows = conn.execute("SELECT kind, end_ms FROM obs_gaps").fetchall()
    assert rows and all(k == LIMIT_GAP_KIND and e is not None for k, e in rows)


def test_a_detail_gap_is_not_observation_time_lost(tmp_path):
    path = tmp_path / "observe.db"
    store = ObservationStore(path)
    sid = store.start_session(apab_version="t", settings={}, started_ms=0)
    store.insert("obs_gaps", {"session_id": sid, "kind": LIMIT_GAP_KIND, "start_ms": 0, "end_ms": 3_600_000,
                              "detail": {"tables": ["obs_samples"]}})
    store.end_session(sid, ended_ms=7_200_000, reason="t", counters={})
    store.close()
    rep = build_report(path, now_ms=7_200_000)
    assert rep["coverage"]["clean_h"] == pytest.approx(2.0)
    assert rep["detail"]["dropped_h"] == pytest.approx(1.0) and not rep["detail"]["complete"]


def test_schema_12_file_migrates_to_13(tmp_path):
    path = tmp_path / "observe.db"
    ObservationStore(path).close()
    conn = sqlite3.connect(path)
    conn.execute("DROP TABLE obs_detail_days")
    conn.execute("UPDATE obs_meta SET value = '12' WHERE key = 'schema_version'")
    conn.commit()
    conn.close()
    with pytest.raises(RuntimeError, match=f"not {SCHEMA_VERSION}"):
        ObservationStore(path, migrate=False)
    ObservationStore(path).close()
    conn = sqlite3.connect(path)
    assert conn.execute("SELECT value FROM obs_meta WHERE key = 'schema_version'").fetchone()[0] == str(SCHEMA_VERSION)
    assert conn.execute("SELECT count(*) FROM obs_detail_days").fetchone()[0] == 0
    conn.close()



# ------------------------------------------------------------------------------ the doctor
class _Obs:
    max_db_gb = 5.0
    db_detail_keep_days = 2.0


def test_doctor_projects_never_with_the_roll_off_and_fails_while_detail_is_dropped():
    from apab.observe.doctor import check_observe_db

    held = {"held_from_day": "2999-01-01", "rolled_off_days": ["2026-11-01"], "waiting_ship": [], "waiting_ship_bytes": 0}
    (c,) = check_observe_db(3 * 10**9, _Obs(), 0.0, "measured", used_bytes=2 * 10**9, detail=held)
    assert c.level == "OK" and "never" in c.detail and c.data["db_gb"] == 2.0 and c.data["file_gb"] == 3.0
    (c,) = check_observe_db(3 * 10**9, _Obs(), 0.0, "measured", used_bytes=2 * 10**9, detail=held,
                            status={"storage": {"observe_db_drop_tier": 1}})
    assert c.level == "FAIL" and "NOT WRITTEN" in c.detail
    late = dict(held, held_from_day="2000-01-01")
    (c,) = check_observe_db(3 * 10**9, _Obs(), 0.0, "measured", used_bytes=2 * 10**9, detail=late)
    assert c.level == "WARN" and "lags" in c.detail
