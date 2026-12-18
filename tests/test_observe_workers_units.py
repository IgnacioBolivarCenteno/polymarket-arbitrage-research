"""Units of the worker-process split (no processes): observe.db shared by several writers (ids of
disjoint classes, the ``worker`` column, statements scoped to one worker, a dead worker's rows,
lock-wait counters, schema checks), the status aggregate and the macOS memory path, the restricted
universe of a worker, the verification sample made by the coordinator only, the replay digest and
the study's gaps."""

from __future__ import annotations

import ctypes
import json
import sqlite3
from types import SimpleNamespace

import observe_worker_fakes as fakes
import pytest

import apab.observe.status as status_mod
from apab.observe.analysis import _coverage, _reading, _sessions
from apab.observe.landscape import Landscape
from apab.observe.replay_bench import digest
from apab.observe.status import aggregate_workers, darwin_rss_bytes, memory_mb
from apab.observe.store import SCHEMA_VERSION, STAMPED_TABLES, ObservationStore
from apab.observe.universe import select_universe
from apab.observe.verify_requests import VerifyRequests
from apab.observe.workers import WorkerRole
from apab.storage.db import Database

HOUR = 3_600_000
T0 = 1_800_000_000_000


def window_row(rid="rel", opened=1000, **kw):
    row = {"session_id": 1, "relationship_id": rid, "kind": "negrisk_partition", "k": 3, "opened_ms": opened,
           "last_seen_ms": opened, "basket_sig": "A-N,B-N"}
    row.update(kw)
    return row


def q(path, sql, params=()):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


@pytest.fixture
def path(tmp_path):
    p = tmp_path / "observe.db"
    ObservationStore(p).close()  # migrated once (the coordinator's job)
    return p


def worker_store(path, i, k=2):
    return ObservationStore(path, worker=i, id_slot=i + 1, id_stride=k + 1, migrate=False)


# ------------------------------------------------------------------------------- observe.db, several writers


def test_ids_of_several_writers_never_clash_and_survive_restarts(path):
    a, b = worker_store(path, 0), worker_store(path, 1)
    ids_a = [a.insert("obs_windows", window_row(f"a{i}")) for i in range(5)]
    ids_b = [b.insert("obs_windows", window_row(f"b{i}")) for i in range(7)]
    a.flush()
    b.flush()
    assert all(i % 3 == 1 for i in ids_a) and all(i % 3 == 2 for i in ids_b)
    a.close()
    a2 = worker_store(path, 0)  # a restart: continues above everything, still in its own class
    more = [a2.insert("obs_windows", window_row(f"c{i}")) for i in range(3)]
    assert min(more) > max(ids_a + ids_b) and all(i % 3 == 1 for i in more)
    a2.flush()
    co = ObservationStore(path, id_slot=0, id_stride=3)
    sid = co.start_session(apab_version="t", settings={}, started_ms=1)
    assert sid % 3 == 0
    assert co.insert("obs_gaps", {"session_id": sid, "kind": "x", "start_ms": 1}) % 3 == 0
    co.flush()
    rows = q(path, "SELECT id FROM obs_windows")
    assert len(rows) == 15 == len({r["id"] for r in rows})
    for s in (a2, b, co):
        s.close()


def test_one_process_ids_are_unchanged(path):
    s = ObservationStore(path)
    assert [s.insert("obs_windows", window_row()) for _ in range(3)] == [1, 2, 3]
    assert s.worker is None and s.insert("obs_gaps", {"session_id": 1, "kind": "x", "start_ms": 1}) == 1
    s.flush()
    assert q(path, "SELECT worker FROM obs_gaps")[0]["worker"] is None
    s.close()


def test_a_worker_stamps_its_rows(path):
    w = worker_store(path, 1)
    gid = w.open_gap(1, "lag", 5, {})
    w.insert("obs_eval_timing", {"session_id": 1, "minute_ms": 0, "evaluations": 1})
    w.insert("obs_gaps", {"session_id": 1, "kind": "y", "start_ms": 1, "worker": 0})  # explicit: kept
    w.flush()
    assert {r["id"]: r["worker"] for r in q(path, "SELECT id, worker FROM obs_gaps")}[gid] == 1
    assert sorted(r["worker"] for r in q(path, "SELECT worker FROM obs_gaps")) == [0, 1]
    assert q(path, "SELECT worker FROM obs_eval_timing")[0]["worker"] == 1
    assert {"obs_gaps", "obs_eval_timing", "obs_controller", "obs_sweep", "obs_coverage", "obs_windows",
            "obs_universe"} == STAMPED_TABLES
    w.close()


def test_statements_on_what_is_left_open_act_on_the_own_worker_only(path):
    a, b = worker_store(path, 0), worker_store(path, 1)
    for s, rid in ((a, "ra"), (b, "rb")):
        s.insert("obs_coverage", {"session_id": 1, "relationship_id": rid, "start_ms": 100})
        s.insert("obs_windows", window_row(rid))
        s.record_universe(1, [{"relationship_id": rid, "kind": "k", "stratum": "top", "k": 2}], 100)
        s.flush()
    a.checkpoint_coverage(1, 500)
    cov = {r["relationship_id"]: r["last_alive_ms"] for r in q(path, "SELECT * FROM obs_coverage")}
    assert cov == {"ra": 500, "rb": None}  # a dead worker's interval never looks alive by another's checkpoint
    assert a.close_open_windows("restart") == 1
    assert {r["relationship_id"]: r["closed_ms"] for r in q(path, "SELECT * FROM obs_windows")} == {"ra": 1000,
                                                                                                    "rb": None}
    a.close_universe(1, 900)
    a.flush()
    assert {r["relationship_id"]: r["valid_to_ms"] for r in q(path, "SELECT * FROM obs_universe")} == {"ra": 900,
                                                                                                      "rb": None}
    assert a.close_crashed_coverage() == 0  # a worker never closes the others' coverage
    a.close()
    b.close()


def test_the_coordinator_closes_what_a_dead_worker_left_open(path):
    b = worker_store(path, 1)
    b.insert("obs_coverage", {"session_id": 1, "relationship_id": "rb", "start_ms": 100})
    wid = b.insert("obs_windows", window_row("rb", opened=150, last_seen_ms=180))
    b.insert("obs_window_suspensions", {"window_id": wid, "start_ms": 170, "outcome": "open"})
    b.open_gap(1, "lag", 160, {})
    b.record_universe(1, [{"relationship_id": "rb", "kind": "k", "stratum": "top", "k": 2}], 100)
    b.flush()
    b.checkpoint_coverage(1, 200)
    other = worker_store(path, 0)
    other.insert("obs_coverage", {"session_id": 1, "relationship_id": "ra", "start_ms": 100})
    other.flush()
    co = ObservationStore(path, id_slot=0, id_stride=3)
    out = co.close_worker_leftovers(1, 1, 250)  # b was killed: nothing of it was closed by itself
    assert out == {"coverage": 1, "windows": 1, "gaps": 1, "universe": 1, "coverage_end_min_ms": 200}
    cov = {r["relationship_id"]: (r["end_ms"], r["end_reason"]) for r in q(path, "SELECT * FROM obs_coverage")}
    assert cov == {"rb": (200, "crash"), "ra": (None, None)}  # its last checkpoint, not the detection time
    w = q(path, "SELECT closed_ms, close_reason FROM obs_windows")[0]
    assert (w["closed_ms"], w["close_reason"]) == (180, "restart")
    assert q(path, "SELECT outcome FROM obs_window_suspensions")[0]["outcome"] == "lost"
    assert q(path, "SELECT end_ms FROM obs_gaps")[0]["end_ms"] == 250
    assert q(path, "SELECT valid_to_ms FROM obs_universe")[0]["valid_to_ms"] == 250
    for s in (b, other, co):
        s.close()


def test_a_worker_never_writes_the_sessions_universe_counts(path):
    co = ObservationStore(path, id_slot=0, id_stride=3)
    sid = co.start_session(apab_version="t", settings={}, started_ms=1)
    rows = [{"relationship_id": f"r{i}", "kind": "k", "stratum": "top", "k": 2} for i in range(3)]
    co.record_universe(sid, [], 10, extra={"workers": 2}, count_rows=rows)
    co.flush()
    w = worker_store(path, 0)
    w.record_universe(sid, rows[:1], 20)
    w.flush()
    counts = json.loads(q(path, "SELECT universe FROM obs_sessions")[0]["universe"])
    assert counts["relationships"] == 3 and counts["workers"] == 2
    assert [r["relationship_id"] for r in q(path, "SELECT * FROM obs_universe")] == ["r0"]
    co.close()
    w.close()


def test_without_migrate_the_schema_must_be_current(tmp_path, path):
    with pytest.raises(sqlite3.Error):
        ObservationStore(tmp_path / "new.db", migrate=False)  # nothing there
    conn = sqlite3.connect(path)
    conn.execute("UPDATE obs_meta SET value = ? WHERE key = 'schema_version'", (str(SCHEMA_VERSION - 1),))
    conn.commit()
    conn.close()
    with pytest.raises(RuntimeError, match="migrated"):
        worker_store(path, 0)
    with pytest.raises(ValueError):
        ObservationStore(path, id_slot=3, id_stride=3)


def test_lock_wait_counters(path):
    s = worker_store(path, 0)
    s.insert("obs_windows", window_row())
    s.flush()
    c = s.counters()
    assert c["transactions"] == 1 and c["lock_wait_ms_max"] >= 0.0 and c["lock_waits_over_100ms"] == 0
    assert c["lock_hold_ms_max"] >= 0.0 and c["lock_holds_over_100ms"] == 0
    s.close()


def test_how_long_this_process_holds_the_write_lock_is_counted_and_a_long_hold_logged(path, caplog):
    """The lock waits (up to hundreds of ms) say nothing of WHO held the lock: each process
    counts its own holds (BEGIN IMMEDIATE to COMMIT), and logs one of a second or more."""
    import time as _time

    from apab.observe import store as store_mod

    s = worker_store(path, 0)
    s._begin(s.conn)
    _time.sleep(0.12)
    s._commit(s.conn, "test")
    c = s.counters()
    assert c["lock_hold_ms_max"] >= 100.0 and c["lock_holds_over_100ms"] == 1
    caplog.set_level("WARNING", logger=store_mod.log.name)
    assert not [r for r in caplog.records if getattr(r, "event", None) == "db_lock_held"]
    s._begin(s.conn)
    s._held_at -= store_mod.LOCK_WAIT_LOG_S + 0.1
    s._commit(s.conn, "coverage checkpoint")
    (rec,) = [r for r in caplog.records if getattr(r, "event", None) == "db_lock_held"]
    assert rec.what == "coverage checkpoint" and rec.held_ms >= 1000.0
    s.close()


def test_assignment_rows_and_reads(path):
    co = ObservationStore(path, id_slot=0, id_stride=3)
    co.record_assignment(7, 100, [{"relationship_id": "a", "worker": 0, "stratum": "sample", "reason": "start"},
                                  {"relationship_id": "b", "worker": 1, "stratum": "top", "reason": "start"}], {})
    co.flush()
    assert co.read_assignment(7) == {"a": (0, "sample"), "b": (1, "top")}
    co.record_assignment(7, 200, [{"relationship_id": "a", "worker": 1, "reason": "moved"}], {"a": "moved", "b": "left"})
    co.flush()
    assert co.read_assignment(7, 1) == {"a": (1, None)} and co.read_assignment(7, 0) == {}
    hist = [(r["relationship_id"], r["worker"], r["since_ms"], r["until_ms"], r["end_reason"]) for r in
            q(path, "SELECT * FROM obs_assignment ORDER BY id")]
    assert hist == [("a", 0, 100, 200, "moved"), ("b", 1, 100, 200, "left"), ("a", 1, 200, None, None)]
    role = WorkerRole(index=1, count=2, session_id=7, status_path=path, settings=fakes.make_settings(path.parent))
    role.refresh(co)
    assert role.owns("a") and not role.owns("zzz")  # a relationship nobody follows: worker 0's
    co.close()


# ------------------------------------------------------------------------------- restore only what it owns


def test_the_landscape_continues_only_its_own_rows(path):
    s = ObservationStore(path)
    for rid in ("a", "b"):
        s.insert("obs_landscape", {"relationship_id": rid, "hour_ms": HOUR, "evaluations": 3})
    s.flush()
    s.owns = lambda rid: rid == "a"
    ls = Landscape(s)
    ls._load_base()
    assert {k[0] for k in ls._base} == {"a"}
    s.close()


# ------------------------------------------------------------------------------- status


def test_aggregate_of_worker_status_files():
    def doc(i, tracked, open_now, lag, level, gaps_open=None):
        return {"state": "running", "process": {"pid": 100 + i, "heartbeat_ms": T0 - 1000, "rss_mb": 300.0 + i,
                                                "uptime_s": 5.0},
                "feed": {"tokens_subscribed": 10 * tracked, "tokens_usable": 9 * tracked,
                         "stats": {"connections": 2, "connected": 2, "frames": 100, "lag_ms": lag,
                                   "loop_delay": {"p95": lag / 2}, "shards": [{"index": 0, "lag_ms": lag}]}},
                "universe": {"relationships_tracked": tracked, "tokens_tracked": 10 * tracked, "markets": tracked,
                             "relationships_in_panel": 1},
                "windows": {"open_now": open_now, "profit_now_usd": 0.5, "opened_today_utc": 2,
                            "opened_this_process": 3, "opened_since_ms": T0 - i},
                "top": [{"id": f"w{i}", "window_open": True, "profit": float(i)},
                        {"id": f"g{i}", "window_open": False, "gap": 0.01 * i}],
                "gaps": {"open": gaps_open or {}, "counts": {"lag": 1}, "lag_p95_ms": lag},
                "controller": {"level": level, "signals": {"lag_ms": lag}},
                "jobs": {"feed": {"state": "running"}}}

    docs = {0: doc(0, 5, 1, 10.0, "ok"), 1: doc(1, 7, 2, 40.0, "overloaded",
                                                {"lag": {"since_ms": T0 - 5000, "detail": {"x": 1}}}),
            2: None}
    meta = {i: {"pid": 100 + i, "alive": i < 2} for i in range(3)}
    agg = aggregate_workers(docs, meta, now_ms=T0, universe={"relationships_total": 24})
    assert agg["feed"]["tokens_subscribed"] == 120 and agg["feed"]["tokens_usable"] == 108
    st = agg["feed"]["stats"]
    assert st["connections"] == 4 and st["frames"] == 200 and st["lag_ms"] == 40.0 and st["loop_delay"]["p95"] == 20.0
    assert [s["worker"] for s in st["shards"]] == [0, 1]
    assert agg["universe"]["relationships_tracked"] == 12 and agg["universe"]["share_tracked"] == 0.5
    assert agg["windows"]["open_now"] == 3 and agg["windows"]["opened_since_ms"] == T0
    assert [r["id"] for r in agg["top"]] == ["w1", "w0", "g0", "g1"]
    assert agg["gaps"]["open"]["lag"]["workers"] == [1] and agg["gaps"]["counts"] == {"lag": 2}
    assert agg["gaps"]["lag_p95_ms"] == 40.0
    assert agg["controller"]["level"] == "overloaded" and agg["controller"]["levels"] == {0: "ok", 1: "overloaded"}
    assert set(agg["jobs"]) == {"w0:feed", "w1:feed"}
    assert [w["index"] for w in agg["workers"]] == [0, 1, 2] and agg["workers"][2]["rss_mb"] is None
    assert agg["workers"][1]["heartbeat_age_s"] == 1.0
    assert agg["rss_mb_workers"] == 601.0 and agg["rss_mb_max_worker"] == 301.0


def test_memory_on_linux_reads_proc():
    m = memory_mb()
    assert isinstance(m["rss_mb"], float) and m["rss_mb"] > 0


class _FakeLibproc:
    def __init__(self, rc=0, size=123_000_000, boom=False):
        self.rc, self.size, self.boom = rc, size, boom
        self.calls: list[tuple[int, int]] = []

    def proc_pid_rusage(self, pid, flavor, buf):
        if self.boom:
            raise OSError("no libproc")
        self.calls.append((pid, flavor))
        info = buf._obj  # ctypes.byref(...) -> the structure
        info.ri_resident_size = self.size
        return self.rc


def test_macos_memory_path_and_its_failures(monkeypatch):
    lib = _FakeLibproc()
    assert darwin_rss_bytes(42, lib=lib) == 123_000_000 and lib.calls == [(42, 2)]
    assert darwin_rss_bytes(42, lib=_FakeLibproc(rc=-1)) is None
    assert darwin_rss_bytes(42, lib=_FakeLibproc(boom=True)) is None
    assert darwin_rss_bytes(42, lib=_FakeLibproc(size=0)) is None
    # memory_mb on "macOS": /proc missing -> libproc; libproc failing -> None, never raises
    real_open = open

    def no_proc(path, *a, **kw):
        if str(path).startswith("/proc/"):
            raise OSError("no /proc")
        return real_open(path, *a, **kw)

    monkeypatch.setattr("builtins.open", no_proc)
    monkeypatch.setattr(status_mod.sys, "platform", "darwin")
    monkeypatch.setattr(status_mod, "_libproc", lambda: _FakeLibproc(size=250_000_000))
    assert memory_mb()["rss_mb"] == 250.0

    def broken():
        raise OSError("dlopen failed")

    monkeypatch.setattr(status_mod, "_libproc", broken)
    assert memory_mb()["rss_mb"] is None


def test_the_rusage_structure_matches_the_header_offset():
    """ri_resident_size is the 7th uint64 after the 16-byte uuid (<sys/resource.h>): offset 64."""
    captured = {}

    class Lib:
        def proc_pid_rusage(self, pid, flavor, buf):
            captured["offset"] = type(buf._obj).ri_resident_size.offset
            captured["size"] = ctypes.sizeof(buf._obj)
            return -1

    darwin_rss_bytes(1, lib=Lib())
    assert captured == {"offset": 64, "size": 16 + 18 * 8}


# ------------------------------------------------------------------------------- universe and verification


def test_a_workers_universe_is_restricted_with_the_coordinators_strata(tmp_path):
    settings = fakes.make_settings(tmp_path)
    db = Database(settings.general.db_path)
    fakes.seed(db)
    full = select_universe(db, settings, T0)
    assert sorted(e.relationship.id for e in full.entries) == ["nr-a", "nr-b"]
    mine = select_universe(db, settings, T0, restrict={"nr-b": "sample"})
    assert [(e.relationship.id, e.stratum) for e in mine.entries] == [("nr-b", "sample")]
    assert set(mine.markets) == {"0xb1", "0xb2"}
    db.close()


def test_req_ids_of_a_worker_and_no_sample_there(path):
    settings = fakes.make_settings(path.parent)
    store = worker_store(path, 1, k=3)  # slot 2, stride 4
    v = VerifyRequests(settings, store, session_id=1)
    v.sample_enabled = False
    rel = SimpleNamespace(id="r1", kind="implies", markets=[SimpleNamespace(alias="a", condition_id="c")],
                          constraints=["a"], source="llm:4of4")
    entry = SimpleNamespace(relationship=rel, provenance="llm_4of4", panel=True, panel_key="k1",
                            panel_stratum="pair|llm_4of4|10k+", pi=1.0, stratum="sample")
    assert v.on_universe([entry], 10) == 0  # the coordinator draws the sample, not a worker
    v.set_definitions({"r1": SimpleNamespace(rel=rel)})
    v.on_window_open("r1", 5, -0.01, 10.0, 20)
    v.on_near("r1", SimpleNamespace(value=-0.01, size=1.0), 30)
    store.flush()
    ids = [r["req_id"] for r in q(path, "SELECT req_id FROM obs_verify_requests")]
    assert len(ids) == 2 and all(i % 4 == 2 for i in ids)
    store.close()


# ------------------------------------------------------------------------------- readers


def test_the_digest_ignores_the_worker_column_only_while_it_is_all_null(tmp_path):
    p = tmp_path / "observe.db"
    s = ObservationStore(p)
    s.insert("obs_gaps", {"session_id": 1, "kind": "x", "start_ms": T0})
    s.flush()
    s.close()
    d1, _ = digest(p, T0)
    conn = sqlite3.connect(p)  # the same rows without the schema-11 column: the same digest
    conn.execute("CREATE TABLE g2 AS SELECT id, session_id, kind, start_ms, end_ms, detail FROM obs_gaps")
    conn.execute("DROP TABLE obs_gaps")
    conn.execute("ALTER TABLE g2 RENAME TO obs_gaps")
    conn.commit()
    d0, _ = digest(p, T0)
    assert d0 == d1
    conn.execute("ALTER TABLE obs_gaps ADD COLUMN worker INTEGER")
    conn.execute("UPDATE obs_gaps SET worker = 1")
    conn.commit()
    conn.close()
    d2, _ = digest(p, T0)
    assert d2 != d1


def test_a_workers_gap_is_not_time_lost_for_everything(tmp_path):
    p = tmp_path / "observe.db"
    s = ObservationStore(p, id_slot=0, id_stride=3)
    sid = s.start_session(apab_version="t", settings={}, started_ms=T0)
    s.end_session(sid, ended_ms=T0 + 10 * HOUR, reason="stopped", counters={})
    s.insert("obs_gaps", {"session_id": sid, "kind": "feed_down", "start_ms": T0 + HOUR, "end_ms": T0 + 3 * HOUR,
                          "worker": 1, "detail": {}})
    s.insert("obs_gaps", {"session_id": sid, "kind": "sleep", "start_ms": T0 + 5 * HOUR, "end_ms": T0 + 6 * HOUR,
                          "detail": {}})
    s.flush()
    s.close()
    with _reading(p) as r:
        sessions = _sessions(r)
        cov = _coverage(r, sessions, T0, T0 + 10 * HOUR)
    kinds = {k["kind"]: k for k in cov["gaps"]}
    assert kinds["feed_down"]["worker_gaps"] == 1 and kinds["feed_down"]["hours"] == 0.0
    assert kinds["feed_down"]["worker_hours"] == pytest.approx(2.0)
    assert kinds["sleep"]["hours"] == pytest.approx(1.0)
    assert cov["clean_h"] == pytest.approx(9.0)  # only the global gap (sleep) is time lost for everything
