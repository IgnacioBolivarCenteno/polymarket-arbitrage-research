"""Worker processes for real (apab.observe.workers): a coordinator and 2 workers on a tiny universe
(two components), started with the "spawn" method (the macOS default) and the offline fakes of
``observe_worker_fakes``: rows of both workers in one session without an id clash, the aggregated
status, a worker killed (only its relationships lose coverage, it is restarted, the gap carries its
worker id), a clean stop; and the coordinator killed: the workers exit by themselves."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import observe_worker_fakes as fakes
import pytest

from apab.observe.status import read_json
from apab.observe.store import SCHEMA_VERSION
from apab.observe.workers import Coordinator, worker_settings, worker_status_path
from apab.storage.db import Database

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")

PARTS = "observe_worker_fakes:parts"


def q(path: Path, sql: str, params=()) -> list[sqlite3.Row]:
    conn = sqlite3.connect(path, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def seeded(tmp_path: Path, **observe):
    settings = fakes.make_settings(tmp_path, **{"workers": 2, **observe})
    db = Database(settings.general.db_path)
    fakes.seed(db)
    return settings, db


def pid_gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    # a zombie (exited, not reaped yet) counts as gone
    try:
        with open(f"/proc/{pid}/stat") as fh:
            return fh.read().split()[2] == "Z"
    except OSError:
        return False


async def until(cond, task: asyncio.Task, timeout: float = 60.0, what: str = "") -> None:
    deadline = time.monotonic() + timeout
    while not cond():
        if task.done():
            task.result()
            raise AssertionError(f"the coordinator ended before: {what}")
        assert time.monotonic() < deadline, f"timed out: {what}"
        await asyncio.sleep(0.1)


def test_worker_settings_share_the_request_rate_and_stop_first(tmp_path):
    settings, db = seeded(tmp_path, workers=4)
    db.close()
    ws = worker_settings(settings, 4)
    assert ws.polymarket.max_requests_per_second == pytest.approx(settings.polymarket.max_requests_per_second / 4)
    assert ws.observe.stop_timeout_s < settings.observe.stop_timeout_s


def test_archive_is_accepted_with_workers(tmp_path):
    # (refused until the archive of worker processes existed: tests/test_observe_archive_workers*.py)
    assert fakes.make_settings(tmp_path, workers=2, archive=True).observe.archive


def test_coordinator_two_workers_kill_one_and_stop(tmp_path):
    settings, db = seeded(tmp_path)
    obs_db = settings.data_path / "observe.db"
    status_path = settings.data_path / "observe" / "status.json"
    co = Coordinator(settings, db, parts=PARTS, start_method="spawn", reload_interval_s=1000.0, check_s=0.1,
                     status_interval_s=0.2)

    async def scenario() -> None:
        task = asyncio.create_task(co.run(None))

        def coverage_open() -> dict[str, int]:
            if not obs_db.exists():
                return {}
            rows = q(obs_db, "SELECT relationship_id, worker FROM obs_coverage WHERE end_ms IS NULL")
            return {r["relationship_id"]: r["worker"] for r in rows}

        await until(lambda: set(coverage_open()) == {"nr-a", "nr-b"}, task, what="both relationships covered")
        await until(lambda: (read_json(status_path) or {}).get("feed", {}).get("tokens_subscribed") == 8, task,
                    what="aggregated status")
        await until(lambda: q(obs_db, "SELECT COUNT(DISTINCT worker) AS n FROM obs_windows")[0]["n"] == 2, task,
                    what="windows of both workers")
        # --- one session, both workers, ids of each writer's own class (no clash possible)
        sid = co.session_id
        assign = {r["relationship_id"]: r["worker"] for r in
                  q(obs_db, "SELECT relationship_id, worker FROM obs_assignment WHERE until_ms IS NULL")}
        assert sorted(assign) == ["nr-a", "nr-b"] and sorted(assign.values()) == [0, 1]
        assert coverage_open() == assign
        for table in ("obs_windows", "obs_coverage", "obs_gaps"):
            rows = q(obs_db, f"SELECT id, session_id, worker FROM {table} WHERE worker IS NOT NULL")
            assert rows and {r["session_id"] for r in rows} == {sid}
            assert {r["worker"] for r in rows} == {0, 1}, table
            assert all(r["id"] % 3 == r["worker"] + 1 for r in rows), table  # stride K + 1, worker i: slot i + 1
        coordinator_gaps = q(obs_db, "SELECT id, kind FROM obs_gaps WHERE worker IS NULL")
        assert [g["kind"] for g in coordinator_gaps] == ["startup"] and coordinator_gaps[0]["id"] % 3 == 0
        assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_sessions")[0]["n"] == 1
        st = read_json(status_path)
        assert st["process"]["role"] == "coordinator" and st["process"]["pid"] == os.getpid()
        assert st["universe"]["relationships_tracked"] == 2 and st["feed"]["stats"]["connections"] == 2
        assert [w["index"] for w in st["workers"]] == [0, 1] and all(w["alive"] for w in st["workers"])
        assert all(isinstance(w["rss_mb"], float) for w in st["workers"])  # Linux: /proc
        assert set(st["jobs"]) >= {"coordinator", "w0:feed", "w1:evaluate"}
        from apab.observe.status import assess, render

        screen = render(st, assess(st, now_ms=co._wall_ms()), None, status_path)
        assert screen[0].startswith("observer: HEALTHY") and any(x.startswith("workers: 2,") for x in screen)
        # --- kill worker 1: only its relationship loses coverage; restarted; the gap carries its id
        victim = co.workers[1]
        rid_victim = next(r for r, w in assign.items() if w == 1)
        rid_other = next(r for r, w in assign.items() if w == 0)
        old_pid = victim.pid
        other_cov = q(obs_db, "SELECT id FROM obs_coverage WHERE relationship_id = ? AND end_ms IS NULL",
                      (rid_other,))[0]["id"]
        os.kill(old_pid, signal.SIGKILL)
        await until(lambda: victim.restarts == 1, task, what="death seen")
        killed = q(obs_db, "SELECT * FROM obs_coverage WHERE relationship_id = ? ORDER BY id", (rid_victim,))[0]
        assert killed["end_reason"] == "crash" and killed["worker"] == 1
        assert killed["end_ms"] <= (killed["last_alive_ms"] or killed["start_ms"])  # never past its last sign of life
        still = q(obs_db, "SELECT end_ms FROM obs_coverage WHERE id = ?", (other_cov,))[0]
        assert still["end_ms"] is None  # the other worker's relationship is still covered
        gaps = q(obs_db, "SELECT kind, worker, start_ms, end_ms FROM obs_gaps WHERE kind = 'worker_down'")
        assert [(g["kind"], g["worker"]) for g in gaps] == [("worker_down", 1)]
        assert gaps[0]["start_ms"] <= killed["end_ms"]  # no time between its coverage's end and its gap
        assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_windows WHERE worker = 1 AND closed_ms IS NULL")[0]["n"] == 0
        await until(lambda: victim.alive() and victim.pid != old_pid, task, what="restarted")
        await until(lambda: rid_victim in coverage_open(), task, what="covered again after the restart")
        await until(lambda: q(obs_db, "SELECT end_ms FROM obs_gaps WHERE kind = 'worker_down'")[0]["end_ms"]
                    is not None, task, what="worker_down gap closed")
        assert coverage_open()[rid_victim] == 1
        assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_coverage WHERE relationship_id = ? AND end_ms IS NULL",
                 (rid_other,))[0]["n"] == 1
        pids = [w.pid for w in co.workers]
        # --- clean stop
        co.stop()
        await asyncio.wait_for(task, 30)
        for pid in pids:
            assert pid_gone(pid)

    asyncio.run(scenario())
    db.close()
    s = q(obs_db, "SELECT ended_ms, end_reason, counters FROM obs_sessions")[0]
    assert s["ended_ms"] is not None and s["end_reason"] == "stopped"
    assert json.loads(s["counters"])["workers"]["1"]["restarts"] == 1
    assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_coverage WHERE end_ms IS NULL")[0]["n"] == 0
    assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_windows WHERE closed_ms IS NULL")[0]["n"] == 0
    assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_assignment WHERE until_ms IS NULL")[0]["n"] == 0
    ends = {r["end_reason"] for r in q(obs_db, "SELECT end_reason FROM obs_coverage")}
    assert ends == {"crash", "session_end"}
    assert q(obs_db, "SELECT value FROM obs_meta WHERE key = 'schema_version'")[0]["value"] == str(SCHEMA_VERSION)
    final = read_json(status_path)
    assert final["state"] == "stopped"
    for i in (0, 1):
        assert read_json(worker_status_path(settings.general.data_dir, i))["state"] == "stopped"


COORDINATOR_SCRIPT = """
import asyncio, sys
sys.path[:0] = {paths!r}
import observe_worker_fakes as fakes
from pathlib import Path
from apab.observe.workers import Coordinator
from apab.storage.db import Database
settings = fakes.make_settings(Path({tmp!r}), workers=2)
db = Database(settings.general.db_path)
fakes.seed(db)
co = Coordinator(settings, db, parts="observe_worker_fakes:parts", start_method="spawn", reload_interval_s=1000.0,
                 check_s=0.1, status_interval_s=0.2)
asyncio.run(co.run(None))
"""


def test_workers_exit_when_the_coordinator_is_killed(tmp_path):
    here = Path(__file__).resolve().parent
    paths = [str(here.parent / "src"), str(here)]
    proc = subprocess.Popen([sys.executable, "-c", COORDINATOR_SCRIPT.format(paths=paths, tmp=str(tmp_path))],
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    status = tmp_path / "data" / "observe" / "status.json"
    try:
        deadline = time.monotonic() + 60
        pids: list[int] = []
        while time.monotonic() < deadline:
            st = read_json(status) or {}
            pids = [w.get("pid") for w in st.get("workers") or [] if w.get("alive")]
            obs_db = tmp_path / "data" / "observe.db"
            try:
                covered = obs_db.exists() and q(obs_db, "SELECT COUNT(*) AS n FROM obs_coverage")[0]["n"] == 2
            except sqlite3.OperationalError:  # the file exists before the coordinator has created its tables
                covered = False
            if len(pids) == 2 and all(isinstance(p, int) for p in pids) and covered:
                break
            assert proc.poll() is None, proc.stderr.read().decode()[-3000:]
            time.sleep(0.1)
        assert len(pids) == 2, "the workers did not start"
        proc.send_signal(signal.SIGKILL)  # no stop, no cleanup: the coordinator just disappears
        proc.wait(10)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and not all(pid_gone(p) for p in pids):
            time.sleep(0.1)
        assert all(pid_gone(p) for p in pids), f"orphan workers: {pids}"
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.stderr.close()
    # what they recorded is closed (they stopped cleanly on their own: "session_end")
    obs_db = tmp_path / "data" / "observe.db"
    rows = q(obs_db, "SELECT worker, end_ms, end_reason FROM obs_coverage")
    assert len(rows) == 2 and all(r["end_ms"] is not None and r["end_reason"] == "session_end" for r in rows)
    assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_windows WHERE closed_ms IS NULL")[0]["n"] == 0


def test_a_join_moves_the_smaller_component_by_restarting_both_workers(tmp_path):
    """A new relationship links the two components (in different workers): the joined component
    stays where most of its load was, the other part moves; both workers are restarted (their
    windows and coverage end "worker_restart"), never two processes on one relationship."""
    from apab.models import Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus

    settings, db = seeded(tmp_path)
    obs_db = settings.data_path / "observe.db"
    co = Coordinator(settings, db, parts=PARTS, start_method="spawn", reload_interval_s=1000.0, check_s=0.1,
                     status_interval_s=0.2)

    def open_cov() -> list[tuple[str, int]]:
        if not obs_db.exists():
            return []
        return sorted((r["relationship_id"], r["worker"]) for r in
                      q(obs_db, "SELECT relationship_id, worker FROM obs_coverage WHERE end_ms IS NULL"))

    async def scenario() -> None:
        task = asyncio.create_task(co.run(None))
        await until(lambda: len(open_cov()) == 2, task, what="both covered")
        before = dict(co.assignment)
        db.save_relationship(Relationship(
            id="x-ab", kind=RelationshipKind.CROSS_EVENT, title="a1 implies b1",
            markets=[RelationshipMarket("p", "0xa1"), RelationshipMarket("q", "0xb1")], constraints=["p -> q"],
            status=RelationshipStatus.VERIFIED))
        await co._reload()  # what the periodic reload does
        assert co.moves == 1
        assert len(set(co.assignment.values())) == 1  # one component now: one worker
        keep = co.assignment["x-ab"]
        moved = [r for r, w in before.items() if w != keep]
        assert len(moved) == 1
        hist = q(obs_db, "SELECT relationship_id, worker, until_ms, end_reason, reason FROM obs_assignment ORDER BY id")
        assert [(h["relationship_id"], h["end_reason"]) for h in hist if h["until_ms"] is not None] == [(moved[0],
                                                                                                         "moved")]
        assert {(h["relationship_id"], h["worker"], h["reason"]) for h in hist if h["until_ms"] is None} == {
            ("nr-a", keep, "start" if before["nr-a"] == keep else "moved"),
            ("nr-b", keep, "start" if before["nr-b"] == keep else "moved"), ("x-ab", keep, "new")}
        ended = q(obs_db, "SELECT DISTINCT end_reason FROM obs_coverage WHERE end_ms IS NOT NULL")
        assert {r["end_reason"] for r in ended} == {"worker_restart"}
        await until(lambda: {r for r, _w in open_cov()} >= {"nr-a", "nr-b"} and {w for _r, w in open_cov()} == {keep},
                    task, what="covered again, all by one worker")
        assert len(open_cov()) == len({r for r, _w in open_cov()})  # one open interval per relationship
        # never two open intervals of one relationship, never overlapping intervals
        for rid in ("nr-a", "nr-b"):
            ivs = q(obs_db, "SELECT start_ms, end_ms FROM obs_coverage WHERE relationship_id = ? ORDER BY start_ms",
                    (rid,))
            for a, b in zip(ivs, ivs[1:], strict=False):
                assert a["end_ms"] is not None and a["end_ms"] <= b["start_ms"]
        co.stop()
        await asyncio.wait_for(task, 30)

    asyncio.run(scenario())
    db.close()


def test_lock_waits_with_four_writers(tmp_path):
    """Four worker processes write one observe.db (2,000 sample rows/s each, a flush per second
    staggered by worker index, coverage checkpoints) while the coordinator writes too: the waits
    for the write lock are measured (printed; run with -s to see them) and stay far below the
    busy timeout; the event loops are never held by them (the flushes run in threads)."""
    import multiprocessing

    from apab.observe.store import ObservationStore

    path = tmp_path / "observe.db"
    co = ObservationStore(path, id_slot=0, id_stride=5)  # the coordinator migrates first
    ctx = multiprocessing.get_context("spawn")
    queue = ctx.Queue()
    procs = [ctx.Process(target=fakes.writer, args=(str(path), i, 4, 8.0, 2000, queue)) for i in range(4)]
    for p in procs:
        p.start()
    t_end = time.monotonic() + 8.0
    while time.monotonic() < t_end:  # the coordinator's own small writes (gaps), as it flushes each check
        co.insert("obs_gaps", {"session_id": 1, "kind": "x", "start_ms": 1})
        co.flush()
        time.sleep(0.5)
    results = [queue.get(timeout=120) for _ in procs]
    for p in procs:
        p.join(60)
        assert p.exitcode == 0
    co.close()
    results.sort(key=lambda r: r["worker"])
    print("\nlock waits, 4 writers:", json.dumps(results, indent=1))
    for r in results:
        assert r["flush_errors"] == 0 and r["rows_written"] >= 8 * 2000 * 0.8
        assert r["lock_wait_ms_max"] < 2000.0  # generous: the busy timeout is 60 s
        assert r["loop_lag_ms_max"] < 1000.0  # the loop is never held for a lock (CI noise allowed)
    ids = q(path, "SELECT id FROM obs_windows")
    assert len(ids) == 800 and all(r["id"] % 5 != 0 for r in ids)
