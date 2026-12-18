"""The raw-feed archive with worker processes for real: a coordinator and K = 2 workers (spawn) with
the offline fakes of ``observe_archive_fakes`` (a feed that copies its frames to the archive, each
frame naming one token, its process and a sequence number). A clean stretch (every panel token's
frames present exactly once, from its own worker, scope records right), the guard pausing everyone
(one archive_paused gap per process, nothing archived meanwhile, resumed), a worker killed (its
unfinished file sealed by the coordinator, verify passes and says which file is unfinished), and a
move of a relationship between workers (scope records on both sides, no frame twice, the silence
no longer than the restart)."""

from __future__ import annotations

import asyncio
import os
import signal
import sqlite3
import sys
import time
from collections import defaultdict
from pathlib import Path

import observe_worker_fakes as fakes
import pytest

from apab.observe.archive import archive_directory, iter_records, list_files, read_index, verify
from apab.observe.archive_guard import Budget
from apab.observe.workers import Coordinator
from apab.storage.db import Database

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")

PARTS = "observe_archive_fakes:parts"
TOKENS = {rid: {t for cid in fakes.EVENTS[eid] for t in fakes.MARKETS[cid]} for eid, rid in fakes.RIDS.items()}


def q(path: Path, sql: str, params=()) -> list[sqlite3.Row]:
    conn = sqlite3.connect(path, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


async def until(cond, task: asyncio.Task, timeout: float = 60.0, what: str = "") -> None:
    deadline = time.monotonic() + timeout
    while not cond():
        if task.done():
            task.result()
            raise AssertionError(f"the coordinator ended before: {what}")
        assert time.monotonic() < deadline, f"timed out: {what}"
        await asyncio.sleep(0.1)


def setup(tmp_path: Path):
    settings = fakes.make_settings(tmp_path, workers=2, archive=True, archive_scope="panel",
                                   panel_rates={"default": 1.0}, archive_min_free_gb=0.01,
                                   archive_resume_margin_gb=0.0)
    db = Database(settings.general.db_path)
    fakes.seed(db)
    co = Coordinator(settings, db, parts=PARTS, start_method="spawn", reload_interval_s=1000.0, check_s=0.1,
                     status_interval_s=0.2)
    return settings, db, co, Path(archive_directory(settings))


def frames(root: Path) -> list[dict]:
    return [r for r in iter_records(root) if r["k"] == "ws"]


def gaps(obs_db: Path, kind: str) -> list[sqlite3.Row]:
    if not obs_db.exists():
        return []
    return q(obs_db, "SELECT worker, start_ms, end_ms FROM obs_gaps WHERE kind = ? ORDER BY id", (kind,))


def test_k2_archive_clean_pause_everyone_and_a_worker_killed(tmp_path):
    settings, db, co, root = setup(tmp_path)
    obs_db = settings.data_path / "observe.db"
    marks: dict[str, int] = {}

    async def scenario() -> None:
        task = asyncio.create_task(co.run(None))
        await until(lambda: {(r.get("w"), r["d"]["asset_id"]) for r in frames(root)} >= {
            (co.assignment.get(rid), t) for rid, toks in TOKENS.items() for t in toks} and len(co.assignment) == 2,
            task, 60, "frames of every token from its own worker (flushed)")
        # --- the guard pauses everyone (no room), then resumes
        budget = co.archive.guard.budget
        co.archive.guard.budget = Budget(max_bytes=budget.max_bytes, min_free_bytes=1e18, keep_days=3.0,
                                         resume_margin_bytes=0.0)
        co.archive.request_check()
        await until(lambda: sorted((g["worker"] is None, g["worker"]) for g in gaps(obs_db, "archive_paused")) ==
                    [(False, 0), (False, 1), (True, None)], task, 30, "one archive_paused gap per process")
        marks["paused"] = min(g["start_ms"] for g in gaps(obs_db, "archive_paused"))
        await asyncio.sleep(1.5)  # frames meanwhile are not archived
        co.archive.guard.budget = budget
        co.archive.request_check()
        await until(lambda: all(g["end_ms"] is not None for g in gaps(obs_db, "archive_paused")), task, 30,
                    "every archive_paused gap closed")
        marks["resumed"] = max(g["end_ms"] for g in gaps(obs_db, "archive_paused"))
        n = len(frames(root))
        await until(lambda: len(frames(root)) > n + 20, task, 30, "archiving again after the resume")
        # --- worker 1 killed: its file is left unfinished, the coordinator seals it
        victim = co.workers[1]
        marks["victim_pid"] = victim.pid
        os.kill(victim.pid, signal.SIGKILL)
        await until(lambda: victim.restarts == 1, task, 30, "death seen")
        await until(lambda: any(e.get("sealed") for e in read_index(root).values()), task, 30,
                    "the dead worker's file sealed")
        await until(lambda: victim.alive() and victim.pid != marks["victim_pid"], task, 60, "restarted")
        n = sum(1 for r in frames(root) if r.get("w") == 1)
        await until(lambda: sum(1 for r in frames(root) if r.get("w") == 1) > n + 10, task, 30,
                    "the new worker 1 archives")
        co.stop()
        await asyncio.wait_for(task, 30)

    asyncio.run(scenario())
    db.close()
    assign = dict(co.assignment)
    files = list_files(root)
    assert {f.worker for f in files} == {0, 1} and all(f.worker is not None for f in files)
    index = read_index(root)
    assert set(index) == {f.rel for f in files}  # every file indexed (closed, or sealed)
    sealed = [rel for rel, e in index.items() if e.get("sealed")]
    assert len(sealed) == 1 and ".w1." in sealed[0]
    v = verify(root, deep=True)
    assert v["errors"] == [] and v["unfinished"] == sealed  # exactly what is cut: the killed worker's file
    recs = list(iter_records(root))
    ws = [r for r in recs if r["k"] == "ws"]
    keys = [(r["d"]["pid"], r["d"]["seq"]) for r in ws]
    assert len(keys) == len(set(keys))  # no frame twice
    for r in ws:  # each token archived by the worker it is assigned to (no move here)
        assert any(r["d"]["asset_id"] in TOKENS[rid] for rid, w in assign.items() if w == r["w"])
    by_pid: dict[int, list[dict]] = defaultdict(list)
    for r in ws:
        by_pid[r["d"]["pid"]].append(r)
    assert len(by_pid) == 3  # worker 0, worker 1, the new worker 1
    for pid, rs in by_pid.items():  # holes only where archiving was paused
        rs.sort(key=lambda r: r["d"]["seq"])
        for a, b in zip(rs, rs[1:], strict=False):
            if b["d"]["seq"] - a["d"]["seq"] > 4:
                assert a["t"] <= marks["resumed"] and b["t"] >= marks["paused"], (pid, a, b)
    # scope records: every file starts with its worker's full scope; its tokens are the worker's
    for f in files:
        if index[f.rel].get("first_ms") is None:  # killed before its first flush: no readable record at all
            assert f.rel in sealed and index[f.rel]["records"] == 0, index[f.rel]
            continue
        first = next(r for r in iter_records(root) if r.get("w") == f.worker and r["k"] == "scope"
                     and index[f.rel]["first_ms"] <= r["t"] <= index[f.rel]["last_ms"])
        assert first["d"]["full"] is True and first["d"]["worker"] == f.worker
        mine = set().union(*[TOKENS[rid] for rid, w in assign.items() if w == f.worker])
        assert set(first["d"]["tokens"]) == mine
    ends = [r["d"]["reason"] for r in recs if r["k"] == "end"]
    assert sum(1 for e in ends if e.startswith("paused:")) == 2  # each worker's file finished at the pause
    assert sum(1 for e in ends if e.startswith("session end")) == 2
    scope = (root / "scope.json").read_text()
    assert '"tokens": 8' in scope


def test_a_relationship_moving_between_workers_moves_its_archive(tmp_path):
    from apab.models import Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus

    settings, db, co, root = setup(tmp_path)
    marks: dict = {}

    async def scenario() -> None:
        task = asyncio.create_task(co.run(None))
        await until(lambda: len({r.get("w") for r in frames(root)}) == 2, task, 60, "both workers archive")
        marks["before"] = dict(co.assignment)
        db.save_relationship(Relationship(
            id="x-ab", kind=RelationshipKind.CROSS_EVENT, title="a1 implies b1",
            markets=[RelationshipMarket("p", "0xa1"), RelationshipMarket("q", "0xb1")], constraints=["p -> q"],
            status=RelationshipStatus.VERIFIED))
        marks["t_move"] = int(time.time() * 1000)
        await co._reload()
        assert co.moves == 1
        marks["keep"] = co.assignment["x-ab"]
        await until(lambda: {r["d"]["asset_id"] for r in frames(root) if r["t"] > marks["t_move"] + 1}
                    >= TOKENS["nr-a"] | TOKENS["nr-b"], task, 60, "every token archived again after the move")
        co.stop()
        await asyncio.wait_for(task, 30)

    asyncio.run(scenario())
    db.close()
    before, keep = marks["before"], marks["keep"]
    moved = next(rid for rid, w in before.items() if w != keep)
    left = before[moved]
    ws = [r for r in iter_records(root) if r["k"] == "ws"]
    keys = [(r["d"]["pid"], r["d"]["seq"]) for r in ws]
    assert len(keys) == len(set(keys))  # no frame twice
    for tok in TOKENS[moved]:
        rs = [r for r in ws if r["d"]["asset_id"] == tok]
        old = [r["t"] for r in rs if r["w"] == left]
        new = [r["t"] for r in rs if r["w"] == keep]
        assert old and new and max(old) < min(new)  # never archived by both at once
        assert min(new) - max(old) < 20_000  # silent only for the restart
    scopes = [r for r in iter_records(root) if r["k"] == "scope"]
    after = [r for r in scopes if r["t"] > marks["t_move"] and r["d"].get("full")]
    assert any(r["w"] == keep and TOKENS[moved] <= set(r["d"]["tokens"]) for r in after)  # entered keep's scope
    assert all(not (TOKENS[moved] & set(r["d"]["tokens"])) for r in after if r["w"] == left)  # left the other's
    ends = [(r["w"], r["t"]) for r in iter_records(root) if r["k"] == "end"]
    assert {w for w, t in ends if t >= marks["t_move"]} == {0, 1}  # both files finished at the move
    assert sum(1 for w, _t in ends if w == keep) == 2  # the move, then the end of the session
    assert verify(root, deep=True)["errors"] == []
