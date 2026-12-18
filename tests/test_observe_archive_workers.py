"""The raw-feed archive with worker processes (``observe.workers`` >= 2), offline units: each worker's
own files (names, index, scope state, scope records), ONE archive for every reader (index overlay,
time-merged records tagged with their worker, totals in ``archive status``), what a crash leaves
(sealed by the coordinator's check), an open worker file never sealed, shipped or pruned, the
coordinator's guard pausing every worker and its gaps. The real processes: test_observe_archive_workers_live.py."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from apab.observe.archive import (
    GB,
    INDEX_NAME,
    SCOPE_STATE_NAME,
    ArchiveWriter,
    closed_files,
    file_in_use,
    iter_records,
    list_files,
    merge_worker_scopes,
    read_index,
    seal_unclosed,
    stats,
    verify,
    worker_index_name,
)
from apab.observe.archive_guard import Budget
from apab.observe.archive_ship import prune, ship, status
from apab.observe.archive_workers import CoordinatorArchive

H0 = int(datetime(2026, 11, 8, 17, tzinfo=UTC).timestamp() * 1000)
DAY_MS = 86_400_000


class Wall:
    def __init__(self, ms: int) -> None:
        self.ms = ms

    def __call__(self) -> int:
        return self.ms


def frame(tok: str, i: int) -> str:
    return json.dumps({"event_type": "price_change", "asset_id": tok, "i": i}, separators=(",", ":"))


def two_workers(root: Path, wall: Wall, n: int = 20) -> tuple[ArchiveWriter, ArchiveWriter]:
    """Two worker writers of one hour, interleaved in time, each with its own scope."""
    w0 = ArchiveWriter(root, wall_ms=wall, flush_interval_s=3600.0, worker=0)
    w1 = ArchiveWriter(root, wall_ms=wall, flush_interval_s=3600.0, worker=1)
    w0.set_scope({"a", "b"})
    w1.set_scope({"c"})
    for i in range(n):
        wall.ms += 10
        w0.add("ws", 0, frame("a", i))
        w0.add("ws", 0, frame("x", i))  # not in its scope: left out
        wall.ms += 10
        w1.add("ws", 0, frame("c", i))
    return w0, w1


def test_each_worker_writes_only_files_of_its_own(tmp_path):
    wall = Wall(H0 + 1_000)
    w0, w1 = two_workers(tmp_path, wall)
    assert w0.sync() and w1.sync()
    assert sorted(f.rel for f in list_files(tmp_path)) == ["2026/11/08/17.w0.jsonl.zst", "2026/11/08/17.w1.jsonl.zst"]
    assert [f.worker for f in list_files(tmp_path)] == [0, 1]
    assert w0.close() and w1.close()
    assert not (tmp_path / INDEX_NAME).exists()  # the shared index: never written by a worker
    assert not (tmp_path / SCOPE_STATE_NAME).exists()
    i0 = [json.loads(x) for x in (tmp_path / worker_index_name(0)).read_text().splitlines()]
    assert [(e["path"], e["worker"]) for e in i0] == [("2026/11/08/17.w0.jsonl.zst", 0)]
    assert json.loads((tmp_path / "scope.w1.json").read_text())["tokens"] == 1
    index = read_index(tmp_path)
    assert set(index) == {"2026/11/08/17.w0.jsonl.zst", "2026/11/08/17.w1.jsonl.zst"}
    # a restart of a worker within the hour: a new name, the old file is never touched again
    wall.ms += 1000
    w0b = ArchiveWriter(tmp_path, wall_ms=wall, flush_interval_s=3600.0, worker=0)
    w0b.add("ws", 0, frame("a", 99))
    assert w0b.close()
    assert "2026/11/08/17.w0.1.jsonl.zst" in read_index(tmp_path)
    assert verify(tmp_path, deep=True)["errors"] == []


def test_the_reader_merges_every_worker_in_time_and_tags_the_worker(tmp_path):
    wall = Wall(H0 + 1_000)
    w0, w1 = two_workers(tmp_path, wall)
    assert w0.close() and w1.close()
    recs = list(iter_records(tmp_path))
    ts = [r["t"] for r in recs]
    assert ts == sorted(ts)
    scopes = [r for r in recs if r["k"] == "scope"]
    assert {(r["w"], r["d"]["worker"], tuple(r["d"]["tokens"])) for r in scopes} == {(0, 0, ("a", "b")),
                                                                                    (1, 1, ("c",))}
    ws = [(r["w"], r["d"]["asset_id"], r["d"]["i"]) for r in recs if r["k"] == "ws"]
    assert sorted(ws) == sorted([(0, "a", i) for i in range(20)] + [(1, "c", i) for i in range(20)])
    raw = [r for r in iter_records(tmp_path, raw_frames=True) if r["k"] == "ws"]
    assert len(raw) == 40 and all(isinstance(r["d"], str) and "w" in r for r in raw)
    s = stats(tmp_path)
    assert s["files"] == 2 and s["unindexed"] == [] and s["kinds"]["ws"] == 40 and s["gaps"] == []


def test_files_of_one_process_read_as_before(tmp_path):
    wall = Wall(H0 + 1_000)
    w = ArchiveWriter(tmp_path, wall_ms=wall, flush_interval_s=3600.0)
    w.set_scope({"a"})
    w.add("ws", 0, frame("a", 1))
    assert w.close()
    (f,) = list_files(tmp_path)
    assert f.rel == "2026/11/08/17.jsonl.zst" and f.worker is None
    recs = list(iter_records(tmp_path))
    assert all("w" not in r for r in recs) and all("worker" not in r["d"] for r in recs if r["k"] == "scope")
    assert set(read_index(tmp_path)) == {f.rel} and (tmp_path / INDEX_NAME).exists()
    assert json.loads((tmp_path / SCOPE_STATE_NAME).read_text())["tokens"] == 1


def test_a_line_of_the_shared_index_wins_over_the_workers_own(tmp_path):
    wall = Wall(H0 + 1_000)
    w0, w1 = two_workers(tmp_path, wall)
    assert w0.close() and w1.close()
    rel = "2026/11/08/17.w0.jsonl.zst"
    with open(tmp_path / INDEX_NAME, "a") as fh:  # a tombstone, as pruning writes it
        fh.write(json.dumps({**read_index(tmp_path)[rel], "pruned_ms": 5}) + "\n")
    assert read_index(tmp_path)[rel]["pruned_ms"] == 5


def test_a_crashed_worker_file_is_sealed_and_verify_says_it_is_unfinished(tmp_path):
    wall = Wall(H0 + 1_000)
    w0, w1 = two_workers(tmp_path, wall)
    assert w0.sync() and w1.close()
    # worker 0 "dies": its descriptor closes (the lock goes with it), no end record, no index line
    f = w0._file
    os.close(f.fd)
    w0._file = None
    w0._accepting = False
    rel = "2026/11/08/17.w0.jsonl.zst"
    assert rel not in read_index(tmp_path)
    (e,) = seal_unclosed(tmp_path)
    assert e["path"] == rel and e["sealed"] is True and e["complete"] is False and e["records"] == 21
    v = verify(tmp_path)
    assert v["errors"] == [] and v["unfinished"] == [rel]
    assert [r["d"]["i"] for r in iter_records(tmp_path) if r["k"] == "ws" and r["w"] == 0] == list(range(20))


def test_an_open_worker_file_is_never_sealed_shipped_or_pruned_even_once_indexed(tmp_path):
    root, dest = tmp_path / "arch", tmp_path / "dest"
    dest.mkdir()
    wall = Wall(H0 - 10 * DAY_MS)
    w = ArchiveWriter(root, wall_ms=wall, flush_interval_s=3600.0, worker=1)
    w.add("ws", 0, frame("a", 1))
    assert w.sync()
    rel = w.current_file
    assert file_in_use(root / rel)
    assert seal_unclosed(root) == []
    # the moment between its index line and the release of its lock: indexed, still open
    with open(root / worker_index_name(1), "a") as fh:
        fh.write(json.dumps({"path": rel, "file_bytes": (root / rel).stat().st_size, "records": 1}) + "\n")
    assert closed_files(root) == []
    res = ship(root, str(dest), allow_same_drive=True)
    assert res.shipped == [] and not (dest / rel).exists()
    assert prune(root, 0, now_ms=H0 + DAY_MS, force_unshipped=True).deleted == []
    assert (root / rel).exists()
    assert w.close()
    assert [f.rel for f, _e in closed_files(root)] == [rel]
    res = ship(root, str(dest), allow_same_drive=True)
    assert [r["file"] for r in res.shipped] == [rel]


def test_seal_reads_a_workers_index_again_before_sealing(tmp_path, monkeypatch):
    """A worker that indexes its file and lets it go while a seal is under way: not sealed."""
    import apab.observe.archive as archive

    wall = Wall(H0 + 1_000)
    w = ArchiveWriter(tmp_path, wall_ms=wall, flush_interval_s=3600.0, worker=0)
    w.add("ws", 0, frame("a", 1))
    assert w.sync()
    real = archive.read_index

    def stale(root):  # the index as read before the worker finished
        return {}

    monkeypatch.setattr(archive, "read_index", stale)
    assert w.close()
    assert seal_unclosed(tmp_path) == []
    monkeypatch.setattr(archive, "read_index", real)
    assert "sealed" not in read_index(tmp_path)["2026/11/08/17.w0.jsonl.zst"]


def test_the_scope_state_of_the_workers_is_summed_by_the_coordinator(tmp_path):
    for i, n in ((0, 3), (1, 4), (3, 99)):  # worker 3: an earlier session with K = 4
        (tmp_path / f"scope.w{i}.json").write_text(json.dumps({"scope": "panel", "tokens": n, "since_ms": i,
                                                                 "changes": 1, "worker": i}))
    m = merge_worker_scopes(tmp_path, 2)
    assert m["scope"] == "panel" and m["tokens"] == 7 and m["workers"] == {"0": 3, "1": 4}
    assert json.loads((tmp_path / SCOPE_STATE_NAME).read_text())["tokens"] == 7
    assert merge_worker_scopes(tmp_path / "none", 2) is None


def test_the_write_rate_of_parallel_workers_is_the_total(tmp_path):
    wall = Wall(H0 + 1_000)
    ws = [ArchiveWriter(tmp_path, wall_ms=wall, flush_interval_s=0.0, worker=i) for i in range(3)]
    for _ in range(120):
        wall.ms += 1000
        for w in ws:
            w.add("ws", 0, json.dumps({"pad": os.urandom(64).hex()}))
    for w in ws:
        assert w.close()
    total = sum(f.path.stat().st_size for f in list_files(tmp_path))
    s = status(tmp_path, max_bytes=10 * GB, min_free_bytes=None, keep_days=3, now_ms=wall.ms + 5)
    assert s["write_rate_covered_s"] == pytest.approx(120.0, abs=2.0)  # not 3 x 120 s
    assert s["write_bytes_per_day"] == pytest.approx(total / (s["write_rate_covered_s"] * 1000) * DAY_MS, rel=0.01)
    assert s["unclosed"] == [] and s["files"] == 3


def _observe(**kw) -> SimpleNamespace:
    base = {"archive_max_gb": 100.0, "archive_min_free_gb": 5.0, "archive_keep_days": 3.0,
            "archive_resume_margin_gb": 2.0, "archive_drop_unshipped": False}
    return SimpleNamespace(**{**base, **kw})


def test_the_coordinators_guard_pauses_and_resumes_every_worker(tmp_path):
    free = {"bytes": 50 * GB}
    sent: list[tuple] = []
    gaps: list[list] = []

    def open_gap(kind, start_ms, detail):
        gaps.append([kind, start_ms, None, dict(detail)])
        return len(gaps) - 1

    def close_gap(gid, end_ms, detail):
        gaps[gid][2] = end_ms

    wall = Wall(H0 + 1_000)
    ca = CoordinatorArchive(tmp_path, _observe(), 2, send=sent.append, open_gap=open_gap, close_gap=close_gap,
                            wall_ms=wall, disk_usage=lambda p: SimpleNamespace(free=free["bytes"]))
    ca.record(ca.check(wall.ms))
    ca.deliver()
    assert sent == [] and ca.pause_reason is None
    free["bytes"] = 1 * GB
    wall.ms += 60_000
    actions = ca.check(wall.ms)
    assert sent == []  # sent from the loop, never from the guard's thread
    ca.deliver()
    ca.record(actions)
    assert [m[:2] for m in sent] == [("archive", "pause")] and "low on space" in sent[0][2]
    assert ca.pause_reason is not None and ca.guard.state()["paused"]
    assert [(g[0], g[2]) for g in gaps] == [("archive_paused", None)]
    free["bytes"] = 6 * GB  # above the floor but not above floor + margin: still paused (hysteresis)
    ca.record(ca.check(wall.ms + 60_000))
    ca.deliver()
    assert len(sent) == 1
    free["bytes"] = 8 * GB
    wall.ms += 120_000
    actions = ca.check(wall.ms)
    ca.deliver()
    ca.record(actions)
    assert [m[:2] for m in sent] == [("archive", "pause"), ("archive", "resume")]
    assert gaps[0][2] == wall.ms and ca.pause_reason is None


def test_a_worker_told_to_pause_records_it_as_the_one_process_does(tmp_path):
    """``ObserveRuntime.archive_command`` (what the worker's pipe thread calls): its writer pauses,
    its own archive_paused gap opens, and closes at the resume."""
    from apab.observe.runtime import ObserveRuntime

    wall = Wall(H0 + 1_000)
    w = ArchiveWriter(tmp_path, wall_ms=wall, flush_interval_s=3600.0, worker=0)
    w.add("ws", 0, frame("a", 1))
    opened, closed = [], []
    rt = SimpleNamespace(archive=w, archive_dir=tmp_path, _session_closed=False,
                         _open_gap=lambda kind, at, detail, track=False: opened.append((kind, at, detail)) or 7,
                         _close_gap=lambda kind, at, detail=None: closed.append((kind, at)))
    rt._record_guard_actions = lambda actions: ObserveRuntime._record_guard_actions(rt, actions)
    ObserveRuntime.archive_command(rt, "pause", "low on space: test", H0 + 2_000)
    ObserveRuntime.archive_command(rt, "pause", "again", H0 + 2_500)  # already paused: nothing more
    assert w.pause_reason == "low on space: test" and [o[0] for o in opened] == ["archive_paused"]
    w.add("ws", 0, frame("a", 2))
    assert w.paused_records == 1
    ObserveRuntime.archive_command(rt, "resume", "", H0 + 3_000)
    assert w.pause_reason is None and closed == [("archive_paused", H0 + 3_000)]
    assert w.close()
    ends = [r["d"]["reason"] for r in iter_records(tmp_path) if r["k"] == "end"]
    assert ends[0] == "paused: low on space: test"


def test_the_workers_open_files_count_in_the_guards_accounting_but_are_never_pruned(tmp_path):
    """The size limit is over the whole directory: a worker's open file counts, only closed
    shipped files are pruned."""
    sent: list[tuple] = []
    wall = Wall(H0 + 1_000)
    w = ArchiveWriter(tmp_path, wall_ms=wall, flush_interval_s=0.0, worker=0)
    for _ in range(50):
        wall.ms += 10
        w.add("ws", 0, json.dumps({"pad": os.urandom(512).hex()}))
    assert w.sync()
    size = sum(f.path.stat().st_size for f in list_files(tmp_path))
    ca = CoordinatorArchive(tmp_path, _observe(), 2, send=sent.append, open_gap=lambda *a: 1,
                            close_gap=lambda *a: None, wall_ms=wall,
                            disk_usage=lambda p: SimpleNamespace(free=100 * GB))
    ca.guard.budget = Budget(max_bytes=size / 2, min_free_bytes=None, keep_days=3.0, resume_margin_bytes=0.0)
    actions = ca.check(wall.ms)
    ca.deliver()
    assert [a.kind for a in actions] == ["pause"] and ca.guard.archive_bytes == size
    assert (tmp_path / w.current_file).exists()
    assert w.close()
