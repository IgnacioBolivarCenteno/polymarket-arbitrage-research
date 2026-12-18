"""The raw-feed archive's disk guard: the pure policy as a table of cases (rolling window, pruning
shipped files under pressure, pause with hysteresis, the opt-in loss of unshipped files), the
guard applied to a real writer (pause finishes the file, resume starts a new one with a full
meta), and the writer's pause / resume. Offline: temp dirs, fake disk usage."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from apab.config import ObserveSettings
from apab.observe.archive import (
    DAY_MS,
    GB,
    HOUR_MS,
    ArchiveWriter,
    build_meta,
    iter_records,
    list_files,
    read_index,
)
from apab.observe.archive_guard import Action, ArchiveGuard, Budget, GuardFile, budget_from_settings, decide
from apab.observe.archive_ship import GUARD_STATE_NAME, ship, status

H0 = int(datetime(2026, 11, 8, 17, tzinfo=UTC).timestamp() * 1000)
NOW = H0 + 10 * DAY_MS


def gf(name: str, days_ago: float, size_gb: float, shipped: bool) -> GuardFile:
    hour = NOW - int(days_ago * DAY_MS)
    hour -= hour % HOUR_MS
    return GuardFile(name, hour, int(size_gb * GB), shipped)


B = Budget(max_bytes=20 * GB, min_free_bytes=5 * GB, keep_days=3, resume_margin_bytes=2 * GB)
FILES = [gf("old-s", 5, 1, True), gf("old-u", 4, 1, False), gf("mid-s", 2, 1, True), gf("mid-s2", 1.5, 1, True),
         gf("new-u", 0.5, 1, False)]


def summary(actions: list[Action]) -> list[tuple[str, tuple[str, ...]]]:
    return [(a.kind, a.files) for a in actions]


@pytest.mark.parametrize(("case", "free_gb", "size_gb", "paused", "budget", "files", "want"), [
    ("plenty of room: only the rolling window", 50, 5, False, B, FILES, [("prune_old", ("old-s",))]),
    ("old but unshipped files are kept", 50, 5, False, B, [gf("old-u", 9, 1, False)], []),
    ("low: shipped files inside keep-days go, oldest first, up to the resume threshold", 3.5, 5, False, B, FILES,
     [("prune_old", ("old-s",)), ("prune_shipped", ("mid-s", "mid-s2"))]),
    ("low with nothing shipped: pause", 4, 5, False, B, [gf("u", 1, 1, False)], [("pause", ())]),
    ("still low after pruning: prune and pause", 1, 5, False, B, FILES,
     [("prune_old", ("old-s",)), ("prune_shipped", ("mid-s", "mid-s2")), ("pause", ())]),
    ("hysteresis: paused, above the floor but below floor + margin: stay paused", 6, 5, True, B, [], []),
    ("hysteresis: not paused, inside the margin: nothing", 6, 5, False, B, [], []),
    ("paused and inside the margin: shipped files go to reach the resume threshold", 6, 5, True, B,
     [gf("s", 1, 1.5, True)], [("prune_shipped", ("s",)), ("resume", ())]),
    ("paused, room again: resume", 7.5, 5, True, B, [], [("resume", ())]),
    ("over archive_max_gb: prune shipped", 50, 20.5, False, B, [gf("a", 1, 1, True), gf("b", 0.9, 1, True),
                                                               gf("c", 0.8, 1, True), gf("d", 0.1, 1, False)],
     [("prune_shipped", ("a", "b", "c"))]),
    ("free space unknown: only the size limit", None, 21, False, B, [gf("u", 1, 1, False)], [("pause", ())]),
    ("drop_unshipped: oldest unshipped go instead of pausing", 1.5, 5, False,
     Budget(20 * GB, 5 * GB, 3, 2 * GB, drop_unshipped=True), FILES,
     [("prune_old", ("old-s",)), ("prune_shipped", ("mid-s", "mid-s2")), ("drop_unshipped", ("old-u", "new-u"))]),
    ("drop_unshipped takes only what is needed", 4.5, 5, False,
     Budget(20 * GB, 5 * GB, 3, 2 * GB, drop_unshipped=True),
     [gf("u1", 2, 2, False), gf("u2", 1, 1, False), gf("u3", 0.5, 1, False)],
     [("drop_unshipped", ("u1", "u2"))]),
    ("drop_unshipped but not enough files: drop all, then pause", 0.5, 5, False,
     Budget(20 * GB, 5 * GB, 3, 2 * GB, drop_unshipped=True), [gf("u", 1, 1, False)],
     [("drop_unshipped", ("u",)), ("pause", ())]),
    ("drop_unshipped is never used inside the hysteresis band", 6, 5, True,
     Budget(20 * GB, 5 * GB, 3, 2 * GB, drop_unshipped=True), [gf("u", 1, 1, False)], []),
])
def test_guard_policy(case, free_gb, size_gb, paused, budget, files, want):
    free = None if free_gb is None else free_gb * GB
    got = decide(now_ms=NOW, free_bytes=free, archive_bytes=size_gb * GB, files=files, budget=budget, paused=paused)
    assert summary(got) == want, case


def test_actions_carry_their_gap_kind_and_detail():
    (prune_old, pause) = decide(now_ms=NOW, free_bytes=1 * GB, archive_bytes=5 * GB, files=[gf("x", 5, 1, True)],
                                budget=B, paused=False)
    assert prune_old.gap == "archive_pruned" and pause.gap == "archive_paused"
    d = prune_old.detail()
    assert d["files"] == 1 and d["bytes"] == GB and d["shipped"] is True and "keep_days" in d["reason"]
    assert prune_old.first_ms == gf("x", 5, 1, True).hour_ms and "archive_min_free_gb" in pause.reason


def test_the_budget_comes_from_the_observe_settings():
    b = budget_from_settings(ObserveSettings(archive_max_gb=18, archive_min_free_gb=7, archive_keep_days=2,
                                             archive_resume_margin_gb=1.5, archive_drop_unshipped=True))
    assert b == Budget(18 * GB, 7 * GB, 2.0, 1.5 * GB, True)
    o = ObserveSettings()
    assert (o.archive_keep_days, o.archive_drop_unshipped, o.archive_ship_to) == (3.0, False, "")


class Wall:
    def __init__(self, ms: int) -> None:
        self.ms = ms

    def __call__(self) -> int:
        return self.ms


def meta():
    return build_meta(apab_version="9.9", settings={}, relationships={"r1": {"k": 2}}, markets={}, events={},
                      market_info={})


def test_writer_pause_finishes_the_file_and_resume_starts_one_with_a_full_meta(tmp_path):
    wall = Wall(H0 + 1_000)
    w = ArchiveWriter(tmp_path, wall_ms=wall, flush_interval_s=3600.0)
    w.meta(meta())
    w.add("ws", 0, '{"i":0}')
    assert w.sync()
    wall.ms += 1_000
    assert w.pause("disk full") and not w.active and not w.pause("again")
    w.add("ws", 0, '{"i":1}')  # refused
    assert w.sync()
    (first,) = list_files(tmp_path)
    assert first.rel in read_index(tmp_path) and w.current_file is None  # finished and indexed
    assert w.stats()["paused"] == "disk full" and w.paused_records == 1
    wall.ms += 1_000
    assert w.resume() and w.active and not w.resume()
    w.add("ws", 0, '{"i":2}')
    assert w.close()
    recs = list(iter_records(tmp_path))
    assert [r["k"] for r in recs] == ["meta", "ws", "end", "meta", "ws", "end"]
    assert recs[2]["d"] == {"reason": "paused: disk full"}
    assert recs[3]["d"]["why"] == "resume" and recs[3]["d"]["full"] is True and "r1" in recs[3]["d"]["universe"]
    assert [r["d"]["i"] for r in recs if r["k"] == "ws"] == [0, 2]
    assert len(read_index(tmp_path)) == 2


def test_the_guard_prunes_shipped_files_pauses_and_resumes_a_real_writer(tmp_path):
    root, dest = tmp_path / "arch", tmp_path / "share"
    dest.mkdir()
    wall = Wall(H0 - 5 * DAY_MS)
    w0 = ArchiveWriter(root, wall_ms=wall, flush_interval_s=3600.0)
    for _ in range(50):
        w0.add("ws", 0, '{"old":1}')
    assert w0.close()
    old = [f.rel for f in list_files(root)]
    assert ship(root, str(dest), allow_same_drive=True).exit_code == 0
    wall.ms = H0 + 1_000
    # started once the guard owns the limits (as the runtime does): a writer thread started first
    # could run its own first check under CPU load and stop for good on the old files
    w = ArchiveWriter(root, wall_ms=wall, flush_interval_s=3600.0, max_bytes=1.0, min_free_bytes=1.0,
                      check_interval_s=3600.0, start=False)
    free = [100 * GB]
    budget = Budget(max_bytes=None, min_free_bytes=5 * GB, keep_days=3, resume_margin_bytes=2 * GB)
    guard = ArchiveGuard(root, budget, writer=w, disk_usage=lambda p: SimpleNamespace(free=free[0]), wall_ms=wall)
    assert w.max_bytes is None and w.min_free_bytes is None  # the guard owns the limits: no stop for good
    w.start()
    w.add("ws", 0, '{"new":1}')
    assert w.sync()
    current = w.current_file
    acts = guard.check()
    assert [(a.kind, a.files) for a in acts] == [("prune_old", tuple(old))]  # the rolling window
    assert not (root / old[0]).exists() and (root / current).exists() and w.active
    free[0] = 3 * GB
    acts = guard.check()
    assert [a.kind for a in acts] == ["pause"] and not w.active and w.pause_reason
    assert w.sync() and w.current_file is None and current in read_index(root)
    state = json.loads((root / GUARD_STATE_NAME).read_text())
    assert state["paused"] is True and "archive_min_free_gb" in state["pause_reason"]
    s = status(root, max_bytes=None, min_free_bytes=5 * GB, keep_days=3)
    assert s["guard"]["paused"] is True
    free[0] = 6 * GB
    assert guard.check() == [] and not w.active  # hysteresis
    free[0] = 8 * GB
    assert [a.kind for a in guard.check()] == ["resume"] and w.active
    w.add("ws", 0, '{"new":2}')
    assert w.close()
    assert len(list_files(root)) == 2 and w.stop_reason is None


def test_the_guard_drops_unshipped_files_only_when_allowed(tmp_path, caplog):
    root = tmp_path / "arch"
    wall = Wall(H0 - DAY_MS)
    w0 = ArchiveWriter(root, wall_ms=wall, flush_interval_s=3600.0)
    w0.add("ws", 0, '{"x":1}')
    assert w0.close()
    (rel,) = [f.rel for f in list_files(root)]
    low = {"disk_usage": lambda p: SimpleNamespace(free=1 * GB), "wall_ms": lambda: H0}
    keep = ArchiveGuard(root, Budget(None, 5 * GB, 3, GB), **low)
    assert [a.kind for a in keep.check()] == ["pause"] and (root / rel).exists() and keep.paused
    drop = ArchiveGuard(root, Budget(None, 5 * GB, 3, GB, drop_unshipped=True), **low)
    acts = drop.check()
    assert [(a.kind, a.files) for a in acts] == [("drop_unshipped", (rel,)), ("pause", ())]
    assert not (root / rel).exists() and drop.lost_bytes > 0 and "DELETED UNSHIPPED" in caplog.text
    assert read_index(root)[rel]["shipped"] is False
