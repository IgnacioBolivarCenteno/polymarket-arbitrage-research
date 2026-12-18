"""The archive's disk guard wired into ObserveRuntime: checked from the tick in a worker thread,
every action recorded (log line, gap), errors retried at the next check, its state in the
status, and the observation never stopped by it. Offline fakes."""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from types import SimpleNamespace

from test_observe_runtime import build, no_trading, stop, wait_for  # noqa: F401 - fixture

from apab.observe.archive import GB
from apab.observe.archive_guard import Action, ArchiveGuard

T = 1_700_000_000_000


class FakeGuard:
    """Returns the scripted actions (or raises the scripted error) check by check, then nothing."""

    def __init__(self, script):
        self.script = list(script)
        self.threads: list[int] = []
        self.calls: list[int] = []

    def check(self, now_ms):
        self.threads.append(threading.get_ident())
        self.calls.append(now_ms)
        item = self.script.pop(0) if self.script else []
        if isinstance(item, BaseException):
            raise item
        return item

    def state(self):
        return {"paused": False, "pause_reason": None, "last_check_ms": None, "free_bytes": None,
                "freed_bytes": 0, "lost_bytes": 0, "last_actions": []}


def archiving(tmp_path, guard_factory, **kw):
    box = build(tmp_path, observe={"archive": True, "archive_dir": str(tmp_path / "arch")}, **kw)
    box.rt._archive_guard_factory = guard_factory
    box.rt.archive_guard_interval_s = 0.0  # every tick
    return box


async def test_every_guard_action_is_logged_and_recorded_as_a_gap_off_the_loop(tmp_path, no_trading,  # noqa: F811
                                                                                caplog):
    prunes = [Action("prune_old", T, ("2023/11/10/01.jsonl.zst",), 10, T - 9000, T - 8000, "old"),
              Action("prune_shipped", T, ("a", "b"), 20, None, None, "low"),
              Action("drop_unshipped", T + 1, ("c",), 30, T - 5000, T - 4000, "lower")]
    guard = FakeGuard([prunes, [Action("pause", T + 2, reason="low on space")], [],
                       [Action("resume", T + 3, reason="room again")]])
    seen = {}

    def factory(root, observe, **kw):
        seen.update(kw, root=root)
        return guard

    box = archiving(tmp_path, factory)
    rt = box.rt
    caplog.set_level(logging.WARNING, logger="apab.monitor")
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: len(guard.calls) >= 5, task)
    n = len(box.observer.observed)
    rt._mark_dirty({"nr-big"})
    await wait_for(lambda: len(box.observer.observed) > n, task)  # the guard never stops observing
    await stop(box, task)
    assert seen["writer"] is rt.archive and seen["root"] == tmp_path / "arch"
    assert threading.get_ident() not in guard.threads  # file I/O off the event loop
    gaps = sorted((g for g in box.store.gaps.values() if g["kind"] != "startup"),  # (the fake feed's books never arrive)
                  key=lambda g: (g["kind"], g["start_ms"]))
    assert [(g["kind"], g["start_ms"], g["end_ms"]) for g in gaps] == [
        ("archive_paused", T + 2, T + 3),
        ("archive_pruned", T - 9000, T - 8000),
        ("archive_pruned", T - 5000, T - 4000),
        ("archive_pruned", T, T),  # no record range: the action's time
    ]
    paused = gaps[0]["detail"]
    assert paused["reason"] == "low on space" and paused["resume_reason"] == "room again"
    assert "open_at_end" not in paused
    drop = next(g for g in gaps if g["start_ms"] == T - 5000)["detail"]
    assert drop["action"] == "drop_unshipped" and drop["shipped"] is False and drop["bytes"] == 30
    lines = [json.loads(r.getMessage().split("archive guard: ", 1)[1]) for r in caplog.records
             if "archive guard: {" in r.getMessage()]
    assert [d["action"] for d in lines] == ["prune_old", "prune_shipped", "drop_unshipped", "pause", "resume"]
    assert lines[3] == {"action": "pause", "at_ms": T + 2, "reason": "low on space"}
    assert box.store.sessions[1]["reason"] == "stopped"


async def test_a_guard_error_is_logged_and_retried_at_the_next_check(tmp_path, no_trading):  # noqa: F811
    guard = FakeGuard([RuntimeError("disk gone"), [Action("pause", T, reason="low")]])
    box = archiving(tmp_path, lambda root, observe, **kw: guard)
    rt = box.rt
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: "archive_paused" in rt._gaps, task)
    assert rt.errors["archive guard check"] == 1 and not task.done()
    assert rt.status()["archive_guard"]["errors"] == 1
    await stop(box, task)
    (gap,) = [g for g in box.store.gaps.values() if g["kind"] != "startup"]
    assert gap["kind"] == "archive_paused" and gap["detail"]["open_at_end"] is True


async def test_a_real_guard_pauses_and_resumes_the_archive_and_reports_its_state(tmp_path, no_trading):  # noqa: F811
    free = [1 * GB]  # below observe.archive_min_free_gb (5)

    def factory(root, observe, **kw):
        return ArchiveGuard.from_settings(root, observe, disk_usage=lambda p: SimpleNamespace(free=free[0]), **kw)

    box = archiving(tmp_path, factory)
    rt = box.rt
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: "archive_paused" in rt._gaps, task)
    assert rt.archive.max_bytes is None and rt.archive.min_free_bytes is None  # the guard owns the limits
    s = rt.status()
    assert s["archive_state"] == "paused" and "archive=paused" in rt.status_line()
    g = s["archive_guard"]
    assert g["paused"] is True and g["free_gb"] == 1.0 and g["last_action"] == "pause"
    assert g["last_action_ms"] is not None and g["last_check_ms"] >= g["last_action_ms"] and g["errors"] == 0
    n = len(box.observer.observed)
    rt._mark_dirty({"nr-big"})
    await wait_for(lambda: len(box.observer.observed) > n, task)  # observing goes on while paused
    free[0] = 100 * GB
    await wait_for(lambda: "archive_paused" not in rt._gaps, task)
    s = rt.status()
    assert s["archive_state"] == "on" and s["archive_guard"]["paused"] is False
    assert s["archive_guard"]["last_action"] == "resume" and s["archive_guard"]["free_gb"] == 100.0
    await stop(box, task)
    (gap,) = [g for g in box.store.gaps.values() if g["kind"] == "archive_paused"]
    assert gap["end_ms"] is not None and "observe.archive_min_free_gb" in gap["detail"]["reason"]
    assert not any(g["kind"] == "archive_stopped" for g in box.store.gaps.values())


def test_the_guard_runs_about_every_interval_from_the_tick(tmp_path):
    clock = [1000.0]
    guard = FakeGuard([])
    box = build(tmp_path, observe={"archive": True, "archive_dir": str(tmp_path / "arch")},
                clock=lambda: clock[0], wall_ms=lambda: T + int(clock[0] * 1000))
    rt = box.rt
    rt._archive_guard_factory = lambda root, observe, **kw: guard
    assert rt.status()["archive_guard"] is None  # before the session: no guard yet
    rt._open_session()
    try:
        for step in (0.0, 30.0, 29.0, 1.5, 59.0, 1.0):  # outside the loop: checked at once
            clock[0] += step
            rt.tick()
        assert guard.calls == [T + 1_000_000, T + 1_060_500, T + 1_120_500]
    finally:
        rt._close_session("stopped")
    assert rt.archive_guard is None


def test_without_archiving_there_is_no_guard(tmp_path):
    box = build(tmp_path)
    box.rt.tick()
    assert box.rt.archive_guard is None and box.rt.status()["archive_guard"] is None
