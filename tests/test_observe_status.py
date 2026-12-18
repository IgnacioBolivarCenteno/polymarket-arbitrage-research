"""The status file of `apab observe` (status.json): schema, atomic write, broken providers, the
sections, the final status of a clean stop, the stop deadline, and `apab observe status`."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace

import pytest
from test_observe_runtime import _close_dbs, build, cli_env, no_trading, wait_for  # noqa: F401 - fixtures
from typer.testing import CliRunner

import apab.cli as cli
from apab.observe import status as status_mod
from apab.observe.status import (
    SCHEMA,
    StatusPublisher,
    assess,
    clean,
    git_commit,
    read_json,
    render,
    top_section,
    write_json_atomic,
)

SECTIONS = {"process", "feed", "universe", "windows", "top", "jobs", "storage", "gaps", "controller", "discovery"}


def test_atomic_write_replaces_the_file_and_leaves_no_temp_file(tmp_path):
    path = tmp_path / "observe" / "status.json"
    write_json_atomic(path, {"a": 1})
    write_json_atomic(path, {"a": 2})
    assert read_json(path) == {"a": 2}
    assert [p.name for p in path.parent.iterdir()] == ["status.json"]
    with pytest.raises(ValueError):  # not serialisable as strict JSON: the old file stays whole
        write_json_atomic(path, {"a": float("nan")})
    assert read_json(path) == {"a": 2}
    assert [p.name for p in path.parent.iterdir()] == ["status.json"]


def test_clean_makes_values_strict_json():
    @dataclass
    class D:
        x: float

    assert clean({"a": float("inf"), "b": (1, 2), "c": {3}, "d": D(float("nan")), 4: object}) == {
        "a": None, "b": [1, 2], "c": [3], "d": {"x": None}, "4": repr(object)}


def test_a_broken_provider_gives_an_error_section_and_the_file_is_still_written(tmp_path):
    from apab.runtime.core import RuntimeCore

    class Rt(RuntimeCore):
        pass

    from apab.config import GeneralSettings, Settings

    rt = Rt(Settings(general=GeneralSettings(data_dir=str(tmp_path), db_path=str(tmp_path / "x.db"))), None,
            gamma=None, clob=None)
    pub = StatusPublisher(rt, tmp_path / "status.json", every_s=5, wall_ms=lambda: 1_000)
    rt.register_status("process", lambda: {"pid": os.getpid()})
    rt.register_status("good", lambda: {"n": 1})
    rt.register_status("bad", lambda: 1 / 0)
    rt.register_status("bad_thread", lambda: [][1], thread=True)
    assert pub.write_now()
    doc = read_json(tmp_path / "status.json")
    assert doc["schema"] == SCHEMA and doc["state"] == "starting" and doc["written_ms"] == 1_000
    assert doc["process"] == {"pid": os.getpid(), "heartbeat_ms": 1_000}
    assert doc["good"] == {"n": 1}
    assert doc["bad"] == {"error": "ZeroDivisionError: division by zero"}
    assert doc["bad_thread"]["error"].startswith("IndexError")


def test_a_late_periodic_write_never_overwrites_the_final_status(tmp_path):
    rt = SimpleNamespace(collect_status=lambda thread=False: {}, jobs={})
    pub = StatusPublisher(rt, tmp_path / "s.json", every_s=5, wall_ms=lambda: 1)
    running = pub.snapshot()
    pub.write_now("stopped")
    pub._complete_and_write(running)  # the periodic write still in its thread
    assert read_json(tmp_path / "s.json")["state"] == "stopped"


def test_assess_stale_alive_and_exit_codes():
    now = 1_000_000
    doc = {"state": "running", "process": {"pid": 42, "heartbeat_ms": now - 4_000, "status_every_s": 5}}
    assert assess(doc, now_ms=now, alive=lambda pid: True) == {
        "stale": False, "alive": True, "healthy": True, "heartbeat_age_s": 4.0, "exit_code": 0}
    old = {**doc, "process": {**doc["process"], "heartbeat_ms": now - 16_000}}  # older than 3 intervals
    assert assess(old, now_ms=now, alive=lambda pid: True)["stale"] is True
    assert assess(old, now_ms=now, alive=lambda pid: True)["exit_code"] == 1
    dead = assess(doc, now_ms=now, alive=lambda pid: False)
    assert dead["alive"] is False and dead["exit_code"] == 1
    stopped = assess({**doc, "state": "stopped"}, now_ms=now, alive=lambda pid: True)
    assert stopped["exit_code"] == 1
    assert assess(None, now_ms=now)["exit_code"] == 2
    lines = render(doc, assess(doc, now_ms=now, alive=lambda pid: True), None, Path("s.json"))
    assert lines[0].startswith("observer: HEALTHY") and "supervisor: none" in lines[-1]
    assert len(lines) < 40


def test_pid_alive():
    assert status_mod.pid_alive(os.getpid())
    p = subprocess.Popen([sys.executable, "-c", "pass"])
    p.wait()
    assert not status_mod.pid_alive(p.pid)
    assert not status_mod.pid_alive(None) and not status_mod.pid_alive(True)


def test_git_commit_reads_a_worktree_checkout(tmp_path):
    common = tmp_path / "repo" / ".git"
    wt_git = common / "worktrees" / "w"
    wt_git.mkdir(parents=True)
    (wt_git / "HEAD").write_text("ref: refs/heads/obs/x\n")
    (wt_git / "commondir").write_text("../..\n")
    (common / "packed-refs").write_text("# pack-refs\nabc123 refs/heads/obs/x\n")
    src = tmp_path / "wt" / "src"
    src.mkdir(parents=True)
    (tmp_path / "wt" / ".git").write_text(f"gitdir: {wt_git}\n")
    assert git_commit(src / "x.py") == "abc123"
    (common / "refs" / "heads" / "obs").mkdir(parents=True)
    (common / "refs" / "heads" / "obs" / "x").write_text("def456\n")
    assert git_commit(src / "x.py") == "def456"
    assert git_commit(Path("/")) is None


@dataclass
class W:
    opened_ms: int
    last: tuple


@dataclass
class G:
    value: float
    size: float


def test_top_ranks_open_windows_by_profit_then_the_smallest_gaps():
    ev = lambda title: SimpleNamespace(rel=SimpleNamespace(kind="negrisk_partition", title=title))  # noqa: E731
    obs = SimpleNamespace(
        _windows={"w1": W(9_000, (90.0, 100.0, 10.0, 0.1, 5.0)), "w2": W(5_000, (50.0, 80.0, 30.0, 0.6, 5.0))},
        _latest={"w1": (G(-0.1, 5), 9_900), "a": (G(0.02, 7.0), 9_000), "b": (G(0.01, 3.0), 9_500),
                 "c": (G(float("inf"), 0.0), 9_500)})
    rt = SimpleNamespace(observer=obs, _wall_ms=lambda: 10_000, evaluators={r: ev(r.upper()) for r in ["w1", "w2", "a", "b", "c"]})
    rows = top_section(rt, n=20)
    assert [r["id"] for r in rows] == ["w2", "w1", "b", "a"]  # "c" (no basket) is left out
    assert rows[0] == {"id": "w2", "kind": "negrisk_partition", "label": "W2", "gap": None, "window_open": True,
                       "profit": 30.0, "size": 50.0, "age_s": 5.0}
    assert rows[1]["gap"] == -0.1
    assert rows[2] == {"id": "b", "kind": "negrisk_partition", "label": "B", "gap": 0.01, "window_open": False,
                       "profit": None, "size": 3.0, "age_s": 0.5, "why_no_window": "not_profitable"}
    assert [r["id"] for r in top_section(rt, n=3)] == ["w2", "w1", "b"]
    assert top_section(SimpleNamespace(observer=None)) == []


def test_windows_opened_in_the_last_hour_and_day():
    t = {"ms": 0}
    pub = StatusPublisher(SimpleNamespace(), Path("x"), every_s=5, wall_ms=lambda: t["ms"])
    assert pub.opened_since(3, 1_000)["opened_last_hour"] == 3  # younger than an hour: since the start
    t_hour = status_mod.HOUR_MS
    assert pub.opened_since(10, t_hour + 2_000)["opened_last_hour"] == 7  # 10 - the 3 seen an hour ago
    assert pub.opened_since(10, t_hour + 2_000)["opened_last_day"] == 10
    assert pub.opened_since(None, 5)["opened_last_hour"] is None


def test_tokens_usable_counts_mirrored_books_with_single_token_per_market():
    """With polymarket.single_token_per_market the feed carries one token per market; the other
    book is derived from it and is usable whenever its source is."""
    store = SimpleNamespace(mirrors=lambda: {"N1": "Y1", "N2": "Y2"}, is_dirty=lambda t: t in ("Y2", "N2"))
    feed = SimpleNamespace(store=store, stats=lambda: {"assets": 2, "dirty": 1, "connections": 1})
    rt = SimpleNamespace(feed=feed, subscribed={"Y1", "N1", "Y2", "N2"})
    doc = status_mod.feed_section(rt)
    assert doc["tokens_subscribed"] == 4 and doc["tokens_usable"] == 2  # Y1 and its mirror N1
    plain = SimpleNamespace(store=SimpleNamespace(mirrors=dict, is_dirty=lambda t: False), stats=feed.stats)
    assert status_mod.feed_section(SimpleNamespace(feed=plain, subscribed={"Y1", "Y2"}))["tokens_usable"] == 1


def test_storage_shows_the_waits_for_the_write_lock(tmp_path):
    """With workers, observe.db has K + 1 writers: each process's waits for the write lock are in
    its status (they were visible nowhere while it ran)."""
    n = {"transactions": 12, "lock_wait_ms_total": 340.5, "lock_wait_ms_max": 120.0, "lock_waits_over_100ms": 1,
         "lock_hold_ms_max": 80.0, "lock_holds_over_100ms": 0,
         "flushes": 12}
    store = SimpleNamespace(size_bytes=lambda: 10, counters=lambda: dict(n))
    rt = SimpleNamespace(obs_store=store, settings=SimpleNamespace(general=SimpleNamespace(data_dir=tmp_path)))
    doc = status_mod.storage_section(rt, {})
    assert doc["db_lock_waits"] == {k: n[k] for k in status_mod.DB_LOCK_WAIT_KEYS}
    rt.obs_store = None
    assert "db_lock_waits" not in status_mod.storage_section(rt, {})


async def test_the_runtime_writes_every_section_then_a_final_stopped_status(tmp_path, no_trading):  # noqa: F811
    box = build(tmp_path)
    rt = box.rt
    rt.status_publisher.every_s = 0.02
    path = box.settings.data_path / "observe" / "status.json"
    assert rt.status_path == path
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: (read_json(path) or {}).get("state") == "running", task)
    doc = read_json(path)
    assert doc["schema"] == SCHEMA and set(doc) >= SECTIONS
    assert doc["process"]["pid"] == os.getpid() and doc["process"]["status_every_s"] == 0.02
    assert doc["feed"]["tokens_subscribed"] == len(rt.subscribed) and doc["feed"]["stats"]["connections"] == 1
    assert doc["universe"]["relationships_tracked"] == len(rt.evaluators) and doc["universe"]["share_tracked"] == 1.0
    assert {"feed", "evaluate", "tick", "flush", "health", "status_file"} <= set(doc["jobs"])
    assert doc["storage"]["observe_db_bytes"] == 2_500_000 and doc["storage"]["free_disk_gb"] > 0
    # (the books of the fake feed never arrive: only the start-up gap is open)
    assert set(doc["gaps"]["open"]) <= {"startup"} and doc["discovery"] is None
    assert doc["controller"]["enabled"] is True and doc["controller"]["level"] == "ok"  # the load controller
    hb = doc["process"]["heartbeat_ms"]
    await wait_for(lambda: (read_json(path) or {}).get("process", {}).get("heartbeat_ms", 0) > hb, task)
    rt.stop()  # what SIGTERM / SIGINT do
    await asyncio.wait_for(task, 5)
    final = read_json(path)
    assert final["state"] == "stopped" and final["process"]["end_reason"] == "stopped"
    assert box.observer.closed == "stopped" and box.store.closed  # windows closed with the shutdown reason
    assert [p.name for p in path.parent.iterdir()] == ["status.json"]


async def test_open_gaps_show_since_when(tmp_path, no_trading):  # noqa: F811
    box = build(tmp_path)
    rt = box.rt
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: rt.feed is not None and rt.session_id is not None, task)
    rt._open_gap("feed_down", 12_345, {"down": 1}, track=True)
    assert status_mod.gaps_section(rt)["open"] == {"feed_down": {"since_ms": 12_345, "detail": {"down": 1}}}
    rt._close_gap("feed_down", 20_000, None)
    assert status_mod.gaps_section(rt)["open"] == {}
    rt.stop()
    await asyncio.wait_for(task, 5)


def test_observe_stops_on_sighup_too(tmp_path):
    from apab.observe.runtime import ObserveRuntime
    from apab.runtime.core import RuntimeCore

    assert "SIGHUP" in ObserveRuntime.STOP_SIGNALS and "SIGHUP" not in RuntimeCore.STOP_SIGNALS
    assert ObserveRuntime.RESTART_JOBS and not RuntimeCore.RESTART_JOBS


async def test_a_stop_that_hangs_ends_the_process_after_the_stop_timeout(tmp_path, no_trading, monkeypatch):  # noqa: F811
    box = build(tmp_path, observe={"stop_timeout_s": 0.05})
    rt = box.rt
    exits: list[int] = []
    monkeypatch.setattr(os, "_exit", lambda code: exits.append(code))
    monkeypatch.setattr("logging.shutdown", lambda: None)
    rt.stop()  # not running: no deadline
    assert rt._stop_timer is None
    rt._install_signals, rt._running = True, True
    rt._stop.clear()
    rt.stop()
    await wait_for(lambda: exits)
    assert exits == [1]
    assert read_json(rt.status_path)["state"] == "stopped"
    assert rt.end_reason == "stop timed out"
    rt._running = False


def write_status(settings, **process) -> Path:
    path = settings.data_path / "observe" / "status.json"
    write_json_atomic(path, {"schema": 1, "state": "running", "process": {"status_every_s": 5, **process}})
    return path


def test_cli_status_exit_codes_and_json(cli_env):  # noqa: F811
    import time

    run = lambda *a: CliRunner().invoke(cli.app, ["--config", str(cli_env.cfg), "observe", "status", *a])  # noqa: E731
    result = run()
    assert result.exit_code == 2 and "no status file" in result.output
    now = int(time.time() * 1000)
    write_status(cli_env.settings, pid=os.getpid(), heartbeat_ms=now)
    result = run("--json")
    assert result.exit_code == 0, result.output
    doc = json.loads(result.output)
    assert doc["healthy"] and not doc["stale"] and doc["alive"] and doc["supervisor"] is None
    write_status(cli_env.settings, pid=os.getpid(), heartbeat_ms=now - 60_000)
    result = run()
    assert result.exit_code == 1 and "STALE" in result.output
    p = subprocess.Popen([sys.executable, "-c", "pass"])
    p.wait()
    write_status(cli_env.settings, pid=p.pid, heartbeat_ms=now)
    assert run().exit_code == 1


def test_cli_observe_run_writes_the_status_and_json_logs(cli_env, no_trading):  # noqa: F811
    result = CliRunner().invoke(cli.app, ["--config", str(cli_env.cfg), "observe", "--duration", "0.3"])
    assert result.exit_code == 0, result.output
    obs_dir = cli_env.settings.data_path / "observe"
    assert read_json(obs_dir / "status.json")["state"] == "stopped"
    (log_file,) = (obs_dir / "logs").glob("observe-*.jsonl")
    lines = [json.loads(line) for line in log_file.read_text().splitlines()]
    assert any("observe session" in r["msg"] for r in lines)
    assert all({"ts", "level", "logger", "msg", "event"} <= set(r) for r in lines)
    import logging

    assert not [h for h in logging.getLogger().handlers if type(h).__name__ == "JsonLogHandler"]  # removed


def test_the_universe_line_counts_only_relationships_whose_markets_are_open():
    from apab.observe.status import open_universe  # noqa: PLC0415

    u = {"relationships_total": 36_424, "relationships_tracked": 29_929, "share_tracked": 29_929 / 36_424,
         "skipped": {"no_tradeable": 6_490, "event_closed": 5}}
    got = open_universe(u)
    assert got == {"relationships_ended": 6_495, "relationships_open": 29_929, "share_tracked_open": 1.0}
    assert open_universe({"relationships_total": 10, "relationships_tracked": 4,
                          "skipped": {"no_tradeable": 2, "budget": 3}})["share_tracked_open"] == 0.5  # the budget is not "ended"
    assert open_universe({"relationships_total": 10, "relationships_tracked": 4})["share_tracked_open"] is None  # an older status
