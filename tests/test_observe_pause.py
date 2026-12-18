"""The supervisor restarts an observer that ended cleanly while the run is wanted
(a SIGTERM to the observer alone), the operator's pause (control file, supervisor, CLI, status), the
reason ``pause`` in the session / windows / coverage, for one process and for K = 2 workers. Fake
children are tiny Python scripts; no test leaves a process behind; no network."""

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

import pytest
from test_observe_runtime import cli_env, write_config  # noqa: F401 - fixture
from test_observe_supervisor import SCRIPTS, _running, make, run_until  # noqa: F401 - fixture
from typer.testing import CliRunner

import apab.cli as cli
from apab.observe.status import assess, pause_requested, pid_alive, read_json, render, write_json_atomic
from apab.observe.supervisor import write_control

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")


# ------------------------------------------------------------------ item 3: a clean exit while wanted


def beating(sup) -> bool:
    """The child runs and has written its status (its SIGTERM handler is installed)."""
    doc = read_json(sup.observe_path / "status.json") or {}
    return sup.child is not None and doc.get("process", {}).get("pid") == sup.child.pid


def test_sigterm_to_the_observer_alone_restarts_it_counted_with_its_own_reason(make):  # noqa: F811
    sup = make("beat")
    sup.acquire()
    run_until(sup, lambda: beating(sup))
    first = sup.child.pid
    os.kill(first, signal.SIGTERM)  # `kill -TERM <observer pid>`: a clean exit 0
    run_until(sup, lambda: beating(sup) and sup.child.pid != first)
    assert sup.restart_count == 1 and sup.restarts[-1].reason == "ended" and sup.restarts[-1].exit_code == 0
    assert sup.last_reason == "ended" and sup.backoff_s == 0.05  # the usual back-off
    doc = read_json(sup.observe_path / "supervisor.json")
    assert doc["restart_count"] == 1 and doc["restarts"][-1]["reason"] == "ended" and doc["want"] == "running"
    # again: the back-off grows as for a crash
    second = sup.child.pid
    os.kill(second, signal.SIGTERM)
    run_until(sup, lambda: sup.child is not None and sup.child.pid != second)
    assert sup.restart_count == 2 and sup.backoff_s == 0.1


def test_a_clean_exit_after_stop_or_while_the_supervisor_stops_is_not_restarted(make):  # noqa: F811
    sup = make("beat")
    sup.acquire()
    run_until(sup, lambda: sup.child is not None)
    write_control(sup.observe_path, "stop")
    run_until(sup, lambda: sup.state == "stopped")
    for _ in range(10):
        sup.step()
    assert sup.child is None and sup.restart_count == 0
    # the supervisor is stopping (its TERM / INT handler ran) when the child ends cleanly: no restart
    write_control(sup.observe_path, "start")
    run_until(sup, lambda: beating(sup))
    pid = sup.child.pid
    sup.request_exit()
    os.kill(pid, signal.SIGTERM)
    run_until(sup, lambda: sup.child is None)
    for _ in range(10):
        sup.step()
    assert sup.child is None and sup.restart_count == 0 and sup.last_reason == "exit 0"


def _real_supervisor(tmp_path: Path) -> tuple[subprocess.Popen, Path, Path]:
    child = tmp_path / "beat.py"
    child.write_text(SCRIPTS["beat"])
    obs = tmp_path / "observe"
    runner = tmp_path / "run_sup.py"
    runner.write_text(
        "import sys\n"
        "from apab.observe.supervisor import Supervisor\n"
        f"Supervisor([sys.executable, {str(child)!r}, {str(obs / 'status.json')!r}], {str(obs)!r},"
        " poll_s=0.05, stop_timeout_s=5, backoff_start_s=0.05).run()\n")
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)}
    return subprocess.Popen([sys.executable, str(runner)], env=env), obs, child


def _child_pid(proc: subprocess.Popen, obs: Path) -> int:
    deadline = time.monotonic() + 15
    while True:
        assert time.monotonic() < deadline and proc.poll() is None, "the supervisor did not start its child"
        pid = (read_json(obs / "supervisor.json") or {}).get("child_pid")
        if pid is not None and (read_json(obs / "status.json") or {}).get("process", {}).get("pid") == pid:
            return int(pid)  # (its SIGTERM handler is installed once it has written its status)
        time.sleep(0.05)


@pytest.mark.parametrize("both", [False, True], ids=["observer-alone", "ctrl-c-to-both"])
def test_the_real_loop_sigterm_to_the_child_restarts_it_and_ctrl_c_stops_both(tmp_path, both):
    """The real loop (signals) in a process of its own: a TERM to the observer alone is restarted;
    a Ctrl-C (SIGINT to the supervisor, and to the child too when both are in the terminal's
    process group) stops both, nothing restarted."""
    proc, obs, _child = _real_supervisor(tmp_path)
    pids: list[int] = []
    try:
        pid = _child_pid(proc, obs)
        pids.append(pid)
        if not both:
            os.kill(pid, signal.SIGTERM)
            deadline = time.monotonic() + 15
            while (read_json(obs / "supervisor.json") or {}).get("child_pid") in (None, pid):
                assert time.monotonic() < deadline, "not restarted"
                time.sleep(0.05)
            doc = read_json(obs / "supervisor.json")
            assert doc["restart_count"] == 1 and doc["restarts"][-1]["reason"] == "ended"
            pids.append(_child_pid(proc, obs))
        os.kill(pids[-1], signal.SIGINT) if both else None
        proc.send_signal(signal.SIGINT)
        assert proc.wait(timeout=15) == 0
        doc = read_json(obs / "supervisor.json")
        assert doc["state"] == "exited"
        assert not any(pid_alive(p) for p in pids)
        assert doc["restart_count"] == (0 if both else 1)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        for p in pids:
            if pid_alive(p):
                os.kill(p, signal.SIGKILL)


# ------------------------------------------------------------------ item 5: the pause


def test_write_control_pause_is_the_interface_the_dashboard_codes_against(tmp_path):
    doc = write_control(tmp_path, "pause", resume_at_ms=1_800_000_000_000, wall_ms=lambda: 5)
    on_disk = read_json(tmp_path / "control.json")
    assert on_disk == doc
    assert {k: doc[k] for k in ("want", "action", "resume_at_ms")} == {
        "want": "stopped", "action": "pause", "resume_at_ms": 1_800_000_000_000}
    assert isinstance(doc["nonce"], str) and doc["nonce"] and doc["ts_ms"] == 5
    assert pause_requested(tmp_path)
    doc = write_control(tmp_path, "pause", resume_at_ms=None)
    assert doc["resume_at_ms"] is None and "resume_at_ms" in read_json(tmp_path / "control.json")
    doc = write_control(tmp_path, "resume")
    assert doc["want"] == "running" and doc["action"] == "resume" and not pause_requested(tmp_path)
    assert "resume_at_ms" not in write_control(tmp_path, "stop") and not pause_requested(tmp_path)
    with pytest.raises(ValueError):
        write_control(tmp_path, "start", resume_at_ms=1)
    with pytest.raises(ValueError):
        write_control(tmp_path, "nap")


def test_pause_until_resumed_stops_the_child_and_resume_starts_it(make):  # noqa: F811
    sup = make("beat")
    sup.acquire()
    run_until(sup, lambda: sup.child is not None)
    first = sup.child.pid
    write_control(sup.observe_path, "pause")
    run_until(sup, lambda: sup.state == "paused")
    assert sup.child is None and not _running(first)
    assert sup.restarts[-1].reason == "pause" and sup.restart_count == 0  # a pause is not a restart
    doc = read_json(sup.observe_path / "supervisor.json")
    assert doc["state"] == "paused" and doc["paused"] is True and doc["paused_until_ms"] is None
    assert doc["want"] == "stopped"
    for _ in range(10):
        sup.step()
    assert sup.child is None
    write_control(sup.observe_path, "resume")
    run_until(sup, lambda: sup.child is not None)
    doc = read_json(sup.observe_path / "supervisor.json")
    assert doc["paused"] is False and doc["paused_until_ms"] is None and doc["state"] == "running"


def test_a_timed_pause_resumes_by_itself_also_across_a_supervisor_restart(make):  # noqa: F811
    wall = [1_800_000_000_000]
    sup = make("beat", wall_ms=lambda: wall[0])
    sup.acquire()
    run_until(sup, lambda: sup.child is not None)
    write_control(sup.observe_path, "pause", resume_at_ms=wall[0] + 60_000)
    run_until(sup, lambda: sup.state == "paused")
    doc = read_json(sup.observe_path / "supervisor.json")
    assert doc["paused"] is True and doc["paused_until_ms"] == wall[0] + 60_000
    wall[0] += 59_000
    for _ in range(5):
        sup.step()
    assert sup.child is None
    sup.shutdown()  # the supervisor is restarted (launchd) during the pause: the pause holds ...
    again = make("beat", wall_ms=lambda: wall[0])
    again.acquire()
    for _ in range(5):
        again.step()
    assert again.child is None and again.state == "paused" and again.paused_until_ms == wall[0] + 1_000
    wall[0] += 1_000  # ... and ends at its time: a resume is written, the observer started as by `start`
    run_until(again, lambda: again.child is not None)
    control = read_json(again.observe_path / "control.json")
    assert control["want"] == "running" and control["action"] == "resume"
    assert again.paused is False and again.restart_count == 0


def test_a_newer_wish_of_the_owner_wins_over_the_automatic_resume(make):  # noqa: F811
    wall = [1_800_000_000_000]
    sup = make("beat", wall_ms=lambda: wall[0])
    sup.acquire()
    write_control(sup.observe_path, "pause", resume_at_ms=wall[0] + 1_000)
    run_until(sup, lambda: sup.state == "paused")
    write_control(sup.observe_path, "stop")  # written before the supervisor read it
    wall[0] += 5_000
    for _ in range(5):
        sup.step()
    assert sup.child is None and sup.state == "stopped" and read_json(sup.observe_path / "control.json")["action"] \
        == "stop"


def test_status_says_paused_by_the_owner_and_stopping_after_a_stop(tmp_path):
    now = 1_800_000_000_000
    alive = lambda pid: pid == 42  # noqa: E731
    running = {"state": "running", "process": {"pid": 42, "heartbeat_ms": now - 1000, "status_every_s": 5}}
    # straight after `apab observe stop`: the process is still alive and running
    stop = {"want": "stopped", "action": "stop", "nonce": "a"}
    v = assess(running, now_ms=now, alive=alive, control=stop)
    assert v["stopping"] == "stop requested" and not v["healthy"] and v["exit_code"] == 1
    assert render(running, v, None, tmp_path)[0].startswith("observer: STOPPING (stop requested)")
    assert assess(running, now_ms=now, alive=alive)["healthy"]  # without the control file: as before
    # a pause until 12:34 UTC, the observer stopped
    until = 1_800_000_000_000 - 1_800_000_000_000 % 86_400_000 + (12 * 60 + 34) * 60_000
    pause = {"want": "stopped", "action": "pause", "resume_at_ms": until, "nonce": "b"}
    stopped = {"state": "stopped", "process": {"pid": 43, "heartbeat_ms": now - 1000, "status_every_s": 5}}
    v = assess(stopped, now_ms=now, alive=alive, control=pause)
    assert v["paused"] and v["paused_until_ms"] == until and "stopping" not in v and v["exit_code"] == 1
    line = render(stopped, v, None, tmp_path)[0]
    assert line.startswith("observer: PAUSED by the operator until 12:34 UTC (not a fault)")
    v = assess(stopped, now_ms=now, alive=alive, control={**pause, "resume_at_ms": None})
    assert render(stopped, v, None, tmp_path)[0].startswith("observer: PAUSED by the operator until resumed")
    v = assess(running, now_ms=now, alive=alive, control=pause)
    assert v["stopping"] == "pause requested"
    assert any("PAUSED" in x for x in render(None, assess(None, now_ms=now, control=pause), None, tmp_path))


def test_cli_pause_and_resume(cli_env, monkeypatch):  # noqa: F811
    obs = cli_env.settings.data_path / "observe"
    write_json_atomic(obs / "supervisor.json", {"state": "running", "pid": os.getpid()})  # a live supervisor
    run = lambda *cmd: CliRunner().invoke(cli.app, ["--config", str(cli_env.cfg), "observe", *cmd])  # noqa: E731
    t0 = int(time.time() * 1000)
    result = run("pause", "--minutes", "30")
    assert result.exit_code == 0, result.output
    control = read_json(obs / "control.json")
    assert control["want"] == "stopped" and control["action"] == "pause"
    assert t0 + 30 * 60_000 <= control["resume_at_ms"] <= int(time.time() * 1000) + 30 * 60_000
    assert "until" in result.output
    result = run("pause")
    assert result.exit_code == 0 and read_json(obs / "control.json")["resume_at_ms"] is None
    assert "apab observe resume" in result.output
    result = run("resume")
    assert result.exit_code == 0 and read_json(obs / "control.json")["want"] == "running"
    # status: PAUSED with exit 1, and the JSON says so
    write_control(obs, "pause")
    write_json_atomic(obs / "status.json", {"state": "stopped", "process": {"pid": 999_999_999,
                                                                            "heartbeat_ms": t0}})
    result = run("status")
    assert result.exit_code == 1 and "PAUSED by the operator until resumed" in result.output
    result = run("status", "--json")
    doc = json.loads(result.output)
    assert doc["paused"] is True and doc["paused_until_ms"] is None


# ------------------------------------------------------------------ the reason "pause" is recorded


def _read(path, sql):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(sql)]
    finally:
        conn.close()


async def test_one_process_records_pause_for_the_session_its_windows_and_its_coverage(tmp_path):
    from test_observe_controller_wiring import box, push_all
    from test_observe_runtime import wait_for

    from apab.observe.status import observe_dir

    b = box(tmp_path, {"enabled": False})
    rt = b.rt
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: b.feeds and rt.coverage is not None, task)
    push_all(b.feeds[0], list(b.feeds[0].assets))
    await wait_for(lambda: rt.coverage.covered("nr-big"), task)
    write_control(observe_dir(rt.settings.general.data_dir), "pause", resume_at_ms=None)
    rt.stop()  # the supervisor's SIGTERM
    await asyncio.wait_for(task, 10)
    assert rt.end_reason == "pause" and b.observer.closed == "pause"
    sessions = _read(rt.db_path, "SELECT end_reason FROM obs_sessions")
    assert [s["end_reason"] for s in sessions] == ["pause"]
    ends = {r["end_reason"] for r in _read(rt.db_path, "SELECT end_reason FROM obs_coverage")}
    assert ends == {"pause"}
    b.db.close()


async def test_a_plain_stop_still_records_stopped(tmp_path):
    from test_observe_controller_wiring import box, push_all
    from test_observe_runtime import wait_for

    from apab.observe.status import observe_dir

    b = box(tmp_path, {"enabled": False})
    rt = b.rt
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: b.feeds and rt.coverage is not None, task)
    push_all(b.feeds[0], list(b.feeds[0].assets))
    await wait_for(lambda: rt.coverage.covered("nr-big"), task)
    write_control(observe_dir(rt.settings.general.data_dir), "stop")
    rt.stop()
    await asyncio.wait_for(task, 10)
    assert rt.end_reason == "stopped" and b.observer.closed == "stopped"
    ends = {r["end_reason"] for r in _read(rt.db_path, "SELECT end_reason FROM obs_coverage")}
    assert ends == {"session_end"}
    b.db.close()


def test_with_two_workers_a_pause_stops_the_coordinator_and_every_worker_recording_pause(tmp_path):
    import observe_worker_fakes as fakes
    from test_observe_workers import PARTS, pid_gone, q, until

    from apab.observe.status import observe_dir
    from apab.observe.workers import Coordinator
    from apab.storage.db import Database

    settings = fakes.make_settings(tmp_path, workers=2)
    db = Database(settings.general.db_path)
    fakes.seed(db)
    obs_db = settings.data_path / "observe.db"
    co = Coordinator(settings, db, parts=PARTS, start_method="spawn", reload_interval_s=1000.0, check_s=0.1,
                     status_interval_s=0.2)

    async def scenario() -> list[int]:
        task = asyncio.create_task(co.run(None))

        def covered() -> set[str]:
            if not obs_db.exists():
                return set()
            return {r["relationship_id"] for r in q(obs_db, "SELECT relationship_id FROM obs_coverage "
                                                            "WHERE end_ms IS NULL")}

        await until(lambda: covered() == {"nr-a", "nr-b"}, task, what="both relationships covered")
        pids = [w.pid for w in co.workers]
        write_control(observe_dir(settings.general.data_dir), "pause", resume_at_ms=None)
        co.stop()  # the supervisor's SIGTERM to its child, the coordinator
        await asyncio.wait_for(task, 60)
        return pids

    pids = asyncio.run(scenario())
    db.close()
    assert all(pid_gone(p) for p in pids)
    # a pause is a clean stop of every worker: nothing was killed, nothing left for the coordinator to close
    assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_gaps WHERE kind = 'worker_down'")[0]["n"] == 0
    assert [r["end_reason"] for r in q(obs_db, "SELECT end_reason FROM obs_sessions")] == ["pause"]
    cov = q(obs_db, "SELECT end_reason, worker FROM obs_coverage")
    assert {r["end_reason"] for r in cov} == {"pause"} and {r["worker"] for r in cov} == {0, 1}
    assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_windows WHERE closed_ms IS NULL")[0]["n"] == 0
    closes = {r["close_reason"] for r in q(obs_db, "SELECT close_reason FROM obs_windows")}
    assert closes <= {"pause"}
