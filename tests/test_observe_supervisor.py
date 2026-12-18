"""`apab observe supervise` with short fake children (tiny Python scripts): restart after a crash
and a hang, no restart after a clean exit, the control file, one supervisor per data directory,
caffeinate on macOS only, the LaunchAgent plist. No test leaves a process behind."""

from __future__ import annotations

import os
import plistlib
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest
from test_observe_runtime import cli_env, write_config  # noqa: F401 - fixture
from typer.testing import CliRunner

import apab.cli as cli
from apab.observe.status import pid_alive, read_json, write_json_atomic
from apab.observe.supervisor import (
    LAUNCHD_LABEL,
    Supervisor,
    SupervisorAlreadyRunning,
    launchd_plist,
    write_control,
)

SCRIPTS = {
    "crash": "import sys, time; time.sleep(0.05); sys.exit(3)",
    "clean": "import sys; sys.exit(0)",
    "hang": "import time; time.sleep(60)",
    # an observer whose --duration elapsed: its last status says so, then a clean exit
    "duration": """
import json, os, sys, time
path = sys.argv[1]
doc = {"state": "stopped", "process": {"pid": os.getpid(), "heartbeat_ms": int(time.time() * 1000),
                                       "end_reason": "duration"}}
with open(path + ".tmp", "w") as f:
    json.dump(doc, f)
os.replace(path + ".tmp", path)
sys.exit(0)
""",
    "stubborn": "import signal, time\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\ntime.sleep(60)",
    # a healthy observer: a fresh heartbeat in status.json, a clean exit on SIGTERM
    "beat": """
import json, os, signal, sys, time
signal.signal(signal.SIGTERM, lambda *a: sys.exit(0))
path = sys.argv[1]
while True:
    doc = {"state": "running", "process": {"pid": os.getpid(), "heartbeat_ms": int(time.time() * 1000)}}
    with open(path + ".tmp", "w") as f:
        json.dump(doc, f)
    os.replace(path + ".tmp", path)
    time.sleep(0.05)
""",
}


@pytest.fixture
def make(tmp_path):
    made: list[Supervisor] = []

    def factory(script: str, **kw) -> Supervisor:
        path = tmp_path / f"{script}.py"
        path.write_text(SCRIPTS[script])
        obs = tmp_path / "data" / "observe"
        params = dict(hang_timeout_s=30.0, stop_timeout_s=2.0, backoff_start_s=0.05, backoff_max_s=0.2, poll_s=0.02)
        params.update(kw)
        sup = Supervisor([sys.executable, str(path), str(obs / "status.json")], obs, **params)
        made.append(sup)
        return sup

    yield factory
    pids = []
    for sup in made:
        if sup.child is not None:
            pids.append(sup.child.pid)
        sup.shutdown()
    assert not [p for p in pids if _running(p)], "a child was left running"


def _running(pid: int) -> bool:
    try:
        waited, _ = os.waitpid(pid, os.WNOHANG)
    except ChildProcessError:
        return False
    return waited == 0 and pid_alive(pid)


def run_until(sup: Supervisor, cond, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < deadline, f"timed out; supervisor state {sup.document()}"
        sup.step()
        time.sleep(0.02)


def test_a_crashed_child_is_restarted_with_a_growing_backoff(make):
    sup = make("crash")
    sup.acquire()
    run_until(sup, lambda: sup.restart_count >= 3)
    assert [r.reason for r in sup.restarts[:3]] == ["crash"] * 3
    assert [r.exit_code for r in sup.restarts[:3]] == [3, 3, 3]
    assert sup.backoff_s in (0.1, 0.2)  # 0.05 doubling, capped at 0.2
    doc = read_json(sup.observe_path / "supervisor.json")
    assert doc["restart_count"] >= 2 and doc["restarts"][0]["reason"] == "crash" and doc["pid"] == os.getpid()


def test_the_backoff_starts_over_after_a_long_healthy_run(make):
    sup = make("crash", healthy_reset_s=0.0)
    sup.acquire()
    run_until(sup, lambda: sup.restart_count >= 3)
    assert sup.backoff_s == 0.05


def test_a_clean_exit_after_its_duration_is_not_restarted_until_asked(make):
    """A clean exit while the run is wanted IS restarted (tests/test_observe_pause.py); an
    observer that ended because its --duration elapsed (its status says so) is not."""
    sup = make("duration")
    sup.acquire()
    run_until(sup, lambda: sup.state == "child_exited")
    for _ in range(10):
        sup.step()
    assert sup.child is None and sup.restart_count == 0 and sup.last_reason == "exit 0"
    write_control(sup.observe_path, "start")
    run_until(sup, lambda: sup.child is not None)


def test_sigterm_stops_the_supervisor_and_its_child(tmp_path):
    """The real loop (signals) in a process of its own."""
    child = tmp_path / "beat.py"
    child.write_text(SCRIPTS["beat"])
    obs = tmp_path / "observe"
    runner = tmp_path / "run_sup.py"
    runner.write_text(
        "import sys\n"
        "from apab.observe.supervisor import Supervisor\n"
        f"Supervisor([sys.executable, {str(child)!r}, {str(obs / 'status.json')!r}], {str(obs)!r},"
        " poll_s=0.05, stop_timeout_s=5).run()\n")
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)}
    proc = subprocess.Popen([sys.executable, str(runner)], env=env)
    child_pid = None
    try:
        deadline = time.monotonic() + 15
        while child_pid is None:
            assert time.monotonic() < deadline and proc.poll() is None, "the supervisor did not start its child"
            child_pid = (read_json(obs / "supervisor.json") or {}).get("child_pid")
            time.sleep(0.05)
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=15) == 0
        doc = read_json(obs / "supervisor.json")
        assert doc["state"] == "exited" and not pid_alive(child_pid)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        if child_pid is not None and pid_alive(child_pid):
            os.kill(child_pid, signal.SIGKILL)


def test_a_hung_child_is_terminated_and_restarted(make):
    sup = make("hang", hang_timeout_s=0.3)
    sup.acquire()
    run_until(sup, lambda: sup.child is not None)
    first = sup.child.pid
    run_until(sup, lambda: sup.restart_count >= 1)
    assert sup.restarts[0].reason == "hang" and sup.restarts[0].exit_code == -signal.SIGTERM
    assert not _running(first)
    run_until(sup, lambda: sup.child is not None and sup.child.pid != first)


def test_a_child_ignoring_sigterm_is_killed(make):
    sup = make("stubborn", hang_timeout_s=0.3, stop_timeout_s=0.3)
    sup.acquire()
    run_until(sup, lambda: sup.restart_count >= 1, timeout=15)
    assert sup.restarts[0].reason == "hang" and sup.restarts[0].exit_code == -signal.SIGKILL


def test_a_fresh_heartbeat_keeps_the_child(make):
    sup = make("beat", hang_timeout_s=0.5)
    sup.acquire()
    run_until(sup, lambda: sup.child is not None)
    end = time.monotonic() + 1.5
    while time.monotonic() < end:
        sup.step()
        time.sleep(0.05)
    assert sup.restart_count == 0 and sup.child is not None


def test_control_file_stop_start_restart(make):
    sup = make("beat")
    sup.acquire()
    run_until(sup, lambda: sup.child is not None)
    first = sup.child.pid
    write_control(sup.observe_path, "stop")
    run_until(sup, lambda: sup.state == "stopped")
    assert sup.child is None and not _running(first)
    assert sup.restarts[-1].reason == "stop" and sup.restart_count == 0  # a stop is not a restart
    for _ in range(5):
        sup.step()
    assert sup.child is None  # stays stopped; the supervisor goes on
    write_control(sup.observe_path, "start")
    run_until(sup, lambda: sup.child is not None)
    second = sup.child.pid
    write_control(sup.observe_path, "restart")
    run_until(sup, lambda: sup.child is not None and sup.child.pid != second)
    assert sup.restarts[-1].reason == "restart" and not _running(second)
    assert read_json(sup.observe_path / "supervisor.json")["want"] == "running"


def test_a_stopped_wish_survives_a_supervisor_restart(make):
    sup = make("beat")
    write_control(sup.observe_path, "stop")
    sup.acquire()
    for _ in range(5):
        sup.step()
    assert sup.child is None and sup.state == "stopped"


def test_one_supervisor_per_data_directory(make):
    a = make("beat")
    b = make("beat")
    a.acquire()
    with pytest.raises(SupervisorAlreadyRunning):
        b._lock.acquire()


def test_shutdown_stops_the_child_and_records_exited(make):
    sup = make("beat")
    sup.acquire()
    run_until(sup, lambda: sup.child is not None)
    pid = sup.child.pid
    sup.shutdown()
    assert not _running(pid)
    assert read_json(sup.observe_path / "supervisor.json")["state"] == "exited"


def test_caffeinate_only_on_macos(tmp_path):
    started: list[list[str]] = []

    class P:
        pid = 1

        def terminate(self):
            started.append(["terminated"])

        def wait(self, timeout=None):
            return 0

    def popen(cmd, **kw):
        started.append(list(cmd))
        return P()

    obs = tmp_path / "observe"
    write_control(obs, "stop")  # no child: only caffeinate would start
    mac = Supervisor(["x"], obs, platform="darwin", which=lambda name: f"/usr/bin/{name}", popen=popen)
    mac.acquire()
    mac.shutdown()
    assert started == [["/usr/bin/caffeinate", "-dimsu", "-w", str(os.getpid())], ["terminated"]]
    started.clear()
    linux = Supervisor(["x"], obs, platform="linux", which=lambda name: f"/usr/bin/{name}", popen=popen)
    linux.acquire()
    linux.shutdown()
    assert started == []
    no_tool = Supervisor(["x"], obs, platform="darwin", which=lambda name: None, popen=popen)
    no_tool.acquire()
    no_tool.shutdown()
    assert started == []


def test_the_launchd_plist(tmp_path):
    raw = launchd_plist(program=[sys.executable, "-m", "apab.cli", "--config", "/x/config.toml", "observe",
                                 "supervise"], working_dir=Path("/x"), log_dir=Path("/x/data/observe/logs"))
    p = plistlib.loads(raw)
    assert p["Label"] == LAUNCHD_LABEL and p["RunAtLoad"] is True and p["KeepAlive"] is True
    assert p["ProgramArguments"][0] == sys.executable and p["ProgramArguments"][-2:] == ["observe", "supervise"]
    assert p["WorkingDirectory"] == "/x"
    assert p["StandardOutPath"].startswith("/x/data/observe/logs/") and p["StandardErrorPath"].endswith(".log")
    assert p["SoftResourceLimits"]["NumberOfFiles"] >= 4096


def test_cli_install_launchd_prints_or_writes_and_never_loads(cli_env, tmp_path, monkeypatch):  # noqa: F811
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    calls = []
    monkeypatch.setattr("subprocess.run", lambda *a, **k: calls.append(a))
    monkeypatch.setattr("subprocess.Popen", lambda *a, **k: calls.append(a))
    run = lambda *a: CliRunner().invoke(cli.app, ["--config", str(cli_env.cfg), "observe", "install-launchd", *a])  # noqa: E731
    result = run("--print")
    assert result.exit_code == 0, result.output
    assert "<key>KeepAlive</key>" in result.output and "launchctl bootstrap gui/" in result.output
    assert not (home / "Library").exists()
    result = run()
    assert result.exit_code == 0, result.output
    path = home / "Library" / "LaunchAgents" / f"{LAUNCHD_LABEL}.plist"
    p = plistlib.loads(path.read_bytes())
    assert p["ProgramArguments"] == [sys.executable, "-m", "apab.cli", "--config", str(cli_env.cfg.resolve()),
                                     "observe", "supervise"]
    assert p["WorkingDirectory"] == str(cli_env.cfg.resolve().parent)
    assert "launchctl bootout gui/" in result.output and calls == []


def test_cli_control_commands_write_the_control_file(cli_env):  # noqa: F811
    obs = cli_env.settings.data_path / "observe"
    run = lambda cmd: CliRunner().invoke(cli.app, ["--config", str(cli_env.cfg), "observe", cmd])  # noqa: E731
    result = run("stop")
    assert result.exit_code == 1 and "no supervisor is running" in " ".join(result.output.split())
    assert read_json(obs / "control.json")["want"] == "stopped"
    write_json_atomic(obs / "supervisor.json", {"state": "running", "pid": os.getpid()})  # a live supervisor
    result = run("restart")
    assert result.exit_code == 0, result.output
    control = read_json(obs / "control.json")
    assert control["want"] == "running" and control["action"] == "restart" and control["nonce"]


def test_cli_supervise_builds_the_child_command(cli_env, monkeypatch):  # noqa: F811
    seen = {}

    def fake_run(self):
        seen["command"] = list(self.command)
        seen["hang"] = self.hang_timeout_s

    monkeypatch.setattr(Supervisor, "run", fake_run)
    result = CliRunner().invoke(cli.app, ["--config", str(cli_env.cfg), "observe", "supervise", "--",
                                          "--duration", "60"])
    assert result.exit_code == 0, result.output
    assert seen["command"] == [sys.executable, "-m", "apab.cli", "--config", str(cli_env.cfg.resolve()), "observe",
                               "--duration", "60"]
    assert seen["hang"] == cli_env.settings.observe.hang_timeout_s
