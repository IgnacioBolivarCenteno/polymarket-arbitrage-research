"""The observer cannot import the trading code: importing the observation runtime, or running the
CLI's `apab observe` path, never loads `apab.execution*` or `apab.monitor` (checked in a fresh
interpreter, since this test process has imported them already)."""

import json
import os
import subprocess
import sys
from pathlib import Path

import apab
import apab.monitor as monitor_module
from apab.observe import runtime as observe_runtime
from apab.runtime import core

SRC = str(Path(apab.__file__).resolve().parent.parent)

# Prints the loaded trading modules as JSON after running the snippet it is given.
PROBE = """
import json, sys
{body}
print(json.dumps(sorted(m for m in sys.modules if m == "apab.monitor" or m == "apab.execution"
                        or m.startswith("apab.execution."))))
"""


def trading_modules_after(body: str, cwd: Path) -> list[str]:
    env = {**os.environ, "PYTHONPATH": SRC}
    env.pop("APAB_CONFIG", None)
    proc = subprocess.run([sys.executable, "-c", PROBE.format(body=body)], cwd=cwd, env=env,
                          capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout.strip().splitlines()[-1])


def test_importing_the_observation_runtime_loads_no_trading_code(tmp_path):
    assert trading_modules_after("import apab.observe.runtime\nimport apab.runtime.core", tmp_path) == []


def test_the_observe_cli_path_loads_no_trading_code(tmp_path):
    body = """
from typer.testing import CliRunner
from apab.cli import app
runner = CliRunner()
help_result = runner.invoke(app, ["observe", "--help"])
assert help_result.exit_code == 0, help_result.output
assert runner.invoke(app, ["--config", "config.toml", "init"]).exit_code == 0
# runs the command body up to its first check (settings loaded, then an invalid --duration)
bad = runner.invoke(app, ["--config", "config.toml", "observe", "--duration", "-1"])
assert bad.exit_code != 0 and "--duration must be >= 0" in bad.output, bad.output
"""
    assert trading_modules_after(body, tmp_path) == []


def test_the_monitor_module_still_re_exports_the_moved_names():
    assert monitor_module.ObserveRuntime is observe_runtime.ObserveRuntime
    assert monitor_module.PersistentMarketInfoCache is observe_runtime.PersistentMarketInfoCache
    assert monitor_module.LoadMeter is observe_runtime.LoadMeter
    assert monitor_module.observe_db_path is observe_runtime.observe_db_path
    assert monitor_module.MonitorLock is core.MonitorLock
    assert monitor_module.apply_rest_book is core.apply_rest_book
    assert issubclass(monitor_module.Monitor, core.RuntimeCore)
    assert not issubclass(observe_runtime.ObserveRuntime, monitor_module.Monitor)


def test_the_core_has_no_trading_parts():
    trading = ("_setup_gateway", "_maybe_execute", "review_positions", "_check_journal", "_trip_kill_switch",
               "_init_trading", "halted", "refresh_member_clarifications")
    assert not [name for name in trading if hasattr(core.RuntimeCore, name)]
    assert all(hasattr(monitor_module.Monitor, name) for name in trading)
