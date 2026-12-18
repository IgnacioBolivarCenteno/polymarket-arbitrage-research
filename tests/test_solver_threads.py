"""observe.solver_threads (HiGHS on one thread): the setting, its probe, what the observer
applies, the status and the doctor. The identity of the plans: tests/test_solver_threads_parity.py."""

from __future__ import annotations

import os
import subprocess
import sys
import warnings
from types import SimpleNamespace

import pytest
from test_observe_runtime import build

from apab.arb import solver
from apab.config import ObserveSettings
from apab.observe import status as status_mod
from apab.observe.doctor import FAIL, OK, check_solver_threads


def test_the_setting_defaults_to_today_and_refuses_other_values():
    assert ObserveSettings().solver_threads == 0
    assert ObserveSettings(solver_threads=1).solver_threads == 1
    for bad in (2, -1, 4):
        with pytest.raises(ValueError):
            ObserveSettings(solver_threads=bad)


def test_off_passes_no_option(monkeypatch):
    monkeypatch.setattr(solver, "HIGHS_THREADS", 0)
    assert solver.highs_options() == {}
    monkeypatch.setattr(solver, "HIGHS_THREADS", 1)
    assert solver.highs_options() == {"threads": 1}


def test_a_scipy_that_refuses_or_drops_the_option_stops_the_start(monkeypatch):
    monkeypatch.setattr(solver, "HIGHS_THREADS", 0)
    monkeypatch.setattr(solver, "FORCE_HIGHS_THREADS", None)

    def refuses(*a, **k):
        raise TypeError("unexpected option 'threads'")

    monkeypatch.setattr(solver, "milp", refuses)
    with pytest.raises(RuntimeError, match="refuses HiGHS' threads option"):
        solver.set_highs_threads(1)
    assert solver.HIGHS_THREADS == 0

    def drops(*a, **k):
        warnings.warn("Unrecognized options detected: {'threads'}. They are ignored.", RuntimeWarning, stacklevel=1)
        return SimpleNamespace(status=0)

    monkeypatch.setattr(solver, "milp", drops)
    with pytest.raises(RuntimeError, match="does not pass"):
        solver.set_highs_threads(1)
    assert solver.HIGHS_THREADS == 0
    with pytest.raises(ValueError):
        solver.set_highs_threads(3)


def test_the_test_hook_wins(monkeypatch):
    monkeypatch.setattr(solver, "HIGHS_THREADS", 0)
    monkeypatch.setattr(solver, "FORCE_HIGHS_THREADS", 0)
    assert solver.set_highs_threads(1) == 0 and solver.HIGHS_THREADS == 0


def test_one_thread_in_a_fresh_process_no_extra_thread_and_no_warning():
    """In its own process (HiGHS' scheduler is global): -W error turns any warning into a failure,
    so the option's warning must be silenced; on Linux the process has no extra OS thread."""
    code = """
import os, numpy as np
from apab.arb import solver
from scipy.optimize import linprog
before = len(os.listdir('/proc/self/task')) if os.path.isdir('/proc/self/task') else None
assert solver.set_highs_threads(1) == 1 and solver.highs_options() == {'threads': 1}
for _ in range(20):
    m = solver._Model()
    x = m.var(0.0, 10.0, -1.0, binary=False)
    y = m.var(0.0, 1.0, -0.5, binary=True)
    m.row([(x, 1.0), (y, 3.0)], hi=7.5)
    assert m.milp(1.0).status == 0
    assert linprog(np.array([1.0]), A_ub=-np.ones((1, 1)), b_ub=-np.ones(1), bounds=(0, None), method='highs',
                   options=solver.highs_options()).status == 0
after = len(os.listdir('/proc/self/task')) if before is not None else None
print('threads', before, after)
assert before == after, (before, after)
"""
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)}
    env.pop("APAB_TEST_SOLVER_THREADS", None)
    out = subprocess.run([sys.executable, "-W", "error", "-c", code], env=env, capture_output=True, text=True,
                         timeout=120)
    assert out.returncode == 0, out.stderr[-3000:]


def test_the_observer_applies_the_setting_at_start(tmp_path, monkeypatch):
    seen = []
    monkeypatch.setattr(solver, "set_highs_threads", lambda n: seen.append(n) or n)
    build(tmp_path, observe={"solver_threads": 1})
    build(tmp_path / "b")
    assert seen == [1, 0]


def test_the_status_says_what_runs(monkeypatch):
    plan = {"solves": 3, "memo_hits": 1, "probe_ms": 1000.0, "highs_threads": 1}
    assert "HiGHS 1 thread" in status_mod.plan_line(plan)
    assert "HiGHS" not in status_mod.plan_line({**plan, "highs_threads": 0})


def test_the_doctor_names_it():
    status = {"process": {"cpu": {"plan": {"highs_threads": 0}}},
              "workers": [{"cpu": {"plan": {"highs_threads": 1}}}, {"cpu": {"plan": {"highs_threads": 1}}}]}
    (c,) = check_solver_threads(0, status, lambda n: "never called")
    assert c.level == OK and "its own threads (observe.solver_threads = 0)" in c.detail and "now: 0/1" in c.detail
    (c,) = check_solver_threads(1, None, lambda n: None)
    assert c.level == OK and "one thread" in c.detail
    (c,) = check_solver_threads(1, None, lambda n: "this scipy refuses HiGHS' threads option (TypeError)")
    assert c.level == FAIL and "would not start" in c.detail and "solver_threads = 0" in c.remedy
