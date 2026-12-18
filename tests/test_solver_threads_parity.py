"""HiGHS on one thread (observe.solver_threads = 1) gives the same plans as HiGHS' own choice.

Run THIS on the machine (its interpreter and scipy) before switching the setting on:
``.venv/bin/python -m pytest -q -p no:cacheprovider tests/test_solver_threads_parity.py``.
300 seeded models of realistic shapes (tests/solver_threads_worker.py) are solved in two fresh
processes (HiGHS' scheduler is process-global and fixed at its first run), one with the default,
one with one thread; every plan is compared by ``float.hex`` of its cost, payout and each leg's
shares, and its status. A model whose solve took more than half the solver's time limit (0.2 s)
in either process, or ended at it, is left out (and counted): its answer depends on the clock,
not on the threads (a time limit without a plan has no status, hence the wall-time rule)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

N_MODELS = 300
SEED = 20261128
WORKER = Path(__file__).with_name("solver_threads_worker.py")
CLOCK_BOUND = {"time_limit", "heuristic"}
NEAR_LIMIT_S = 0.1


def solve_all(threads: int) -> list:
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p), "PYTHONHASHSEED": "0"}
    env.pop("APAB_TEST_SOLVER_THREADS", None)
    out = subprocess.run([sys.executable, str(WORKER), str(threads), str(N_MODELS), str(SEED)], env=env,
                         capture_output=True, text=True, timeout=600, check=True)
    rows = [json.loads(line) for line in out.stdout.splitlines() if line.strip()]
    assert len(rows) == N_MODELS, out.stderr[-2000:]
    return rows


def test_one_thread_gives_the_same_plans_bit_for_bit():
    default, one = solve_all(0), solve_all(1)
    clock = {i for i, (a, b) in enumerate(zip(default, one, strict=True))
             if max(a["s"], b["s"]) > NEAR_LIMIT_S or any(r["plan"] and r["plan"][0] in CLOCK_BOUND for r in (a, b))}
    compared = [i for i in range(N_MODELS) if i not in clock]
    differ = [i for i in compared if default[i]["plan"] != one[i]["plan"]]
    plans = sum(1 for i in compared if default[i]["plan"] is not None)
    print(f"models {N_MODELS}, compared {len(compared)}, left out (time limit) {len(clock)}, "
          f"with a plan {plans}, different {len(differ)}")
    assert not differ, [(i, default[i], one[i]) for i in differ[:5]]
    assert compared and all(default[i]["plan"] is None or default[i]["plan"][0] == "optimal" for i in compared)
    assert len(clock) <= N_MODELS // 10  # (the comparison must cover the models)
    assert plans >= N_MODELS // 5  # (and enough of them must have a plan)
