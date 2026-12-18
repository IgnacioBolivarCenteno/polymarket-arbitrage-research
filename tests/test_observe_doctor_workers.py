"""`apab observe doctor` with worker processes: K against the cores, the projected memory against the
memory available, every worker alive, and a worker lock held with no coordinator (an orphan)."""

from __future__ import annotations

from pathlib import Path

from apab.config import Settings
from apab.observe import doctor as doc
from apab.observe.doctor import FAIL, OK, WARN
from apab.observe.status import write_json_atomic
from apab.runtime.core import MonitorLock

GB = 10**9


def by_name(checks) -> dict[str, doc.Check]:
    return {c.name: c for c in checks}


def test_k_against_the_cores():
    assert by_name(doc.check_workers_setup(1, 4, 1000, None, None))["workers"].level == OK
    assert by_name(doc.check_workers_setup(3, 4, 1000, None, None))["workers"].level == OK
    c = by_name(doc.check_workers_setup(4, 4, 1000, None, None))["workers"]
    assert c.level == WARN and "observe.workers = 3 at most" in c.remedy
    assert by_name(doc.check_workers_setup(4, 10, 1000, None, None))["workers"].level == OK  # an Apple M4: 4 + 6 cores
    assert by_name(doc.check_workers_setup(4, None, 1000, None, None))["workers"].level == OK  # unknown: no alarm


def test_projected_memory_against_the_memory_available():
    proj = doc.projected_memory_gb(4, 115_000)
    assert 5.5 < proj < 8.0  # the whole market (about 115,000 tokens) at K = 4, extrapolated 5-6.5 GB
    assert 1.85 < doc.projected_memory_gb(3, 12_000) < 2.3  # a soak run measured 1.85 GB
    assert doc.projected_memory_gb(1, 115_000) < proj  # no coordinator, fewer floors
    assert by_name(doc.check_workers_setup(4, 10, 115_000, 12 * GB, None))["memory"].level == OK
    assert by_name(doc.check_workers_setup(4, 10, 115_000, 8 * GB, None))["memory"].level == WARN
    c = by_name(doc.check_workers_setup(4, 10, 115_000, 5 * GB, None))["memory"]
    assert c.level == FAIL and c.data["projected_gb"] > c.data["available_gb"]
    # the running observer's own memory comes back at a restart: it counts as available
    assert by_name(doc.check_workers_setup(4, 10, 115_000, 4 * GB, 6 * GB))["memory"].level == OK
    assert by_name(doc.check_workers_setup(4, 10, 115_000, None, None))["memory"].level == OK
    # before any run the number of tokens is the market budget's upper bound: never a FAIL
    c = by_name(doc.check_workers_setup(4, 10, 200_000, 8 * GB, None, tokens_from_budget=True))["memory"]
    assert c.level == WARN and "upper bound" in c.detail


def test_read_available_memory_gives_a_number_here():
    n = doc.read_available_memory()
    assert n is None or n > 0


def _status(workers):
    return {"process": {"role": "coordinator"}, "workers": workers}


def test_every_worker_alive_down_and_restarting_in_a_loop():
    ok = _status([{"index": 0, "alive": True, "state": "running", "restarts": 0},
                  {"index": 1, "alive": True, "state": "running", "restarts": 1}])
    assert doc.check_worker_processes(ok, True, {}, 2)[0].level == OK
    down = _status([{"index": 0, "alive": True, "state": "running"},
                    {"index": 1, "alive": False, "state": "restarting", "restarts": 1}])
    c = doc.check_worker_processes(down, True, {}, 2)[0]
    assert c.level == WARN and c.data["down"] == [1] and "w1 restarting" in c.detail
    loop = _status([{"index": 0, "alive": True, "state": "running", "restarts": 5}])
    c = doc.check_worker_processes(loop, True, {}, 2)[0]
    assert c.level == WARN and "in a loop" in c.remedy
    stopping = _status([{"index": 0, "alive": False, "state": "stopping"}])
    assert doc.check_worker_processes(stopping, True, {}, 2)[0].level == OK


def test_a_worker_lock_held_without_a_coordinator_is_an_orphan():
    c = doc.check_worker_processes(None, False, {"worker-0.lock": False, "worker-1.lock": True}, 2)[0]
    assert c.level == FAIL and c.data["held"] == ["worker-1.lock"] and "never delete a lock file" in c.remedy
    assert doc.check_worker_processes(None, False, {"worker-0.lock": False}, 2)[0].level == OK
    # held while the coordinator runs: its own workers
    assert doc.check_worker_processes(_status([]), True, {"worker-0.lock": True}, 2)[0].level == OK


def test_run_checks_sees_a_held_worker_lock_and_k(tmp_path):
    data = tmp_path / "data"
    settings = Settings(general={"data_dir": str(data), "db_path": str(data / "apab.db")},
                        observe={"workers": 2})
    wdir = data / "observe" / "workers"
    wdir.mkdir(parents=True)
    write_json_atomic(data / "observe" / "status.json", {"state": "stopped"})
    lock = MonitorLock(Path(wdir / "worker-0.lock"))
    lock.acquire()
    try:
        checks = by_name(doc.run_checks(settings, config_path="c.toml", offline=True, env={}, port=1))
        assert checks["worker_procs"].level == FAIL
        assert checks["workers"].data["workers"] == 2 and "memory" in checks
    finally:
        lock.release()
    checks = by_name(doc.run_checks(settings, config_path="c.toml", offline=True, env={}, port=1))
    assert checks["worker_procs"].level == OK
