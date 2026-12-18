"""The worker processes at the moments between states, each with its scenario.

* a worker process of a coordinator that died (SIGKILL) and that does not stop at once (frozen:
  SIGSTOP; or a slow stop) must not write into the NEXT session (its coverage would reach past the
  new session's start and overlap the new worker's interval of the same relationship, its window
  closed "restart" would be reopened and closed again): every worker holds a lock of its index and
  the next coordinator waits for (then kills) such an orphan before it closes anything;
* after a sleep of the machine (every process stopped together) the coordinator does not kill
  workers as "hung" although their heartbeats are as old as the sleep: one sleep is told as a sleep
  by every worker, never as a crash + worker_down. Same for the supervisor and the coordinator;
* a window is not seen "after" a sleep on the books the sleep left behind (an evaluation on the
  wake before the tick saw the sleep), so its duration never includes the sleep;
* the study report counts a sleep once, not K + 1 times (the coordinator's gap and each worker's copy);
* a dead worker's last status numbers are not summed into the totals; a coordinator alive with
  every worker down does not read HEALTHY;
* a relationship's saved state (open positions, ground truth, the landscape's hour) is never held
  by one worker while another follows it (it came back to another worker, or worker 0 restored it
  at its start): the worker that followed it last keeps it, and a hand-over is a move.
"""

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

import observe_worker_fakes as fakes
import pytest

from apab.observe.status import assess, read_json
from apab.observe.store import ObservationStore
from apab.observe.workers import Coordinator, WorkerRole, worker_lock_path

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")

HERE = Path(__file__).resolve().parent
PATHS = [str(HERE.parent / "src"), str(HERE)]
T0 = 1_790_000_000_000

SCRIPT = """
import asyncio, json, sys
sys.path[:0] = {paths!r}
import observe_worker_fakes as fakes
from pathlib import Path
from apab.observe.workers import Coordinator
from apab.storage.db import Database

def main():
    settings = fakes.make_settings(Path({tmp!r}), **json.loads({over!r}))
    db = Database(settings.general.db_path)
    fakes.seed(db)
    co = Coordinator(settings, db, parts="observe_worker_fakes:parts", start_method="spawn", reload_interval_s=1000.0,
                     check_s=0.1, status_interval_s=0.2, install_signal_handlers=True)
    asyncio.run(co.run(None))

if __name__ == "__main__":
    main()
"""


def q(path: Path, sql: str, params=()) -> list[sqlite3.Row]:
    conn = sqlite3.connect(path, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def gone(pid: int) -> bool:
    try:
        with open(f"/proc/{pid}/stat") as fh:
            return fh.read().split()[2] == "Z"
    except OSError:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        return False


def wait_for(cond, timeout: float, what: str) -> None:
    deadline = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < deadline, f"timed out: {what}"
        time.sleep(0.1)


def start(tmp_path: Path, **over) -> subprocess.Popen:
    script = tmp_path / "coordinator.py"  # a file: "spawn" re-imports the main module in each worker
    script.write_text(SCRIPT.format(paths=PATHS, tmp=str(tmp_path), over=json.dumps({"workers": 2, **over})))
    return subprocess.Popen([sys.executable, str(script)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            start_new_session=True)


def overlaps(path: Path) -> list[tuple[int, int]]:
    rows = q(path, "SELECT id, relationship_id, start_ms, COALESCE(end_ms, 9e18) AS e FROM obs_coverage "
                   "ORDER BY relationship_id, start_ms")
    return [(a["id"], b["id"]) for a, b in zip(rows, rows[1:], strict=False)
            if a["relationship_id"] == b["relationship_id"] and a["e"] > b["start_ms"]]


def test_an_orphan_worker_never_writes_into_the_next_session(tmp_path):
    """Worker 0 frozen (SIGSTOP), its coordinator SIGKILLed, the next coordinator started at once
    (what the supervisor does): it waits for the orphan, kills it, and only then closes what the
    dead session left and starts its own workers. Nothing overlaps; the frozen worker writes
    nothing after its relationship is covered by the next session."""
    obs_db = tmp_path / "data" / "observe.db"
    status = tmp_path / "data" / "observe" / "status.json"
    first = start(tmp_path, stop_timeout_s=2.0)
    try:
        def ready() -> bool:
            st = read_json(status) or {}
            alive = [w for w in st.get("workers") or [] if w.get("alive")]
            return (len(alive) == 2 and obs_db.exists()
                    and q(obs_db, "SELECT COUNT(*) AS n FROM obs_coverage WHERE end_ms IS NULL")[0]["n"] == 2)

        wait_for(ready, 60, "first session running")
        pids = {w["index"]: w["pid"] for w in read_json(status)["workers"]}
        os.kill(pids[0], signal.SIGSTOP)
        os.kill(first.pid, signal.SIGKILL)
        first.wait(10)
    except BaseException:
        first.kill()
        raise
    second = start(tmp_path, stop_timeout_s=2.0)
    try:
        wait_for(lambda: gone(pids[0]), 30, "the orphan killed by the next coordinator")
        wait_for(lambda: len(q(obs_db, "SELECT id FROM obs_sessions")) == 2
                 and q(obs_db, "SELECT COUNT(*) AS n FROM obs_coverage WHERE end_ms IS NULL")[0]["n"] == 2,
                 60, "second session covering both")
    finally:
        with_pg = os.getpgid(second.pid) if second.poll() is None else None
        if with_pg is not None:
            os.killpg(with_pg, signal.SIGTERM)
        second.wait(30)
    s1, s2 = [dict(r) for r in q(obs_db, "SELECT id, started_ms, ended_ms, end_reason FROM obs_sessions ORDER BY id")]
    assert s1["end_reason"].startswith("crash") and s1["ended_ms"] <= s2["started_ms"]
    assert overlaps(obs_db) == []
    for table, col in (("obs_coverage", "COALESCE(end_ms, start_ms)"), ("obs_windows", "COALESCE(closed_ms, last_seen_ms)")):
        late = q(obs_db, f"SELECT COUNT(*) AS n FROM {table} WHERE session_id = ? AND {col} > ?", (s1["id"], s2["started_ms"]))
        assert late[0]["n"] == 0, table
    frozen = q(obs_db, "SELECT end_reason FROM obs_coverage WHERE session_id = ? AND worker = 0", (s1["id"],))
    assert [r["end_reason"] for r in frozen] == ["crash"]  # the next start closed it; nobody reopened it
    assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_coverage WHERE end_ms IS NULL")[0]["n"] == 0


def test_a_worker_waits_for_the_previous_process_of_its_index(tmp_path):
    from apab.runtime.core import MonitorAlreadyRunning, MonitorLock

    settings = fakes.make_settings(tmp_path, workers=2, stop_timeout_s=0.3)
    role = WorkerRole(index=1, count=2, session_id=1, status_path=tmp_path / "w.json", settings=settings)
    held = MonitorLock(worker_lock_path(settings.general.data_dir, 1))
    held.acquire()  # (another holder in this process: flock locks are per open file)
    t0 = time.monotonic()
    with pytest.raises(MonitorAlreadyRunning):
        role.take_lock()
    assert time.monotonic() - t0 >= 0.3  # it waited
    held.release()
    lock = role.take_lock()
    assert lock.held()
    lock.release()


class _Proc:
    def __init__(self, pid: int) -> None:
        self.pid, self.exitcode, self.killed = pid, None, False

    def is_alive(self) -> bool:
        return not self.killed

    def kill(self) -> None:
        self.killed, self.exitcode = True, -9

    def join(self, _timeout: float | None = None) -> None:
        return None


def _coordinator(tmp_path: Path, clock: list[float], **observe) -> Coordinator:
    settings = fakes.make_settings(tmp_path, workers=2, hang_timeout_s=60.0, **observe)
    return Coordinator(settings, None, clock=lambda: clock[0], wall_ms=lambda: int(T0 + clock[0] * 1000),
                       check_s=0.5)


def test_a_sleep_of_the_machine_does_not_kill_the_workers_as_hung(tmp_path):
    clock = [0.0]
    co = _coordinator(tmp_path, clock)
    co._open_gap = lambda *a, **k: 1  # (no observe.db here)
    co._close_gap = lambda *a, **k: None
    gone_calls = []

    async def worker_gone(w, why, code):
        gone_calls.append((w.index, why))
        w.proc, w.next_start = None, None
    co._worker_gone = worker_gone
    procs = [_Proc(1000), _Proc(1001)]
    for w in co.workers:
        w.proc, w.started_mono, w.started_ms = procs[w.index], 0.0, T0
        w.last_doc = {"state": "running", "process": {"pid": w.pid, "heartbeat_ms": T0}}

    async def check(at: float) -> None:
        clock[0] = at
        co._check_sleep(at, co._wall_ms())
        await co._check_workers(at)

    asyncio.run(check(0.0))
    asyncio.run(check(500.0))  # every process stood still for 500 s: one sleep, no kill
    assert gone_calls == [] and not any(w.proc.killed for w in co.workers) and co._woke is not None
    for t in range(501, 559):  # within the hang limit since the wake: still waiting for their heartbeats
        asyncio.run(check(float(t)))
    assert gone_calls == []
    for w in co.workers[1:]:
        w.last_doc["process"]["heartbeat_ms"] = int(T0 + 558_000)
    for t in range(559, 566):  # 65 s after the wake: worker 0 never showed a heartbeat: hung for real
        asyncio.run(check(float(t)))
    assert gone_calls == [(0, "hang")] and procs[0].killed and not procs[1].killed


def test_the_supervisor_gives_a_child_the_hang_limit_after_a_sleep(tmp_path):
    from apab.observe.supervisor import Supervisor

    clock = [0.0]
    obs = tmp_path / "observe"
    obs.mkdir()
    sup = Supervisor(command=["true"], observe_path=obs, hang_timeout_s=60.0, clock=lambda: clock[0],
                     wall_ms=lambda: int(T0 + clock[0] * 1000))

    class Child:
        pid = 4242
    sup.child, sup.child_started, sup.child_started_ms = Child(), 0.0, T0
    (obs / "status.json").write_text(json.dumps({"state": "running", "process": {"pid": 4242, "heartbeat_ms": T0}}))
    assert not sup._hung(0.0)
    clock[0] = 1.0
    assert not sup._hung(1.0)
    clock[0] = 400.0  # a sleep: nothing ran for 399 s
    assert not sup._hung(400.0)
    for t in range(401, 460):  # within the hang limit from the wake
        clock[0] = float(t)
        assert not sup._hung(float(t))
    clock[0] = 470.0  # 70 s after the wake without a new heartbeat: hung
    assert sup._hung(470.0)


def test_a_sleep_counts_once_in_the_study_report(tmp_path):
    from apab.observe.analysis import _coverage, _reading, _sessions

    hour = 3_600_000
    p = tmp_path / "observe.db"
    s = ObservationStore(p, id_slot=0, id_stride=3)
    sid = s.start_session(apab_version="t", settings={}, started_ms=T0)
    s.end_session(sid, ended_ms=T0 + 10 * hour, reason="stopped", counters={})
    detail = {"wall_s": 3600.0, "monotonic_s": 1.0}
    for worker in (None, 0, 1):  # the coordinator's gap and each worker's own
        row = {"session_id": sid, "kind": "sleep", "start_ms": T0 + 5 * hour, "end_ms": T0 + 6 * hour,
               "detail": detail}
        if worker is not None:
            row["worker"] = worker
        s.insert("obs_gaps", row)
    s.flush()
    s.close()
    with _reading(p) as r:
        cov = _coverage(r, _sessions(r), T0, T0 + 10 * hour)
    sleep = {k["kind"]: k for k in cov["gaps"]}["sleep"]
    assert sleep["gaps"] == 1 and sleep["worker_gaps"] == 2 and sleep["hours"] == pytest.approx(1.0)
    assert sleep["suspends"] == 1 and sleep["stalls"] == 0


def test_a_dead_worker_is_not_counted_and_none_at_work_is_unhealthy(tmp_path):
    clock = [10.0]
    co = _coordinator(tmp_path, clock)
    now = int(T0 + 10_000)
    for w in co.workers:
        w.proc = _Proc(2000 + w.index)
        w.last_doc = {"state": "running", "process": {"pid": w.pid, "heartbeat_ms": now, "status_every_s": 0.2},
                      "feed": {"tokens_subscribed": 4, "tokens_usable": 4},
                      "universe": {"relationships_tracked": 1}}
    co._state = "running"
    co.workers[1].proc.kill()
    co.workers[1].next_start = 99.0
    doc = co.status_doc()
    assert doc["feed"]["tokens_subscribed"] == 4 and doc["universe"]["relationships_tracked"] == 1
    v = assess(doc, now_ms=now, alive=lambda pid: True)
    assert v["healthy"] and v["workers_down"] == [1]
    co.workers[0].proc.kill()
    doc = co.status_doc()
    v = assess(doc, now_ms=now, alive=lambda pid: True)
    assert not v["healthy"] and v["exit_code"] == 1 and v["workers_down"] == [0, 1]
    from apab.observe.status import render

    assert render(doc, v, None, tmp_path)[0].startswith("observer: NO WORKER AT WORK")
    co._startup_gap = 1  # while the session starts, no worker is at work yet: not a fault
    assert assess(co.status_doc(), now_ms=now, alive=lambda pid: True)["healthy"]


def test_the_worker_that_followed_a_relationship_last_keeps_its_state(tmp_path):
    p = tmp_path / "observe.db"
    co = ObservationStore(p, id_slot=0, id_stride=3)
    co.record_assignment(7, 100, [{"relationship_id": "a", "worker": 0, "reason": "start"},
                                  {"relationship_id": "b", "worker": 1, "reason": "start"}], {})
    co.record_assignment(7, 200, [], {"b": "left"})  # b left the universe: worker 1 still holds its state
    settings = fakes.make_settings(tmp_path, workers=2)
    roles = [WorkerRole(index=i, count=2, session_id=7, status_path=tmp_path / f"{i}.json", settings=settings)
             for i in (0, 1)]
    for role in roles:
        role.refresh(co)
    assert roles[1].owns("b") and not roles[0].owns("b")
    assert roles[0].owns("never-followed") and not roles[1].owns("never-followed")
    co.close()


def test_an_evaluation_on_the_wake_records_the_sleep_first(tmp_path):
    """The first evaluation after a sleep (a book frame arrived before the next tick): the sleep
    is recorded first, so that the open windows close at their sighting BEFORE it (not at one on
    the books the sleep left behind)."""
    from test_observe_runtime import Clocks, build

    clocks = Clocks()
    box = build(tmp_path, clock=lambda: clocks.mono, wall_ms=lambda: clocks.wall, tick_interval_s=1.0)
    rt = box.rt
    rt._open_session()
    calls: list[str] = []
    rt.observer.on_sleep = lambda start, end: calls.append("sleep")
    rt.observer.observe = lambda rid, store, **kw: calls.append("observe")
    rt.evaluators = {"r": object()}
    rt.tick()
    asyncio.run(rt.process_relationship("r", force=True))
    assert calls == ["observe"]
    clocks.advance(1, wall_seconds=300)  # macOS: the monotonic clock stood still, the wall clock did not
    asyncio.run(rt.process_relationship("r", force=True))
    assert calls == ["observe", "sleep", "observe"]
    rt.tick()  # the tick does not record it a second time
    assert calls == ["observe", "sleep", "observe"]


def test_a_relationship_coming_back_to_another_worker_is_handed_over_by_a_restart(tmp_path):
    """nr-b leaves the universe from its worker (which keeps its state: ground truth, positions,
    the hour), then comes back joined to nr-a's component in the other worker: both workers are
    restarted (a move), so that never two processes hold nr-b; its ground-truth row continues."""
    from apab.models import Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
    from apab.storage.db import Database

    settings = fakes.make_settings(tmp_path, workers=2)
    db = Database(settings.general.db_path)
    fakes.seed(db)
    obs_db = settings.data_path / "observe.db"
    co = Coordinator(settings, db, parts="observe_worker_fakes:parts", start_method="spawn", reload_interval_s=1000.0,
                     check_s=0.1, status_interval_s=0.2)

    def open_cov() -> dict[str, int]:
        if not obs_db.exists():
            return {}
        return {r["relationship_id"]: r["worker"] for r in
                q(obs_db, "SELECT relationship_id, worker FROM obs_coverage WHERE end_ms IS NULL")}

    async def until(cond, task, what):
        deadline = time.monotonic() + 60
        while not cond():
            if task.done():
                task.result()
            assert time.monotonic() < deadline, what
            await asyncio.sleep(0.1)

    def truth_b():
        rows = q(obs_db, "SELECT first_seen_ms, first_covered_ms FROM obs_rel_truth WHERE rid = 'nr-b'")
        return dict(rows[0]) if rows else None

    async def scenario() -> None:
        task = asyncio.create_task(co.run(None))
        await until(lambda: len(open_cov()) == 2 and (truth_b() or {}).get("first_covered_ms"), task, "covered")
        holder, other = co.assignment["nr-b"], co.assignment["nr-a"]
        assert holder != other
        before = truth_b()
        b = db.get_relationship("nr-b")
        b.status = RelationshipStatus.REJECTED
        db.save_relationship(b)
        await co._reload()
        assert "nr-b" not in co.assignment and co.moves == 0
        pids = {w.index: w.pid for w in co.workers}
        await until(lambda: "nr-b" not in open_cov(), task, "nr-b no longer followed")
        b.status = RelationshipStatus.VERIFIED
        db.save_relationship(b)
        db.save_relationship(Relationship(
            id="x-ab", kind=RelationshipKind.CROSS_EVENT, title="a1 implies b1",
            markets=[RelationshipMarket("p", "0xa1"), RelationshipMarket("q", "0xb1")], constraints=["p -> q"],
            status=RelationshipStatus.VERIFIED))
        await co._reload()
        assert co.assignment["nr-b"] == other and co.moves == 1  # handed over: a move
        await until(lambda: all(w.alive() and w.pid != pids[w.index] for w in co.workers), task, "both restarted")
        await until(lambda: open_cov().get("nr-b") == other, task, "nr-b covered by its new worker")
        after = truth_b()
        assert after["first_seen_ms"] == before["first_seen_ms"]
        assert after["first_covered_ms"] == before["first_covered_ms"]
        assert overlaps(obs_db) == []
        co.stop()
        await asyncio.wait_for(task, 30)

    asyncio.run(scenario())
    db.close()


PAIRS = [(f"x{i}", ca, cb, c, src) for i, (ca, cb, c, src) in enumerate(
    [(a, b, c, src) for a in ("0xa1", "0xa2") for b in ("0xb1", "0xb2") for c, src in
     (("p -> q", "llm:model-a"), ("p -> !q", "import:list"))])]


def _seed_pairs(db) -> None:
    from apab.models import Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus

    for rid, ca, cb, c, src in PAIRS:
        db.save_relationship(Relationship(id=rid, kind=RelationshipKind.CROSS_EVENT, title=rid, source=src,
                                          markets=[RelationshipMarket("p", ca), RelationshipMarket("q", cb)],
                                          constraints=[c], status=RelationshipStatus.VERIFIED))


DECISIONS = {
    "obs_panel": "SELECT relationship_id, stratum, u, panel_key FROM obs_panel ORDER BY relationship_id",
    "obs_panel_rates": "SELECT stratum, pi FROM obs_panel_rates ORDER BY stratum",
    "obs_verify_sample_rates": "SELECT grp, q, keys, target, reason FROM obs_verify_sample_rates ORDER BY grp, id",
    "sample requests": "SELECT rid, panel_key, trigger, def_hash, stratum, pi, u, q, sample_group, provenance "
                       "FROM obs_verify_requests WHERE trigger = 'sample' ORDER BY rid",
}


def test_panel_and_sample_with_workers_are_those_of_one_process(tmp_path):
    """The same catalog and seeds: the panel decisions, the panel rates, the verification sample's
    rates and its requests are identical with K = 2 worker processes and with one process."""
    from apab.observe.runtime import ObserveRuntime
    from apab.storage.db import Database

    observe = {"panel_rates": {"default": 0.5, "pair|*|*": 0.7}, "verify_sample_per_group": 2}
    got = {}
    for k in (1, 2):
        settings = fakes.make_settings(tmp_path / f"k{k}", workers=k, **observe)
        db = Database(settings.general.db_path)
        fakes.seed(db)
        _seed_pairs(db)
        if k == 1:
            rt = ObserveRuntime(settings, db, gamma=fakes.FakeGamma(), clob=fakes.FakeClob(),
                                feed_factory=fakes.FakeFeed, **fakes.WORKER_KWARGS)
            asyncio.run(rt.run(1.0))
        else:
            co = Coordinator(settings, db, parts="observe_worker_fakes:parts", start_method="spawn",
                             reload_interval_s=1000.0, check_s=0.1, status_interval_s=0.2)
            asyncio.run(co.run(3.0))
        db.close()
        path = settings.data_path / "observe.db"
        got[k] = {name: [tuple(r) for r in q(path, sql)] for name, sql in DECISIONS.items()}
    assert len(got[1]["obs_panel"]) == 2 + len(PAIRS) and got[1]["sample requests"]
    for name in DECISIONS:
        assert got[2][name] == got[1][name], name


def test_ids_never_clash_when_the_number_of_workers_changes_between_sessions(tmp_path):
    """Sessions with K = 4, then 2, then 6 (and a worker restarted mid-session, continuing its
    class): every id of every table stays unique, and each process keeps to its class."""
    p = tmp_path / "observe.db"
    ObservationStore(p).close()
    seen: list[tuple[int, int, int]] = []  # (id, slot, stride)
    for k in (4, 2, 6):
        stores = [ObservationStore(p, id_slot=0, id_stride=k + 1)] + [
            ObservationStore(p, worker=i, id_slot=i + 1, id_stride=k + 1, migrate=False) for i in range(k)]
        for n in range(3):
            for s in stores:
                gid = s.insert("obs_gaps", {"session_id": 1, "kind": "x", "start_ms": n})
                seen.append((gid, s.id_slot, s.id_stride))
            stores[-1].flush()
        stores[1].close()  # worker 0 restarted mid-session: its new store continues in its class
        stores[1] = ObservationStore(p, worker=0, id_slot=1, id_stride=k + 1, migrate=False)
        for s in stores:
            seen.append((s.insert("obs_gaps", {"session_id": 1, "kind": "y", "start_ms": 9}), s.id_slot, s.id_stride))
        for s in stores:
            s.flush()
            s.close()
    ids = [i for i, _s, _k in seen]
    assert len(ids) == len(set(ids))
    assert all(i % stride == slot for i, slot, stride in seen)
    assert q(p, "SELECT COUNT(*) AS n FROM obs_gaps")[0]["n"] == len(ids)


def test_a_down_worker_is_an_open_outage_with_its_start_and_its_worker(tmp_path):
    """The status's ``gaps.open.worker_down`` says since when (it said ``since_ms: null``) and
    which worker, so the dashboard can show the outage's age and the worker."""
    clock = [10.0]
    co = _coordinator(tmp_path, clock)
    co._state = "running"
    co.workers[1].down_gap, co.workers[1].down_since_ms = 7, int(T0 + 5_000)
    co.workers[0].down_gap, co.workers[0].down_since_ms = 9, int(T0 + 8_000)
    g = co.status_doc()["gaps"]["open"]["worker_down"]
    assert g["since_ms"] == int(T0 + 5_000) and sorted(g["workers"]) == [0, 1]
