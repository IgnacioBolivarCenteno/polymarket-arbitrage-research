"""The CPU ledger (apab.observe.cpu_ledger): the sections and threads add up, each section on
a fake clock, the frames with Python's sockets and with the core's (fake actors), the thread
figures of a reload (one process and a worker process), the status text line."""

from __future__ import annotations

import asyncio
import sys
import time

import observe_worker_fakes as fakes
import pytest
from test_observe_runtime import build, gap_runtime, no_trading, stop, wait_for  # noqa: F401 - (a fixture)
from test_ws import book, drain, make_feed, started

from apab.observe import cpu_ledger
from apab.observe.cpu_ledger import LEDGER, cpu_line, diff
from apab.observe.eval_sched import PassStats, run_pass
from apab.observe.stall import in_thread
from apab.observe.status import StatusPublisher, assess, read_json, render


@pytest.fixture(autouse=True)
def _fresh_ledger():
    LEDGER.reset()
    yield
    LEDGER.reset()


class Steps:
    """A perf_counter that advances ``step`` at each reading."""

    def __init__(self, step: float):
        self.t = 100.0
        self.step = step
        self.calls = 0

    def __call__(self) -> float:
        self.t += self.step
        self.calls += 1
        return self.t


def add_up(cpu: dict) -> None:
    """Sections + other = the loop thread's CPU; threads + other = the process's."""
    assert sum(cpu["loop"].values()) == pytest.approx(cpu["threads"]["loop"], abs=0.003)
    assert sum(cpu["threads"].values()) == pytest.approx(cpu["process_s"], abs=0.003)


# ------------------------------------------------------------------------------- the object


def test_the_sections_and_the_threads_add_up_and_the_counts_sit_beside_them():
    led = cpu_ledger.CpuLedger()
    led.add("frames", 2.0, 1000)
    led.add("evaluations", 3.0, 50)
    led.add("tick", 0.5)
    led.add("status", 0.25)
    led.count("flush", 4)
    led.thread_cpu("reload", 1.5)
    led.thread_cpu("flush", 0.5)
    cpu = led.snapshot(archive_cpu_s=0.75, loop_cpu_s=8.0, process_cpu_s=12.0)
    assert cpu["loop"] == {"frames": 2.0, "evaluations": 3.0, "tick": 0.5, "status": 0.25, "other": 2.25}
    assert cpu["threads"] == {"loop": 8.0, "reload": 1.5, "archive": 0.75, "flush": 0.5, "other": 1.25}
    assert cpu["counts"] == {"frames": 1000, "evaluations": 50, "ticks": 1, "status_builds": 1, "flushes": 4}
    add_up(cpu)
    # the real clocks, read on this thread: still adds up
    add_up(led.snapshot())
    later = led.snapshot(loop_cpu_s=10.0, process_cpu_s=15.0)
    d = diff(later, cpu)
    assert d["process_s"] == 3.0 and d["threads"]["loop"] == 2.0 and d["loop"]["other"] == 2.0
    assert d["counts"]["frames"] == 0


def test_the_status_line_gives_shares_of_the_process():
    cpu = {"process_s": 1000.0, "threads": {"loop": 810.0, "reload": 90.0, "archive": 40.0, "status": 1.0,
                                            "other": 59.0},
           "loop": {"frames": 220.0, "evaluations": 310.0, "tick": 20.0, "status": 2.0, "other": 258.0}}
    assert cpu_line(cpu) == ("cpu: 1,000 s; loop 81% (frames 22%, evaluations 31%, tick 2%, other 26%), "
                             "reload 9%, archive 4%, other 6%")
    assert cpu_line({}) is None
    status = {"state": "running", "written_ms": 1, "process": {"pid": 1, "heartbeat_ms": 1, "cpu": cpu},
              "workers": [{"index": 0, "cpu": cpu}, {"index": 1}]}
    lines = render(status, assess(status, now_ms=1), None, None)  # type: ignore[arg-type]
    assert lines.count(cpu_line(cpu)) == 1
    assert [x for x in lines if x.startswith("cpu w")] == [cpu_line(cpu, "cpu w0")]


# ------------------------------------------------------------------------------- the sections


def test_the_evaluation_holds_are_the_evaluations_section():
    times = iter([0.0, 0.3, 0.6, 0.7, 1.0, 1.2])  # start, after r0, r1 (yield), held_from, after r2, end

    def tick() -> float:
        return next(times)

    async def evaluate(rid: str) -> None:
        pass

    async def give() -> None:
        pass

    stats = PassStats()
    asyncio.run(run_pass(["r0", "r1", "r2"], evaluate, budget_s=0.5, clock=tick, yield_=give, stats=stats))
    # holds: 0.0 -> 0.6 (r0, r1; then the yield), 0.7 -> 1.2 (r2)
    assert LEDGER.sections["evaluations"] == pytest.approx(0.6 + 0.5)
    assert LEDGER.counts["evaluations"] == 3 and stats.yields == 1


def test_the_tick_status_and_delay_rechecks_on_a_fake_clock(tmp_path, monkeypatch):
    box, _clocks = gap_runtime(tmp_path)
    rt = box.rt
    fake = Steps(0.01)
    monkeypatch.setattr(time, "perf_counter", fake)
    rt.tick()
    assert LEDGER.sections["tick"] == pytest.approx(sum(rt.tick_steps.values()) / 1000.0)
    assert LEDGER.sections["tick"] > 0 and LEDGER.counts["tick"] == 1

    class Rt:
        def collect_status(self, thread: bool) -> dict:
            return {}

    pub = StatusPublisher(Rt(), tmp_path / "s.json", every_s=1.0, wall_ms=lambda: 1)
    pub.snapshot()
    assert LEDGER.sections["status"] == pytest.approx(0.01)

    box.observer.due_rechecks = lambda now_ms: ["nr-small", "nr-small"]
    asyncio.run(rt.run_delay_rechecks())
    assert LEDGER.counts["evaluations"] == 2 and LEDGER.sections["evaluations"] > 0
    rt._close_session("stopped")


async def test_python_sockets_time_every_frame(monkeypatch):
    feed, store, connector, _, _ = make_feed()
    if type(feed.sockets).__name__ == "CoreSockets":  # (APAB_TEST_CORE_SOCKETS=rust: the drain test below)
        pytest.skip("the suite runs with the core's sockets")
    fake = Steps(0.002)
    monkeypatch.setattr(time, "perf_counter", fake)
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        for _ in range(5):
            conn.feed(book("a", [("0.40", "1")], [("0.60", "1")]))
        await drain(conn)
    finally:
        await run.__aexit__()
    assert LEDGER.frames == 5 and store.get("a") is not None
    assert LEDGER.frames_s == pytest.approx(5 * 0.002)  # (nothing in a frame reads perf_counter)


async def test_with_the_core_sockets_the_drain_time_is_the_frames_section(monkeypatch):
    from core_net_fake import wrap_feeds

    wrap_feeds(monkeypatch)
    feed, store, connector, _, _ = make_feed()
    cs = feed.sockets
    assert type(cs).__name__ == "CoreSockets"
    fake = Steps(0.003)
    monkeypatch.setattr(time, "perf_counter", fake)
    run = await started(feed, connector, ["a"])
    try:
        conn = connector.conns[0]
        for _ in range(4):
            conn.feed(book("a", [("0.40", "1")], [("0.60", "1")]))
        await drain(conn)
        await wait_for(lambda: cs.frames_handled >= 4)
    finally:
        await run.__aexit__()
    drains = sum(1 for _ in cs._drains)
    assert LEDGER.frames == cs.frames_handled == 4
    assert drains >= 1 and LEDGER.frames_s >= drains * 0.003  # each drain: its two readings at least


# ------------------------------------------------------------------------------- threads


async def test_a_thread_job_counts_under_its_name():
    def burn() -> int:
        t = time.thread_time()
        x = 0
        while time.thread_time() - t < 0.05:
            x += 1
        return x

    await in_thread("reload", burn)
    cpu = LEDGER.snapshot()
    assert cpu["threads"]["reload"] >= 0.05
    add_up(cpu)


async def test_a_run_with_a_reload_shows_the_reload_thread_and_section(tmp_path, no_trading):  # noqa: F811
    box = build(tmp_path, reload_interval_s=0.05)
    task = asyncio.create_task(box.rt.run())
    # (the sections are rounded to a millisecond: on a fast machine one reload's part on the loop is
    # under that, so wait until the reloads, one every 50 ms, add up to a visible figure)
    def shown() -> bool:
        if not (box.rt.stats.reloads >= 1 and box.observer is not None and box.observer.ticks > 1):
            return False
        seen = box.rt.status_publisher.snapshot()["process"]["cpu"]
        return seen["threads"].get("reload", 0) > 0 and seen["loop"].get("reload", 0) > 0

    await wait_for(shown, task)
    doc = box.rt.status_publisher.snapshot()
    await stop(box, task)
    cpu = doc["process"]["cpu"]
    assert cpu["threads"]["reload"] > 0 and cpu["loop"]["reload"] > 0 and cpu["counts"]["reloads"] >= 1
    assert "tick" in cpu["loop"] and cpu["counts"]["ticks"] >= 1
    add_up(cpu)


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
def test_every_worker_status_has_its_ledger_with_the_reload_thread(tmp_path):
    from apab.observe.workers import Coordinator, worker_status_path
    from apab.storage.db import Database

    settings = fakes.make_settings(tmp_path, workers=2)
    db = Database(settings.general.db_path)
    fakes.seed(db)
    co = Coordinator(settings, db, parts="observe_worker_fakes:parts", start_method="spawn", reload_interval_s=1000.0,
                     check_s=0.1, status_interval_s=0.2)
    status_path = settings.data_path / "observe" / "status.json"

    def ready() -> bool:
        st = read_json(status_path) or {}
        ws = st.get("workers") or []
        return len(ws) == 2 and all((w.get("cpu") or {}).get("threads", {}).get("reload", 0) > 0 for w in ws)

    async def scenario() -> dict:
        task = asyncio.create_task(co.run(None))
        deadline = time.monotonic() + 60
        while not ready():
            assert not task.done() and time.monotonic() < deadline, "no ledger in the workers' entries"
            await asyncio.sleep(0.1)
        st = read_json(status_path)
        co.stop()
        await asyncio.wait_for(task, 30)
        return st

    st = asyncio.run(scenario())
    db.close()
    assert "cpu" in st["process"] and st["process"]["cpu"]["threads"]["loop"] > 0
    for i in (0, 1):
        own = read_json(worker_status_path(settings.general.data_dir, i))["process"]["cpu"]
        assert own["threads"]["reload"] > 0
        add_up(own)
    lines = render(st, assess(st, now_ms=co._wall_ms()), None, status_path)
    assert sum(1 for x in lines if x.startswith("cpu w")) == 2 and any(x.startswith("cpu: ") for x in lines)


def test_the_gap_costs_per_shape_are_in_the_ledger():
    from types import SimpleNamespace

    from apab.observe.status import _gap_costs

    counters = {"evals": 5, "gaps": 4, "gap_us": 123.456, "gap_us_lp": 100.04, "gaps_lp": 1, "relationships_lp": 2,
                "gaps_chain": 3, "windows_opened": 7}
    rt = SimpleNamespace(observer=SimpleNamespace(counters=lambda: counters))
    assert _gap_costs(rt) == {"evals": 5, "gaps": 4, "gap_us": 123.5, "gap_us_lp": 100.0, "gaps_lp": 1,
                              "relationships_lp": 2, "gaps_chain": 3}
    assert _gap_costs(SimpleNamespace(observer=None)) is None
