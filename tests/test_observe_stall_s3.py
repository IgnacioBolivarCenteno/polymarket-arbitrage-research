"""The stall recorder tells busy from waiting (apab.observe.stall): the loop thread's own CPU
over the stall, the other threads' stacks, the corrected ``cause`` (``gc<n>`` only when the
collections are most of the stall), and a thread holding the interpreter lock while the loop
reads sockets is NAMED."""

from __future__ import annotations

import asyncio
import gc
import logging
import socket
import subprocess
import sys
import threading
import time

from apab.observe.stall import StallRecorder, classify, in_thread
from apab.observe.status import merge_stalls


def _events(caplog, name: str) -> list[logging.LogRecord]:
    return [r for r in caplog.records if getattr(r, "event", None) == name]


def _hog(seconds: float) -> None:
    """CPU-bound pure Python: holds the interpreter lock except when forced to give it up."""
    end = time.perf_counter() + seconds
    x = 0
    while time.perf_counter() < end:
        x += 1


WRITER = (
    "import socket, sys, time\n"
    "ss = [socket.socket(fileno=int(f)) for f in sys.argv[2:]]\n"
    "end = time.time() + float(sys.argv[1])\n"
    "while time.time() < end:\n"
    "    for s in ss:\n"
    "        try:\n"
    "            s.send(b'x' * 200)\n"
    "        except OSError:\n"
    "            sys.exit(0)\n"
    "    time.sleep(0.001)\n"
)


def test_a_thread_holding_the_lock_while_the_loop_reads_sockets_is_named(caplog):
    """The convoy, offline: 20 socket pairs written by ANOTHER PROCESS every millisecond, the
    loop reading them (each read releases the interpreter lock), a CPU-bound thread for 1 s. The
    loop waits a switch interval at each read: stalls whose line says ``waiting``, the loop's own
    CPU far under the stall, and the thread by its name."""
    caplog.set_level(logging.WARNING, logger="apab.observe.stall")
    old = sys.getswitchinterval()
    sys.setswitchinterval(0.02)  # (CPython's 5 ms shows the same, less reliably on a busy CI machine)
    pairs = [socket.socketpair() for _ in range(20)]
    fds = [b.fileno() for _a, b in pairs]
    proc = subprocess.Popen([sys.executable, "-c", WRITER, "3", *map(str, fds)], pass_fds=fds)
    for _a, b in pairs:
        b.close()

    async def main() -> StallRecorder:
        loop = asyncio.get_running_loop()

        def ready(a: socket.socket) -> None:
            try:
                a.recv(65536)
            except BlockingIOError:
                return

        for a, _b in pairs:
            a.setblocking(False)
            loop.add_reader(a.fileno(), ready, a)
        rec = StallRecorder(100, poll_s=0.02)
        rec.start()
        try:
            await asyncio.sleep(0.3)
            await in_thread("hog", _hog, 1.0)
            await asyncio.sleep(0.3)
        finally:
            rec.stop()
            for a, _b in pairs:
                loop.remove_reader(a.fileno())
        return rec

    try:
        rec = asyncio.run(main())
    finally:
        sys.setswitchinterval(old)
        for a, _b in pairs:
            a.close()
        proc.wait(timeout=10)
    stalls = _events(caplog, "loop_stall")
    assert stalls, "no stall: the convoy did not show on this machine"
    waiting = [ev for ev in stalls if ev.state == "waiting"]
    assert waiting
    ev = max(waiting, key=lambda e: e.stall_ms)
    assert ev.cause == "thread:apab-hog" and ev.waiting_for == "apab-hog"
    assert ev.cpu_ms < 0.5 * ev.window_ms <= ev.proc_cpu_ms + 50
    assert any(t.startswith("apab-hog: ") and "_hog" in t for t in ev.threads)
    st = rec.status()
    assert st["states"]["waiting"] >= 1
    assert st["waiting_for"][0]["thread"] == "apab-hog"
    assert threading.current_thread().name == "MainThread"


def test_a_busy_loop_is_busy_and_keeps_its_job(caplog):
    caplog.set_level(logging.WARNING, logger="apab.observe.stall")
    rec = StallRecorder(150, poll_s=0.02)

    async def main() -> None:
        rec.start()
        await asyncio.sleep(0.12)
        _hog(0.5)
        await asyncio.sleep(0.2)
        rec.stop()

    asyncio.run(main())
    (ev,) = _events(caplog, "loop_stall")
    assert ev.state == "busy" and ev.cpu_ms >= 0.6 * ev.window_ms
    assert ev.cause == "main" and ev.waiting_for is None and ev.threads == []
    assert set(ev.ru) == {"nivcsw", "majflt", "nvcsw"}


def test_a_collection_inside_a_stall_is_not_its_cause_unless_most_of_it(caplog):
    """gc_ms 1.9 of a 284 ms stall must not label it ``gc``: the cause is the job; ``gc<n>``
    only when the collections on the loop thread are at least half of the stall."""
    caplog.set_level(logging.WARNING, logger="apab.observe.stall")
    rec = StallRecorder(100, poll_s=0.02)
    junk = [[i] for i in range(200_000)]

    async def mostly_work() -> None:
        gc.collect(0)  # a young collection inside, a few ms at most
        _hog(0.4)

    async def mostly_gc() -> None:
        t = time.perf_counter()
        while time.perf_counter() - t < 0.4:
            gc.collect(2)

    async def main() -> None:
        rec.start()
        await asyncio.sleep(0.12)
        await mostly_work()
        await asyncio.sleep(0.2)
        await mostly_gc()
        await asyncio.sleep(0.2)
        rec.stop()

    asyncio.run(main())
    del junk
    first, second = _events(caplog, "loop_stall")
    assert first.cause == "main" and first.gc_ms < 0.5 * first.stall_ms
    assert second.cause == "gc2" and second.gc_ms >= 0.5 * second.stall_ms


def test_a_process_the_system_did_not_run_is_not_run(caplog):
    """Neither the loop nor another thread computed during the stall (clocks injected: the
    process was descheduled, or page-ins): ``not_run``, whatever the loop's frame."""
    caplog.set_level(logging.WARNING, logger="apab.observe.stall")
    t = [0.0]
    rec = StallRecorder(100, clock=lambda: t[0], cpu=lambda: 1.0, proc_cpu=lambda: 2.0,
                        rusage=lambda: (int(t[0] * 10), int(t[0]), 0))
    rec._beat, rec._beat_cpu, rec.started = 0.0, rec._cpu_now(), True
    t[0] = 0.55
    rec._heartbeat()
    (ev,) = _events(caplog, "loop_stall")
    assert ev.state == "not_run" and ev.cause == "not_run" and ev.cpu_ms == 0.0
    assert ev.ru == {"nivcsw": 5, "majflt": 0, "nvcsw": 0}
    assert rec.status()["states"] == {"not_run": 1}


def test_classify_by_the_shares_of_the_window():
    assert classify(0.5, 0.45, 0.5) == "busy"
    assert classify(0.5, 0.02, 0.48) == "waiting"
    assert classify(0.5, 0.02, 0.05) == "not_run"
    assert classify(0.5, 0.2, 0.35) == "mixed"
    assert classify(0.5, None, 0.3) is None


def test_in_thread_names_the_thread_while_it_runs_and_puts_the_name_back():
    seen: list[str] = []

    async def main() -> None:
        await in_thread("probe", lambda: seen.append(threading.current_thread().name))
        await asyncio.to_thread(lambda: seen.append(threading.current_thread().name))

    asyncio.run(main())
    assert seen[0] == "apab-probe" and seen[1] != "apab-probe"


def test_the_coordinator_merges_the_states_and_the_threads_waited_for():
    a = {"last_hour": {"count": 2, "worst_ms": 400.0}, "session": {"count": 3, "worst_ms": 400.0},
         "causes": [{"cause": "thread:apab-reload", "n": 2, "worst_ms": 400.0}],
         "states": {"waiting": 2, "busy": 1},
         "waiting_for": [{"thread": "apab-reload", "n": 2, "worst_ms": 400.0}]}
    b = {"last_hour": {"count": 1, "worst_ms": 300.0}, "session": {"count": 1, "worst_ms": 300.0},
         "causes": [{"cause": "thread:apab-reload", "n": 1, "worst_ms": 300.0}],
         "states": {"waiting": 1}, "waiting_for": [{"thread": "apab-reload", "n": 1, "worst_ms": 300.0}]}
    m = merge_stalls({0: a, 1: b})
    assert m["states"] == {"waiting": 3, "busy": 1}
    assert m["waiting_for"] == [{"thread": "apab-reload", "n": 3, "worst_ms": 400.0}]


def test_a_slow_job_line_names_its_slow_steps(caplog):
    caplog.set_level(logging.WARNING, logger="apab.observe.stall")
    rec = StallRecorder(250)
    rec.started = True
    rec.job_steps["tick"] = lambda: {"coverage": 3.0, "observer.ladders_x4": 180.0, "feed": 12.5}
    rec.job_held("tick", 0.21, 0.21)
    (ev,) = _events(caplog, "job_slow")
    assert ev.steps == {"observer.ladders_x4": 180.0, "feed": 12.5}  # slowest first, the tiny ones left out
    assert "observer.ladders_x4 180 ms" in ev.getMessage()


def test_the_runtime_tick_times_its_steps(tmp_path):
    from test_observe_runtime import build

    box = build(tmp_path)
    rt = box.rt
    rt._open_session()
    rt.tick()
    assert {"sleep", "observer", "feed", "coverage", "gc_freeze"} <= set(rt.tick_steps)
    assert rt.stall.job_steps["tick"]() is rt.tick_steps


def test_the_landscape_checkpoint_of_a_later_worker_comes_later():
    from apab.observe.landscape import Landscape

    a, b = Landscape(None, flush_s=300.0), Landscape(None, flush_s=300.0)
    b.phase_ms = 75_000.0
    seen = {"a": [], "b": []}
    a._checkpoint = lambda now: seen["a"].append(now)
    b._checkpoint = lambda now: seen["b"].append(now)
    t0 = 1_800_000_000_000
    for s in range(0, 700):
        a.tick(t0 + s * 1000)
        b.tick(t0 + s * 1000)
    assert [x - t0 for x in seen["a"]] == [300_000, 600_000]
    assert [x - t0 for x in seen["b"]] == [375_000, 675_000]
