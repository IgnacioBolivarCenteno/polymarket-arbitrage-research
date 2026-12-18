"""The CPU ledger: where this process's CPU went since it started, always on, in its status
(``process.cpu``, docs/observe_status.md).

Two views, both cumulative since the process started (take the difference of two readings for a
period, :func:`diff`):

* by thread (``threads``, CPU seconds): ``loop`` (the event-loop thread's ``time.thread_time``,
  read by the loop itself when it builds the status), each job run through
  :func:`apab.observe.stall.in_thread` under its name (``reload``, ``flush``, ``status``,
  ``controller``, ... : the executor thread's ``time.thread_time`` around the job), ``archive``
  (the archive writer's own ``writer_cpu_s``) and ``other`` (``time.process_time`` minus all of
  these: the compiled core's I/O threads, executor jobs not run through ``in_thread``, the stall
  watchdog, the coordinator pipe watcher, jobs still running at the reading);
* the loop thread by section (``loop``, seconds of ``time.perf_counter`` around code that does
  not wait: CPU of the loop unless the thread was descheduled or waited for the interpreter
  lock): ``frames``, ``evaluations``, ``tick``, ``flush`` (only where the flush runs on the
  loop: the replay), ``status``, ``reload`` (installing a new universe); ``other`` is the loop
  thread's CPU minus their sum (sockets, TLS, the WebSocket protocol, asyncio, everything not
  timed). The sections never nest, so they add up.

One object per process (:data:`LEDGER`): the hot path adds two floats and an int per frame, no
lock (the sections are written by the loop thread only; ``thread_cpu`` takes a lock, once per job).
"""

from __future__ import annotations

import threading
import time
from collections.abc import Mapping
from typing import Any

SECTIONS = ("frames", "evaluations", "tick", "flush", "status", "reload")
# the count published beside each section's seconds
COUNT_NAMES = {"frames": "frames", "evaluations": "evaluations", "tick": "ticks", "flush": "flushes",
               "status": "status_builds", "reload": "reloads"}


class CpuLedger:
    """The process's ledger (see the module docstring)."""

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        # the frames section is the hot one: its own attributes (no dict lookup per frame)
        self.frames_s = 0.0
        self.frames = 0
        self.sections: dict[str, float] = {}
        self.counts: dict[str, int] = {}
        self.threads: dict[str, float] = {}
        self._lock = threading.Lock()

    def add(self, section: str, seconds: float, n: int = 1) -> None:
        """``seconds`` of the loop spent in ``section`` (``n``: how many units it did)."""
        if section == "frames":
            self.frames_s += seconds
            self.frames += n
            return
        self.sections[section] = self.sections.get(section, 0.0) + seconds
        self.counts[section] = self.counts.get(section, 0) + n

    def count(self, name: str, n: int = 1) -> None:
        """A count without loop seconds (a flush run in a thread: its CPU is the thread's)."""
        self.counts[name] = self.counts.get(name, 0) + n

    def thread_cpu(self, name: str, seconds: float) -> None:
        """A thread job's CPU (``time.thread_time`` difference read by the thread itself)."""
        with self._lock:
            self.threads[name] = self.threads.get(name, 0.0) + seconds

    def snapshot(self, *, archive_cpu_s: float | None = None, loop_cpu_s: float | None = None,
                 process_cpu_s: float | None = None) -> dict[str, Any]:
        """The ``process.cpu`` object. Call it ON the event-loop thread: ``loop_cpu_s`` defaults to
        this thread's ``time.thread_time``. Read in this order (threads, loop, process) so that
        ``other`` is never negative but for clock resolution."""
        with self._lock:
            jobs = dict(self.threads)
        if archive_cpu_s is not None:
            jobs["archive"] = jobs.get("archive", 0.0) + float(archive_cpu_s)
        loop = time.thread_time() if loop_cpu_s is None else float(loop_cpu_s)
        proc = time.process_time() if process_cpu_s is None else float(process_cpu_s)
        threads = {"loop": loop, **dict(sorted(jobs.items(), key=lambda kv: -kv[1]))}
        threads["other"] = proc - sum(threads.values())
        secs = {"frames": self.frames_s}
        secs.update((k, self.sections[k]) for k in SECTIONS if k in self.sections)
        secs.update((k, v) for k, v in self.sections.items() if k not in secs)
        timed = sum(secs.values())
        secs["other"] = loop - timed
        counts = {"frames": self.frames}
        counts.update((COUNT_NAMES.get(k, k), n) for k, n in self.counts.items())
        return {"process_s": round(proc, 3), "threads": {k: round(v, 3) for k, v in threads.items()},
                "loop": {k: round(v, 3) for k, v in secs.items()}, "counts": counts}


LEDGER = CpuLedger()


def diff(after: Mapping[str, Any], before: Mapping[str, Any]) -> dict[str, Any]:
    """``after - before`` of two :meth:`CpuLedger.snapshot` readings (a period's figures)."""
    def sub(a: Any, b: Any) -> dict[str, Any]:
        a, b = dict(a or {}), dict(b or {})
        return {k: round(v - (b.get(k) or 0), 3) if isinstance(v, float) else v - (b.get(k) or 0)
                for k, v in a.items() if isinstance(v, int | float)}

    return {"process_s": round(float(after.get("process_s") or 0.0) - float(before.get("process_s") or 0.0), 3),
            "threads": sub(after.get("threads"), before.get("threads")),
            "loop": sub(after.get("loop"), before.get("loop")),
            "counts": sub(after.get("counts"), before.get("counts"))}


def _pct(part: Any, whole: float) -> str:
    return f"{100.0 * part / whole:.0f}%" if isinstance(part, int | float) else "-"


def cpu_line(cpu: Mapping[str, Any], label: str = "cpu") -> str | None:
    """``cpu: 1,559 s; loop 81% (frames 22%, evaluations 31%, ..., other 24%), reload 9%, archive 4%,
    other 6%``: shares of the process's CPU since its start (None without a ledger)."""
    proc = cpu.get("process_s") if isinstance(cpu, Mapping) else None
    threads = cpu.get("threads") if isinstance(cpu, Mapping) else None
    if not isinstance(proc, int | float) or not isinstance(threads, Mapping):
        return None
    if proc <= 0:
        return f"{label}: {proc:,.0f} s"
    loop = cpu.get("loop") if isinstance(cpu.get("loop"), Mapping) else {}
    inner = ", ".join(f"{k} {_pct(v, proc)}" for k, v in loop.items()
                      if isinstance(v, int | float) and (k == "other" or 100.0 * v / proc >= 0.5))
    parts = [f"loop {_pct(threads.get('loop'), proc)}" + (f" ({inner})" if inner else "")]
    parts += [f"{k} {_pct(v, proc)}" for k, v in threads.items()
              if k not in ("loop", "other") and isinstance(v, int | float) and 100.0 * v / proc >= 0.5]
    parts.append(f"other {_pct(threads.get('other'), proc)}")
    return f"{label}: {proc:,.0f} s; " + ", ".join(parts)
