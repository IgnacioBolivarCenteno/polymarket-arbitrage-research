"""The stall recorder: what blocks the event loop, named on the running machine.

Always on in every observer process (``observe.stall_log_ms`` > 0, default 250 ms), and cheap:

* a heartbeat on the event loop (a ``call_later`` chain every :data:`BEAT_S`) notes the time it
  last ran; the gap between two beats, less the interval, is how long the loop did not turn;
* a watchdog thread looks every :data:`POLL_S`: once the loop has not turned for the threshold,
  it samples the loop thread's Python stack (``sys._current_frames``) a few times while the stall
  lasts (innermost frames, deduplicated with counts) and names the job the loop is in: the
  ``name`` of :meth:`apab.runtime.core.RuntimeCore._periodic` on the stack, else the outermost
  coroutine of the running task (``_eval_loop`` -> "evaluate", ...);
* ``gc.callbacks`` time every garbage collection (generation, pause, thread): a stall says which
  collections ran inside it, and the status totals per generation say what the collector costs;
* when the loop turns again, ONE ``loop_stall`` event is logged (duration, job, frames, gc,
  RSS), at most :data:`LINES_PER_HOUR` an hour (then counted only: ``suppressed``).

the line says whether the loop was BUSY or WAITING, and for whom. Each heartbeat notes the
loop thread's own CPU time (``time.thread_time``), the process's (``time.process_time``) and a
few ``getrusage`` counters; a stall's line carries their deltas over it (``cpu_ms``,
``proc_cpu_ms``, ``ru``) and a ``state``:

* ``busy``: the loop thread computed most of the stall (its frames say what);
* ``waiting``: it did not, but another thread of the process did (``proc_cpu_ms`` - ``cpu_ms``):
  it waited for the interpreter lock - every socket read releases it, and getting it back while
  a CPU-bound thread runs costs up to a switch interval (5 ms) each time; the watchdog samples
  EVERY thread's stack during the stall and names the one running Python code most often
  (``waiting_for``, ``threads``);
* ``not_run``: neither computed: the system did not run the process (other programs, page-ins:
  see ``ru.majflt`` / ``ru.nivcsw``), or it waited for something outside Python;
* ``mixed``: in between.

``cause`` is ``gc<n>`` only when the collections on the loop thread were at least half of the
stall; ``thread:<name>`` when it waited for that thread; ``not_run``; else the job (or the
outermost coroutine), else ``unknown``. The collections stay in their own fields.

Also :class:`TimedJob`: the time a coroutine holds the loop (its steps between awaits), so a job
that waits on a thread for long is not mistaken for one that blocks; a scheduled job that held
the loop over :data:`JOB_SLOW_S` logs ``job_slow``.

Nothing here changes what is observed or recorded; it only reads clocks and stacks.
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import logging
import math
import sys
import threading
import time
from collections import Counter, deque
from collections.abc import Callable, Coroutine, Generator
from typing import Any

from apab.observe.cpu_ledger import LEDGER

log = logging.getLogger(__name__)

BEAT_S = 0.05  # the heartbeat's interval on the loop
POLL_S = 0.05  # the watchdog's look
SAMPLES_MAX = 12  # stack samples taken in one stall
FRAMES_KEPT = 8  # innermost frames of a sample
STACKS_LOGGED = 3  # distinct stacks in the event (most frequent first)
LINES_PER_HOUR = 30  # loop_stall lines an hour at most (then counted only)
GC_KEPT = 256  # recent collections remembered (to find the ones inside a stall)
GC_SLOW_LOG_MS = 100.0  # a collection this long is logged by itself too (``gc_pause``), same hourly cap
JOB_SLOW_S = 0.1  # a scheduled job that held the loop this long logs job_slow
HOUR_S = 3600.0
CAUSES_KEPT = 10
THREAD_FRAMES = 4  # innermost frames of another thread's sample
BUSY_SHARE = 0.6  # the loop thread's CPU over the stall's window at least this: "busy"
OTHERS_SHARE = 0.4  # another thread's CPU (the process's less the loop's) at least this: "waiting"
STATES = ("busy", "waiting", "not_run", "mixed")
WAITING_KEPT = 5
STEPS_LOGGED = 6  # a job_slow line: its slowest steps
STEP_MIN_MS = 5.0  # ... of at least this
# a thread whose innermost Python frame is one of these is waiting, not running Python code
# (file suffix, function); the rest of the stack does not matter
_IDLE_FRAMES = (("threading.py", "wait"), ("threading.py", "_wait_for_tstate_lock"), ("threading.py", "join"),
                ("queue.py", "get"), ("selectors.py", "select"), ("concurrent/futures/thread.py", "_worker"),
                ("multiprocessing/connection.py", "_recv"), ("multiprocessing/connection.py", "poll"),
                ("multiprocessing/connection.py", "_poll"), ("multiprocessing/connection.py", "wait"),
                ("socketserver.py", "serve_forever"), ("ssl.py", "read"), ("socket.py", "accept"))

# outermost coroutine of a task -> the job's name in the events (others: the function's name)
TASK_NAMES = {"_eval_loop": "evaluate", "_resync_loop": "resync", "_reload_loop": "reload",
              "_resolution_loop": "resolutions", "_run_shard": "feed", "run_sweep": "sweep"}
_ASYNCIO_FILES = ("asyncio/", "asyncio\\", "selectors.py", "threading.py")
_PERIODIC = "_periodic"


def _short(path: str) -> str:
    for marker in ("/src/apab/", "/site-packages/", "/lib/python"):
        i = path.find(marker)
        if i >= 0:
            return path[i + len(marker):]
    return path.rsplit("/", 1)[-1]


def _rusage() -> tuple[int, int, int]:
    """(involuntary context switches, major page faults, voluntary context switches) of the
    process so far; zeros where ``resource`` is missing (Windows)."""
    try:
        import resource  # noqa: PLC0415 - not on Windows

        r = resource.getrusage(resource.RUSAGE_SELF)
        return int(r.ru_nivcsw), int(r.ru_majflt), int(r.ru_nvcsw)
    except Exception:  # noqa: BLE001
        return 0, 0, 0


def _idle(frame: Any) -> bool:
    """The thread waits (a lock, a queue, a select, an idle executor worker): its innermost
    Python frame is a known waiting point."""
    code = frame.f_code
    name, path = code.co_name, code.co_filename.replace("\\", "/")
    return any(name == fn and path.endswith(suffix) for suffix, fn in _IDLE_FRAMES)


def thread_stack(frame: Any) -> tuple[str, ...]:
    """The innermost :data:`THREAD_FRAMES` frames of another thread, as ``file:function:line``."""
    out: list[str] = []
    f = frame
    while f is not None and len(out) < THREAD_FRAMES:
        code = f.f_code
        out.append(f"{_short(code.co_filename)}:{code.co_name}:{f.f_lineno}")
        f = f.f_back
    return tuple(out)


def classify(window_s: float, cpu_s: float | None, proc_s: float | None) -> str | None:
    """busy / waiting / not_run / mixed (see the module docstring); None without the clocks."""
    if cpu_s is None or proc_s is None or window_s <= 0:
        return None
    if cpu_s >= BUSY_SHARE * window_s:
        return "busy"
    if proc_s - cpu_s >= OTHERS_SHARE * window_s:
        return "waiting"
    if proc_s < OTHERS_SHARE * window_s:
        return "not_run"
    return "mixed"


async def in_thread(name: str, fn: Callable[..., Any], /, *args: Any, **kw: Any) -> Any:
    """``asyncio.to_thread(fn, ...)`` with the executor thread named ``apab-<name>`` while it runs
    ``fn`` (the stall recorder names the thread a stalled loop waited for); the job's CPU goes to
    the CPU ledger under ``name`` (:mod:`apab.observe.cpu_ledger`)."""
    label = f"apab-{name}"

    def named() -> Any:
        t = threading.current_thread()
        old = t.name
        t.name = label
        cpu0 = time.thread_time()
        try:
            return fn(*args, **kw)
        finally:
            LEDGER.thread_cpu(name, time.thread_time() - cpu0)
            t.name = old

    named.__name__ = getattr(fn, "__name__", label)  # (what a test that counts the threaded calls sees)
    return await asyncio.to_thread(named)


def describe_stack(frame: Any) -> tuple[tuple[str, ...], str | None]:
    """(innermost frames as ``file:function:line``, the job) of a thread's current frame."""
    inner: list[str] = []
    job: str | None = None
    outer_coro: str | None = None
    f = frame
    while f is not None:
        code = f.f_code
        if len(inner) < FRAMES_KEPT:
            inner.append(f"{_short(code.co_filename)}:{code.co_name}:{f.f_lineno}")
        if job is None and code.co_name == _PERIODIC:
            with contextlib.suppress(Exception):
                name = f.f_locals.get("name")
                if isinstance(name, str):
                    job = name
        if code.co_flags & 0x80 and not any(m in code.co_filename for m in _ASYNCIO_FILES):  # CO_COROUTINE
            outer_coro = code.co_name
        f = f.f_back
    if job is None and outer_coro is not None:
        job = TASK_NAMES.get(outer_coro, outer_coro)
    return tuple(inner), job


class StallRecorder:
    """One per process: heartbeat, watchdog, gc timing, ``loop_stall`` events and the status."""

    def __init__(self, threshold_ms: float, *, clock: Callable[[], float] = time.monotonic,
                 rss_mb: Callable[[], float | None] | None = None, lines_per_hour: int = LINES_PER_HOUR,
                 beat_s: float = BEAT_S, poll_s: float = POLL_S, logger: logging.Logger | None = None,
                 cpu: Callable[[], float] | None = time.thread_time,
                 proc_cpu: Callable[[], float] | None = time.process_time,
                 rusage: Callable[[], tuple[int, int, int]] | None = _rusage, gap_ms: float = 0.0):
        self.threshold_s = max(0.0, float(threshold_ms)) / 1000.0
        # the stall rule: a stall at least this long is handed to ``on_gap(start, blocked_s, now)``
        # (recorder clock), whether or not it is logged: the runtime records a ``stall`` gap for it
        self.gap_s = max(0.0, float(gap_ms)) / 1000.0
        self.on_gap: Callable[[float, float, float], None] | None = None
        self.gaps = 0
        self._clock = clock
        self._rss = rss_mb
        self.lines_per_hour = int(lines_per_hour)
        self.beat_s = float(beat_s)
        self.poll_s = float(poll_s)
        self._log = logger or log
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_ident: int | None = None
        self._handle: asyncio.TimerHandle | None = None
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._beat: float | None = None  # clock of the last heartbeat
        self._cpu, self._proc_cpu, self._rusage_fn = cpu, proc_cpu, rusage
        self._beat_cpu: tuple[float | None, float | None, tuple[int, int, int] | None] = (None, None, None)
        self._watch_ident: int | None = None
        # the stall in progress, as the watchdog sees it
        self._stacks: Counter[tuple[str, ...]] = Counter()
        self._jobs: Counter[str] = Counter()
        self._others: Counter[tuple[str, tuple[str, ...]]] = Counter()  # (thread name, stack) running Python
        self._samples = 0
        self._seen_at: float | None = None
        # gc timing
        self._gc_start: dict[int, tuple[float, int]] = {}  # thread ident -> (clock, generation)
        self._gcs: deque[tuple[float, float, int, bool]] = deque(maxlen=GC_KEPT)  # (start, s, gen, on loop thread)
        self.gc_totals = {g: {"n": 0, "total_ms": 0.0, "max_ms": 0.0} for g in (0, 1, 2)}
        # results
        self.count = 0
        self.worst_ms = 0.0
        self.last: dict[str, Any] | None = None
        self.last_ms: float | None = None  # the last stall's duration
        self._period_worst: float | None = None  # the worst since take_period_worst (the controller's signals)
        self.causes: dict[str, dict[str, float]] = {}  # job -> {"n", "worst_ms"}
        self.states: dict[str, int] = {}  # busy / waiting / not_run / mixed -> stalls
        self.waiting_for: dict[str, dict[str, float]] = {}  # thread -> {"n", "worst_ms"} (waiting stalls)
        # job -> its steps' ms in its last run (a job_slow line carries them)
        self.job_steps: dict[str, Callable[[], dict[str, float]]] = {}
        self._hour: deque[tuple[float, float]] = deque()  # (clock, ms) of the last hour's stalls
        self._lines: deque[float] = deque()  # clock of the lines logged in the last hour
        self.suppressed = 0
        self.jobs_slow: dict[str, dict[str, float]] = {}  # job -> {"n", "worst_ms"} (held the loop > JOB_SLOW_S)
        self.started = False
        self.freeze: Any = None  # the process's GcFreeze (its status goes in this section)

    # ------------------------------------------------------------------ lifecycle
    @property
    def enabled(self) -> bool:
        return self.threshold_s > 0.0 or self.gap_s > 0.0

    def start(self, loop: asyncio.AbstractEventLoop | None = None) -> None:
        """Start on the running loop (from a coroutine) or ``loop``. Idempotent."""
        if self.started or not self.enabled:
            return
        loop = loop or asyncio.get_running_loop()
        self._loop = loop
        self._loop_ident = threading.get_ident()
        self._beat = self._clock()
        self._beat_cpu = self._cpu_now()
        self._handle = loop.call_later(self.beat_s, self._heartbeat)
        gc.callbacks.append(self._gc_cb)
        self._stop.clear()
        if self.threshold_s > 0.0:  # (the stall rule alone needs no stacks)
            self._thread = threading.Thread(target=self._watch, name="apab-stall-watchdog", daemon=True)
            self._thread.start()
        self.started = True

    def stop(self) -> None:
        if not self.started:
            return
        self.started = False
        self._stop.set()
        if self._handle is not None:
            self._handle.cancel()
            self._handle = None
        with contextlib.suppress(ValueError):
            gc.callbacks.remove(self._gc_cb)
        t = self._thread
        if t is not None and t is not threading.current_thread():
            t.join(timeout=2.0)
        self._thread = None

    # ------------------------------------------------------------------ loop side
    def _cpu_now(self) -> tuple[float | None, float | None, tuple[int, int, int] | None]:
        """(loop thread CPU s, process CPU s, rusage counters) now (None where not available)."""
        out: list[Any] = []
        for fn in (self._cpu, self._proc_cpu, self._rusage_fn):
            try:
                out.append(fn() if fn is not None else None)
            except Exception:  # noqa: BLE001 - a clock missing on this system
                out.append(None)
        return out[0], out[1], out[2]

    def _heartbeat(self) -> None:
        now = self._clock()
        cpu_now = self._cpu_now()  # (three cheap calls, 20 times a second)
        last, self._beat = self._beat, now
        last_cpu, self._beat_cpu = self._beat_cpu, cpu_now
        loop = self._loop
        if self.started and loop is not None:
            self._handle = loop.call_later(self.beat_s, self._heartbeat)
        if last is None:
            return
        blocked = now - last - self.beat_s
        if self.gap_s > 0.0 and blocked >= self.gap_s and self.on_gap is not None:
            self.gaps += 1
            try:
                self.on_gap(last + self.beat_s, blocked, now)
            except Exception:  # noqa: BLE001 - the recorder never breaks the loop
                self._log.exception("stall recorder: the stall gap could not be recorded")
        if self.threshold_s > 0.0 and blocked >= self.threshold_s:
            self._stalled(last + self.beat_s, blocked, now, window_s=now - last, before=last_cpu, after=cpu_now)
        elif self._seen_at is not None:  # a stall the watchdog saw start but too short in the end
            with self._lock:
                self._reset_sample()

    def _stalled(self, start: float, blocked_s: float, now: float, *, window_s: float | None = None,
                 before: tuple[Any, Any, Any] = (None, None, None),
                 after: tuple[Any, Any, Any] = (None, None, None)) -> None:
        with self._lock:
            stacks, jobs, samples, others = self._stacks, self._jobs, self._samples, self._others
            self._reset_sample()
            # (a snapshot first: the collector's callback appends from any thread, and a collection
            # started by this very comprehension's tuples raised "deque mutated during iteration")
            gcs = [(s, d, g, on_loop) for s, d, g, on_loop in tuple(self._gcs) if s + d >= start and s <= now]
        ms = round(blocked_s * 1000.0, 1)
        window_s = blocked_s + self.beat_s if window_s is None else window_s
        cpu_s = after[0] - before[0] if before[0] is not None and after[0] is not None else None
        proc_s = after[1] - before[1] if before[1] is not None and after[1] is not None else None
        ru = ({"nivcsw": after[2][0] - before[2][0], "majflt": after[2][1] - before[2][1],
               "nvcsw": after[2][2] - before[2][2]} if before[2] is not None and after[2] is not None else None)
        state = classify(window_s, cpu_s, proc_s)
        by_thread: Counter[str] = Counter()
        for (name, _stack), n in others.items():
            by_thread[name] += n
        waiting_for = by_thread.most_common(1)[0][0] if by_thread and state in ("waiting", "mixed") else None
        job = jobs.most_common(1)[0][0] if jobs else None
        gc_ms = sum(d for _s, d, _g, on in gcs if on) * 1000.0
        if gc_ms >= 0.5 * blocked_s * 1000.0 and gc_ms > 0:
            cause = f"gc{max(g for _s, _d, g, on in gcs if on)}"  # the collector held most of it
        elif state == "waiting" and waiting_for is not None:
            cause = f"thread:{waiting_for}"
        elif state == "not_run":
            cause = "not_run"
        else:  # the loop's own work (a collection inside it stays in the gc fields)
            cause = job or "unknown"
        if state is not None:
            self.states[state] = self.states.get(state, 0) + 1
        if state == "waiting":
            w = self.waiting_for.setdefault(waiting_for or "unknown", {"n": 0, "worst_ms": 0.0})
            w["n"] += 1
            w["worst_ms"] = max(w["worst_ms"], ms)
            if len(self.waiting_for) > CAUSES_KEPT * 3:
                for k in sorted(self.waiting_for, key=lambda k: self.waiting_for[k]["n"])[:CAUSES_KEPT]:
                    del self.waiting_for[k]
        self.count += 1
        self.worst_ms = max(self.worst_ms, ms)
        self.last_ms = ms
        self._period_worst = ms if self._period_worst is None else max(self._period_worst, ms)
        c = self.causes.setdefault(cause, {"n": 0, "worst_ms": 0.0})
        c["n"] += 1
        c["worst_ms"] = max(c["worst_ms"], ms)
        if len(self.causes) > CAUSES_KEPT * 3:  # (bounded: names come from code, but stay safe)
            for k in sorted(self.causes, key=lambda k: self.causes[k]["n"])[:CAUSES_KEPT]:
                del self.causes[k]
        self._hour.append((now, ms))
        self._trim(now)
        event = {"event": "loop_stall", "stall_ms": ms, "job": job, "cause": cause,
                 "frames": ["<".join(s[:FRAMES_KEPT]) + f" x{n}" for s, n in stacks.most_common(STACKS_LOGGED)],
                 "samples": samples,
                 "gc": [{"gen": g, "ms": round(d * 1000.0, 1), "loop_thread": on} for _s, d, g, on in gcs if d >= 0.001],
                 "gc_ms": round(gc_ms, 1), "rss_mb": self._rss_now(),
                 "state": state, "window_ms": round(window_s * 1000.0, 1),
                 "cpu_ms": None if cpu_s is None else round(cpu_s * 1000.0, 1),
                 "proc_cpu_ms": None if proc_s is None else round(proc_s * 1000.0, 1),
                 "waiting_for": waiting_for,
                 "threads": [f"{name}: " + "<".join(stack) + f" x{n}" for (name, stack), n in others.most_common(STACKS_LOGGED)],
                 "ru": ru}
        self.last = {"at_mono": round(now, 3), **{k: v for k, v in event.items() if k != "event"}}
        self._emit(now, event, "loop stall %.0f ms (%s, %s)", ms, cause, state or "-")

    def _emit(self, now: float, event: dict[str, Any], msg: str, *args: Any) -> None:
        lines = self._lines
        while lines and lines[0] <= now - HOUR_S:
            lines.popleft()
        if len(lines) >= self.lines_per_hour:
            self.suppressed += 1
            return
        lines.append(now)
        if self.suppressed:
            event["suppressed_before"] = self.suppressed
        self._log.warning(msg, *args, extra=event)

    def _rss_now(self) -> float | None:
        if self._rss is None:
            return None
        try:
            return self._rss()
        except Exception:
            return None

    def _trim(self, now: float) -> None:
        q = self._hour
        while q and q[0][0] <= now - HOUR_S:
            q.popleft()

    def take_period_worst(self) -> float | None:
        """The worst stall since the previous call (None: none); the controller's signals row."""
        out, self._period_worst = self._period_worst, None
        return out

    def job_held(self, name: str, held_s: float, wall_s: float) -> None:
        """A scheduled job's run: logged (``job_slow``) when it held the loop over JOB_SLOW_S."""
        if held_s < JOB_SLOW_S or not self.started:
            return
        ms = round(held_s * 1000.0, 1)
        j = self.jobs_slow.setdefault(name, {"n": 0, "worst_ms": 0.0})
        j["n"] += 1
        j["worst_ms"] = max(j["worst_ms"], ms)
        event: dict[str, Any] = {"event": "job_slow", "job": name, "held_ms": ms, "wall_ms": round(wall_s * 1000.0, 1)}
        detail = self.job_steps.get(name)
        if detail is not None:  # the job's own steps of this run, slowest first (e.g. the tick's)
            with contextlib.suppress(Exception):
                steps = sorted(dict(detail()).items(), key=lambda kv: -kv[1])
                event["steps"] = {k: round(v, 1) for k, v in steps[:STEPS_LOGGED] if v >= STEP_MIN_MS}
        self._emit(self._clock(), event, "job %s held the event loop %.0f ms%s", name, ms,
                   "".join(f"; {k} {v:.0f} ms" for k, v in list((event.get("steps") or {}).items())[:3]))

    # ------------------------------------------------------------------ watchdog thread
    def _reset_sample(self) -> None:
        self._stacks = Counter()
        self._jobs = Counter()
        self._others = Counter()
        self._samples = 0
        self._seen_at = None

    def _watch(self) -> None:
        self._watch_ident = threading.get_ident()
        while not self._stop.wait(self.poll_s):
            with contextlib.suppress(Exception):  # never let the watchdog die
                self.sample_once()

    def sample_once(self) -> bool:
        """One look of the watchdog: sample the loop thread if it is stalled now (True)."""
        beat, ident = self._beat, self._loop_ident
        if beat is None or ident is None:
            return False
        now = self._clock()
        if now - beat - self.beat_s < self.threshold_s:
            return False
        frames = sys._current_frames()
        frame = frames.get(ident)
        stack, job = describe_stack(frame) if frame is not None else ((), None)
        names = {t.ident: t.name for t in threading.enumerate()}
        others: list[tuple[str, tuple[str, ...]]] = []
        me = threading.get_ident()
        for tid, f in frames.items():  # every other thread running Python code now
            if tid in (ident, me, self._watch_ident) or _idle(f):
                continue
            others.append((names.get(tid) or f"thread-{tid}", thread_stack(f)))
        del frame, frames
        with self._lock:
            if self._beat != beat:  # the loop turned meanwhile
                return False
            if self._seen_at is None:
                self._seen_at = now
            if self._samples < SAMPLES_MAX:
                self._samples += 1
                if stack:
                    self._stacks[stack] += 1
                if job:
                    self._jobs[job] += 1
                for key in others:
                    self._others[key] += 1
        return True

    # ------------------------------------------------------------------ gc
    def _gc_cb(self, phase: str, info: dict[str, Any]) -> None:
        ident = threading.get_ident()
        if phase == "start":
            self._gc_start[ident] = (self._clock(), int(info.get("generation", -1)))
            return
        started = self._gc_start.pop(ident, None)
        if started is None:
            return
        t0, gen = started
        d = self._clock() - t0
        self._gcs.append((t0, d, gen, ident == self._loop_ident))
        tot = self.gc_totals.get(gen)
        if tot is not None:
            tot["n"] += 1
            ms = d * 1000.0
            tot["total_ms"] += ms
            if ms > tot["max_ms"]:
                tot["max_ms"] = ms

    # ------------------------------------------------------------------ status
    def status(self) -> dict[str, Any]:
        """The status file's ``stall`` section (docs/observe_status.md)."""
        now = self._clock()
        self._trim(now)
        hour = [ms for _t, ms in self._hour]
        causes = sorted(self.causes.items(), key=lambda kv: (-kv[1]["n"], -kv[1]["worst_ms"]))[:CAUSES_KEPT]
        g = gc.get_threshold()
        return {
            "enabled": self.enabled, "threshold_ms": round(self.threshold_s * 1000.0, 1),
            "last_hour": {"count": len(hour), "worst_ms": max(hour) if hour else None},
            "session": {"count": self.count, "worst_ms": self.worst_ms or None},
            "causes": [{"cause": k, "n": int(v["n"]), "worst_ms": v["worst_ms"]} for k, v in causes],
            "states": {k: int(self.states[k]) for k in STATES if k in self.states},
            "waiting_for": [{"thread": k, "n": int(v["n"]), "worst_ms": v["worst_ms"]} for k, v in sorted(
                self.waiting_for.items(), key=lambda kv: (-kv[1]["n"], -kv[1]["worst_ms"]))[:WAITING_KEPT]],
            "last": self.last, "suppressed": self.suppressed,
            "jobs_slow": {k: {"n": int(v["n"]), "worst_ms": v["worst_ms"]} for k, v in sorted(self.jobs_slow.items())},
            "gc": {f"gen{k}": {"n": v["n"], "total_ms": round(v["total_ms"], 1), "max_ms": round(v["max_ms"], 1)}
                   for k, v in self.gc_totals.items()},
            "gc_threshold": list(g),
            "gc_freeze": self.freeze.status() if self.freeze is not None else None,
        }


class TimedJob:
    """Await ``coro`` and measure how long its steps held the loop (``held_s``: the time between
    a resumption and the next suspension, summed), apart from the wall time (``wall_s``)."""

    def __init__(self, coro: Coroutine[Any, Any, Any]):
        self.coro = coro
        self.held_s = 0.0
        self.wall_s = 0.0

    def __await__(self) -> Generator[Any, Any, Any]:
        perf = time.perf_counter
        coro = self.coro
        start = perf()
        send, value, exc = coro.send, None, None
        try:
            while True:
                t = perf()
                try:
                    fut = send(value) if exc is None else coro.throw(exc)
                except StopIteration as stop:
                    self.held_s += perf() - t
                    return stop.value
                self.held_s += perf() - t
                exc = value = None
                try:
                    value = yield fut
                except BaseException as e:  # (cancellation included): passed into the coroutine
                    exc = e
        finally:
            self.wall_s = perf() - start


FULL_GC_OFF = 1_000_000_000  # the generation-2 threshold that stops automatic full collections
# the young generations' thresholds once frozen: CPython's default before 3.13 (2000 there) - measured
# at worker size (stall_bench, 2,000 frames/s): gen0 pause max 10 ms and gen1 max 50 ms, against 45
# and 235 ms with (2000, 10), for the same total collection time
YOUNG_THRESHOLDS = (700, 10)


class GcFreeze:
    """The garbage-collection policy of an observer process: once the start-up has ended,
    one full collection, then ``gc.freeze()`` and no more AUTOMATIC full collections; every
    ``full_every_s`` (0: never) one deliberate full collection of what is not frozen, frozen too.

    Why (measured with :mod:`apab.observe.stall_bench` at worker size, 30,000 tokens): the heap
    of a worker is almost all long-lived (books' levels, evaluators, markets, the recorder's state:
    about 1.2 million tracked containers), and CPython's full (generation-2) collection walks all
    of it whether or not anything is garbage: 0.7-0.95 s on the event loop, every 50,000 frames or
    so, and it found NO garbage in any automatic full collection after the start-up nor in a
    universe reload (``collected`` 0). The young generations keep collecting, with the thresholds
    :data:`YOUNG_THRESHOLDS` (smaller collections, the longest 50 ms instead of 235; they are cheap and
    reclaim the young cycles); plain reference counting frees everything that is not a cycle.
    What it costs: a reference cycle that reaches the old generation stays until the next
    deliberate collection (frozen ones: for good); the benchmark reports that leak
    (``leaked``: 0 so far). Thresholds are put back by :meth:`stop`.
    """

    def __init__(self, enabled: bool, full_every_s: float = 0.0, *, clock: Callable[[], float] = time.monotonic):
        self.enabled = bool(enabled)
        self.full_every_s = max(0.0, float(full_every_s))
        self._clock = clock
        self._due: float | None = None  # the next collection (None: not armed: the start-up runs)
        self._saved: tuple[int, ...] | None = None  # the thresholds before
        self.freezes = 0
        self.last_ms: float | None = None
        self.max_ms = 0.0
        self.collected = 0

    def arm(self) -> None:
        """The start-up ended: collect and freeze at the next :meth:`maybe`."""
        if self.enabled and self._due is None:
            self._due = self._clock()

    def maybe(self) -> bool:
        """From the tick: the collection and freeze when due (True)."""
        due = self._due
        if due is None or self._clock() < due:
            return False
        self.freeze_now()
        return True

    def freeze_now(self) -> None:
        t = time.perf_counter()
        self.collected += gc.collect()
        gc.freeze()
        if self._saved is None:  # (gc.get_freeze_count() walks every frozen object: never in the status)
            self._saved = gc.get_threshold()
            gc.set_threshold(*YOUNG_THRESHOLDS, FULL_GC_OFF)
        ms = (time.perf_counter() - t) * 1000.0
        self.last_ms = round(ms, 1)
        self.max_ms = max(self.max_ms, ms)
        self.freezes += 1
        self._due = self._clock() + self.full_every_s if self.full_every_s > 0 else math.inf

    def stop(self) -> None:
        """The run ended: the thresholds as they were (what is frozen stays frozen)."""
        if self._saved is not None:
            gc.set_threshold(*self._saved)
            self._saved = None
        self._due = None

    def status(self) -> dict[str, Any]:
        return {"enabled": self.enabled, "full_every_s": self.full_every_s, "freezes": self.freezes,
                "last_ms": self.last_ms, "max_ms": round(self.max_ms, 1),
                "collected": self.collected, "automatic_full": self._saved is None}
