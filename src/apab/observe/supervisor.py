"""``apab observe supervise``: keeps the observer running for weeks on an unattended macOS machine.

The supervisor starts ``apab observe`` as a child process and

* restarts it when it exits with a code other than 0 (a crash, a kill), after a backoff of 2 s
  doubling to 5 min (back to 2 s once a child stayed up for an hour);
* restarts it likewise (reason ``ended``, counted) when it exits cleanly (code 0) while the run is
  wanted (``want = running``) and the supervisor itself is not stopping: a SIGTERM sent to the
  observer alone (by hand, by the system) must not stop the run for good. Only ``apab observe
  stop`` / ``pause`` (``want = stopped``), a stop of the supervisor (TERM / INT, launchd bootout,
  Ctrl-C in its terminal) or an observer that ended because its ``--duration`` elapsed leave it
  stopped;
* restarts it when its status heartbeat (``<data_dir>/observe/status.json``,
  ``process.heartbeat_ms``) is older than ``hang_timeout_s``: SIGTERM, then SIGKILL after
  ``stop_timeout_s`` (a hung event loop);
* obeys ``<data_dir>/observe/control.json`` (``{"want": "running"|"stopped", "action":
  "start"|"stop"|"restart"|"pause"|"resume", "nonce": ...}``, written by ``apab observe
  start|stop|restart|pause|resume`` and the dashboard): ``stop`` stops the child and keeps the
  supervisor alive; the wanted state survives restarts;
* a PAUSE (``action = "pause"``, ``want = "stopped"``, ``resume_at_ms``: wall ms or null) is a stop
  the operator asked for: the child is stopped as by ``stop`` (it records the reason ``pause``); when
  ``resume_at_ms`` is set and reached, the supervisor writes a ``resume`` (the same as ``start``)
  and starts it again, also when it was itself restarted in between; ``supervisor.json`` shows
  ``paused`` and ``paused_until_ms`` (null: until resumed);
* on macOS holds ``caffeinate -dimsu -w <supervisor pid>`` so the machine does not sleep;
* writes ``<data_dir>/observe/supervisor.json`` (state, child pid, restarts with their times,
  exit codes and reasons);
* runs at most once per data directory (``flock`` on ``<data_dir>/observe/supervisor.lock``).

Stdlib only. :func:`launchd_plist` builds the per-user LaunchAgent that starts the supervisor
at login and keeps it alive (``apab observe install-launchd``).
"""

from __future__ import annotations

import contextlib
import logging
import os
import plistlib
import shutil
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from apab.observe.status import (
    CONTROL_FILENAME,
    STATUS_FILENAME,
    SUPERVISOR_FILENAME,
    guarded_mb,
    pause_of,
    read_json,
    write_json_atomic,
)

try:
    import fcntl
except ImportError:  # pragma: no cover - not on Windows
    fcntl = None  # type: ignore[assignment]

log = logging.getLogger("apab.observe.supervisor")

SCHEMA = 1
LOCK_FILENAME = "supervisor.lock"
BACKOFF_START_S = 2.0
BACKOFF_MAX_S = 300.0
HEALTHY_RESET_S = 3600.0  # a child up this long: the next restart waits BACKOFF_START_S again
POLL_S = 1.0
SLEEP_GAP_S = 10.0  # a clock jump this much longer than a poll between two hang checks: the machine slept
WRITE_EVERY_S = 5.0  # supervisor.json is rewritten at least this often (and at each change)
RESTARTS_KEPT = 50
LAUNCHD_LABEL = "com.apab.observe"


class SupervisorAlreadyRunning(RuntimeError):
    pass


class SupervisorLock:
    """``flock`` on ``supervisor.lock`` (released by the kernel when the process ends)."""

    def __init__(self, path: Path):
        self.path = path
        self._fd: int | None = None

    def acquire(self) -> None:
        if fcntl is None:
            return  # pragma: no cover - no file locks here: nothing prevents a second supervisor
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            holder = os.read(fd, 32).decode("ascii", "replace").strip() or "unknown"
            os.close(fd)
            raise SupervisorAlreadyRunning(f"a supervisor (pid {holder}) already runs for {self.path.parent}") from None
        with contextlib.suppress(OSError):
            os.ftruncate(fd, 0)
            os.write(fd, f"{os.getpid()}\n".encode())
        self._fd = fd

    def release(self) -> None:
        if self._fd is not None:
            fd, self._fd = self._fd, None
            os.close(fd)


CONTROL_ACTIONS = ("start", "stop", "restart", "pause", "resume")


def write_control(observe_path: Path, action: str, *, resume_at_ms: int | None = None,
                  wall_ms: Callable[[], int] | None = None) -> dict[str, Any]:
    """``apab observe start|stop|restart|pause|resume``: the wanted state for the supervisor
    (atomic). ``pause`` writes ``{"want": "stopped", "action": "pause", "resume_at_ms": <wall ms
    or None: until resumed>, "nonce", "ts_ms"}``; ``resume`` is the same as ``start``."""
    if action not in CONTROL_ACTIONS:
        raise ValueError(f"unknown action {action!r}")
    if resume_at_ms is not None and action != "pause":
        raise ValueError("resume_at_ms goes with the action pause only")
    now = wall_ms() if wall_ms is not None else int(time.time() * 1000)
    doc: dict[str, Any] = {"want": "stopped" if action in ("stop", "pause") else "running", "action": action}
    if action == "pause":
        doc["resume_at_ms"] = None if resume_at_ms is None else int(resume_at_ms)
    doc.update(nonce=uuid.uuid4().hex, ts_ms=now)
    write_json_atomic(observe_path / CONTROL_FILENAME, doc)
    return doc





RSS_BEATS = 3  # resident memory above the limit for this many heartbeats in a row: a clean restart
# Between two memory restarts of DIFFERENT processes at least this long (never above ``min_s``):
# four workers over the limit are restarted one by one, not together (each restart reopens its
# sockets and re-snapshots its books), but the second one does not wait ``min_s`` (an hour) above
# the limit as it would with one global interval (in a trial w0 restarted 3,602 s after w1).
RSS_RESTART_GAP_S = 300.0


@dataclass
class RssGuard:
    """The memory safety net: a process whose resident memory (its status's ``rss_mb``) stays above
    ``limit_mb`` for :data:`RSS_BEATS` heartbeats in a row is due for a clean restart, at most once
    every ``min_s`` for the same process (key) and at most one every :data:`RSS_RESTART_GAP_S`
    (or ``min_s`` if shorter) whichever the process. It reads memory only, never what the market or
    a relationship does. Keys: the worker index (the coordinator) or 0 (the supervisor's one
    child). How long the process was over the limit (from its first heartbeat above it) is logged
    at the restart and kept as ``last_over_s``."""

    limit_mb: float = 0.0
    min_s: float = 3600.0
    beats: int = RSS_BEATS
    over: dict[int, int] = field(default_factory=dict)
    _hb: dict[int, Any] = field(default_factory=dict)
    last_mono: float | None = None  # the last memory restart, any key
    last: dict[str, Any] | None = None
    count: int = 0
    gap_s: float = RSS_RESTART_GAP_S
    last_by_key: dict[int, float] = field(default_factory=dict)  # the last memory restart of each key
    over_since_ms: dict[int, Any] = field(default_factory=dict)  # heartbeat of the first beat above, per key
    last_over_s: float | None = None

    def observe(self, key: int, rss_mb: Any, heartbeat_ms: Any) -> None:
        """One status document: counted once per new heartbeat."""
        if not self.limit_mb > 0 or heartbeat_ms is None or self._hb.get(key) == heartbeat_ms:
            return
        self._hb[key] = heartbeat_ms
        above = isinstance(rss_mb, int | float) and rss_mb > self.limit_mb
        self.over[key] = self.over.get(key, 0) + 1 if above else 0
        if not above:
            self.over_since_ms.pop(key, None)
        elif key not in self.over_since_ms:
            self.over_since_ms[key] = heartbeat_ms

    def due(self, key: int, now: float) -> bool:
        if not (self.limit_mb > 0 and self.over.get(key, 0) >= self.beats):
            return False
        mine = self.last_by_key.get(key)
        if mine is not None and now - mine < self.min_s:
            return False
        return self.last_mono is None or now - self.last_mono >= min(self.gap_s, self.min_s)

    def restarted(self, key: int, now: float, at_ms: int, rss_mb: Any) -> None:
        self.last_mono = now
        self.last_by_key[key] = now
        self.count += 1
        self.over[key] = 0
        since = self.over_since_ms.pop(key, None)
        self.last_over_s = None
        if isinstance(since, int | float):
            self.last_over_s = round(max(0.0, (int(at_ms) - since) / 1000.0), 1)
        self.last = {"at_ms": int(at_ms), "key": key, "rss_mb": rss_mb, "limit_mb": self.limit_mb}
        log.warning("memory guard: process %d restarted at %s MB, over the limit of %g MB for %s s", key, rss_mb,
                    self.limit_mb, "?" if self.last_over_s is None else f"{self.last_over_s:.0f}",
                    extra={"event": "rss_over", "key": key, "rss_mb": rss_mb, "over_s": self.last_over_s})

    def section(self) -> dict[str, Any]:
        return {"rss_restart_mb": self.limit_mb or None, "min_interval_s": self.min_s,
                "gap_s": min(self.gap_s, self.min_s), "restarts": self.count, "last": self.last,
                "last_over_s": self.last_over_s}


@dataclass
class Restart:
    at_ms: int
    reason: str  # crash / hang / restart (asked) / memory / ended (exit 0 while wanted) / stop / pause
    exit_code: int | None
    uptime_s: float


@dataclass
class Supervisor:
    """See the module docstring. ``command`` starts the child; ``observe_path`` is
    ``<data_dir>/observe``. :meth:`run` loops until :meth:`request_exit` (a signal);
    :meth:`step` is one iteration (tests)."""

    command: Sequence[str]
    observe_path: Path
    hang_timeout_s: float = 120.0
    stop_timeout_s: float = 30.0
    backoff_start_s: float = BACKOFF_START_S
    backoff_max_s: float = BACKOFF_MAX_S
    healthy_reset_s: float = HEALTHY_RESET_S
    poll_s: float = POLL_S
    rss_restart_mb: float = 0.0  # observe.rss_restart_mb (0: off): the memory safety net (RssGuard)
    rss_restart_min_s: float = 3600.0
    cwd: str | None = None
    env: dict[str, str] | None = None
    platform: str = sys.platform
    which: Callable[[str], str | None] = shutil.which
    popen: Callable[..., Any] = subprocess.Popen
    clock: Callable[[], float] = time.monotonic
    wall_ms: Callable[[], int] = field(default_factory=lambda: lambda: int(time.time() * 1000))

    def __post_init__(self) -> None:
        self.observe_path = Path(self.observe_path)
        self.child: Any = None
        self.child_started: float | None = None
        self.child_started_ms: int | None = None
        self.child_last_code: int | None = None
        self.want = "running"
        self.nonce: str | None = None
        self.state = "starting"
        self.next_start: float | None = None  # monotonic time of the next start (backoff)
        self.backoff_s = 0.0
        self.restarts: list[Restart] = []
        self.restart_count = 0
        self.last_reason: str | None = None
        self.paused = False  # the operator's pause (control action "pause")
        self.paused_until_ms: int | None = None  # ... until then (None: until resumed)
        self.caffeinate: Any = None
        self.started_ms = self.wall_ms()
        self._exit = False
        self._last_hang_check: tuple[float, int] | None = None  # (monotonic, wall ms) of the last hang check
        self._woke_ms: int | None = None  # wall time of the last wake from a sleep
        self._written: tuple[Any, ...] | None = None
        self._written_at = 0.0
        self._lock = SupervisorLock(self.observe_path / LOCK_FILENAME)
        self.rss_guard = RssGuard(float(self.rss_restart_mb), float(self.rss_restart_min_s))

    # ---------------------------------------------------------------- lifecycle
    def acquire(self) -> None:
        """Take the single-instance lock (raises :class:`SupervisorAlreadyRunning`), read the
        wanted state, start caffeinate on macOS."""
        self._lock.acquire()
        control = read_json(self.observe_path / CONTROL_FILENAME)
        if control is not None:
            self.want = "stopped" if control.get("want") == "stopped" else "running"
            self.nonce = control.get("nonce")
            self.paused, self.paused_until_ms = pause_of(control)
        self._start_caffeinate()
        if self.want == "running":
            self.next_start = self.clock()
        self.state = "running" if self.want == "running" else ("paused" if self.paused else "stopped")

    def request_exit(self, *_: Any) -> None:
        self._exit = True

    def run(self) -> None:
        """Until a signal: steps every ``poll_s``; then stops the child and exits."""
        self.acquire()
        old = {}
        for name in ("SIGTERM", "SIGINT", "SIGHUP"):
            sig = getattr(signal, name, None)
            if sig is not None:
                old[sig] = signal.signal(sig, signal.SIG_IGN if name == "SIGHUP" else self.request_exit)
        try:
            while not self._exit:
                self.step()
                deadline = self.clock() + self.poll_s
                while not self._exit and self.clock() < deadline:
                    time.sleep(min(0.1, self.poll_s))
        finally:
            self.shutdown()
            for sig, handler in old.items():
                with contextlib.suppress(Exception):
                    signal.signal(sig, handler)

    def shutdown(self) -> None:
        """Stop the child and caffeinate, record ``exited``, release the lock."""
        try:
            if self._child_running():
                self._stop_child("supervisor exit")
            self.state = "exited"
            self._write(force=True)
        finally:
            self._stop_caffeinate()
            self._lock.release()

    # ---------------------------------------------------------------- one iteration
    def step(self) -> None:
        now = self.clock()
        self._resume_due()
        self._read_control()
        if self.child is not None:
            code = self.child.poll()
            if code is not None:
                self._child_exited(code, now)
            elif self.want == "stopped":
                self._stop_child("pause requested" if self.paused else "stop requested")
                self._record("pause" if self.paused else "stop", self.child_last_code, now)
                self.child = None
            elif self._hung(now):
                self._stop_child("hang")
                self._record("hang", self.child_last_code, now)
                self.child = None
                self._schedule(now)
            elif self._memory_due(now):  # a clean restart (SIGTERM: the observer closes its own records), at once
                rss = self.rss_guard.over.get(0)
                self._stop_child("memory")
                self._record("memory", self.child_last_code, now)
                self.rss_guard.restarted(0, now, self.wall_ms(), self._last_rss)
                log.warning("supervisor: restarted the observer for its memory (%s MB resident for %d heartbeats, limit "
                            "%g MB)", self._last_rss, rss, self.rss_guard.limit_mb,
                            extra={"event": "rss_restart", "rss_mb": self._last_rss})
                self.child = None
                self.next_start = now
        if self.child is None and self.want == "running" and self.next_start is not None and now >= self.next_start:
            self._start_child(now)
        if self.child is not None:
            self.state = "running"
        elif self.want == "stopped":
            self.state = "paused" if self.paused else "stopped"
        elif self.next_start is not None:
            self.state = "backoff"
        else:
            self.state = "child_exited"
        self._write()

    def _read_control(self) -> None:
        control = read_json(self.observe_path / CONTROL_FILENAME)
        if control is None or control.get("nonce") == self.nonce:
            return
        self.nonce = control.get("nonce")
        action = control.get("action")
        self.want = "stopped" if control.get("want") == "stopped" else "running"
        self.paused, self.paused_until_ms = pause_of(control)
        log.info("supervisor: control %s (want %s)%s", action, self.want,
                 "" if not self.paused else " - paused until " + (
                     "resumed" if self.paused_until_ms is None else _utc_hm(self.paused_until_ms) + " UTC"),
                 extra={"event": "supervisor_control"})
        if self.want == "running":
            self.backoff_s = 0.0  # asked for: start now
            if action == "restart" and self._child_running():
                now = self.clock()
                self._stop_child("restart requested")
                self._record("restart", self.child_last_code, now)
                self.child = None
            if self.child is None:
                self.next_start = self.clock()
        else:
            self.next_start = None

    def _resume_due(self) -> None:
        """A pause with an end that has come: write a ``resume`` (as ``apab observe resume``) so
        that every reader of the control file (status, dashboard, a later supervisor) sees the run
        wanted again; :meth:`_read_control` then starts the child. Not when the file changed since
        it was read (the operator's newer wish is read first)."""
        if not self.paused or self.paused_until_ms is None or self.wall_ms() < self.paused_until_ms:
            return
        current = read_json(self.observe_path / CONTROL_FILENAME)
        if current is not None and current.get("nonce") != self.nonce:
            return
        log.info("supervisor: the pause ended (%s UTC): resuming the observer", _utc_hm(self.paused_until_ms),
                 extra={"event": "pause_ended"})
        try:
            write_control(self.observe_path, "resume", wall_ms=self.wall_ms)
        except OSError as exc:  # resumed all the same; the file still says paused
            log.error("supervisor: cannot write %s: %s", CONTROL_FILENAME, exc, extra={"event": "control_write_failed"})
            self.paused, self.paused_until_ms, self.want = False, None, "running"
            self.backoff_s, self.next_start = 0.0, self.clock()

    def _ended_by_duration(self) -> bool:
        """The child's last status says it ended because its ``--duration`` elapsed."""
        status = read_json(self.observe_path / STATUS_FILENAME)
        proc = status.get("process") if isinstance(status, dict) else None
        return isinstance(proc, dict) and proc.get("end_reason") == "duration"

    def _child_exited(self, code: int, now: float) -> None:
        self.child_last_code = code
        self.child = None
        if code == 0 and (self.want != "running" or self._exit or self._ended_by_duration()):
            log.info("supervisor: the observer exited cleanly: not restarted (apab observe start)",
                     extra={"event": "child_exited_clean"})
            self.last_reason = "exit 0"
            self.next_start = None
            return
        if code == 0:  # e.g. a SIGTERM to the observer alone: the run is still wanted
            self._record("ended", code, now)
            log.warning("supervisor: the observer ended by itself (exit 0) while the run is wanted: restarting it",
                        extra={"event": "child_ended", "exit_code": code})
            self._schedule(now)
            return
        self._record("crash", code, now)
        log.error("supervisor: the observer exited with code %s", code, extra={"event": "child_crashed",
                                                                                "exit_code": code})
        self._schedule(now)

    def _schedule(self, now: float) -> None:
        up = now - self.child_started if self.child_started is not None else 0.0
        if up >= self.healthy_reset_s:
            self.backoff_s = 0.0
        self.backoff_s = self.backoff_start_s if self.backoff_s <= 0 else min(self.backoff_s * 2, self.backoff_max_s)
        self.next_start = now + self.backoff_s
        log.warning("supervisor: restarting the observer in %.0fs", self.backoff_s,
                    extra={"event": "child_restart_scheduled", "delay_s": self.backoff_s})

    def _record(self, reason: str, code: int | None, now: float) -> None:
        up = now - self.child_started if self.child_started is not None else 0.0
        self.restarts.append(Restart(self.wall_ms(), reason, code, round(up, 1)))
        del self.restarts[:-RESTARTS_KEPT]
        if reason in ("crash", "hang", "restart", "memory", "ended"):
            self.restart_count += 1
        self.last_reason = reason

    def _hung(self, now: float) -> bool:
        """The child's heartbeat (or its start, before its first one) is older than
        ``hang_timeout_s``."""
        wall, last = self.wall_ms(), self._last_hang_check
        self._last_hang_check = (now, wall)
        if last is not None and max(now - last[0], (wall - last[1]) / 1000.0) > self.poll_s + SLEEP_GAP_S:
            self._woke_ms = wall  # the machine slept (every process stood still): the child's heartbeat is as
            # old as the sleep; it gets the whole hang limit from the wake to show a new one
        if self.child_started is None:
            return False
        ref_ms = max(self.child_started_ms or 0, self._woke_ms or 0)
        status = read_json(self.observe_path / STATUS_FILENAME)
        proc = status.get("process") if isinstance(status, dict) else None
        if isinstance(proc, dict) and proc.get("pid") == self.child.pid and isinstance(proc.get("heartbeat_ms"), int):
            ref_ms = max(ref_ms, proc["heartbeat_ms"])
            if status.get("state") in ("stopping", "stopped"):
                return False  # it is shutting down: the exit code tells the rest
        if (self.wall_ms() - ref_ms) / 1000.0 > self.hang_timeout_s:
            log.error("supervisor: the observer's heartbeat is %.0fs old: restarting it",
                      (self.wall_ms() - ref_ms) / 1000.0, extra={"event": "child_hung"})
            return True
        return False

    _last_rss: Any = None

    def _memory_due(self, now: float) -> bool:
        """The child's status says ``rss_mb`` above ``rss_restart_mb`` for :data:`RSS_BEATS`
        heartbeats (its own pid; not while it is stopping)."""
        guard = self.rss_guard
        if not guard.limit_mb > 0 or self.child is None:
            return False
        status = read_json(self.observe_path / STATUS_FILENAME)
        proc = status.get("process") if isinstance(status, dict) else None
        if not isinstance(proc, dict) or proc.get("pid") != self.child.pid or status.get("state") != "running":
            return False
        self._last_rss = guarded_mb(proc)  # the footprint on macOS
        guard.observe(0, self._last_rss, proc.get("heartbeat_ms"))
        return guard.due(0, now)

    # ---------------------------------------------------------------- the child
    def _child_running(self) -> bool:
        return self.child is not None and self.child.poll() is None

    def _start_child(self, now: float) -> None:
        self.next_start = None
        try:
            # a session of its own: a Ctrl-C in the supervisor's terminal reaches the supervisor only
            self.child = self.popen(list(self.command), cwd=self.cwd, env=self.env, start_new_session=True)
        except OSError as exc:
            log.error("supervisor: cannot start the observer: %s", exc, extra={"event": "child_start_failed"})
            self._record("start_failed", None, now)
            self._schedule(now)
            return
        self.child_started, self.child_started_ms = now, self.wall_ms()
        log.info("supervisor: observer started (pid %s)", self.child.pid, extra={"event": "child_started"})

    def _stop_child(self, why: str) -> None:
        child = self.child
        if child is None:
            return
        log.warning("supervisor: stopping the observer (pid %s): %s", child.pid, why, extra={"event": "child_stop"})
        with contextlib.suppress(OSError):
            child.send_signal(signal.SIGTERM)
        try:
            self.child_last_code = child.wait(timeout=self.stop_timeout_s)
        except subprocess.TimeoutExpired:
            log.error("supervisor: the observer did not stop within %.0fs: killing it", self.stop_timeout_s,
                      extra={"event": "child_killed"})
            with contextlib.suppress(OSError):
                child.kill()
            self.child_last_code = child.wait()

    # ---------------------------------------------------------------- caffeinate
    def _start_caffeinate(self) -> None:
        """macOS: ``caffeinate -dimsu -w <pid>`` (no display, idle, disk or system sleep while
        the supervisor lives; it ends with it). Skipped quietly elsewhere."""
        if self.platform != "darwin":
            return
        exe = self.which("caffeinate")
        if exe is None:
            log.warning("supervisor: caffeinate not found: the machine may sleep", extra={"event": "caffeinate_missing"})
            return
        try:
            self.caffeinate = self.popen([exe, "-dimsu", "-w", str(os.getpid())])
        except OSError as exc:
            log.warning("supervisor: caffeinate failed: %s", exc, extra={"event": "caffeinate_failed"})

    def _stop_caffeinate(self) -> None:
        c, self.caffeinate = self.caffeinate, None
        if c is not None:
            with contextlib.suppress(Exception):
                c.terminate()
                c.wait(timeout=5)

    # ---------------------------------------------------------------- supervisor.json
    def document(self) -> dict[str, Any]:
        next_ms = None
        if self.next_start is not None:
            next_ms = self.wall_ms() + int(max(0.0, self.next_start - self.clock()) * 1000)
        return {"schema": SCHEMA, "state": self.state, "pid": os.getpid(), "started_ms": self.started_ms,
                "heartbeat_ms": self.wall_ms(), "want": self.want, "nonce": self.nonce,
                "child_pid": self.child.pid if self.child is not None else None,
                "child_started_ms": self.child_started_ms if self.child is not None else None,
                "child_last_exit_code": self.child_last_code, "restart_count": self.restart_count,
                "last_reason": self.last_reason, "backoff_s": self.backoff_s, "next_start_ms": next_ms,
                "paused": self.paused, "paused_until_ms": self.paused_until_ms,
                "caffeinate": self.caffeinate is not None, "hang_timeout_s": self.hang_timeout_s,
                "command": list(self.command), "memory_guard": self.rss_guard.section(),
                "restarts": [vars(r) for r in self.restarts]}

    def _write(self, force: bool = False) -> None:
        key = (self.state, self.want, self.child.pid if self.child is not None else None, self.restart_count,
               self.next_start, len(self.restarts), self.paused, self.paused_until_ms)
        now = self.clock()
        if not force and key == self._written and now - self._written_at < WRITE_EVERY_S:
            return
        try:
            write_json_atomic(self.observe_path / SUPERVISOR_FILENAME, self.document())
            self._written, self._written_at = key, now
        except OSError as exc:
            log.error("supervisor: cannot write %s: %s", SUPERVISOR_FILENAME, exc,
                      extra={"event": "supervisor_write_failed"})


def _utc_hm(ms: int) -> str:
    return time.strftime("%H:%M", time.gmtime(ms / 1000.0))


# ------------------------------------------------------------------------------------- launchd


def launchd_plist(*, program: Sequence[str], working_dir: Path, log_dir: Path, label: str = LAUNCHD_LABEL
                  ) -> bytes:
    """A per-user LaunchAgent running ``program`` (the supervisor) at login, restarted by
    launchd whenever it exits; its output goes to ``log_dir``."""
    data = {
        "Label": label,
        "ProgramArguments": list(program),
        "WorkingDirectory": str(working_dir),
        "RunAtLoad": True,
        "KeepAlive": True,
        "ProcessType": "Interactive",  # no background throttling (timer coalescing, App Nap-like limits)
        "ThrottleInterval": 30,
        "SoftResourceLimits": {"NumberOfFiles": 8192},  # one socket per feed connection; the default is 256
        "StandardOutPath": str(log_dir / "supervisor.out.log"),
        "StandardErrorPath": str(log_dir / "supervisor.err.log"),
        "EnvironmentVariables": {"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "PYTHONUNBUFFERED": "1"},
    }
    return plistlib.dumps(data)


def launchctl_commands(plist_path: Path) -> tuple[str, str]:
    """(load, unload): the commands to run by hand (never run by apab)."""
    return (f"launchctl bootstrap gui/$(id -u) {plist_path}", f"launchctl bootout gui/$(id -u) {plist_path}")
