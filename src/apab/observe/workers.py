"""Several worker processes (``observe.workers`` = K >= 2): a COORDINATOR and K WORKERS.

``apab observe`` with K = 1 is the one process it always was (:class:`ObserveRuntime`, unchanged).
With K >= 2 it runs a :class:`Coordinator` (light: no feed, no books, no evaluation) that:

* holds the data directory's lock, migrates observe.db (once, before any worker starts), closes
  what earlier sessions left open, writes the session row and ends it;
* loads the universe as the one process does (the panel decisions and the verification sample
  are made here, once: they depend on global counts) and assigns every relationship to a worker
  (:mod:`apab.observe.assignment`: whole connected components of the token graph, sticky);
* writes the assignment to observe.db (``obs_assignment``: the open rows are in force, the closed
  ones are the history) in the same transaction as the panel decisions it needs, then tells the
  workers concerned to reload (a message on their pipe). WHY a table rather than a file: the
  workers already read observe.db at each reload, a transaction makes the assignment and the
  panel decisions appear together, and the history is queryable next to the rows it explains;
* starts the workers (``multiprocessing`` with the "spawn" start method on every platform: no
  inherited state, the macOS default), staggered by ``observe.worker_stagger_s``; restarts one
  that died or hung (its status heartbeat older than ``observe.hang_timeout_s``) with the
  supervisor's back-off; a component MOVE (two components of different workers joined) restarts
  the workers concerned, so that no relationship is ever evaluated by two processes and each
  starts from what observe.db holds;
* writes ``status.json``: the aggregate of the workers' own status files (same schema; a
  ``workers`` section adds each worker's numbers and state), global gaps (``sleep``,
  ``startup``) and ``worker_down`` gaps (``worker`` = the dead one);
* stops them all within ``observe.stop_timeout_s``;
* honours the RELOAD HOLD (``<data_dir>/observe/reload_hold.json``, written by ``apab daily``
  while it changes the catalog): a periodic reload that falls due while a valid hold exists is
  not started, and starts at the first check after the hold ends (file gone, void or
  unreadable), so the night's new relationships arrive in ONE reload and restart workers at most
  once. The session's first plan is never held. Workers keep reloading their own assignment.

A WORKER (:func:`worker_main`) is an :class:`ObserveRuntime` with a :class:`WorkerRole`: its own
feed, books, evaluations, recorder, coverage, controller, clock checks, restricted to the
relationships assigned to it; it writes to the same observe.db (ids of its own residue class,
``worker`` columns) and its own status file. It stops by itself when the coordinator goes away:
a thread blocks on the pipe from the coordinator and sees EOF when the coordinator's end closes
(the coordinator died: the OS closes its descriptors) - portable, no ``prctl`` - and, in case
the pipe stays open somehow, it also stops when its parent pid changes (checked every second).

Shared external limits: the REST request rate (``polymarket.max_requests_per_second``: each worker
gets 1/K of it, so resyncs, CLOB checks, resolution checks and sweeps of all workers together stay
within it), the opening of feed connections (staggered starts; restarts are one worker at a time
with back-off), catalog reads (each worker reads apab.db read-only at its reloads: a local file,
no exchange limit).
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import logging
import multiprocessing
import os
import platform
import signal
import sys
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from apab.config import Settings
from apab.observe.cpu_ledger import LEDGER
from apab.observe.stall import in_thread
from apab.observe.status import (
    PAUSE_REASON,
    SCHEMA,
    aggregate_workers,
    clean,
    discovery_section,
    git_commit,
    guarded_mb,
    memory_mb,
    observe_dir,
    pause_requested,
    read_json,
    reload_hold_state,
    storage_section,
    write_json_atomic,
)

log = logging.getLogger("apab.observe.workers")

WORKERS_DIRNAME = "workers"  # <data_dir>/observe/workers/worker-<i>.json: each worker's own status
DB_BUSY_TIMEOUT_MS = 60_000  # several writers: a transaction may wait this long (always off the event loop)
CHECK_S = 0.5  # the coordinator checks its workers this often
RESTART_BASE_S, RESTART_MAX_S, RESTART_RESET_S = 2.0, 300.0, 3600.0  # back-off as the supervisor's
WORKER_STOP_SHARE = 0.7  # a worker's own stop timeout: this share of observe.stop_timeout_s ...
COORDINATOR_WAIT_SHARE = 0.85  # ... the coordinator kills what has not exited after this share
SLEEP_GAP_S = 10.0  # as the runtime's: a clock jump this much longer than a check is a "sleep" gap
CHECK_LATE_S = 1.0  # a check of the coordinator's loop this much later than ``check_s`` is counted and logged
STARTUP_MAX_S = 300.0
DEFAULT_PARTS = "apab.observe.workers:default_parts"
RESTART_REASON = "worker_restart"  # windows and coverage of a worker the coordinator restarts (censoring)
LOCK_SUFFIX = ".lock"  # <data_dir>/observe/workers/worker-<i>.lock: held by worker i's process while it lives
WORKER_LP_FLOAT_MIN_BYTES = 16_000_000  # a worker's WarmLP float cache: 1/K of the one process's, at least this
ORPHAN_KILL_WAIT_S = 5.0  # after SIGKILL of an orphan worker that would not go: wait this long for its lock
ORPHAN_MARGIN_S = 6.0  # an orphan ends within its stop timeout (a share of observe.stop_timeout_s) + 5 s: wait this
# much longer than observe.stop_timeout_s for one to go


def workers_dir(data_dir: str | os.PathLike[str]) -> Path:
    return observe_dir(data_dir) / WORKERS_DIRNAME


def worker_status_path(data_dir: str | os.PathLike[str], index: int) -> Path:
    return workers_dir(data_dir) / f"worker-{index}.json"


def worker_lock_path(data_dir: str | os.PathLike[str], index: int) -> Path:
    return workers_dir(data_dir) / f"worker-{index}{LOCK_SUFFIX}"


def take_lock_waiting(path: Path, wait_s: float, *, poll_s: float = 0.2) -> Any:
    """``flock`` ``path`` (a :class:`~apab.runtime.core.MonitorLock`: the kernel releases it when its
    holder dies, SIGKILL included), waiting up to ``wait_s`` for the holder to go; raises
    :class:`~apab.runtime.core.MonitorAlreadyRunning` after that."""
    from apab.runtime.core import MonitorAlreadyRunning, MonitorLock  # noqa: PLC0415

    deadline = time.monotonic() + max(0.0, wait_s)
    while True:
        lock = MonitorLock(path)
        try:
            lock.acquire()
            return lock
        except MonitorAlreadyRunning:
            if time.monotonic() >= deadline:
                raise
        time.sleep(poll_s)


def _lock_holder(path: Path) -> int | None:
    try:
        return int(path.read_text().split()[0])
    except (OSError, ValueError, IndexError):
        return None


def worker_settings(settings: Settings, k: int, index: int | None = None) -> Settings:
    """A worker's settings: 1/K of the REST request rate and of the feed's connection opens (in
    slots of its own: ``polymarket.ws_open_slot``), a stop timeout shorter than the coordinator's
    (it must have stopped before the coordinator gives up on it)."""
    pm, obs = settings.polymarket, settings.observe
    feed = {"ws_opens_per_s": pm.ws_opens_per_s / k, "ws_open_slot": [int(index), int(k)]} if index is not None else {}
    return settings.model_copy(update={
        "polymarket": pm.model_copy(update={"max_requests_per_second": pm.max_requests_per_second / k, **feed}),
        "observe": obs.model_copy(update={"stop_timeout_s": max(1.0, obs.stop_timeout_s * WORKER_STOP_SHARE)}),
    })


# ------------------------------------------------------------------------------------- worker side


@dataclass
class WorkerRole:
    """What makes an :class:`~apab.observe.runtime.ObserveRuntime` a worker (``rt.role``)."""

    index: int
    count: int
    session_id: int
    status_path: Path
    settings: Settings
    close_reason: str = "stopped"  # its open windows close with this when it stops
    coverage_reason: str = "session_end"  # ... and its coverage intervals end with this
    owner: dict[str, int] = field(default_factory=dict)  # the whole assignment when it started
    archive_paused: str | None = None  # the coordinator's archive guard had paused archiving when it started

    @property
    def store_kwargs(self) -> dict[str, Any]:
        return {"worker": self.index, "id_slot": self.index + 1, "id_stride": self.count + 1, "migrate": False,
                "busy_timeout_ms": DB_BUSY_TIMEOUT_MS}

    def take_lock(self) -> Any:
        """Its index's lock (:func:`worker_lock_path`), waiting for a previous process of the same
        index to be gone (killed, or stopping on its own after its coordinator died): two processes
        on one set of relationships must never overlap, not even for a second. Held for the life
        of the process (the runtime's health job checks that it is still held)."""
        obs = self.settings.observe
        return take_lock_waiting(worker_lock_path(self.settings.general.data_dir, self.index),
                                 obs.stop_timeout_s / WORKER_STOP_SHARE + ORPHAN_MARGIN_S)

    def refresh(self, store: Any) -> None:
        """At its start: who followed what last in the session (to restore the saved state of its
        own relationships: open virtual positions, ground truth, the landscape's current hour; one
        that left the universe stays with the worker that followed it last). A relationship no
        worker followed in the session is worker 0's (its open positions still need their
        resolution). The coordinator keeps it so: a relationship whose state one worker holds and
        that another must now follow is a move (both restarted)."""
        self.owner = store.last_followers(self.session_id)

    def owns(self, rid: str) -> bool:
        return self.owner.get(rid, 0) == self.index

    def read_assigned(self, store: Any) -> dict[str, str | None]:
        """At each (re)load, in the universe thread: rid -> the coordinator's stratum."""
        return {rid: s for rid, (_w, s) in store.read_assignment(self.session_id, self.index).items()}

    def panel(self, store: Any) -> Any:
        """The panel as recorded (decisions made by the coordinator, read here, never made)."""
        obs = self.settings.observe
        if not obs.panel_rates:
            return None
        from apab.observe.panel import PanelRates, PanelState  # noqa: PLC0415

        state = PanelState.from_stored(store.load_panel(), seed=obs.panel_seed)
        state.apply_config(PanelRates(obs.panel_rates), obs.panel_seed)
        return state


def default_parts(settings: Settings, index: int) -> dict[str, Any]:
    """The catalog and the API clients of a worker, as ``apab observe`` builds them."""
    from apab import cli  # noqa: PLC0415 - the same factories (and test hooks) as the one process
    from apab.storage.db import Database  # noqa: PLC0415

    return {"db": Database(settings.general.db_path), "gamma": cli.make_gamma(settings), "clob": cli.make_clob(settings),
            "feed_factory": cli.FEED_FACTORY, "store_factory": None, "observer_factory": cli.OBSERVER_FACTORY}


def _resolve(path: str) -> Callable[..., Any]:
    module, _, name = path.partition(":")
    return getattr(importlib.import_module(module), name)


def worker_main(spec: dict[str, Any], conn: Any) -> None:
    """The entry point of a worker process (spawn). Exits 0 after a clean stop, 1 otherwise."""
    index = int(spec["index"])
    logging.basicConfig(level=spec.get("log_level", logging.INFO),
                        format=f"%(asctime)s w{index} %(levelname)s %(name)s: %(message)s")
    handler = None
    if spec.get("log_dir"):
        from apab.observe.logs import install_json_logs  # noqa: PLC0415

        handler = install_json_logs(spec["log_dir"], keep_days=spec["log_keep_days"], max_mb=spec["log_max_mb"],
                                    prefix=f"observe-w{index}-")
    code = 1
    try:
        code = asyncio.run(_worker_run(spec, conn))
    except BaseException:
        log.exception("worker %d failed", index, extra={"event": "worker_failed", "worker": index})
    finally:
        if handler is not None:
            from apab.observe.logs import remove_json_logs  # noqa: PLC0415

            remove_json_logs(handler)
        logging.shutdown()
    sys.exit(code)


async def _worker_run(spec: dict[str, Any], conn: Any) -> int:
    from apab.observe.runtime import ObserveRuntime  # noqa: PLC0415

    settings = Settings.model_validate(spec["settings"])
    from apab.observe import gap  # noqa: PLC0415

    gap.set_float_cache_bytes(max(WORKER_LP_FLOAT_MIN_BYTES, gap.LP_FLOAT_BYTES_DEFAULT / int(spec["count"])))
    role = WorkerRole(index=int(spec["index"]), count=int(spec["count"]), session_id=int(spec["session_id"]),
                      status_path=Path(spec["status_path"]), settings=settings,
                      archive_paused=spec.get("archive_paused"))
    parts = _resolve(spec.get("parts") or DEFAULT_PARTS)(settings, role.index)
    kwargs = {k: v for k, v in (("feed_factory", parts.get("feed_factory")), ("store_factory", parts.get("store_factory")),
                                ("observer_factory", parts.get("observer_factory"))) if v is not None}
    rt = ObserveRuntime(settings, parts["db"], gamma=parts["gamma"], clob=parts["clob"], install_signal_handlers=True,
                        role=role, **kwargs, **{**dict(spec.get("runtime_kwargs") or {}),
                                                **dict(parts.get("runtime_kwargs") or {})})
    loop = asyncio.get_running_loop()
    watcher = threading.Thread(target=_watch_coordinator, args=(conn, loop, rt, role, int(spec["parent_pid"])),
                               name=f"apab-observe-w{role.index}-pipe", daemon=True)
    watcher.start()
    log.info("worker %d of %d (pid %d): session %d", role.index, role.count, os.getpid(), role.session_id,
             extra={"event": "worker_started", "worker": role.index})
    try:
        await rt.run(None)
    finally:
        for client in (parts.get("gamma"), parts.get("clob")):
            close = getattr(client, "aclose", None)
            if callable(close):
                with contextlib.suppress(Exception):
                    await close()
        db = parts.get("db")
        if db is not None and callable(getattr(db, "close", None)):
            with contextlib.suppress(Exception):
                db.close()
    return 0 if rt.end_reason in ("stopped", "duration", "pause") else 1


def _watch_coordinator(conn: Any, loop: asyncio.AbstractEventLoop, rt: Any, role: WorkerRole, parent_pid: int) -> None:
    """Thread: the coordinator's messages (``"reload"``, ``("stop", window reason, coverage
    reason)``); EOF on the pipe or a new parent pid = the coordinator is gone: stop now (the
    runtime's stop watchdog ends the process within its stop timeout whatever happens)."""

    def call(fn: Callable[[], Any]) -> bool:
        try:
            loop.call_soon_threadsafe(fn)
            return True
        except RuntimeError:  # the loop is closed: the run is over
            return False

    while True:
        try:
            if conn.poll(1.0):
                msg = conn.recv()
                if msg == "reload":
                    if not call(rt._reload_wake.set):
                        return
                elif isinstance(msg, tuple) and len(msg) == 4 and msg[0] == "archive":  # the guard's pause / resume
                    if not call(lambda m=msg: rt.archive_command(m[1], m[2], m[3])):
                        return
                elif isinstance(msg, tuple) and msg and msg[0] == "stop":
                    role.close_reason, role.coverage_reason = str(msg[1]), str(msg[2])
                    call(rt.stop)
                    return
            elif os.getppid() != parent_pid:
                raise EOFError(f"parent pid changed from {parent_pid} to {os.getppid()}")
        except (EOFError, OSError) as exc:
            log.error("worker %d: the coordinator is gone (%s): stopping", role.index, exc,
                      extra={"event": "coordinator_gone", "worker": role.index})
            if not call(rt.stop):
                os._exit(1)
            timer = threading.Timer(role.settings.observe.stop_timeout_s + 5.0, os._exit, args=(1,))
            timer.daemon = True
            timer.start()
            return


# ------------------------------------------------------------------------------------- coordinator side


@dataclass
class _Worker:
    index: int
    proc: Any = None
    conn: Any = None
    started_mono: float | None = None
    started_ms: int | None = None
    restarts: int = 0
    exits: list[dict[str, Any]] = field(default_factory=list)
    next_start: float | None = None  # monotonic time of the scheduled (re)start
    backoff_s: float = RESTART_BASE_S
    down_gap: int | None = None  # obs_gaps id of its open "worker_down" gap
    down_since_ms: int | None = None  # ... and its start (status: since when the outage is open)
    stopping: bool = False
    last_doc: dict[str, Any] | None = None
    bank: dict[str, float] = field(default_factory=dict)  # counters of its ended processes in the session
    processes: int = 0  # processes of this index started in the session

    @property
    def pid(self) -> int | None:
        return self.proc.pid if self.proc is not None else None

    def alive(self) -> bool:
        return self.proc is not None and self.proc.exitcode is None and self.proc.is_alive()


_SUMMED = ("frames", "evaluations", "cpu_s", "transactions", "lock_wait_ms_total", "lock_waits_over_100ms")
_PEAKS = ("peak_rss_mb", "lock_wait_ms_max")
STATS_EVERY_S = 60.0  # obs_worker_stats is rewritten this often (and at the end)


def _doc_counters(doc: Mapping[str, Any] | None) -> dict[str, float]:
    """One worker process's counters from its status document (missing ones left out)."""
    if not isinstance(doc, Mapping):
        return {}
    proc = doc.get("process") if isinstance(doc.get("process"), Mapping) else {}
    feed = doc.get("feed") if isinstance(doc.get("feed"), Mapping) else {}
    stats = feed.get("stats") if isinstance(feed.get("stats"), Mapping) else {}
    storage = doc.get("storage") if isinstance(doc.get("storage"), Mapping) else {}
    waits = storage.get("db_lock_waits") if isinstance(storage.get("db_lock_waits"), Mapping) else {}
    raw = {"frames": stats.get("frames"), "evaluations": proc.get("evaluations"), "cpu_s": proc.get("cpu_s"),
           "peak_rss_mb": proc.get("peak_rss_mb"), **{k: waits.get(k) for k in (*_SUMMED[3:], "lock_wait_ms_max")}}
    return {k: float(v) for k, v in raw.items() if isinstance(v, int | float)}


def _add_counters(total: Mapping[str, float], more: Mapping[str, float]) -> dict[str, float]:
    out = dict(total)
    for k, v in more.items():
        out[k] = max(out.get(k, v), v) if k in _PEAKS else out.get(k, 0.0) + v
    return out


class Coordinator:
    """``apab observe`` with ``observe.workers`` >= 2 (module docstring)."""

    STOP_SIGNALS = ("SIGINT", "SIGTERM", "SIGHUP")

    def __init__(self, settings: Settings, db: Any, *, parts: str = DEFAULT_PARTS, start_method: str = "spawn",
                 clock: Callable[[], float] = time.monotonic, wall_ms: Callable[[], int] | None = None,
                 install_signal_handlers: bool = False, reload_interval_s: float | None = None,
                 status_interval_s: float | None = None, check_s: float = CHECK_S, stagger_s: float | None = None,
                 worker_runtime_kwargs: Mapping[str, Any] | None = None, log_dir: str | os.PathLike[str] | None = None):
        from apab.runtime.core import RELOAD_INTERVAL_S  # noqa: PLC0415

        self.settings = settings
        self.db = db
        self.k = int(settings.observe.workers)
        if self.k < 2:
            raise ValueError("the coordinator is for observe.workers >= 2 (1 is the one-process observer)")
        self.parts = parts
        self._ctx = multiprocessing.get_context(start_method)
        self._clock = clock
        self._wall_ms = wall_ms or (lambda: int(time.time() * 1000))
        self._install_signals = install_signal_handlers
        self.reload_interval_s = float(RELOAD_INTERVAL_S if reload_interval_s is None else reload_interval_s)
        self.status_every_s = float(settings.observe.status_every_s if status_interval_s is None else status_interval_s)
        self.check_s = float(check_s)
        self.stagger_s = float(settings.observe.worker_stagger_s if stagger_s is None else stagger_s)
        self._runtime_kwargs = dict(worker_runtime_kwargs or {})
        self._log_dir = str(log_dir) if log_dir is not None else None
        self.db_path = settings.data_path / "observe.db"
        self.status_path = observe_dir(settings.general.data_dir) / "status.json"
        self.workers = [_Worker(i) for i in range(self.k)]
        self.obs_store: Any = None
        self.session_id: int | None = None
        self.end_reason: str | None = None
        self.universe: Any = None
        self.panel_state: Any = None
        self.verify: Any = None
        self.assignment: dict[str, int] = {}
        self._left_hint: dict[str, int] = {}  # rid -> the worker it left from (it holds its state)
        self._followed: set[str] = set()  # every relationship assigned in this session
        self._balance: dict[str, list[Any]] = {}  # the last plan's relationships and shares per worker (status, log)
        self._saved: set[str] | None = None  # relationships with saved state (read once, at the first reload after the start)
        self.moves = 0
        self.reloads = 0
        self.gap_counts: dict[str, int] = {}
        self._stop = asyncio.Event()
        # The periodic reload runs as a task of its own: the loop goes on checking while it
        # selects and plans (seconds at 35,000 relationships). The reload and the loop's worker
        # checks both stop and restart workers: one at a time (``_lifecycle``).
        self._reload_task: asyncio.Task[None] | None = None
        self._lifecycle = asyncio.Lock()
        self.reload_s: dict[str, float | None] = {"last": None, "max": None}  # how long a reload took
        # the reload hold honoured now (read_reload_hold: by, pid, since_ms, until_ms), and since
        # when (monotonic) - None when no due reload is held
        self.reload_held: dict[str, Any] | None = None
        self._held_at: float | None = None
        self._void_hold: tuple[Any, Any] | None = None  # (pid, since_ms) of the void hold last logged
        # how late the loop's checks came (the stall recorder watches the event loop, not this
        # coroutine: a check that awaits something for long is seen here only)
        self._late: dict[str, Any] = {"n": 0, "worst_ms": 0.0, "worst_step": None, "last_ms": None, "last_step": None}
        # the coordinator's own stall recorder (apab.observe.stall; each worker has its own)
        from apab.observe.stall import StallRecorder  # noqa: PLC0415

        self.stall = StallRecorder(settings.observe.stall_log_ms, rss_mb=lambda: memory_mb().get("rss_mb"))
        self._state = "starting"
        self._started = (clock(), self._wall_ms())
        self._last_check: tuple[float, int] | None = None
        self._woke: tuple[float, int] | None = None  # (monotonic, wall ms) of the last wake from a sleep
        self._startup_gap: int | None = None
        self._stop_timer: threading.Timer | None = None
        self._git = git_commit()
        self._status_errors = 0
        self.archive_dir = None  # observe.archive: the workers write, the coordinator guards (archive_workers)
        self.archive_guard = None  # (status: storage_section)
        self.archive: Any = None
        if settings.observe.archive:  # refuse to start, as the one process does, when it cannot be written
            from apab.observe.archive import archive_directory, prepare_archive_dir  # noqa: PLC0415

            self.archive_dir = prepare_archive_dir(archive_directory(settings))
        from apab.observe.supervisor import RssGuard  # noqa: PLC0415

        obs = settings.observe
        self.rss_guard = RssGuard(float(obs.worker_rss_restart_mb), float(obs.worker_rss_restart_min_s))
        from apab.observe.memlog import MemoryLog  # noqa: PLC0415

        self._memlog = MemoryLog.for_settings(settings, "coordinator", lambda: {"co": self}, clock=clock)

    # ------------------------------------------------------------------ lifecycle
    def stop(self) -> None:
        """Stop (safe from a signal handler); from the CLI the process ends within
        ``observe.stop_timeout_s`` whatever happens (the workers are killed then)."""
        self._stop.set()
        if self._install_signals and self._stop_timer is None:
            timer = threading.Timer(self.settings.observe.stop_timeout_s, self._stop_timed_out)
            timer.daemon = True
            self._stop_timer = timer
            timer.start()

    def _stop_timed_out(self) -> None:
        log.critical("observe coordinator: the stop did not finish within %gs: killing the workers and exiting",
                     self.settings.observe.stop_timeout_s, extra={"event": "stop_timeout"})
        for w in self.workers:
            if w.alive():
                with contextlib.suppress(Exception):
                    w.proc.kill()
        self.end_reason = self.end_reason or "stop timed out"
        with contextlib.suppress(Exception):
            self.write_status("stopped")
        with contextlib.suppress(Exception):
            logging.shutdown()
        os._exit(1)

    async def run(self, duration_s: float | None = None) -> None:
        """Hold the data directory's lock (raises MonitorAlreadyRunning), run, stop the workers,
        end the session."""
        from apab.runtime.core import MONITOR_LOCK_FILENAME, MonitorLock  # noqa: PLC0415

        lock = MonitorLock(self.settings.data_path / MONITOR_LOCK_FILENAME)
        lock.acquire()
        loop = asyncio.get_running_loop()
        installed: list[int] = []
        if self._install_signals:
            for name in self.STOP_SIGNALS:
                sig = getattr(signal, name, None)
                if sig is not None:
                    with contextlib.suppress(NotImplementedError, RuntimeError):
                        loop.add_signal_handler(sig, self.stop)
                        installed.append(sig)
        reason = "error"
        self.stall.start()
        try:
            self._open()
            await self._reload()
            self._state = "running"
            await self._loop(duration_s, lock)
            reason = "stopped" if self._stop.is_set() else "duration"
            if reason == "stopped" and pause_requested(observe_dir(self.settings.general.data_dir)):
                reason = PAUSE_REASON  # the operator's pause: the session, windows and coverage say so
        except asyncio.CancelledError:
            reason = "cancelled"
            raise
        except BaseException as exc:
            reason = f"error: {type(exc).__name__}: {exc}"[:300]
            raise
        finally:
            self._state = "stopping"
            with contextlib.suppress(Exception):
                self.write_status()
            try:
                if reason == PAUSE_REASON:
                    await self._stop_workers(range(self.k), PAUSE_REASON, PAUSE_REASON)
                else:
                    await self._stop_workers(range(self.k), "stopped", "session_end")
                if self.archive is not None:
                    await self.archive.close()
            finally:
                self._close(reason)
                with contextlib.suppress(Exception):
                    self.write_status("stopped")
                for sig in installed:
                    with contextlib.suppress(Exception):
                        loop.remove_signal_handler(sig)
                lock.release()
                self.stall.stop()
                if self._stop_timer is not None:
                    self._stop_timer.cancel()

    def _open(self) -> None:
        """observe.db migrated (once, here), what earlier sessions left open closed, the panel,
        the session row, the verification sample's owner."""
        from apab.observe.panel import PanelRates, PanelState  # noqa: PLC0415
        from apab.observe.store import ObservationStore  # noqa: PLC0415
        from apab.observe.verify_requests import VerifyRequests  # noqa: PLC0415

        obs = self.settings.observe
        self._await_old_workers()  # before anything they left is closed: they must have stopped writing
        store = self.obs_store = ObservationStore(self.db_path, max_db_bytes=int(obs.max_db_gb * 1e9), id_slot=0,
                                                  id_stride=self.k + 1, busy_timeout_ms=DB_BUSY_TIMEOUT_MS)
        for sid, ended in store.close_unfinished_sessions():
            log.warning("observe: session %d had no end (killed?): ended at its last sign of life %d", sid, ended,
                        extra={"event": "session_closed_unclean", "session": sid})
        n = store.close_crashed_coverage()
        if n:
            log.warning("observe: %d coverage interval(s) left open by a session that did not end were closed", n)
        n = store.close_open_windows("restart")
        if n:
            log.info("closed %d observation window(s) left open by the previous run (close_reason 'restart')", n)
        if obs.panel_rates:
            state = PanelState.from_stored(store.load_panel(), seed=obs.panel_seed)
            state.apply_config(PanelRates(obs.panel_rates), obs.panel_seed)  # a lowered rate raises: no start
            self.panel_state = state
        self._started = (self._clock(), self._wall_ms())
        self.session_id = int(store.start_session(apab_version=_apab_version(), settings=self.session_settings(),
                                                  started_ms=self._started[1]))
        self.verify = VerifyRequests(self.settings, store, session_id=self.session_id)  # the sample (and the uid)
        self._startup_gap = self._open_gap("startup", self._started[1], {"workers": self.k})
        if self.archive_dir is not None:
            from apab.observe.archive_workers import CoordinatorArchive  # noqa: PLC0415

            self.archive = CoordinatorArchive(self.archive_dir, obs, self.k, send=self._send_all,
                                              open_gap=self._open_gap, close_gap=self._close_gap,
                                              wall_ms=self._wall_ms)
            self.archive_guard = self.archive.guard
        workers_dir(self.settings.general.data_dir).mkdir(parents=True, exist_ok=True)
        log.info("observe coordinator: session %d, %d workers, recording into %s", self.session_id, self.k,
                 self.db_path, extra={"event": "coordinator_started", "workers": self.k})

    def _await_old_workers(self) -> None:
        """Worker processes of an earlier coordinator that died (SIGKILL, a crash) stop by
        themselves when they see it gone, writing as they stop - or stay frozen (SIGSTOP, a hung
        disk) and would write when they wake. Nothing they left may be closed, and no worker of
        this session may start, while one of them lives: wait for each ``worker-*.lock`` (any
        index: K may have changed) for as long as an orphan's own stop may take, then SIGKILL the
        holder named in the file and wait a little more; raises when one still holds its lock."""
        from apab.runtime.core import MonitorAlreadyRunning  # noqa: PLC0415

        obs = self.settings.observe
        wait_s = obs.stop_timeout_s + ORPHAN_MARGIN_S
        for path in sorted(workers_dir(self.settings.general.data_dir).glob(f"worker-*{LOCK_SUFFIX}")):
            t0 = time.monotonic()
            try:
                lock = take_lock_waiting(path, 0.0)
            except MonitorAlreadyRunning:
                log.warning("observe coordinator: a worker process of an earlier session still holds %s: waiting up "
                            "to %.0fs for it to stop", path, wait_s, extra={"event": "orphan_worker"})
                try:
                    lock = take_lock_waiting(path, wait_s)
                except MonitorAlreadyRunning:
                    pid = _lock_holder(path)
                    log.error("observe coordinator: the earlier worker process %s (%s) did not stop: killing it", pid,
                              path, extra={"event": "orphan_worker_killed", "pid": pid})
                    if pid is not None and pid != os.getpid():
                        with contextlib.suppress(OSError):
                            os.kill(pid, signal.SIGKILL)
                    lock = take_lock_waiting(path, ORPHAN_KILL_WAIT_S)  # raises: no start (the supervisor retries)
                log.warning("observe coordinator: the earlier worker process of %s is gone after %.1fs", path.name,
                            time.monotonic() - t0, extra={"event": "orphan_worker_gone"})
            lock.release()

    def session_settings(self) -> dict[str, Any]:
        """What the one process records (observe, strategy, polymarket, risk, evaluation, code),
        and ``workers``: how the work was split."""
        from apab.observe.recorder import RELAXED_STRATEGY  # noqa: PLC0415
        from apab.observe.runtime import OBSERVE_TICK_S  # noqa: PLC0415
        from apab.runtime.core import (  # noqa: PLC0415
            DEBOUNCE_S,
            RESOLUTION_INTERVAL_S,
            STATUS_INTERVAL_S,
            WINDOW_RECHECK_S,
        )

        out: dict[str, Any] = {name: getattr(self.settings, name).model_dump()
                               for name in ("observe", "strategy", "polymarket", "risk")}
        out["evaluation"] = {
            "debounce_s": DEBOUNCE_S, "window_recheck_s": WINDOW_RECHECK_S, "tick_interval_s": OBSERVE_TICK_S,
            "reload_interval_s": self.reload_interval_s, "resolution_interval_s": RESOLUTION_INTERVAL_S,
            "status_interval_s": STATUS_INTERVAL_S,
            "eval_min_interval_ms": float(self.settings.observe.eval_min_interval_ms),
            "tokens_per_socket": self.settings.polymarket.tokens_per_socket,
            "relaxed_strategy": dict(RELAXED_STRATEGY),
        }
        out["code"] = {"apab_version": _apab_version(), "git_commit": self._git}
        out["workers"] = {"count": self.k, "requests_per_second_each":
                          self.settings.polymarket.max_requests_per_second / self.k,
                          "start_method": self._ctx.get_start_method()}
        return out

    # ------------------------------------------------------------------ the loop
    async def _loop(self, duration_s: float | None, lock: Any) -> None:
        now = self._clock()
        for w in self.workers:  # staggered: the feeds' connections do not all open at once
            w.next_start = now + w.index * self.stagger_s
        deadline = None if duration_s is None else now + float(duration_s)
        next_status = now
        next_stats = now + min(STATS_EVERY_S, self.status_every_s * 2)
        next_reload = now + self.reload_interval_s
        steps: dict[str, float] = {}  # what the previous round awaited, in seconds (the late check's cause)
        previous: float | None = None
        try:
            while not self._stop.is_set():
                now = self._clock()
                if deadline is not None and now >= deadline:
                    return
                if not lock.held():
                    raise RuntimeError(f"the single-instance lock {lock.path} was removed or replaced")
                if previous is not None:
                    self._note_late(now - previous - self.check_s, steps)
                previous = now
                steps.clear()
                self._check_sleep(now, self._wall_ms())
                await self._check_workers(now)
                steps["check_workers"] = self._clock() - now
                self._check_startup(now)
                if self.archive is not None:
                    self.archive.tick(now)
                if self._reload_task is not None and self._reload_task.done():
                    self._reload_task = None  # (it logged its own failure: _reload_job)
                if now >= next_reload and self._reload_task is None and not self._reload_on_hold(now):
                    # a task: the loop does not wait for it (waiting took 10 s and more at 35,000
                    # relationships: the next check then came late enough to be taken for a sleep)
                    next_reload = now + self.reload_interval_s
                    self._reload_task = asyncio.create_task(self._reload_job(), name="apab-coordinator-reload")
                if now >= next_status:
                    next_status = now + self.status_every_s
                    t = self._clock()
                    self.write_status()
                    steps["status"] = self._clock() - t
                if now >= next_stats:  # (off the loop: another process may hold the lock)
                    next_stats = now + STATS_EVERY_S
                    t = self._clock()
                    await in_thread("worker-stats", self.obs_store.record_worker_stats, self.worker_stats_rows())
                    steps["worker-stats"] = self._clock() - t
                self._memlog.maybe(now)
                if self.obs_store.pending_rows():  # its gaps (off the loop: another process may hold the lock)
                    t = self._clock()
                    await in_thread("flush", self.obs_store.flush)
                    steps["flush"] = self._clock() - t
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop.wait(), timeout=self.check_s)
        finally:
            # a reload under way ends before the workers are stopped (as when the loop awaited it):
            # its threads read the catalog and write observe.db, which the end of the run closes
            task, self._reload_task = self._reload_task, None
            if task is not None:
                with contextlib.suppress(Exception):
                    await task

    def _reload_on_hold(self, now: float) -> bool:
        """A due periodic reload waits while a reload hold is in force (one small file read; it is
        read again at each check until the hold ends, so the reload then starts at once). A hold
        nobody stands behind (its pid gone, or no ``apab daily`` holding ``daily.lock``:
        ``status.reload_hold_state``, the doctor's test) is void: the reload goes ahead; the file
        is left alone (the next job overwrites it). Logs ``reload_held`` when a hold begins to be
        honoured, ``reload_released`` when it ends (``reason``: ``ended`` - the job removed it,
        ``expired`` - its until_ms passed, ``holder_gone`` - void; once per void hold, honoured
        before or not). Never raises: any error is no hold, and the reload runs as without one."""
        now_ms = self._wall_ms()
        try:
            hold, void = reload_hold_state(self.settings.general.data_dir, now_ms)
        except Exception:  # (reload_hold_state does not raise; belt and braces for the loop)
            hold, void = None, None
        held = hold if void is None else None
        was = self.reload_held
        waited = round(now - (self._held_at if self._held_at is not None else now), 1) if was is not None else 0.0
        if hold is not None and void is not None:
            key = (hold.get("pid"), hold.get("since_ms"))
            if key != self._void_hold:
                self._void_hold = key
                log.warning("observe coordinator: the reload hold by %s (pid %s) since %s is void: nobody stands behind "
                            "it (%s): reloading as usual", hold["by"], hold["pid"], hold["since_ms"], void,
                            extra={"event": "reload_released", "by": hold["by"], "reason": void, "pid": hold["pid"],
                                   "since_ms": hold["since_ms"], "held_s": waited})
        elif held is None and was is not None:
            reason = "expired" if isinstance(was.get("until_ms"), int) and now_ms >= was["until_ms"] else "ended"
            log.warning("observe coordinator: universe reload hold by %s ended after %.0fs (%s): reloading now",
                        was["by"], waited, reason,
                        extra={"event": "reload_released", "by": was["by"], "reason": reason, "held_s": waited})
        if held is not None and was is None:
            self._held_at = now
            log.warning("observe coordinator: universe reload held by %s (pid %s) since %s, until at most %s: the "
                        "universe is kept until the hold ends", held["by"], held["pid"], held["since_ms"],
                        held["until_ms"], extra={"event": "reload_held", "by": held["by"], "since_ms": held["since_ms"],
                                                 "until_ms": held["until_ms"]})
        elif held is None:
            self._held_at = None
        self.reload_held = held
        return held is not None

    async def _reload_job(self) -> None:
        """The periodic reload as a task (a failure is logged, the next one is due as usual)."""
        try:
            await self._reload()
        except Exception:
            log.exception("observe coordinator: the reload failed", extra={"event": "job_crashed"})

    def _note_late(self, late_s: float, steps: Mapping[str, float]) -> None:
        """A check of the loop that came ``late_s`` after it was due: the worst is kept for the
        status (``stall.coordinator.checks``), one at least :data:`CHECK_LATE_S` late is counted
        and logged with the step of the round before that took longest."""
        ms = round(max(0.0, late_s) * 1000.0, 1)
        step = max(steps, key=lambda k: steps[k]) if steps else None
        late = self._late
        if ms > late["worst_ms"]:
            late["worst_ms"], late["worst_step"] = ms, step
        if late_s >= CHECK_LATE_S:
            late["n"] += 1
            late["last_ms"], late["last_step"] = ms, step
            if late["n"] <= 20 or late["n"] % 100 == 0:
                log.warning("observe coordinator: a check came %.1f s late (longest step before it: %s)", late_s, step,
                            extra={"event": "coordinator_check_late", "late_ms": ms, "step": step})

    async def _check_workers(self, now: float) -> None:
        """The workers' processes and heartbeats. Skipped while a reload stops the workers of a
        move (it holds ``_lifecycle``): they are its to stop and restart, and the round after it
        looks at them all again."""
        if self._lifecycle.locked():
            return
        async with self._lifecycle:
            await self._check_workers_locked(now)

    async def _check_workers_locked(self, now: float) -> None:
        hang_s = float(self.settings.observe.hang_timeout_s)
        for w in self.workers:
            if w.stopping:
                continue
            if w.proc is None or not w.alive():
                if w.proc is not None:  # it ended without being asked to
                    code = w.proc.exitcode
                    await self._worker_gone(w, "crash", code)
                if w.next_start is not None and now >= w.next_start:
                    self._start_worker(w)
                continue
            doc = read_json(worker_status_path(self.settings.general.data_dir, w.index))
            proc = doc.get("process") if isinstance(doc, Mapping) else None
            if isinstance(proc, Mapping) and proc.get("pid") == w.pid:
                w.last_doc = doc
                if doc.get("state") == "running":
                    self.rss_guard.observe(w.index, guarded_mb(proc), proc.get("heartbeat_ms"))
                if w.down_gap is not None and doc.get("state") == "running":
                    self._close_gap(w.down_gap, self._wall_ms(), None)
                    w.down_gap = None
            hb = (w.last_doc or {}).get("process", {}).get("heartbeat_ms") if w.last_doc else None
            age_s = ((self._wall_ms() - hb) / 1000.0 if isinstance(hb, int)
                     else now - (w.started_mono or now))  # before its first status: since its start
            if self._woke is not None:  # the machine slept: every heartbeat is as old as the sleep;
                # the workers get the whole hang limit from the wake to show theirs (one sleep, no kills)
                age_s = min(age_s, max(now - self._woke[0], (self._wall_ms() - self._woke[1]) / 1000.0))
            if age_s > hang_s:
                log.error("worker %d (pid %s) hung: no heartbeat for %.0fs: killing it", w.index, w.pid, age_s,
                          extra={"event": "child_hung", "worker": w.index})
                w.proc.kill()
                await asyncio.to_thread(w.proc.join, 10.0)
                await self._worker_gone(w, "hang", w.proc.exitcode)
            elif w.started_mono is not None and now - w.started_mono >= RESTART_RESET_S:
                w.backoff_s = RESTART_BASE_S
        await self._check_memory(now)

    async def _check_memory(self, now: float) -> None:
        """The memory safety net (``observe.worker_rss_restart_mb``): one worker whose resident
        memory stayed above the limit for three heartbeats (the highest, if several) is restarted
        cleanly - asked to stop as for a move (it closes its windows and coverage itself,
        ``worker_restart``), a ``worker_down`` gap with ``why: memory`` until its successor runs -
        never two at a time, the same worker at most once every ``observe.worker_rss_restart_min_s``,
        two workers at least 300 s apart (L2: supervisor.RssGuard). Memory only."""
        guard = self.rss_guard
        if any(w.stopping for w in self.workers):
            return
        due = [w for w in self.workers if w.alive() and guard.due(w.index, now)]
        if not due:
            return
        # the figure the guard compared (guarded_mb: the footprint on macOS, else the resident size)
        held = lambda x: guarded_mb((x.last_doc or {}).get("process") or {})  # noqa: E731
        w = max(due, key=lambda x: float(held(x) or 0.0))
        rss = held(w)
        requested_ms = self._wall_ms()
        log.warning("observe coordinator: worker %d holds %s MB (limit %g MB for %d heartbeats): restarting it "
                    "cleanly", w.index, rss, guard.limit_mb, guard.beats,
                    extra={"event": "worker_rss_restart", "worker": w.index, "rss_mb": rss,
                           "resident_mb": ((w.last_doc or {}).get("process") or {}).get("rss_mb")})
        guard.restarted(w.index, now, requested_ms, rss)
        await self._stop_workers([w.index], RESTART_REASON, RESTART_REASON)
        if w.down_gap is None:
            w.down_gap = self._open_gap("worker_down", requested_ms, {"why": "memory", "rss_mb": rss,
                                                                      "limit_mb": guard.limit_mb}, worker=w.index)
            w.down_since_ms = requested_ms
        w.exits.append({"at_ms": self._wall_ms(), "reason": "memory", "exit_code": None, "pid": None, "rss_mb": rss})
        w.restarts += 1
        w.stopping = False
        w.next_start = self._clock()

    def _start_worker(self, w: _Worker) -> None:
        settings = worker_settings(self.settings, self.k, w.index)
        obs = self.settings.observe
        spec = {"index": w.index, "count": self.k, "session_id": self.session_id,
                "status_path": str(worker_status_path(self.settings.general.data_dir, w.index)),
                "settings": settings.model_dump(mode="json"), "parts": self.parts, "parent_pid": os.getpid(),
                "runtime_kwargs": self._runtime_kwargs, "log_dir": self._log_dir, "log_keep_days": obs.log_keep_days,
                "log_max_mb": obs.log_max_mb, "log_level": logging.getLogger().getEffectiveLevel(),
                "archive_paused": self.archive.pause_reason if self.archive is not None else None}
        mine, theirs = self._ctx.Pipe(duplex=True)
        proc = self._ctx.Process(target=worker_main, args=(spec, theirs), name=f"apab-observe-w{w.index}", daemon=True)
        proc.start()
        theirs.close()  # only the worker holds its end: our end closing (we died) is its EOF
        w.proc, w.conn = proc, mine
        w.processes += 1
        w.started_mono, w.started_ms, w.next_start, w.last_doc = self._clock(), self._wall_ms(), None, None
        log.info("observe coordinator: worker %d started (pid %d)", w.index, proc.pid,
                 extra={"event": "child_started", "worker": w.index, "pid": proc.pid})

    async def _worker_gone(self, w: _Worker, why: str, code: Any) -> None:
        """A worker ended without being asked (crash, killed) or was killed hung: what it left
        open is closed at its last sign of life, a ``worker_down`` gap opens, a restart is
        scheduled after the back-off."""
        hb = (w.last_doc or {}).get("process", {}).get("heartbeat_ms") if w.last_doc else None
        end_ms = int(hb) if isinstance(hb, int) else (w.started_ms or self._wall_ms())
        self._bank(w)
        closed = await asyncio.to_thread(self.obs_store.close_worker_leftovers, self.session_id, w.index, end_ms)
        if self.archive is not None:
            self.archive.request_check()  # its unfinished archive file is sealed at once
        w.exits.append({"at_ms": self._wall_ms(), "reason": why, "exit_code": code, "pid": w.pid})
        w.exits = w.exits[-20:]
        log.error("worker %d (pid %s) %s (exit code %s): closed what it left open %s; restart in %.0fs", w.index,
                  w.pid, "crashed" if why == "crash" else why, code, closed, w.backoff_s,
                  extra={"event": "child_crashed" if why == "crash" else "child_killed", "worker": w.index,
                         "exit_code": code})
        if w.down_gap is None:  # from no later than the end its coverage was given (one rule for every death)
            start_ms = min(end_ms, closed.get("coverage_end_min_ms") or end_ms)
            w.down_gap = self._open_gap("worker_down", start_ms, {"why": why, "exit_code": code}, worker=w.index)
            w.down_since_ms = start_ms
        self._close_conn(w)
        w.proc = None
        w.restarts += 1
        w.next_start = self._clock() + w.backoff_s
        w.backoff_s = min(RESTART_MAX_S, w.backoff_s * 2.0)

    def _send_all(self, msg: Any) -> None:
        """A message to every live worker (the archive guard's pause / resume)."""
        for w in self.workers:
            if w.alive() and w.conn is not None:
                with contextlib.suppress(OSError, ValueError):
                    w.conn.send(msg)

    @staticmethod
    def _close_conn(w: _Worker) -> None:
        if w.conn is not None:
            with contextlib.suppress(Exception):
                w.conn.close()
            w.conn = None

    async def _stop_workers(self, indices: Any, close_reason: str, coverage_reason: str) -> None:
        """Ask the workers to stop (their windows close with ``close_reason``, their coverage
        ends with ``coverage_reason``) and wait; kill what has not exited in time and close what
        it left open."""
        ws = [self.workers[i] for i in indices]
        for w in ws:
            w.stopping = True
            w.next_start = None
            if w.alive() and w.conn is not None:
                try:
                    w.conn.send(("stop", close_reason, coverage_reason))
                except (OSError, ValueError):
                    with contextlib.suppress(Exception):
                        w.proc.terminate()
        deadline = self._clock() + self.settings.observe.stop_timeout_s * COORDINATOR_WAIT_SHARE
        while any(w.alive() for w in ws) and self._clock() < deadline:
            await asyncio.sleep(0.05)
        for w in ws:
            if w.proc is None:
                continue
            if w.alive():
                log.error("worker %d (pid %s) did not stop in time: killed", w.index, w.pid,
                          extra={"event": "child_killed", "worker": w.index})
                w.proc.kill()
                await asyncio.to_thread(w.proc.join, 10.0)
            code = w.proc.exitcode
            if code != 0:
                hb = (w.last_doc or {}).get("process", {}).get("heartbeat_ms") if w.last_doc else None
                now_ms = self._wall_ms()
                closed = await asyncio.to_thread(self.obs_store.close_worker_leftovers, self.session_id, w.index,
                                                 int(hb) if isinstance(hb, int) else now_ms)  # (off the loop)
                cov_end = closed.get("coverage_end_min_ms") if isinstance(closed, Mapping) else None
                if w.down_gap is None and cov_end is not None and cov_end < now_ms:  # its coverage ended early:
                    gid = self._open_gap("worker_down", cov_end, {"why": f"no clean stop ({close_reason})",  # in a gap
                                                                  "exit_code": code}, worker=w.index)
                    self._close_gap(gid, now_ms, None)
            final = read_json(worker_status_path(self.settings.general.data_dir, w.index))  # its last status
            if isinstance(final, Mapping) and (final.get("process") or {}).get("pid") == w.pid:
                w.last_doc = final
            self._bank(w)
            w.exits.append({"at_ms": self._wall_ms(), "reason": f"stopped ({close_reason})", "exit_code": code,
                            "pid": w.pid})
            self._close_conn(w)
            w.proc = None
            if w.down_gap is not None:
                self._close_gap(w.down_gap, self._wall_ms(), None)
                w.down_gap = None

    # ------------------------------------------------------------------ per-worker counters (obs_worker_stats)
    def _bank(self, w: _Worker) -> None:
        """An instance of worker ``w`` ended: its last counters join the session's total."""
        doc = w.last_doc
        if isinstance(doc, Mapping) and (doc.get("process") or {}).get("pid") == w.pid:
            w.bank = _add_counters(w.bank, _doc_counters(doc))
        w.last_doc = None

    def worker_stats_rows(self) -> list[dict[str, Any]]:
        """Each worker's counters of the session: its ended processes plus the running one."""
        now_ms = self._wall_ms()
        rows = []
        for w in self.workers:
            live = _doc_counters(w.last_doc) if w.alive() and w.last_doc is not None else {}
            c = _add_counters(w.bank, live)
            rows.append({"session_id": self.session_id, "worker": w.index, "updated_ms": now_ms,
                         "processes": w.processes, "restarts": w.restarts,
                         **{k: (int(c[k]) if k in ("frames", "evaluations", "transactions", "lock_waits_over_100ms")
                                else round(c[k], 3)) for k in c}})
        return rows

    # ------------------------------------------------------------------ universe and assignment
    def _select(self, now_ms: int) -> Any:
        """The universe as the one process selects it (worker thread)."""
        from apab.observe.universe import select_universe  # noqa: PLC0415

        return select_universe(self.db, self.settings, now_ms, panel=self.panel_state, full_markets=False)

    def _measured_loads(self, now_ms: int) -> dict[str, tuple[float, float]]:
        """Book updates and evaluations per usable hour of each relationship over the last day
        (previous and current sessions' ``obs_landscape``): what it costs a worker, measured, where
        there is a measurement (:func:`apab.observe.assignment.relationship_cost`)."""
        try:
            rows = self.obs_store.query("SELECT relationship_id, SUM(book_updates), SUM(evaluations), SUM(usable_ms) "
                                        "FROM obs_landscape WHERE hour_ms >= ? GROUP BY relationship_id",
                                        (now_ms - 86_400_000,))
        except Exception:
            log.exception("observe coordinator: the measured loads could not be read (estimated from tokens)")
            return {}
        return {str(r[0]): (float(r[1] or 0) * 3_600_000 / float(r[3]), float(r[2] or 0) * 3_600_000 / float(r[3]))
                for r in rows if r[3] and float(r[3]) >= 60_000}  # at least a usable minute

    def _holders(self, rel_tokens: Mapping[str, Any], first: bool) -> dict[str, int]:
        """rid -> the worker process holding its state now (worker thread): the one it left from in
        this session, else worker 0 for a relationship never followed in the session that has
        saved state (worker 0 restored it at its start). Nothing at the session's first plan (no
        worker runs yet: each restores its own at its start)."""
        if first:
            return {}
        if self._saved is None:
            try:
                self._saved = self.obs_store.saved_state_rids()
            except Exception:
                log.exception("observe coordinator: the relationships with saved state could not be read")
                self._saved = set()
        out = {r: 0 for r in rel_tokens if r in self._saved and r not in self._followed}
        out.update({r: w for r, w in self._left_hint.items() if r in rel_tokens})
        return out

    def _plan(self, u: Any, measured: Mapping[str, tuple[float, float]], first: bool) -> tuple[Any, ...]:
        """The assignment of a selected universe (worker thread: at 35,000 relationships the token
        lists, the components and the rows are about a second of Python, which the event loop
        would otherwise spend itself): the plan, the hand-overs, the strata and the rows to write."""
        from apab.observe.assignment import estimate_loads, plan  # noqa: PLC0415

        rel_tokens: dict[str, list[str]] = {}
        for e in u.entries:
            toks = []
            for rm in e.relationship.markets:
                m = u.markets.get(rm.condition_id)
                if m is not None:
                    toks += [m.yes_token_id, m.no_token_id]
            rel_tokens[e.relationship.id] = toks
        holders = self._holders(rel_tokens, first)
        p = plan(rel_tokens, self.k, previous=self.assignment, loads=estimate_loads(rel_tokens, measured),
                 hint=holders)
        strata = {e.relationship.id: e.stratum for e in u.entries}
        # a relationship coming (back) to a worker other than the one holding its state (it left
        # the universe from there; or worker 0, which restored it at its start): a move as well -
        # two processes must never hold one relationship's positions, truth or hour at once
        handed = {r: (holders[r], w) for r, w in p.new.items() if not first and r in holders and holders[r] != w}
        ended = {**{r: "left" for r in p.left}, **{r: "moved" for r in p.moved}}
        opened = [{"relationship_id": r, "worker": w, "component": p.component_of[r], "stratum": strata.get(r),
                   "load": p.component_load[p.component_of[r]],
                   "reason": "start" if first else ("moved" if r in p.moved else "new")}
                  for r, w in sorted(p.worker_of.items()) if r in p.new or r in p.moved]
        return p, handed, opened, ended

    def _record_selection(self, u: Any, now_ms: int) -> str:
        """The panel decisions, the universe rows and the verification sample of a selection
        (worker thread; buffered rows, written with the assignment); returns the universe's
        summary for the log."""
        if self.panel_state is not None:
            rates, decisions = self.panel_state.take_unsaved()
            if rates or decisions:
                self.obs_store.save_panel(seed=self.panel_state.seed, rates=rates, decisions=decisions,
                                          session_id=self.session_id, now_ms=now_ms)
        self._record_universe(u, now_ms)
        try:
            self.verify.on_universe([*u.entries, *u.untracked_panel], now_ms)
        except Exception:
            log.exception("observe coordinator: the verification sample failed")
        return u.summary()

    def _restart_moved(self, moved_workers: list[int]) -> None:
        """The workers stopped for a move start again now (no back-off: stopped on purpose)."""
        for i in moved_workers:
            self.workers[i].stopping = False
            self.workers[i].next_start = self._clock()

    async def _reload(self) -> None:
        """Select the universe, record the panel decisions, plan the assignment, write it (one
        transaction with the panel decisions), restart the workers of a move, tell the others.
        Everything that computes or writes runs in worker threads; between them the event loop
        (and the coordinator's loop, when this is the periodic task) turns."""
        t0 = time.monotonic()
        now_ms = self._wall_ms()
        u = await in_thread("assign-select", self._select, now_ms)
        measured = await in_thread("assign-loads", self._measured_loads, now_ms)
        first = not self.assignment and self.reloads == 0
        p, handed, opened, ended = await in_thread("assign-plan", self._plan, u, measured, first)
        moved_workers = sorted({x for a, b in [*p.moved.values(), *handed.values()] for x in (a, b)})
        if moved_workers:
            async with self._lifecycle:  # (the loop's worker checks wait their turn: _check_workers)
                self.moves += len(p.moved) + len(handed)
                log.warning("observe coordinator: %d relationship(s) move between workers (components joined), %d come "
                            "to a worker other than the one holding their state: restarting workers %s", len(p.moved),
                            len(handed), moved_workers,
                            extra={"event": "workers_move", "moved": len(p.moved), "handed": len(handed)})
                await self._stop_workers(moved_workers, RESTART_REASON, RESTART_REASON)
        store = self.obs_store
        try:
            summary = await in_thread("assign-universe", self._record_selection, u, now_ms)
        except BaseException:
            self._restart_moved(moved_workers)  # (never left stopped by a failure here)
            raise
        try:  # the panel decisions first (flushed), then the assignment in one transaction
            await in_thread("assign-record", store.record_assignment, self.session_id, now_ms, opened, ended)
        except Exception:
            log.exception("observe coordinator: the assignment could not be written (observe.db): the workers keep "
                          "the previous one until the next reload", extra={"event": "assignment_unwritten"})
            self._restart_moved(moved_workers)
            return
        self.universe = u
        self.assignment = dict(p.worker_of)
        self._left_hint.update(p.left)
        for r in p.worker_of:
            self._left_hint.pop(r, None)
        self._followed.update(p.worker_of)
        self.reloads += 1
        self._loads = p.loads
        self._balance = {"relationships_per_worker": p.counts(), "load_share": [round(x, 4) for x in p.load_shares()],
                         "size_share": [round(x, 4) for x in p.size_shares()]}
        del u
        from apab.observe.runtime import release_free_memory  # noqa: PLC0415

        await in_thread("release-memory", release_free_memory)  # the selection's high water (every relationship's markets)
        self._restart_moved(moved_workers)
        if not first:
            for i in sorted(p.touched() - set(moved_workers)):
                w = self.workers[i]
                if w.alive() and w.conn is not None:
                    with contextlib.suppress(OSError, ValueError):
                        w.conn.send("reload")
        took = round(time.monotonic() - t0, 3)
        self.reload_s = {"last": took, "max": max(took, self.reload_s["max"] or 0.0)}
        log.info("observe coordinator: universe %s; assignment: %s relationships per worker, load %s, share of the "
                 "work %s, of the size %s; %d new, %d left, %d moved", summary, self._balance["relationships_per_worker"],
                 [round(x, 1) for x in p.loads], [round(x, 3) for x in self._balance["load_share"]],
                 [round(x, 3) for x in self._balance["size_share"]], len(p.new), len(p.left), len(p.moved),
                 extra={"event": "assignment", "seconds": took, **self._balance})

    def _record_universe(self, u: Any, now_ms: int) -> None:
        """The session's universe counts (the whole universe) and the rows no worker records (the
        panel members that cannot be tracked)."""
        rows = u.record_rows()
        markets = {cid for cid, m in u.markets.items() if m.tradeable}
        c = u.counts()
        extra = {"markets": len(markets), "tokens": 2 * len(markets),
                 "member_markets": sum(len(e.relationship.markets) for e in u.entries), "skipped": c["skipped"],
                 "max_markets": c["max_markets"], "budget_used": c["budget_used"], "candidates": c["candidates"],
                 "workers": self.k, **({"panel": u.panel_counts} if u.panel_counts else {})}
        untracked = [r for r in rows if r.get("tracked") in (0, False)]
        self.obs_store.record_universe(self.session_id, untracked, now_ms, extra=extra, count_rows=rows)

    # ------------------------------------------------------------------ gaps
    def _open_gap(self, kind: str, start_ms: int, detail: Mapping[str, Any], *, worker: int | None = None) -> int:
        self.gap_counts[kind] = self.gap_counts.get(kind, 0) + 1
        row = {"session_id": self.session_id, "kind": kind, "start_ms": int(start_ms), "detail": dict(detail)}
        if worker is not None:
            row["worker"] = int(worker)
        gid = self.obs_store.insert("obs_gaps", row)
        assert gid is not None
        return gid

    def _close_gap(self, gid: int, end_ms: int, detail: Mapping[str, Any] | None) -> None:
        self.obs_store.close_gap(gid, end_ms, detail)

    def _check_sleep(self, now: float, now_ms: int) -> None:
        """A clock jump between two checks (the machine slept): a global ``sleep`` gap (every
        worker also records its own and ends its coverage)."""
        last, self._last_check = self._last_check, (now, now_ms)
        if last is None:
            return
        wall_s, mono_s = (now_ms - last[1]) / 1000.0, now - last[0]
        if max(wall_s, mono_s) > self.check_s + SLEEP_GAP_S:
            log.warning("the clocks jumped between two checks (wall %.0fs, monotonic %.0fs): sleep gap", wall_s, mono_s)
            self._woke = (now, now_ms)
            gid = self._open_gap("sleep", last[1], {"wall_s": round(wall_s, 3), "monotonic_s": round(mono_s, 3)})
            self._close_gap(gid, max(now_ms, last[1]), None)

    def _check_startup(self, now: float) -> None:
        """The global ``startup`` gap ends when every worker is running and past its own startup
        (or after ``STARTUP_MAX_S``)."""
        if self._startup_gap is None:
            return
        ready = 0
        for w in self.workers:
            doc = w.last_doc or {}
            gaps = doc.get("gaps") if isinstance(doc.get("gaps"), Mapping) else {}
            if doc.get("state") == "running" and "startup" not in (gaps.get("open") or {}) and w.alive():
                ready += 1
        waited = now - self._started[0]
        if ready == self.k or waited >= STARTUP_MAX_S:
            self._close_gap(self._startup_gap, self._wall_ms(), {"workers": self.k, "ready": ready,
                                                                 "seconds": round(waited, 1)})
            self._startup_gap = None

    # ------------------------------------------------------------------ end
    def _close(self, reason: str) -> None:
        self.end_reason = reason
        store = self.obs_store
        if store is None:
            return
        now_ms = self._wall_ms()
        if self._startup_gap is not None:
            self._close_gap(self._startup_gap, now_ms, {"open_at_end": True})
            self._startup_gap = None
        if self.session_id is not None:
            try:
                store.record_worker_stats(self.worker_stats_rows())
                store.record_assignment(self.session_id, now_ms, [], {}, end_all="session_end")
                store.end_session(self.session_id, ended_ms=now_ms, reason=reason, counters=self.session_counters())
            except Exception:
                log.exception("could not end observe session %s", self.session_id)
        store.close()
        log.info("observe coordinator: session %s ended (%s)", self.session_id, reason)

    def session_counters(self) -> dict[str, Any]:
        return {"universe": self.universe.counts() if self.universe is not None else {},
                "coordinator": {"reloads": self.reloads, "moves": self.moves, "gaps": dict(self.gap_counts)},
                "workers": {str(w.index): {"restarts": w.restarts, "exits": w.exits[-5:]} for w in self.workers},
                "store": self.obs_store.counters() if self.obs_store is not None else {}}

    # ------------------------------------------------------------------ status
    def _share(self, key: str, index: int) -> float | None:
        """A worker's share of the work or of the size in the plan in force (None before one)."""
        xs = getattr(self, "_balance", {}).get(key)
        return xs[index] if xs and index < len(xs) else None

    def status_doc(self, state: str | None = None) -> dict[str, Any]:
        from apab import __version__  # noqa: PLC0415

        now_ms = self._wall_ms()
        docs = {w.index: w.last_doc if w.alive() else None for w in self.workers}  # a dead one's numbers are not current
        meta = {w.index: {"pid": w.pid, "alive": w.alive(), "restarts": w.restarts,
                          "last_exit": w.exits[-1] if w.exits else None,
                          "assigned": sum(1 for x in self.assignment.values() if x == w.index),
                          "load_estimate": (self._loads[w.index] if getattr(self, "_loads", None) else None),
                          "load_share": self._share("load_share", w.index),
                          "size_share": self._share("size_share", w.index),
                          "state": ("stopping" if w.stopping else "running" if w.alive()
                                    else "restarting" if w.next_start is not None else "down")}
                for w in self.workers}
        u = self.universe
        universe = None
        if u is not None:
            c = u.counts()
            universe = {"relationships_total": u.candidates, "panel": c.get("panel"), "skipped": c.get("skipped")}
        agg = aggregate_workers(docs, meta, now_ms=now_ms, universe=universe)
        mem = memory_mb()
        own = mem.get("rss_mb")
        process = {"pid": os.getpid(), "role": "coordinator", "workers": self.k, "started_ms": self._started[1],
                   "heartbeat_ms": now_ms, "uptime_s": round(self._clock() - self._started[0], 1),
                   "version": __version__, "git_commit": self._git, "python": platform.python_version(),
                   "executable": sys.executable, "host": platform.node(), "platform": sys.platform,
                   "status_every_s": self.status_every_s, "session_id": self.session_id, "end_reason": self.end_reason,
                   **mem, "cpu_s": round(time.process_time(), 2),
                   "rss_mb_total": (own or 0.0) + (agg["rss_mb_workers"] or 0.0) if own is not None
                   or agg["rss_mb_workers"] is not None else None,
                   "rss_mb_max_worker": agg["rss_mb_max_worker"],
                   "cpu": LEDGER.snapshot(archive_cpu_s=getattr(self.archive, "writer_cpu_s", None))}
        jobs = {"coordinator": {"state": "running", "started_ms": self._started[1], "last_run_ms": now_ms,
                                "last_error": None, "restarts": 0}, **agg["jobs"]}
        doc: dict[str, Any] = {"schema": SCHEMA, "state": state or self._state, "written_ms": now_ms,
                               "process": process, "feed": agg["feed"],
                               "universe": {**(agg["universe"] if isinstance(agg["universe"], Mapping) else {}),
                                            "reloads": {"held": self.reload_held}},
                               "windows": agg["windows"], "top": agg["top"], "jobs": jobs, "gaps": agg["gaps"],
                               "controller": agg["controller"], "workers": agg["workers"],
                               "assignment": {"relationships": len(self.assignment), "reloads": self.reloads,
                                              "moves": self.moves, "reload_last_s": self.reload_s["last"],
                                              "reload_max_s": self.reload_s["max"],
                                              **getattr(self, "_balance", {})},
                               "memory_guard": self.rss_guard.section(),
                               "stall": {**agg["stall"],
                                         "coordinator": {**self.stall.status(), "checks": self.checks_status()}}}
        for name, fn in (("storage", lambda: storage_section(self, {})), ("discovery", lambda: discovery_section(self))):
            try:
                doc[name] = fn()
            except Exception as exc:
                doc[name] = {"error": f"{type(exc).__name__}: {exc}"}
        gaps = doc["gaps"]
        for w in self.workers:  # the coordinator's own gaps of a worker (down) are open gaps of the status too
            if w.down_gap is not None:
                g = gaps["open"].setdefault("worker_down", {"since_ms": None, "detail": {}, "workers": []})
                g["workers"].append(w.index)
                if w.down_since_ms is not None and (g["since_ms"] is None or w.down_since_ms < g["since_ms"]):
                    g["since_ms"] = w.down_since_ms
        if self._startup_gap is not None:
            gaps["open"].setdefault("startup", {"since_ms": self._started[1], "detail": {}, "workers": []})
        for kind, n in self.gap_counts.items():
            gaps["counts"][kind] = gaps["counts"].get(kind, 0) + n
        return clean(doc)

    def checks_status(self) -> dict[str, Any]:
        """How late the loop's own checks came (``stall.coordinator.checks``; docs/observe_status.md)."""
        late = self._late
        return {"interval_ms": round(self.check_s * 1000.0, 1), "late_over_ms": CHECK_LATE_S * 1000.0,
                "late": int(late["n"]), "worst_ms": late["worst_ms"], "worst_step": late["worst_step"],
                "last_ms": late["last_ms"], "last_step": late["last_step"]}

    def write_status(self, state: str | None = None) -> bool:
        try:
            write_json_atomic(self.status_path, self.status_doc(state))
            return True
        except Exception:
            self._status_errors += 1
            if self._status_errors <= 3 or self._status_errors % 100 == 0:
                log.exception("observe coordinator: could not write %s", self.status_path,
                              extra={"event": "status_write_failed"})
            return False


def _apab_version() -> str:
    from apab.observe.runtime import _apab_version as version  # noqa: PLC0415

    return version()

