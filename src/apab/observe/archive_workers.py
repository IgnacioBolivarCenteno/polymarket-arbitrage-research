"""The raw-feed archive with worker processes (``observe.workers`` = K >= 2): the coordinator's part.

Each worker archives the frames of its own tokens into files of its own (``HH.w<i>.jsonl.zst``,
``index.w<i>.jsonl``, ``scope.w<i>.json``: see :mod:`apab.observe.archive`); it never decides or
deletes anything. ONE process, the coordinator, owns everything that does, through
:class:`CoordinatorArchive`:

* the disk guard (:class:`~apab.observe.archive_guard.ArchiveGuard`) over the whole directory
  (every worker's files count in its accounting); it prunes closed files only (a worker's file is
  closed once its worker indexed it and let go of its lock);
* the pause: the guard's ``pause`` / ``resume`` go to every worker over its pipe
  (``("archive", "pause" | "resume", reason, at_ms)``, :class:`WorkersPause`); each worker pauses
  its writer and records its own ``archive_paused`` gap, as the one process does, and the
  coordinator records the global one (a pause is K + 1 records, like a sleep). A worker started
  while archiving is paused starts paused (``WorkerRole.archive_paused``);
* sealing what a dead worker left: the guard's check seals every file nobody holds that has no
  index line (:func:`~apab.observe.archive.seal_unclosed`), at the next check after a worker's
  death (asked at once, :meth:`CoordinatorArchive.request_check`) and at the next session's start
  - as the one process's own crash is handled by its next start;
* ``scope.json``: the workers' scope states summed (``apab archive status``, the doctor).

Shipping and ``apab archive prune`` stay what they are with one process: separate commands (the
daily job), working on closed files only.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import time
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

from apab.observe.archive import merge_worker_scopes
from apab.observe.archive_guard import Action, ArchiveGuard
from apab.observe.stall import in_thread

log = logging.getLogger(__name__)

GUARD_EVERY_S = 60.0  # as the one process (apab.observe.runtime.ARCHIVE_GUARD_S)


class WorkersPause:
    """What the guard pauses and resumes when the writers are in the worker processes: the
    command goes to every worker (``send``); the state is kept here (the guard reads it)."""

    current_file = None  # no file of its own (a worker's open file is never indexed: never pruned)

    def __init__(self, send: Callable[[tuple[Any, ...]], None], wall_ms: Callable[[], int]):
        self._send = send
        self._wall_ms = wall_ms
        self.pause_reason: str | None = None
        self.paused_ms: int | None = None
        self.max_bytes: float | None = None  # (the guard switches a writer's own limits off)
        self.min_free_bytes: float | None = None

    def pause(self, reason: str) -> bool:
        if self.pause_reason is not None:
            return False
        self.pause_reason, self.paused_ms = str(reason), self._wall_ms()
        self._send(("archive", "pause", self.pause_reason, self.paused_ms))
        return True

    def resume(self) -> bool:
        if self.pause_reason is None:
            return False
        self.pause_reason, self.paused_ms = None, None
        self._send(("archive", "resume", "", self._wall_ms()))
        return True


class CoordinatorArchive:
    """The coordinator's guard, pause broadcast, sealing and merged scope (module documentation).
    ``send``: a message to every live worker (called on the coordinator's loop only); ``open_gap(kind, start_ms, detail) -> id`` and
    ``close_gap(id, end_ms, detail)``: the coordinator's own gaps."""

    def __init__(self, root: str | os.PathLike[str], observe: Any, workers: int, *,
                 send: Callable[[tuple[Any, ...]], None], open_gap: Callable[[str, int, Mapping[str, Any]], Any],
                 close_gap: Callable[[Any, int, Mapping[str, Any] | None], None],
                 wall_ms: Callable[[], int] | None = None, disk_usage: Callable[[Any], Any] = shutil.disk_usage,
                 every_s: float = GUARD_EVERY_S):
        self.root = Path(root)
        self.k = int(workers)
        self._wall_ms = wall_ms or (lambda: time.time_ns() // 1_000_000)
        self._send = send
        self._outbox: list[tuple[Any, ...]] = []  # the guard runs in a thread: sent from the loop after it
        self.pauser = WorkersPause(self._outbox.append, self._wall_ms)
        self.guard = ArchiveGuard.from_settings(self.root, observe, writer=self.pauser, disk_usage=disk_usage,
                                                wall_ms=self._wall_ms)
        self._open_gap, self._close_gap = open_gap, close_gap
        self.every_s = float(every_s)
        self._last: float | None = None
        self._job: asyncio.Task[Any] | None = None
        self._paused_gap: Any = None
        self.errors = 0
        self.closed = False

    @property
    def pause_reason(self) -> str | None:
        """Why archiving is paused now (what a worker started now is told); None when it is not."""
        return self.pauser.pause_reason

    def request_check(self) -> None:
        """Check at the next :meth:`tick` (a worker died: seal what it left without waiting)."""
        self._last = None

    def tick(self, now: float) -> None:
        """From the coordinator's loop: about every ``every_s``, one check in a worker thread (one
        at a time); its actions are recorded when it returns."""
        if self.closed or (self._last is not None and now - self._last < self.every_s):
            return
        if self._job is not None and not self._job.done():
            return
        self._last = now
        self._job = asyncio.get_running_loop().create_task(self._run(self._wall_ms()))

    async def _run(self, now_ms: int) -> None:
        try:
            actions = await in_thread("archive-guard", self.check, now_ms)
        except Exception:
            self.errors += 1
            log.exception("observe coordinator: archive guard check failed (tried again at the next check)")
            return
        self.deliver()
        if not self.closed:
            self.record(actions)

    def deliver(self) -> None:
        """Send the guard's pause / resume to the workers (on the coordinator's loop: a pipe is not
        shared between threads)."""
        out, self._outbox[:] = list(self._outbox), []
        for msg in out:
            self._send(msg)

    def check(self, now_ms: int) -> list[Action]:
        """The guard's check (seals, prunes, pause / resume: blocking file I/O) and the merged
        scope state."""
        actions = self.guard.check(now_ms)
        merge_worker_scopes(self.root, self.k)
        return actions

    def record(self, actions: Iterable[Action]) -> None:
        """The coordinator's gaps of the guard's actions, as the one process records them:
        ``archive_paused`` from a pause to its resume, ``archive_pruned`` over the deleted
        records' time range (closed at once)."""
        for a in actions:
            detail = a.detail()
            log.warning("observe coordinator: archive guard: %s", detail, extra={"event": "archive_guard"})
            if a.kind == "pause":
                if self._paused_gap is None:
                    self._paused_gap = self._open_gap("archive_paused", a.at_ms, {**detail, "dir": str(self.root)})
            elif a.kind == "resume":
                if self._paused_gap is not None:
                    self._close_gap(self._paused_gap, a.at_ms, {"resume_reason": a.reason})
                    self._paused_gap = None
            else:
                gid = self._open_gap("archive_pruned", a.first_ms or a.at_ms, detail)
                if gid is not None:
                    self._close_gap(gid, a.last_ms or a.at_ms, None)

    async def close(self) -> None:
        """At the end of the session: wait for a check in progress (it records nothing more);
        an open ``archive_paused`` gap ends now."""
        self.closed = True
        job = self._job
        if job is not None and not job.done():
            try:
                await asyncio.wait_for(asyncio.shield(job), 30.0)
            except (TimeoutError, Exception):
                log.warning("observe coordinator: the last archive guard check did not finish")
        if self._paused_gap is not None:
            self._close_gap(self._paused_gap, self._wall_ms(), {"open_at_end": True})
            self._paused_gap = None
