"""Disk guard of the raw-feed archive: keeps the laptop's drive from filling during a weeks-long
unattended run, deleting raw data in the order that loses least.

:func:`decide` is the pure policy (a table of cases in the tests); :class:`ArchiveGuard` gathers
its inputs (free bytes on the archive's drive, archive size, which closed files have a receipt),
applies the actions and records its state in ``guard_state.json`` for ``apab archive status``.

Ordered reactions:

1. ``prune_old``: delete shipped files older than ``observe.archive_keep_days`` (the rolling
   window; done on every check, pressure or not).
2. ``prune_shipped``: under pressure, delete shipped files oldest first even inside keep-days.
3. ``pause``: still under pressure: archiving pauses (observing goes on). ``resume`` once free
   space is back above ``archive_min_free_gb`` plus ``archive_resume_margin_gb`` (and the archive
   below ``archive_max_gb`` minus the margin): hysteresis, no flapping.
4. ``drop_unshipped``: only with ``observe.archive_drop_unshipped = true``, still under pressure:
   delete the oldest UNSHIPPED files (logged as a loss). With it, recording new data wins over
   keeping old unshipped data, so the guard drops before it pauses.

"Pressure": free space below ``archive_min_free_gb`` or the archive above ``archive_max_gb``.
Pruning frees up to the resume threshold (threshold + margin), so one check does not leave the
drive just at the edge. The guard only ever deletes archive files (``YYYY/MM/DD/HH*.jsonl.zst``);
never ``observe.db`` or anything else, never the file being written.

Runtime wiring (``ObserveRuntime._guard_archive``): the guard is built after the writer with
``ArchiveGuard.from_settings(archive_dir, settings.observe, writer=...)`` (it turns off the
writer's own stop-for-good limits); ``check`` runs in a worker thread about every 60 s from the
tick job; each returned action is logged and recorded as a gap: ``pause`` opens an
``archive_paused`` gap that ``resume`` closes; each prune kind is an ``archive_pruned`` gap over
the time range of the deleted records, closed at once.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import shutil
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from apab.observe.archive import (
    DAY_MS,
    GB,
    HOUR_MS,
    closed_files,
    entry_sha256,
    list_files,
    seal_unclosed,
    write_atomic,
)
from apab.observe.archive_ship import GUARD_STATE_NAME, delete_files, read_receipts, shipped_receipt

log = logging.getLogger(__name__)

PRUNE_KINDS = ("prune_old", "prune_shipped", "drop_unshipped")


@dataclass(frozen=True)
class GuardFile:
    """A closed archive file as the policy sees it."""

    rel: str
    hour_ms: int
    size: int
    shipped: bool
    first_ms: int | None = None
    last_ms: int | None = None


@dataclass(frozen=True)
class Budget:
    max_bytes: float | None  # observe.archive_max_gb
    min_free_bytes: float | None  # observe.archive_min_free_gb
    keep_days: float  # observe.archive_keep_days
    resume_margin_bytes: float  # observe.archive_resume_margin_gb
    drop_unshipped: bool = False  # observe.archive_drop_unshipped


@dataclass(frozen=True)
class Action:
    kind: str  # prune_old | prune_shipped | drop_unshipped | pause | resume
    at_ms: int
    files: tuple[str, ...] = ()
    bytes: int = 0
    first_ms: int | None = None  # time range of the deleted files' records
    last_ms: int | None = None
    reason: str = ""

    @property
    def gap(self) -> str:
        """The gap kind the runtime records it as."""
        return "archive_pruned" if self.kind in PRUNE_KINDS else "archive_paused"

    def detail(self) -> dict[str, Any]:
        d: dict[str, Any] = {"action": self.kind, "reason": self.reason}
        if self.kind in PRUNE_KINDS:
            d.update(files=len(self.files), bytes=self.bytes, shipped=self.kind != "drop_unshipped",
                     first_file=self.files[0] if self.files else None, last_file=self.files[-1] if self.files else None)
        return d


def _range(files: Sequence[GuardFile]) -> tuple[int | None, int | None]:
    """The time the files' records cover. A file without a readable record (a worker killed
    before its first flush: sealed with no times) covers nothing; alone, its hour is taken."""
    timed = [f for f in files if f.first_ms is not None and f.last_ms is not None]
    files = timed or files
    firsts = [f.first_ms if f.first_ms is not None else f.hour_ms for f in files]
    lasts = [f.last_ms if f.last_ms is not None else f.hour_ms + HOUR_MS - 1 for f in files]
    return (min(firsts) if firsts else None), (max(lasts) if lasts else None)


def decide(*, now_ms: int, free_bytes: float | None, archive_bytes: float, files: Sequence[GuardFile],
           budget: Budget, paused: bool) -> list[Action]:
    """The guard's actions for this state (pure; see the module documentation). ``files``: the
    closed files (never the one being written); ``free_bytes`` None = unknown (only the size
    limit applies)."""
    actions: list[Action] = []
    free = free_bytes
    size = float(archive_bytes)
    left = sorted(files, key=lambda f: (f.hour_ms, f.rel))
    margin = float(budget.resume_margin_bytes)

    def take(kind: str, chosen: list[GuardFile], reason: str) -> None:
        nonlocal free, size, left
        if not chosen:
            return
        n = sum(f.size for f in chosen)
        first, last = _range(chosen)
        actions.append(Action(kind, now_ms, tuple(f.rel for f in chosen), n, first, last, reason))
        if free is not None:
            free += n
        size -= n
        gone = {f.rel for f in chosen}
        left = [f for f in left if f.rel not in gone]

    def short(m: float) -> bool:
        low = budget.min_free_bytes is not None and free is not None and free < budget.min_free_bytes + m
        big = budget.max_bytes is not None and size > budget.max_bytes - m
        return low or big

    def need() -> float:  # bytes to free to reach the resume threshold
        n = 0.0
        if budget.min_free_bytes is not None and free is not None:
            n = max(n, budget.min_free_bytes + margin - free)
        if budget.max_bytes is not None:
            n = max(n, size - (budget.max_bytes - margin))
        return n

    def oldest(pool: list[GuardFile]) -> list[GuardFile]:
        out: list[GuardFile] = []
        want = need()
        for f in pool:
            if want <= 0:
                break
            out.append(f)
            want -= f.size
        return out

    def why() -> str:
        parts = []
        if budget.min_free_bytes is not None and free is not None:
            parts.append(f"{free / GB:.2f} GB free (observe.archive_min_free_gb = {budget.min_free_bytes / GB:g})")
        if budget.max_bytes is not None:
            parts.append(f"archive {size / GB:.2f} GB (observe.archive_max_gb = {budget.max_bytes / GB:g})")
        return ", ".join(parts)

    cutoff = now_ms - int(budget.keep_days * DAY_MS)
    take("prune_old", [f for f in left if f.shipped and f.hour_ms + HOUR_MS <= cutoff],
         f"shipped and older than observe.archive_keep_days = {budget.keep_days:g}")
    if short(0.0) or (paused and short(margin)):
        take("prune_shipped", oldest([f for f in left if f.shipped]),
             f"low on space: {why()}; shipped files deleted oldest first inside keep-days")
    if short(0.0) and budget.drop_unshipped:
        take("drop_unshipped", oldest([f for f in left if not f.shipped]),
             f"low on space: {why()}; observe.archive_drop_unshipped = true: oldest UNSHIPPED files deleted")
    if not paused and short(0.0):
        actions.append(Action("pause", now_ms, reason=f"low on space: {why()}"))
    elif paused and not short(margin):
        actions.append(Action("resume", now_ms, reason=f"room again: {why()}"))
    return actions


class ArchiveGuard:
    """Applies :func:`decide` to an archive directory (and its writer, when given)."""

    def __init__(self, root: str | os.PathLike[str], budget: Budget, *, writer: Any = None,
                 disk_usage: Callable[[Any], Any] = shutil.disk_usage,
                 wall_ms: Callable[[], int] | None = None) -> None:
        self.root = Path(root)
        self.budget = budget
        self.writer = writer
        self._disk_usage = disk_usage
        self._wall_ms = wall_ms or (lambda: time.time_ns() // 1_000_000)
        self._paused: str | None = None  # without a writer
        self._paused_ms: int | None = None
        self.last_check_ms: int | None = None
        self.last_actions: list[Action] = []
        self.freed_bytes = 0
        self.lost_bytes = 0  # unshipped bytes deleted
        self.free_bytes: float | None = None  # at the last check (None: unknown)
        self.archive_bytes: int | None = None
        if writer is not None:  # the guard owns the limits now: the writer must not stop for good
            writer.max_bytes = None
            writer.min_free_bytes = None

    @classmethod
    def from_settings(cls, root: str | os.PathLike[str], observe: Any, **kw: Any) -> ArchiveGuard:
        """The budget from ``[observe]``: archive_max_gb, archive_min_free_gb, archive_keep_days,
        archive_resume_margin_gb, archive_drop_unshipped."""
        return cls(root, budget_from_settings(observe), **kw)

    @property
    def paused(self) -> bool:
        if self.writer is not None:
            return getattr(self.writer, "pause_reason", None) is not None
        return self._paused is not None

    def check(self, now_ms: int | None = None) -> list[Action]:
        """Measure, decide, apply; returns the actions taken (logged; the runtime records them as
        gaps). Blocking file I/O: call it from a worker thread."""
        now = self._wall_ms() if now_ms is None else int(now_ms)
        current = getattr(self.writer, "current_file", None) if self.writer is not None else None
        exclude = (current,) if current else ()
        seal_unclosed(self.root, exclude=exclude, now_ms=now)
        receipts = read_receipts(self.root)
        files: list[GuardFile] = []
        entries: dict[str, Any] = {}
        for f, e in closed_files(self.root, exclude=exclude):
            shipped = f.rel in receipts and shipped_receipt(receipts, f.rel, entry_sha256(self.root, e)) is not None
            files.append(GuardFile(f.rel, f.hour_ms, int(e.get("file_bytes") or 0), shipped, e.get("first_ms"),
                                   e.get("last_ms")))
            entries[f.rel] = (f, e)
        total = 0
        for f in list_files(self.root):
            with contextlib.suppress(OSError):
                total += f.path.stat().st_size
        try:
            free: float | None = float(self._disk_usage(self.root).free)
        except OSError as exc:
            log.warning("archive guard: cannot read the free space of %s: %s", self.root, exc)
            free = None
        actions = decide(now_ms=now, free_bytes=free, archive_bytes=total, files=files, budget=self.budget,
                         paused=self.paused)
        done: list[Action] = []
        for a in actions:
            if a.kind in PRUNE_KINDS:
                shipped = a.kind != "drop_unshipped"
                items = [(entries[r][0], entries[r][1], shipped) for r in a.files if r != current]
                deleted = delete_files(self.root, items, reason=f"guard {a.kind}: {a.reason}", now_ms=now)
                n = sum(d["bytes"] for d in deleted)
                self.freed_bytes += n
                if not shipped:
                    self.lost_bytes += n
                a = Action(a.kind, a.at_ms, tuple(d["path"] for d in deleted), n, a.first_ms, a.last_ms, a.reason)
                if not a.files:
                    continue
                (log.error if not shipped else log.warning)(
                    "archive guard: %s: %d file(s), %.2f GB: %s", a.kind, len(a.files), a.bytes / GB, a.reason)
            elif a.kind == "pause":
                if self.writer is not None:
                    self.writer.pause(a.reason)
                else:
                    log.error("archive guard: archiving should pause: %s", a.reason)
                self._paused, self._paused_ms = a.reason, now
            elif a.kind == "resume":
                if self.writer is not None:
                    self.writer.resume()
                log.warning("archive guard: archiving resumes: %s", a.reason)
                self._paused, self._paused_ms = None, None
            done.append(a)
        self.last_check_ms, self.free_bytes, self.archive_bytes = now, free, total
        if done:
            self.last_actions = done
        self._save()
        return done

    def state(self) -> dict[str, Any]:
        reason = getattr(self.writer, "pause_reason", None) if self.writer is not None else self._paused
        since = getattr(self.writer, "paused_ms", None) if self.writer is not None else self._paused_ms
        return {"paused": reason is not None, "pause_reason": reason, "paused_since_ms": since,
                "last_check_ms": self.last_check_ms, "free_bytes": self.free_bytes,
                "archive_bytes": self.archive_bytes, "freed_bytes": self.freed_bytes, "lost_bytes": self.lost_bytes,
                "last_actions": [{"kind": a.kind, "at_ms": a.at_ms, "files": len(a.files), "bytes": a.bytes,
                                  "reason": a.reason} for a in self.last_actions],
                "budget": {"max_bytes": self.budget.max_bytes, "min_free_bytes": self.budget.min_free_bytes,
                           "keep_days": self.budget.keep_days, "resume_margin_bytes": self.budget.resume_margin_bytes,
                           "drop_unshipped": self.budget.drop_unshipped}}

    def _save(self) -> None:
        try:
            write_atomic(self.root / GUARD_STATE_NAME, json.dumps(self.state(), indent=1).encode())
        except OSError as exc:
            log.warning("archive guard: cannot write %s: %s", GUARD_STATE_NAME, exc)


def budget_from_settings(observe: Any) -> Budget:
    return Budget(max_bytes=float(observe.archive_max_gb) * GB, min_free_bytes=float(observe.archive_min_free_gb) * GB,
                  keep_days=float(observe.archive_keep_days),
                  resume_margin_bytes=float(observe.archive_resume_margin_gb) * GB,
                  drop_unshipped=bool(observe.archive_drop_unshipped))
