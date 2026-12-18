"""Write-ahead journal of bookings on their way into the database, and how critical bookings are
written while another process may hold the SQLite write lock.

Every booking of something that really happened - an execution's fills (:mod:`apab.monitor`), an
early exit's fills or a resolution payout (:mod:`apab.execution.positions`) - is appended to the
journal (``<data_dir>/execution-journal.jsonl``) *before* the database is touched, then written
from a worker thread by :func:`write_with_retries` (the event loop keeps running while the
database is locked), and confirmed in the journal once the database has all of it.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sqlite3
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, TypeVar

from apab.storage.db import Database, utc_now_iso

log = logging.getLogger(__name__)

EXECUTION_JOURNAL_FILENAME = "execution-journal.jsonl"  # in general.data_dir
# A critical booking (fills, payouts): each attempt (in a worker thread) waits at most
# CRITICAL_BUSY_MS for another connection's write lock; between attempts the caller sleeps
# DB_RETRY_DELAYS_S (about 40 s in all), then gives up and stops trading.
CRITICAL_BUSY_MS = 1000
DB_RETRY_DELAYS_S: tuple[float, ...] = (0.25, 0.5, 1.0, 2.0, 4.0, 8.0, 8.0, 8.0)

T = TypeVar("T")


class ExecutionJournal:
    """Append-only JSON-lines record of bookings on their way into the database.

    Every booking is written here *before* the database is touched (``"event": "pending"``, a
    unique ``key``, the ``mode``, a ``kind`` - ``execution`` (the default when absent), ``exit``
    or ``resolution`` - and everything needed to redo it by hand: the execution result and
    opportunity, the exit result, the resolution payout) and confirmed once the database has all
    of it (``"recorded"``). When it cannot be recorded, a ``"failed"`` line says what is missing
    and trading stops (kill switch). A pending key with no later ``"recorded"`` - or
    human-written ``{"event": "reconciled", "key": ...}`` - line is a booking the database may
    not have: :meth:`unconfirmed` lists them, and the monitor trips the kill switch at start
    while any exist. To resume after reconciling (database / exchange), append a ``reconciled``
    line per key, or move the journal away.

    A booking whose ``pending`` line could not be written is not protected: a crash before it
    reaches the database would leave nothing for the next start to find. Such failures are
    counted (:attr:`pending_failures`, :attr:`last_error`) so the monitor can stop trading.
    """

    def __init__(self, path: str | os.PathLike[str]):
        self.path = Path(path)
        self.pending_failures = 0  # write-ahead ("pending") lines that could not be written
        self.last_error: str | None = None  # why the last of them failed

    def append(self, record: Mapping[str, Any]) -> None:
        """Append one line and flush it to disk. Raises OSError (a failed ``pending`` line is
        also counted in :attr:`pending_failures`)."""
        line = json.dumps({"ts": utc_now_iso(), **record}, sort_keys=True, default=str)
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")
                fh.flush()
                os.fsync(fh.fileno())
        except OSError as exc:
            if record.get("event") == "pending":
                self.pending_failures += 1
                self.last_error = f"{type(exc).__name__}: {exc}"
            raise

    def unappendable(self) -> str | None:
        """Why lines cannot be appended to the existing journal file now (None: they can, or
        the file does not exist yet - then its directory decides). The file is only opened for
        appending (root-owned after a ``sudo`` run, immutable, an ACL...); nothing is written."""
        try:
            if self.path.exists():
                os.close(os.open(self.path, os.O_WRONLY | os.O_APPEND | getattr(os, "O_NONBLOCK", 0)))
        except OSError as exc:
            return f"the execution journal {self.path} cannot be appended to ({type(exc).__name__}: {exc})"
        return None

    def entries(self) -> list[dict[str, Any]]:
        """Every line, oldest first; a line that cannot be parsed (e.g. torn by a crash while it
        was written) comes back as ``{"event": "unreadable", "line": n}``. Raises OSError."""
        if not self.path.exists():
            return []
        out: list[dict[str, Any]] = []
        with self.path.open(encoding="utf-8", errors="replace") as fh:
            for n, raw in enumerate(fh, 1):
                text = raw.strip()
                if not text:
                    continue
                try:
                    rec = json.loads(text)
                except ValueError:
                    rec = None
                out.append(rec if isinstance(rec, dict) else {"event": "unreadable", "line": n})
        return out

    def unconfirmed(self, mode: str | None = None) -> list[dict[str, Any]]:
        """Pending entries (of ``mode``) with no later recorded/reconciled line, plus unreadable
        lines (they may be a pending entry), oldest first."""
        pending: dict[str, dict[str, Any]] = {}
        for n, rec in enumerate(self.entries()):
            event, key = rec.get("event"), rec.get("key")
            if event == "unreadable":
                pending[f"unreadable:{n}"] = rec
            elif not isinstance(key, str):
                continue
            elif event == "pending" and (mode is None or rec.get("mode") == mode):
                pending[key] = rec
            elif event in ("recorded", "reconciled"):
                pending.pop(key, None)
        return list(pending.values())


async def write_with_retries(
    db: Database,
    fn: Callable[..., T],
    *args: Any,
    what: str,
    busy_ms: float = CRITICAL_BUSY_MS,
    delays: Sequence[float] = DB_RETRY_DELAYS_S,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> T:
    """Run ``fn(*args)`` - a database write - in a worker thread under ``db.busy_timeout(busy_ms)``,
    so the event loop keeps running while another connection holds the write lock; while that
    raises ``sqlite3.OperationalError`` it is retried after each of ``delays`` (logged with
    ``what``), then the last error is raised. ``fn`` must be safe to retry: a failed attempt
    wrote nothing, or ``fn`` skips what an earlier attempt completed. A cancellation propagates
    at once (a write already running in the worker thread still completes)."""
    pending = list(delays)

    def attempt() -> T:
        with db.busy_timeout(busy_ms):
            return fn(*args)

    while True:
        try:
            return await asyncio.to_thread(attempt)
        except sqlite3.OperationalError as exc:
            if not pending:
                raise
            delay = pending.pop(0)
            log.warning("database busy %s (%s): retrying in %.2fs", what, exc, delay)
            await sleep(delay)
