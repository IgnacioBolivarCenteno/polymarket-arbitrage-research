"""Structured logs of ``apab observe``: one JSON object per line in
``<data_dir>/observe/logs/observe-YYYYMMDD.jsonl`` (UTC day), next to the human-readable stderr.

Each line has ``ts`` (epoch ms), ``time`` (ISO, UTC), ``level``, ``logger``, ``msg`` (formatted),
``event`` and any ``extra={...}`` fields of the call; ``exc`` holds a traceback. ``event`` is the
call's own ``extra={"event": ...}`` when it gives one, otherwise a stable name derived from the
logger and the message template (``apab.monitor:feed_d_of_d_connection_s_down``), so a script can
grep warnings and errors without parsing prose. A new file starts at each UTC day; files older
than ``keep_days`` are deleted, then the oldest until the total is under ``max_bytes`` (the file
being written is never deleted). Stdlib only.
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
import traceback
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

LOG_PREFIX = "observe-"
LOG_SUFFIX = ".jsonl"
_SLUG = re.compile(r"[^a-z0-9]+")
DAY_MS = 86_400_000
# what every LogRecord has: anything else on a record came from ``extra=``
_STANDARD = frozenset(logging.LogRecord("", 0, "", 0, "", (), None).__dict__) | {"message", "asctime", "taskName"}


def event_name(record: logging.LogRecord) -> str:
    """The record's ``event`` extra, else ``<logger>:<slug of the message template>`` (at most
    eight words, so a changed number in the message never changes the name)."""
    explicit = getattr(record, "event", None)
    if isinstance(explicit, str) and explicit:
        return explicit
    words = _SLUG.sub(" ", str(record.msg).lower().replace("%", " ")).split()
    return f"{record.name}:{'_'.join(words[:8]) or 'message'}"


def _json_safe(value: Any) -> Any:
    try:
        json.dumps(value)
        return value
    except (TypeError, ValueError):
        return repr(value)


def format_record(record: logging.LogRecord) -> dict[str, Any]:
    out: dict[str, Any] = {
        "ts": int(record.created * 1000),
        "time": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
        "level": record.levelname,
        "logger": record.name,
        "msg": record.getMessage(),
        "event": event_name(record),
    }
    for key, value in record.__dict__.items():
        if key not in _STANDARD and key != "event" and not key.startswith("_") and key not in out:
            out[key] = _json_safe(value)
    if record.exc_info and record.exc_info[0] is not None:
        out["exc"] = "".join(traceback.format_exception(*record.exc_info)).rstrip()
    return out


def log_files(directory: Path, prefix: str = LOG_PREFIX) -> list[tuple[str, Path]]:
    """``(YYYYMMDD, path)`` of the daily log files named ``<prefix>YYYYMMDD.jsonl``, oldest first."""
    try:
        entries = list(os.scandir(directory))
    except OSError:
        return []
    name = re.compile(rf"^{re.escape(prefix)}(\d{{8}}){re.escape(LOG_SUFFIX)}$")
    found = [(m.group(1), Path(e.path)) for e in entries if (m := name.match(e.name)) and e.is_file()]
    return sorted(found)


def prune_logs(directory: Path, *, keep_days: float, max_bytes: float, now_ms: int, current: Path | None = None,
               prefix: str = LOG_PREFIX) -> list[Path]:
    """Delete log files older than ``keep_days``, then the oldest until the rest fit in
    ``max_bytes``; never ``current``. Returns the deleted paths."""
    files = log_files(directory, prefix)
    today = datetime.fromtimestamp(now_ms / 1000, UTC).date()
    deleted: list[Path] = []
    kept: list[tuple[Path, int]] = []
    for day, path in files:
        try:
            age_days = (today - datetime.strptime(day, "%Y%m%d").replace(tzinfo=UTC).date()).days
            size = path.stat().st_size
        except (ValueError, OSError):
            continue
        if path != current and age_days >= keep_days:
            if _unlink(path):
                deleted.append(path)
            continue
        kept.append((path, size))
    total = sum(size for _, size in kept)
    for path, size in kept:  # oldest first
        if total <= max_bytes:
            break
        if path != current and _unlink(path):
            deleted.append(path)
            total -= size
    return deleted


def _unlink(path: Path) -> bool:
    try:
        path.unlink()
        return True
    except OSError:
        return False


class JsonLogHandler(logging.Handler):
    """Writes :func:`format_record` lines to the day's file, switching files at UTC midnight and
    pruning old ones then (and at start). A write failure goes to :meth:`handleError` (stderr)
    and never reaches the caller."""

    def __init__(self, directory: str | os.PathLike[str], *, keep_days: float = 14, max_bytes: float = 500e6,
                 level: int = logging.NOTSET, wall_ms: Callable[[], int] | None = None, prefix: str = LOG_PREFIX):
        super().__init__(level)
        self.directory = Path(directory)
        self.prefix = prefix
        self.keep_days = float(keep_days)
        self.max_bytes = float(max_bytes)
        self._wall_ms = wall_ms or (lambda: time.time_ns() // 1_000_000)
        self._day: str | None = None
        self._file: Any = None
        self.path: Path | None = None
        self.written = 0  # bytes written since the last size check
        self.directory.mkdir(parents=True, exist_ok=True)

    def _open_for(self, now_ms: int) -> None:
        day = datetime.fromtimestamp(now_ms / 1000, UTC).strftime("%Y%m%d")
        if day == self._day and self._file is not None:
            return
        if self._file is not None:
            self._file.close()
        self._day = day
        self.path = self.directory / f"{self.prefix}{day}{LOG_SUFFIX}"
        self._file = open(self.path, "a", encoding="utf-8")  # noqa: SIM115 - kept open between records
        self.written = 0
        prune_logs(self.directory, keep_days=self.keep_days, max_bytes=self.max_bytes, now_ms=now_ms,
                   current=self.path, prefix=self.prefix)

    def emit(self, record: logging.LogRecord) -> None:
        try:
            line = json.dumps(format_record(record), ensure_ascii=False, default=repr) + "\n"
            # (Handler.handle holds self.lock around emit)
            self._open_for(int(record.created * 1000))
            self._file.write(line)
            self._file.flush()
            self.written += len(line)
            if self.written > self.max_bytes / 20:  # the cap also holds within a busy day
                self.written = 0
                prune_logs(self.directory, keep_days=self.keep_days, max_bytes=self.max_bytes,
                           now_ms=self._wall_ms(), current=self.path, prefix=self.prefix)
        except Exception:
            self.handleError(record)

    def close(self) -> None:
        self.acquire()
        try:
            if self._file is not None:
                self._file.close()
                self._file = None
        finally:
            self.release()
        super().close()


def install_json_logs(directory: str | os.PathLike[str], *, keep_days: float, max_mb: float,
                      logger: logging.Logger | None = None, prefix: str = LOG_PREFIX) -> JsonLogHandler:
    """Add a :class:`JsonLogHandler` to ``logger`` (the root logger); remove it with
    :func:`remove_json_logs`."""
    handler = JsonLogHandler(directory, keep_days=keep_days, max_bytes=max_mb * 1e6, prefix=prefix)
    (logger or logging.getLogger()).addHandler(handler)
    return handler


def remove_json_logs(handler: JsonLogHandler, logger: logging.Logger | None = None) -> None:
    (logger or logging.getLogger()).removeHandler(handler)
    handler.close()
