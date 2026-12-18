"""Raw-feed archive of ``apab observe`` (``observe.archive``): everything needed to rebuild every
order book of the observed universe at any instant, so any detector or strategy can later be
replayed on exactly the same data. Observe mode only; the trading monitor never archives.

Files: ``<archive dir>/YYYY/MM/DD/HH.jsonl.zst`` (UTC hour of the receive time); when that name
exists (a restart within the hour) the next file is ``HH.1.jsonl.zst``, then ``HH.2...``: a closed
file is never overwritten or appended to. One zstd frame per file, one JSON record per line::

    {"t": <receive wall ms>, "k": <kind>, "c": <connection id or null>, "d": <payload>}

* ``ws``: a WebSocket text frame exactly as received, embedded verbatim when it is a JSON object
  or array, otherwise as a JSON string. PONG keepalives are not archived.
* ``rest``: every REST ``/books`` snapshot of a resync, in the order the runtime handled them
  (applied, or confirming the book held, or older than it): ``{"asset_id", "timestamp", "hash",
  "tick_size", "min_order_size", "bids": [[price, size]...], "asks": [...]}`` as parsed (best
  first), or ``{"same": [[asset_id, timestamp, hash, tick_size, min_order_size], ...]}`` for
  snapshots whose levels equal the book held at that instant (exact: the snapshot is that book's
  levels with these fields). The compact form is used only when a replay of that UTC day alone
  knows the book held: the token had a full snapshot earlier the same day that replaced the book
  or equalled it, and no record was dropped since.
* ``sub`` / ``unsub``: ``{"assets": [...]}`` joined / left connection ``c`` (with
  ``"resync": true``: an unsubscribe + subscribe asking for a fresh book; membership unchanged).
  ``open``: ``{"assets": [...]}`` every asset of the connection when it connected; ``close``:
  ``{"reason": ...}``.
* ``meta``: ``{"full": true, "why": "start" | "day", "apab_version", "settings", "universe",
  "markets", "events", "market_info"}`` at session start, as the first record of every UTC
  day (each day replays alone) and (``"why": "resume"``) as the first record after the guard
  paused archiving; on universe reloads ``{"full": false, "why": "reload", <section>:
  {"set": {id: object}, "removed": [id...]}}`` with only what changed (by content).
* ``scope``: which tokens' frames and snapshots are written (``observe.archive_scope``; without
  any ``scope`` record - files before it, or scope ``all`` - every subscribed token's are). With
  ``"scope": "panel"`` only the core panel's tokens are: ``{"scope", "full": true, "why":
  "start" | "file", "tokens": [...]}`` when the scope is first set and as the first record of
  every file (each file says what it covers), ``{"scope", "added": [...], "removed": [...],
  "count"}`` at every change. A token outside the scope is NOT ARCHIVED, which is not "no
  events". A ``ws`` frame naming no token in the scope is left out; an array frame (the
  snapshots of a subscription) is cut down to its elements of tokens in the scope (written as
  compact JSON, not verbatim); any other frame naming one token in the scope is written whole.
  ``sub`` / ``unsub`` / ``open`` records are written whole (they say what was subscribed).
* ``drop``: ``{"records", "bytes", "first_ms", "last_ms"}`` records lost because the writer fell
  behind (more than ``QUEUE_LIMIT_BYTES`` queued). ``end``: ``{"reason"}`` the last record written
  by a session, or when archiving stopped or paused (size / free-space guard, write error).

``index.jsonl`` gets one line per closed file (path, first_ms, last_ms, records, kinds,
raw_bytes, file_bytes, dropped, level, closed_ms, and since integrity hashing ``sha256`` and
``size``), appended, flushed and fsynced after the file itself is (``F_FULLFSYNC`` on macOS). The
last line of a path wins: older lines without a hash stay valid (:func:`entry_sha256` adds it
lazily), :func:`seal_unclosed` indexes a file a crash left without its line (``"sealed": true``,
``"complete"``: whether its zstd frame ended), and pruning appends a tombstone (``"pruned_ms"``).
The file being written holds an advisory lock (``flock``) so other processes leave it alone.

The event loop only appends ``(receive ms, kind, connection, payload)`` to a bounded in-memory
queue; a background thread builds the lines, compresses them
(zstd releases the GIL), writes to the drive in pieces of at least ``CHUNK_BYTES`` (WSL2's
``/mnt/<drive>`` is slow at small writes) or at the flush about every ``FLUSH_INTERVAL_S`` (a file
left unfinished by a crash stays readable up to its last flush) and rotates at the UTC hour.

Readers: :func:`iter_records` (time order across files), :func:`stats`, :func:`verify`. Shipping,
pruning and the disk guard: :mod:`apab.observe.archive_ship`, :mod:`apab.observe.archive_guard`.

WORKER PROCESSES (``observe.workers`` = K >= 2; :mod:`apab.observe.archive_workers`). Each worker
holds the sockets of its own tokens and archives them itself, into files of its own:
``HH.w<i>.jsonl.zst`` (then ``HH.w<i>.1.jsonl.zst`` ...) next to the one-process files of the same
hour, with the same format. A worker never writes a file another process writes: its index lines
go to ``index.w<i>.jsonl`` (written BEFORE it releases the file's lock, so a file without its lock
is indexed or was left by a crash), its scope state to ``scope.w<i>.json``, and its ``scope``
records carry ``"worker": i``. :func:`read_index` reads ``index.jsonl`` over the workers' index
files (a line of ``index.jsonl`` - a seal, a tombstone, a hash - wins). Everything that decides or
deletes stays with one process, the coordinator: the guard (its accounting over the whole
directory, prune, pause - sent to every worker), sealing what a dead worker left, the merged
``scope.json``. Readers see ONE archive: :func:`iter_records` merges the files of every worker by
time and adds ``"w": i`` to each record of a worker's file (connection ids ``c`` are per process:
``(w, c)`` names a connection); files of one process, old or new, read the same way.
"""

from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import heapq
import json
import logging
import os
import re
import shutil
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import zstandard

from apab.models import BookSnapshot, Level

try:  # POSIX (macOS, Linux); Windows has neither flock nor F_FULLFSYNC
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None  # type: ignore[assignment]

log = logging.getLogger(__name__)

HOUR_MS = 3_600_000
DAY_MS = 86_400_000
GB = 1_000_000_000  # decimal, like observe.max_db_gb
QUEUE_LIMIT_BYTES = 256 * 1024 * 1024  # queued past this, ws/rest records are dropped (and counted)
FLUSH_INTERVAL_S = 5.0
CHUNK_BYTES = 1 << 20  # smallest write to the drive between flushes
CHECK_INTERVAL_S = 60.0  # size / free-space guards
CLOSE_TIMEOUT_S = 120.0
GAP_MIN_MS = 60_000  # stats: a pause between files longer than this is a gap
INDEX_NAME = "index.jsonl"
SUFFIX = ".jsonl.zst"
KINDS = ("ws", "rest", "sub", "unsub", "open", "close", "meta", "scope", "drop", "end")
SCOPE_STATE_NAME = "scope.json"  # the writer's current scope (``apab archive status``)
_ASSET_RE = re.compile(r'"asset_id"\s*:\s*"([^"]+)"')
META_SECTIONS = ("universe", "markets", "events", "market_info")
_ALWAYS_KEPT = frozenset({"sub", "unsub", "open", "close", "meta"})  # small, rare, needed to replay
_DRAIN_MAX = 20_000  # records per writer batch
_WAKE_S = 0.25  # the writer thread's polling interval (few wake-ups: little GIL churn for the event loop)
_FILE_RE = re.compile(r"^(\d{2})(?:\.w(\d+))?(?:\.(\d+))?\.jsonl\.zst$")
# observe.db's detail rolled off per UTC day (apab.observe.detail): shipped, verified and pruned
# with the raw files (closed_files lists them), never read as frames (list_files does not).
DETAIL_DIR = "detail"
DETAIL_SUFFIX = ".detail.jsonl.zst"
_DETAIL_RE = re.compile(r"^(\d{2})(?:\.(\d+))?\.detail\.jsonl\.zst$")
WORKER_INDEX_GLOB = "index.w*.jsonl"  # each worker process's own index lines (observe.workers >= 2)
WORKER_SCOPE_GLOB = "scope.w*.json"


def worker_index_name(worker: int) -> str:
    return f"index.w{int(worker)}.jsonl"


def worker_scope_name(worker: int) -> str:
    return f"scope.w{int(worker)}.json"
_PREFIX_RE = re.compile(rb'^\{"t":(-?\d+),"k":"([a-z_]+)","c":(null|-?\d+),"d":')
_dumps = json.JSONEncoder(separators=(",", ":"), default=str).encode


class ArchiveUnavailable(RuntimeError):
    """``observe.archive = true`` but the archive directory cannot be created or written."""


def archive_directory(settings: Any) -> Path:
    """``observe.archive_dir``, or ``<general.data_dir>/archive`` when it is empty."""
    configured = str(getattr(settings.observe, "archive_dir", "") or "").strip()
    return Path(configured).expanduser() if configured else Path(settings.general.data_dir) / "archive"


def unmounted_drive(path: str | os.PathLike[str]) -> Path | None:
    """WSL: for a path under ``/mnt/<drive letter>`` whose drive is not mounted (an unplugged
    disk), that mount point - the files would silently land on the Linux disk instead."""
    parts = Path(path).absolute().parts
    if len(parts) >= 3 and parts[0] == "/" and parts[1] == "mnt" and len(parts[2]) == 1 and parts[2].isalpha():
        mount = Path("/mnt", parts[2])
        if not os.path.ismount(mount):
            return mount
    return None


def prepare_archive_dir(path: str | os.PathLike[str]) -> Path:
    """Create ``path`` if missing and prove it writable (a probe file is created and removed).
    Raises :class:`ArchiveUnavailable` with a message naming the directory and the cause; also
    for ``/mnt/<drive>/...`` when that drive is not mounted (WSL)."""
    p = Path(path)
    mount = unmounted_drive(p)
    if mount is not None:
        raise ArchiveUnavailable(
            f"observe.archive = true but {mount} (the drive of the archive directory {p}) is not mounted: the "
            "archive would land on the Linux disk. Connect the drive (or fix observe.archive_dir), or set "
            "observe.archive = false.")
    probe = p / f".apab-write-test-{os.getpid()}-{time.time_ns()}"
    try:
        p.mkdir(parents=True, exist_ok=True)
        fd = os.open(probe, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        try:
            os.write(fd, b"apab")
        finally:
            os.close(fd)
        probe.unlink()
    except OSError as exc:
        raise ArchiveUnavailable(
            f"observe.archive = true but the archive directory {p} cannot be created or written "
            f"({exc.strerror or exc}). Set observe.archive_dir to a writable directory (is the drive mounted?) "
            "or observe.archive = false."
        ) from exc
    return p


# ------------------------------------------------------------------------------------- durability

IN_USE_MTIME_S = 2 * 3600  # without flock: a file written to this recently may still be open


def full_fsync(fd: int) -> None:
    """Flush ``fd`` to the drive: macOS' ``fsync`` leaves data in the drive's cache, so
    ``F_FULLFSYNC`` first (falls back to ``fsync`` where it is missing or refused)."""
    op = getattr(fcntl, "F_FULLFSYNC", None) if fcntl is not None else None
    if op is not None:
        try:
            fcntl.fcntl(fd, op)
            return
        except OSError:
            pass
    os.fsync(fd)


def fsync_dir(path: str | os.PathLike[str]) -> None:
    """Make a new or renamed directory entry durable (best effort; not possible on Windows)."""
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def append_line(path: str | os.PathLike[str], line: str) -> None:
    """Append one line and fsync it. A line left unfinished by a crash (no newline at the end) is
    terminated first, so it stays one malformed line (skipped by readers) instead of swallowing
    this one."""
    p = Path(path)
    data = line.rstrip("\n").encode("utf-8") + b"\n"
    created = not p.exists()
    with open(p, "ab+") as fh:
        if not created:
            fh.seek(0, os.SEEK_END)
            if fh.tell() > 0:
                fh.seek(-1, os.SEEK_END)
                if fh.read(1) != b"\n":
                    data = b"\n" + data
        fh.seek(0, os.SEEK_END)
        fh.write(data)
        fh.flush()
        full_fsync(fh.fileno())
    if created:
        fsync_dir(p.parent)


def write_atomic(path: str | os.PathLike[str], data: bytes) -> None:
    """Write a whole file through ``<path>.tmp`` + fsync + rename: readers see the old or the new
    content, never a mix."""
    p = Path(path)
    tmp = p.with_name(p.name + ".tmp")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        full_fsync(fh.fileno())
    os.replace(tmp, p)
    fsync_dir(p.parent)


def file_sha256(path: str | os.PathLike[str], *, nocache: bool = False) -> tuple[str, int]:
    """(hex SHA-256, size in bytes) of a file, read in chunks. ``nocache`` asks the system not to
    serve the read from its file cache where it can (``F_NOCACHE`` on macOS): a read-back that
    verifies a copy on a network share should come from the share, not from the pages just written."""
    h = hashlib.sha256()
    size = 0
    with open(path, "rb") as fh:
        op = getattr(fcntl, "F_NOCACHE", None) if (nocache and fcntl is not None) else None
        if op is not None:
            with contextlib.suppress(OSError):
                fcntl.fcntl(fh.fileno(), op, 1)
        while True:
            chunk = fh.read(CHUNK_BYTES)
            if not chunk:
                break
            h.update(chunk)
            size += len(chunk)
    return h.hexdigest(), size


def _lock(fd: int) -> None:
    """The writer's advisory lock on the file it writes (best effort)."""
    if fcntl is not None:
        with contextlib.suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


def file_in_use(path: str | os.PathLike[str]) -> bool:
    """Another open file (this process or another) holds the writer's lock on ``path``. Where
    ``flock`` is missing or unsupported (Windows, some network drives), a file modified within
    ``IN_USE_MTIME_S`` counts as in use."""
    p = Path(path)
    if fcntl is not None:
        try:
            fd = os.open(p, os.O_RDONLY)
        except OSError:
            return False
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        except OSError:
            pass  # flock not supported here: fall back to the age
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)
            return False
        finally:
            os.close(fd)
    try:
        return time.time() - p.stat().st_mtime < IN_USE_MTIME_S
    except OSError:
        return False


# ------------------------------------------------------------------------------------- meta


@dataclass(frozen=True)
class MetaSnapshot:
    """The observed universe as one JSON text per object (built off the event loop by
    :func:`build_meta`; the writer compares texts to write only what changed)."""

    head: dict[str, str]  # "apab_version", "settings" -> JSON text
    sections: dict[str, dict[str, str]]  # META_SECTIONS -> id -> JSON text
    size: int  # characters, for the queue bound


_FIELDS: dict[type, tuple[str, ...]] = {}


def _plain(obj: Any) -> Any:
    """A dataclass as a dict of its fields (not recursive: tuples of str / float stay as they
    are), a mapping as a dict, anything else unchanged."""
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        names = _FIELDS.get(type(obj))
        if names is None:
            names = _FIELDS[type(obj)] = tuple(f.name for f in dataclasses.fields(obj))
        return {n: getattr(obj, n) for n in names}
    if isinstance(obj, Mapping):
        return dict(obj)
    return obj


def build_meta(*, apab_version: str, settings: Mapping[str, Any], relationships: Mapping[str, Any],
               markets: Mapping[str, Any], events: Mapping[str, Any],
               market_info: Mapping[str, Any]) -> MetaSnapshot:
    """The ``meta`` content: relationships (id -> universe row, members and constraints),
    markets (condition id -> Market), events (event id -> Event), CLOB records (condition id ->
    {"fetched_ms", "record"}), the APAB version and settings. Dataclasses become dicts of their
    fields; anything not JSON-native is written as ``str``."""
    sections = {
        "universe": {str(k): _dumps(_plain(v)) for k, v in relationships.items()},
        "markets": {str(k): _dumps(_plain(v)) for k, v in markets.items()},
        "events": {str(k): _dumps(_plain(v)) for k, v in events.items()},
        "market_info": {str(k): _dumps(_plain(v)) for k, v in market_info.items()},
    }
    head = {"apab_version": _dumps(apab_version), "settings": _dumps(dict(settings))}
    size = sum(len(v) for v in head.values()) + sum(
        len(k) + len(v) + 4 for objs in sections.values() for k, v in objs.items())
    return MetaSnapshot(head=head, sections=sections, size=size)


def _obj_text(objs: Mapping[str, str]) -> str:
    return "{" + ",".join(f"{_dumps(k)}:{v}" for k, v in objs.items()) + "}"


def _full_meta_payload(snap: MetaSnapshot, why: str) -> str:
    parts = [f'"full":true,"why":{_dumps(why)}']
    parts += [f"{_dumps(k)}:{v}" for k, v in snap.head.items()]
    parts += [f"{_dumps(name)}:{_obj_text(objs)}" for name, objs in snap.sections.items()]
    return "{" + ",".join(parts) + "}"


def _diff_meta_payload(old: MetaSnapshot, new: MetaSnapshot) -> str | None:
    parts: list[str] = []
    for k, v in new.head.items():
        if old.head.get(k) != v:
            parts.append(f"{_dumps(k)}:{v}")
    for name, objs in new.sections.items():
        prev = old.sections.get(name, {})
        changed = {k: v for k, v in objs.items() if prev.get(k) != v}
        removed = sorted(k for k in prev if k not in objs)
        if changed or removed:
            parts.append(f'{_dumps(name)}:{{"set":{_obj_text(changed)},"removed":{_dumps(removed)}}}')
    if not parts:
        return None
    return '{"full":false,"why":"reload",' + ",".join(parts) + "}"


# ------------------------------------------------------------------------------------- writer


# What a queued ``rest`` record really holds in memory (CPython object sizes, measured once): its
# payload tuple, the snapshot AND the book held before it (both stay alive until the writer has
# written the record), each a BookSnapshot with two level tuples, its strings and numbers, and per
# level a Level object with two floats and its slot in the tuple. The former ``160 + 32 x levels``
# for one book counted a fraction of that, so the queue's byte cap stood for several times its
# value in memory.
_LEVEL_BYTES = sys.getsizeof(Level(0.5, 1.0)) + 2 * sys.getsizeof(0.5) + 8
_BOOK_BYTES = (sys.getsizeof(BookSnapshot("", (), ())) + 2 * sys.getsizeof((1,)) + 2 * sys.getsizeof("")
               + sys.getsizeof(1_700_000_000_000) + 3 * sys.getsizeof(0.5))
_REST_BYTES = sys.getsizeof((None, None, True))


def _book_bytes(book: Any) -> int:
    if book is None:
        return 0
    return (_BOOK_BYTES + _LEVEL_BYTES * (len(book.bids) + len(book.asks))
            + len(book.token_id or "") + len(getattr(book, "book_hash", None) or ""))


def _size_of(kind: str, payload: Any) -> int:
    if kind == "rest":
        try:
            return _REST_BYTES + _book_bytes(payload[0]) + _book_bytes(payload[1])
        except Exception:
            return 512
    if kind == "meta":
        return int(getattr(payload, "size", 1024))
    return 256


def _same_levels(book: Any, current: Any) -> bool:
    """The REST snapshot has exactly the levels of the book held (its other fields - timestamp,
    hash, tick size, minimum order size - go into the compact record)."""
    return current is not None and current.bids == book.bids and current.asks == book.asks


def _hour_path(hour_ms: int) -> tuple[str, str]:
    """("YYYY/MM/DD", "HH") of an hour start (UTC)."""
    tm = time.gmtime(hour_ms // 1000)
    return f"{tm.tm_year:04d}/{tm.tm_mon:02d}/{tm.tm_mday:02d}", f"{tm.tm_hour:02d}"


@dataclass
class _File:
    rel: str
    fd: int
    hour_ms: int
    cobj: Any
    first_ms: int | None = None
    last_ms: int | None = None
    records: int = 0
    raw_bytes: int = 0
    file_bytes: int = 0
    dropped: int = 0
    kinds: dict[str, int] = dataclasses.field(default_factory=dict)
    sha: Any = dataclasses.field(default_factory=hashlib.sha256)  # of the bytes written, for the index


class ArchiveWriter:
    """Writes the archive from a background thread; the event loop only calls :meth:`add`
    (and :meth:`close` at the end). See the module documentation for the format.

    ``max_bytes`` / ``min_free_bytes``: archiving stops (logged loudly once, :attr:`stop_reason`
    set; the runtime records an ``archive_stopped`` gap) when the archive directory holds more
    than ``max_bytes`` of archive files, or its drive has less than ``min_free_bytes`` free
    (checked every ``check_interval_s`` with ``shutil.disk_usage``), or a write fails. This
    built-in stop is the fallback when no :class:`~apab.observe.archive_guard.ArchiveGuard`
    drives the writer; the guard switches it off and uses :meth:`pause` / :meth:`resume`
    instead (prunes shipped files first, resumes by itself). Past ``queue_limit_bytes`` queued,
    ws / rest records are dropped and counted (:attr:`dropped`; a ``drop`` record marks the
    hole)."""

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        level: int = 9,
        max_bytes: float | None = None,
        min_free_bytes: float | None = None,
        queue_limit_bytes: int = QUEUE_LIMIT_BYTES,
        flush_interval_s: float = FLUSH_INTERVAL_S,
        chunk_bytes: int = CHUNK_BYTES,
        check_interval_s: float = CHECK_INTERVAL_S,
        wall_ms: Callable[[], int] | None = None,
        clock: Callable[[], float] = time.monotonic,
        disk_usage: Callable[[Any], Any] = shutil.disk_usage,
        start: bool = True,
        worker: int | None = None,
    ):
        self.root = Path(root)
        # a worker process (observe.workers >= 2): its own file names, index and scope files
        self.worker = None if worker is None else int(worker)
        self.level = int(level)
        self.max_bytes = max_bytes
        self.min_free_bytes = min_free_bytes
        self._limit = int(queue_limit_bytes)
        self._flush_s = float(flush_interval_s)
        self._chunk = max(1, int(chunk_bytes))
        self._check_s = float(check_interval_s)
        self._wall_ms = wall_ms or (lambda: time.time_ns() // 1_000_000)
        self._clock = clock
        self._disk_usage = disk_usage
        # event loop side (only the loop thread writes these)
        self._q: deque[tuple[int, str, Any, Any, int]] = deque()
        self._in_bytes = 0
        self.dropped = 0
        self.dropped_bytes = 0
        self.last_drop_ms: int | None = None
        self._pending_drop: list[int] | None = None  # [records, bytes, first_ms, last_ms] not marked yet
        # shared flags
        self._accepting = True  # False once archiving stopped (writer thread) or closed
        self._closing = False
        self._end_reason = "closed"
        self.stop_reason: str | None = None  # why archiving stopped early (guard / write error)
        self.stopped_ms: int | None = None
        self.pause_reason: str | None = None  # set by pause(), cleared by resume() (any thread)
        self.paused_ms: int | None = None
        self.paused_records = 0  # records refused while paused
        self.pauses = 0
        # writer thread side
        self._out_bytes = 0
        self._file: _File | None = None
        self._raw: list[bytes] = []  # encoded lines not compressed yet (compressed CHUNK_BYTES at a time)
        self._raw_n = 0
        self._out = bytearray()  # compressed bytes not written yet
        self._dirty = False
        self._last_flush = 0.0
        self._last_t = 0
        self._day: int | None = None
        self._meta: MetaSnapshot | None = None
        self._rest_day: dict[str, int] = {}  # token -> UTC day of its last full snapshot the book matched
        self._same: list[list[Any]] = []
        self._same_t = 0
        self._base_bytes = 0
        self._next_check = 0.0
        self._resume_meta = False  # the next file starts with a full meta (after a pause)
        self.records = 0
        self.raw_bytes = 0
        self.compressed_bytes = 0
        self.file_bytes = 0
        self.files_closed = 0
        self.rest_full = 0
        self.rest_same = 0
        self.rest_changed = 0  # full because the levels differ from the book held and it was not applied
        self.clamped = 0
        self.bad_records = 0
        self.scope: str = "all"  # observe.archive_scope as set by set_scope (loop side, for stats)
        self.scope_tokens = 0
        self._scope: frozenset[str] | None = None  # writer thread: the tokens archived (None: all)
        self.out_of_scope = 0  # ws / rest records left out (outside the scope)
        self._scope_name = "panel"
        self._scope_changes = 0
        self.cut_frames = 0  # array frames cut down to the scope
        self.writer_cpu_s = 0.0
        self._wake = threading.Event()
        self._sync_req = threading.Event()
        self._synced = threading.Event()
        self._done = threading.Event()
        self._thread = threading.Thread(target=self._run, name="apab-archive", daemon=True)
        self._started = False
        if start:
            self.start()

    # ------------------------------------------------------------------ event loop side
    def start(self) -> None:
        if not self._started:
            self._started = True
            self._thread.start()

    @property
    def active(self) -> bool:
        """Records are being accepted (not stopped, paused or closed)."""
        return self._accepting and self.pause_reason is None

    @property
    def current_file(self) -> str | None:
        """Relative path of the file being written (never shipped, pruned or sealed)."""
        f = self._file
        return f.rel if f is not None else None

    def pause(self, reason: str) -> bool:
        """Stop accepting records until :meth:`resume` (the disk guard; callable from any
        thread). The file being written is finished (``end`` record ``"paused: <reason>"``) and
        indexed, so it can be shipped or pruned. False when already paused, stopped or closed."""
        if not self._accepting or self.pause_reason is not None:
            return False
        if self._pending_drop is not None:
            self._mark_drop(self._wall_ms())
        t = self._wall_ms()
        self.pause_reason = str(reason)
        self.paused_ms = t
        self.pauses += 1
        self._q.append((t, "_pause", None, str(reason), 0))
        self._wake.set()
        log.error("ARCHIVE PAUSED: %s. Observing goes on without the raw-feed archive until there is room again "
                  "(%s).", reason, self.root)
        return True

    def resume(self) -> bool:
        """Accept records again after :meth:`pause` (a new file, starting with a full ``meta``).
        False when not paused."""
        if self.pause_reason is None:
            return False
        log.warning("archive: resumed after a pause of %.0f s (%d record(s) not archived meanwhile)",
                    (self._wall_ms() - (self.paused_ms or 0)) / 1000, self.paused_records)
        self.pause_reason = None
        self.paused_ms = None
        return True

    @property
    def dropping_since_ms(self) -> int | None:
        """When the drop episode in progress started (None when nothing is being dropped)."""
        p = self._pending_drop
        return p[2] if p is not None else None

    def add(self, kind: str, conn: Any, payload: Any) -> None:
        """Queue one record received now: O(1), never blocks, never touches the disk. ``ws``:
        the frame text; ``rest``: ``(book, book held before applying it, applied)``; ``meta``: a
        :class:`MetaSnapshot`; other kinds: a small JSON-able dict that is not changed later."""
        if not self._accepting:
            return
        if self.pause_reason is not None:
            self.paused_records += 1
            return
        size = len(payload) if type(payload) is str else _size_of(kind, payload)
        t = self._wall_ms()
        if self._in_bytes - self._out_bytes > self._limit and kind not in _ALWAYS_KEPT:
            self._drop(t, size)
            return
        if self._pending_drop is not None:
            self._mark_drop(t)
        self._in_bytes += size
        self._q.append((t, kind, conn, payload, size))

    def set_scope(self, tokens: Any, scope: str = "panel") -> None:
        """Archive only ``tokens`` from now on (scope ``panel``; None: every token, scope
        ``all``). Queued in order with the records, so the ``scope`` record lands exactly where
        the change takes effect; repeated with the same set it writes nothing."""
        tokens = None if tokens is None else frozenset(str(t) for t in tokens)
        self.scope = "all" if tokens is None else str(scope)
        self.scope_tokens = 0 if tokens is None else len(tokens)
        if self._accepting:
            self._q.append((self._wall_ms(), "_scope", None, (self.scope, tokens), 0))
            self._wake.set()

    def rest(self, book: Any, current: Any, applied: bool) -> None:
        """A REST ``/books`` snapshot the runtime just handled (``current``: the book held before)."""
        self.add("rest", None, (book, current, applied))

    def meta(self, snapshot: MetaSnapshot) -> None:
        """The universe after a (re)load: the writer writes it in full the first time, then
        what changed."""
        self.add("meta", None, snapshot)

    def _drop(self, t: int, size: int) -> None:
        self.dropped += 1
        self.dropped_bytes += size
        self.last_drop_ms = t
        p = self._pending_drop
        if p is None:
            self._pending_drop = [1, size, t, t]
            log.warning("archive: the writer is more than %.0f MB behind; records are dropped (counted) until it "
                        "catches up", self._limit / 1e6)
        else:
            p[0] += 1
            p[1] += size
            p[3] = t

    def _mark_drop(self, t: int) -> None:
        n, size, first, last = self._pending_drop or (0, 0, t, t)
        self._pending_drop = None
        log.warning("archive: %d record(s) (%.1f MB) dropped between %s and %s (writer behind)", n, size / 1e6,
                    _iso(first), _iso(last))
        self._q.append((t, "drop", None, {"records": n, "bytes": size, "first_ms": first, "last_ms": last}, 64))
        self._in_bytes += 64

    def sync(self, timeout: float = 30.0) -> bool:
        """Wait until everything queued so far is written and flushed (tests, tools)."""
        if not self._started or self._done.is_set():
            return self._done.is_set()
        self._synced.clear()
        self._sync_req.set()
        self._wake.set()
        return self._synced.wait(timeout)

    def close(self, reason: str = "closed", timeout: float = CLOSE_TIMEOUT_S) -> bool:
        """Write what is queued, an ``end`` record, finish the file and stop the thread. True when
        the writer finished within ``timeout`` (else the file stays unfinished, readable up to its
        last flush)."""
        if self._pending_drop is not None and self._accepting:
            self._mark_drop(self._wall_ms())
        self._end_reason = str(reason)
        self._closing = True
        self._accepting = False
        self.start()
        self._wake.set()
        self._thread.join(timeout)
        if self._thread.is_alive():
            log.error("archive: the writer did not finish within %.0fs; %s stays unfinished (readable up to its last "
                      "flush)", timeout, self._file.rel if self._file else "the current file")
            return False
        return True

    def stats(self) -> dict[str, Any]:
        f = self._file
        return {
            "dir": str(self.root),
            "level": self.level,
            "active": self.active,
            "stopped": self.stop_reason,
            "paused": self.pause_reason,
            "paused_records": self.paused_records,
            "records": self.records,
            "raw_bytes": self.raw_bytes,
            "compressed_bytes": self.compressed_bytes,
            "file_bytes": self.file_bytes,
            "files_closed": self.files_closed,
            "file": f.rel if f is not None else None,
            "queue_bytes": max(0, self._in_bytes - self._out_bytes),
            "dropped": self.dropped,
            "dropped_bytes": self.dropped_bytes,
            "rest_full": self.rest_full,
            "rest_same": self.rest_same,
            "rest_not_applied": self.rest_changed,
            "clock_clamped": self.clamped,
            "bad_records": self.bad_records,
            "writer_cpu_s": round(self.writer_cpu_s, 3),
            "scope": self.scope,
            "scope_tokens": self.scope_tokens if self.scope != "all" else None,
            "out_of_scope": self.out_of_scope,
            "cut_frames": self.cut_frames,
        }

    # ------------------------------------------------------------------ writer thread
    def _run(self) -> None:
        failed = False
        try:
            self._base_bytes = _archive_bytes(self.root)
            self._check_guards()
            while True:
                stopping = self._closing or not self._accepting
                sync = self._sync_req.is_set()
                batch = self._drain()
                if batch:
                    self._write(batch)
                now = self._clock()
                if self._dirty and (sync or now - self._last_flush >= self._flush_s):
                    self._flush()
                if now >= self._next_check and self._accepting:
                    self._check_guards()
                self.writer_cpu_s = time.thread_time()
                if not self._q:
                    if sync:
                        self._sync_req.clear()
                        self._synced.set()
                    if stopping:
                        break
                if not batch:
                    self._wake.wait(_WAKE_S)
                    self._wake.clear()
        except Exception as exc:
            failed = True
            self._fail(exc)
        finally:
            if not failed:
                try:
                    self._finish(self.stop_reason or self._end_reason)
                except Exception as exc:
                    self._fail(exc)
            self.writer_cpu_s = time.thread_time()
            self._done.set()
            self._synced.set()

    def _drain(self) -> list[tuple[int, str, Any, Any, int]]:
        out: list[tuple[int, str, Any, Any, int]] = []
        popleft = self._q.popleft
        size = 0
        for _ in range(_DRAIN_MAX):
            try:
                item = popleft()
            except IndexError:
                break
            out.append(item)
            size += item[4]
        self._out_bytes += size
        return out

    def _write(self, batch: list[tuple[int, str, Any, Any, int]]) -> None:
        lines: list[str] = []
        for t, kind, conn, payload, _size in batch:
            if kind == "_pause":
                self._flush_same(lines)
                if lines:
                    self._feed(lines)
                    lines = []
                self._finish(f"paused: {payload}")
                self._rest_day.clear()  # records are refused while paused: a replay cannot know the books
                self._resume_meta = True
                continue
            if kind == "_scope":
                line = self._scope_line(max(t, self._last_t), *payload)
                f = self._file
                if line is not None and f is not None and max(t, self._last_t) - f.hour_ms < HOUR_MS:
                    lines.append(line)
                    self._count(f, "scope", max(t, self._last_t))
                # (no file open, or the hour is over: the next file starts with the full scope)
                continue
            if t < self._last_t:
                t = self._last_t  # the wall clock went back: keep the file in receive order
                self.clamped += 1
            scope = self._scope
            if scope is not None:
                if kind == "ws":
                    payload = self._cut(payload, scope)
                    if payload is None:
                        self.out_of_scope += 1
                        continue
                elif kind == "rest" and str(payload[0].token_id) not in scope:
                    self.out_of_scope += 1
                    continue
            hour = t - t % HOUR_MS
            f = self._file
            if f is None or hour != f.hour_ms:
                self._flush_same(lines)
                if lines:
                    self._feed(lines)
                    lines = []
                f = self._rotate(hour, t, lines)
            self._last_t = t
            if self._same and (kind != "rest" or t != self._same_t):
                self._flush_same(lines)
            try:
                if kind == "ws":
                    p = payload
                    d = p if p and p[0] in "{[" and p[-1] in "}]" and "\n" not in p else _dumps(p)
                    c = conn if type(conn) is int else ("null" if conn is None else _dumps(conn))
                    line = f'{{"t":{t},"k":"ws","c":{c},"d":{d}}}\n'
                elif kind == "rest":
                    line = self._rest_line(t, payload)
                    if line is None:
                        continue
                elif kind == "meta":
                    line = self._meta_line(t, payload)
                    if line is None:
                        continue
                else:
                    c = "null" if conn is None else _dumps(conn)
                    line = f'{{"t":{t},"k":{_dumps(kind)},"c":{c},"d":{_dumps(payload)}}}\n'
                    if kind == "drop":
                        f.dropped += int(payload.get("records", 0))
                        self._rest_day.clear()  # a replay cannot know the books exactly any more
            except Exception:
                self.bad_records += 1
                if self.bad_records <= 3:
                    log.exception("archive: could not write a %r record", kind)
                continue
            lines.append(line)
            self._count(f, kind, t)
        self._flush_same(lines)
        if lines:
            self._feed(lines)

    def _cut(self, text: Any, scope: frozenset[str]) -> Any:
        """A ``ws`` frame as archived under a scope: whole, cut down (an array), or None."""
        if type(text) is not str:
            return text
        ids = _ASSET_RE.findall(text)
        if not ids:
            return text  # names no token (or only in another form): kept
        inside = [i in scope for i in ids]
        if all(inside):
            return text
        if not any(inside):
            return None
        if text[:1] != "[":
            return text  # one event over several tokens, one of them in the scope: whole
        try:
            items = json.loads(text)
        except ValueError:
            return text
        kept = [e for e in items if not isinstance(e, dict) or not (found := _ASSET_RE.findall(_dumps(e)))
                or any(i in scope for i in found)]
        self.cut_frames += 1
        return _dumps(kept) if kept else None

    def _scope_line(self, t: int, scope: str, tokens: frozenset[str] | None) -> str | None:
        old, self._scope = self._scope, tokens
        if tokens is not None:  # a token out of the scope meanwhile: a replay no longer knows its book
            for tok in [k for k in self._rest_day if k not in tokens]:
                del self._rest_day[tok]
        if tokens is None:
            if old is None:
                return None
            d: dict[str, Any] = {"scope": "all", "full": True, "why": "change"}
        elif old is None:
            d = {"scope": scope, "full": True, "why": "start", "count": len(tokens), "tokens": sorted(tokens)}
        else:
            added, removed = sorted(tokens - old), sorted(old - tokens)
            if not added and not removed:
                return None
            d = {"scope": scope, "added": added, "removed": removed, "count": len(tokens)}
        self._scope_name = scope
        if self.worker is not None:
            d["worker"] = self.worker
        try:
            state = {"scope": d["scope"], "tokens": None if tokens is None else len(tokens), "since_ms": t,
                     "changes": self._scope_changes + 1}
            if self.worker is not None:
                state["worker"] = self.worker
            write_atomic(self.root / (SCOPE_STATE_NAME if self.worker is None else worker_scope_name(self.worker)),
                         json.dumps(state).encode())
        except OSError as exc:
            log.warning("archive: cannot write %s: %s", SCOPE_STATE_NAME, exc)
        self._scope_changes += 1
        return f'{{"t":{t},"k":"scope","c":null,"d":{_dumps(d)}}}\n'

    def _count(self, f: _File, kind: str, t: int) -> None:
        f.records += 1
        f.kinds[kind] = f.kinds.get(kind, 0) + 1
        if f.first_ms is None:
            f.first_ms = t
        f.last_ms = t
        self.records += 1

    def _rest_line(self, t: int, payload: tuple[Any, Any, bool]) -> str | None:
        book, current, applied = payload
        token = str(book.token_id)
        day = t // DAY_MS
        same = _same_levels(book, current)
        if same and self._rest_day.get(token) == day:
            if not self._same:
                self._same_t = t
            self._same.append([token, book.exchange_ts_ms, book.book_hash, book.tick_size, book.min_order_size])
            self.rest_same += 1
            return None
        if same or applied:
            self._rest_day[token] = day  # from here on the book held is this snapshot (+ archived changes)
        else:
            # not applied (the book held is newer): the book held is unchanged, a replay holding the
            # same book skips it too - in sync or not, the token stays as it was
            self.rest_changed += 1
        self.rest_full += 1
        d = {
            "asset_id": token,
            "timestamp": book.exchange_ts_ms,
            "hash": book.book_hash,
            "tick_size": book.tick_size,
            "min_order_size": book.min_order_size,
            "bids": [[lv.price, lv.size] for lv in book.bids],
            "asks": [[lv.price, lv.size] for lv in book.asks],
        }
        return f'{{"t":{t},"k":"rest","c":null,"d":{_dumps(d)}}}\n'

    def _flush_same(self, lines: list[str]) -> None:
        if not self._same:
            return
        same, self._same = self._same, []
        f = self._file
        lines.append(f'{{"t":{self._same_t},"k":"rest","c":null,"d":{{"same":{_dumps(same)}}}}}\n')
        if f is not None:
            self._count(f, "rest", self._same_t)

    def _meta_line(self, t: int, snap: MetaSnapshot) -> str | None:
        old, self._meta = self._meta, snap
        payload = _full_meta_payload(snap, "start") if old is None else _diff_meta_payload(old, snap)
        if payload is None:
            return None
        return f'{{"t":{t},"k":"meta","c":null,"d":{payload}}}\n'

    def _rotate(self, hour: int, t: int, lines: list[str]) -> _File:
        """Finish the current file and open the next one (unique name); a new UTC day starts
        with a full ``meta`` record."""
        if self._file is not None:
            self._finish_file()
        f = self._open_file(hour)
        day = hour // DAY_MS
        why = "day" if self._day is not None and day != self._day else ("resume" if self._resume_meta else None)
        if why is not None and self._meta is not None:
            lines.append(f'{{"t":{t},"k":"meta","c":null,"d":{_full_meta_payload(self._meta, why)}}}\n')
            self._count(f, "meta", t)
        if self._scope is not None:  # every file says what it covers
            d = {"scope": self._scope_name, "full": True, "why": "file", "count": len(self._scope),
                 "tokens": sorted(self._scope)}
            if self.worker is not None:
                d["worker"] = self.worker
            lines.append(f'{{"t":{t},"k":"scope","c":null,"d":{_dumps(d)}}}\n')
            self._count(f, "scope", t)
        self._resume_meta = False
        self._day = day
        return f

    def _open_file(self, hour: int) -> _File:
        day_dir, hh = _hour_path(hour)
        directory = self.root / day_dir
        directory.mkdir(parents=True, exist_ok=True)
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
        seq = 0
        stem = hh if self.worker is None else f"{hh}.w{self.worker}"
        while True:
            name = f"{stem}{SUFFIX}" if seq == 0 else f"{stem}.{seq}{SUFFIX}"
            try:
                fd = os.open(directory / name, flags, 0o644)
                break
            except FileExistsError:
                seq += 1
        _lock(fd)
        cobj = zstandard.ZstdCompressor(level=self.level, write_checksum=True).compressobj()
        self._file = _File(rel=f"{day_dir}/{name}", fd=fd, hour_ms=hour, cobj=cobj)
        self._raw, self._raw_n = [], 0
        self._out = bytearray()
        self._dirty = False
        self._last_flush = self._clock()
        return self._file

    def _feed(self, lines: list[str]) -> None:
        f = self._file
        assert f is not None
        data = "".join(lines).encode("utf-8", "replace")
        f.raw_bytes += len(data)
        self.raw_bytes += len(data)
        self._raw.append(data)
        self._raw_n += len(data)
        self._dirty = True
        if self._raw_n >= self._chunk:
            self._compress()

    def _compress(self) -> None:
        """Compress the pending lines in one call (zstd releases the GIL while it works); write
        the output once a chunk is ready."""
        f = self._file
        if f is None or not self._raw:
            return
        data = self._raw[0] if len(self._raw) == 1 else b"".join(self._raw)
        self._raw = []
        self._raw_n = 0
        self._take(f.cobj.compress(data))
        if len(self._out) >= self._chunk:
            self._write_out()

    def _take(self, out: bytes) -> None:
        if out:
            self._out += out
            self.compressed_bytes += len(out)

    def _write_out(self) -> None:
        f = self._file
        if f is None or not self._out:
            return
        buf, self._out = self._out, bytearray()
        view = memoryview(buf)
        try:
            while view:
                n = os.write(f.fd, view)
                f.sha.update(view[:n])
                view = view[n:]
                f.file_bytes += n
                self.file_bytes += n
        finally:
            view.release()

    def _flush(self) -> None:
        f = self._file
        if f is None:
            return
        self._compress()
        self._take(f.cobj.flush(zstandard.COMPRESSOBJ_FLUSH_BLOCK))
        self._write_out()
        self._dirty = False
        self._last_flush = self._clock()

    def _finish_file(self) -> None:
        """End the zstd frame, write it out, fsync and close the file, then index it (SHA-256 and
        size included; the index line is fsynced too). A crash before the index line leaves a
        file :func:`seal_unclosed` indexes later."""
        f = self._file
        if f is None:
            return
        self._compress()
        self._take(f.cobj.flush())
        self._write_out()
        with contextlib.suppress(OSError):
            full_fsync(f.fd)
        size = f.file_bytes
        with contextlib.suppress(OSError):
            size = os.fstat(f.fd).st_size
        if self.worker is not None:
            # a worker: its own index file, written while it still holds the file's lock - so a file
            # whose lock is free is indexed, or was left by a crash (the coordinator seals it)
            fsync_dir((self.root / f.rel).parent)
            try:
                append_line(self.root / worker_index_name(self.worker), _dumps(self._index_entry(f, size)))
            finally:
                os.close(f.fd)
                self._file = None
                self._dirty = False
                self.files_closed += 1
            return
        os.close(f.fd)
        self._file = None
        self._dirty = False
        self.files_closed += 1
        fsync_dir((self.root / f.rel).parent)
        append_line(self.root / INDEX_NAME, _dumps(self._index_entry(f, size)))

    def _index_entry(self, f: _File, size: int) -> dict[str, Any]:
        entry = {"path": f.rel, "first_ms": f.first_ms, "last_ms": f.last_ms, "records": f.records,
                 "kinds": dict(sorted(f.kinds.items())), "raw_bytes": f.raw_bytes, "file_bytes": f.file_bytes,
                 "dropped": f.dropped, "level": self.level, "closed_ms": self._wall_ms(),
                 "sha256": f.sha.hexdigest(), "size": size}
        if self.worker is not None:
            entry["worker"] = self.worker
        return entry

    def _finish(self, reason: str) -> None:
        """Last step of the thread: an ``end`` record, then the file is finished and indexed."""
        f = self._file
        if f is None:
            return
        lines: list[str] = []
        self._flush_same(lines)
        # now, but inside the file's hour (an end record alone must not open the next hour's file)
        t = min(max(self._last_t, self._wall_ms()), f.hour_ms + HOUR_MS - 1)
        lines.append(f'{{"t":{t},"k":"end","c":null,"d":{_dumps({"reason": reason})}}}\n')
        self._count(f, "end", t)
        self._last_t = t
        self._feed(lines)
        self._finish_file()

    def _check_guards(self) -> None:
        self._next_check = self._clock() + self._check_s
        if self.max_bytes is not None:
            total = self._base_bytes + self.file_bytes + len(self._out) + self._raw_n // 8  # ~compressed
            if total > self.max_bytes:
                self._stop(f"the archive holds {total / GB:.2f} GB, more than observe.archive_max_gb = "
                           f"{self.max_bytes / GB:g}")
                return
        if self.min_free_bytes is not None:
            try:
                free = float(self._disk_usage(self.root).free)
            except OSError as exc:
                log.warning("archive: cannot read the free space of %s: %s", self.root, exc)
                return
            if free < self.min_free_bytes:
                self._stop(f"only {free / GB:.2f} GB free on the archive drive, less than "
                           f"observe.archive_min_free_gb = {self.min_free_bytes / GB:g}")

    def _stop(self, reason: str) -> None:
        if not self._accepting and self.stop_reason is not None:
            return
        self._accepting = False
        self.stop_reason = reason
        self.stopped_ms = self._wall_ms()
        log.error("ARCHIVE STOPPED: %s. Observing goes on WITHOUT the raw-feed archive (%s); free space or raise "
                  "the limit, then restart to archive again.", reason, self.root)

    def _fail(self, exc: BaseException) -> None:
        """A write failed: stop archiving (loudly, once); the current file stays as written
        (readable up to its last flush) and is not indexed."""
        self._accepting = False
        if self.stop_reason is None:
            self.stop_reason = f"write error: {exc}"[:300]
            self.stopped_ms = self._wall_ms()
            log.error("ARCHIVE STOPPED: write error in %s: %s. Observing goes on WITHOUT the raw-feed archive.",
                      self.root, exc)
        f, self._file = self._file, None
        if f is not None:
            with contextlib.suppress(OSError):
                os.close(f.fd)
        self._raw, self._raw_n, self._out = [], 0, bytearray()
        self._q.clear()


def _archive_bytes(root: Path) -> int:
    """Total size of the archive files under ``root``."""
    total = 0
    for f in list_files(root):
        with contextlib.suppress(OSError):
            total += f.path.stat().st_size
    return total


def _iso(ms: int | None) -> str:
    if ms is None:
        return "-"
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + "Z"


# ------------------------------------------------------------------------------------- reading


@dataclass(frozen=True)
class ArchiveFile:
    path: Path
    rel: str  # "YYYY/MM/DD/HH[.w<i>][.n].jsonl.zst"
    hour_ms: int
    seq: int
    worker: int | None = None  # the worker process that wrote it (None: the one process)


def list_files(archive_dir: str | os.PathLike[str]) -> list[ArchiveFile]:
    """Every archive file, in (hour, sequence) order."""
    root = Path(archive_dir)
    out: list[ArchiveFile] = []
    if not root.is_dir():
        return out
    for p in root.glob(f"[0-9][0-9][0-9][0-9]/[0-9][0-9]/[0-9][0-9]/*{SUFFIX}"):
        m = _FILE_RE.match(p.name)
        if m is None:
            continue
        try:
            hour = datetime(int(p.parent.parent.parent.name), int(p.parent.parent.name), int(p.parent.name),
                            int(m.group(1)), tzinfo=UTC)
        except ValueError:
            continue
        out.append(ArchiveFile(p, p.relative_to(root).as_posix(), int(hour.timestamp()) * 1000, int(m.group(3) or 0),
                               None if m.group(2) is None else int(m.group(2))))
    out.sort(key=lambda f: (f.hour_ms, -1 if f.worker is None else f.worker, f.seq))
    return out


def read_index(archive_dir: str | os.PathLike[str]) -> dict[str, dict[str, Any]]:
    """``index.jsonl``: path -> entry (the last line wins; malformed lines are skipped), over the
    worker processes' own index files (``index.w<i>.jsonl``): a line of ``index.jsonl`` wins."""
    root = Path(archive_dir)
    out: dict[str, dict[str, Any]] = {}
    if root.is_dir():
        for wpath in sorted(root.glob(WORKER_INDEX_GLOB)):
            _read_index_file(wpath, out)
    _read_index_file(root / INDEX_NAME, out)
    return out


def _read_index_file(path: Path, out: dict[str, dict[str, Any]]) -> None:
    try:
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue
                if isinstance(entry, dict) and isinstance(entry.get("path"), str):
                    out[entry["path"]] = entry
    except FileNotFoundError:
        pass


def _live(index: Mapping[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Index entries of files that should exist (not pruned)."""
    return {k: e for k, e in index.items() if e.get("pruned_ms") is None}


def entry_sha256(root: str | os.PathLike[str], entry: dict[str, Any]) -> str | None:
    """The SHA-256 of an indexed file: from its index line, or (an index line written before
    hashing existed) computed now and appended as an updated line. None when the file is
    missing or its size differs from the index (not trusted)."""
    sha = entry.get("sha256")
    if isinstance(sha, str) and len(sha) == 64:
        return sha
    path = Path(root) / str(entry["path"])
    try:
        if path.stat().st_size != entry.get("file_bytes"):
            return None
        sha, size = file_sha256(path)
    except OSError:
        return None
    entry["sha256"], entry["size"] = sha, size
    append_line(Path(root) / INDEX_NAME, _dumps({**entry, "hashed_ms": int(time.time() * 1000)}))
    return sha


def seal_unclosed(root: str | os.PathLike[str], *, exclude: tuple[str, ...] = (),
                  now_ms: int | None = None) -> list[dict[str, Any]]:
    """Index every archive file without an index line that no writer has open (left by a
    crash: killed before the index line, or before the end of its zstd frame). The line has
    ``"sealed": true``, ``"complete"`` (the zstd frame ended), the readable records and the
    SHA-256, so the file can be shipped and pruned like any closed file; a reader still gets
    its records up to the last flush. ``exclude``: relative paths to leave alone (the file
    this process writes). Returns the new entries."""
    r = Path(root)
    index = read_index(r)
    out: list[dict[str, Any]] = []
    for f in list_files(r):
        if f.rel in index or f.rel in exclude or file_in_use(f.path):
            continue
        if f.worker is not None:  # its worker may have indexed it and let it go since the index was read
            late: dict[str, dict[str, Any]] = {}
            _read_index_file(r / worker_index_name(f.worker), late)
            if f.rel in late:
                continue
        try:
            sha, size = file_sha256(f.path)
        except OSError as exc:
            log.warning("archive: cannot read %s to seal it: %s", f.rel, exc)
            continue
        s = _scan_file(f, deep=False)
        entry = {"path": f.rel, "first_ms": s["first_ms"], "last_ms": s["last_ms"], "records": s["records"] + s["bad_lines"],
                 "kinds": dict(sorted(s["kinds"].items())), "raw_bytes": s["raw_bytes"], "file_bytes": size,
                 "dropped": s["dropped"], "closed_ms": now_ms if now_ms is not None else int(time.time() * 1000),
                 "sha256": sha, "size": size, "sealed": True, "complete": bool(s["complete"])}
        if s["error"]:
            entry["error"] = s["error"]
        append_line(r / INDEX_NAME, _dumps(entry))
        log.warning("archive: %s had no index line (left by a crash); sealed as %s, %d readable record(s)",
                    f.rel, "complete" if s["complete"] else "unfinished", s["records"])
        out.append(entry)
    return out


def merge_worker_scopes(root: str | os.PathLike[str], workers: int) -> dict[str, Any] | None:
    """The coordinator's ``scope.json``: the scope states of workers ``0 .. workers - 1``
    (``scope.w<i>.json``; a file of a higher index is an earlier session's) as one state, the
    token counts summed (the workers' scopes are disjoint). Written only when it changed; None
    when no worker has written one yet."""
    r = Path(root)
    parts: dict[str, Any] = {}
    for i in range(int(workers)):
        try:
            st = json.loads((r / worker_scope_name(i)).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(st, dict):
            parts[str(i)] = st
    if not parts:
        return None
    counts = [p.get("tokens") for p in parts.values()]
    names = sorted({str(p.get("scope")) for p in parts.values()})
    merged = {"scope": names[0] if len(names) == 1 else "mixed",
              "tokens": None if any(c is None for c in counts) else sum(int(c) for c in counts),
              "since_ms": max((int(p.get("since_ms") or 0) for p in parts.values()), default=None),
              "changes": sum(int(p.get("changes") or 0) for p in parts.values()),
              "workers": {i: p.get("tokens") for i, p in sorted(parts.items(), key=lambda x: int(x[0]))}}
    path = r / SCOPE_STATE_NAME
    try:
        old = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        old = None
    if old != merged:
        try:
            write_atomic(path, json.dumps(merged).encode())
        except OSError as exc:
            log.warning("archive: cannot write %s: %s", SCOPE_STATE_NAME, exc)
    return merged


def list_detail_files(archive_dir: str | os.PathLike[str]) -> list[ArchiveFile]:
    """The detail files (``detail/YYYY/MM/DD[.n].detail.jsonl.zst``), oldest first. Their
    ``hour_ms`` is the day's LAST hour, so keep-days count from the end of the day they hold."""
    root = Path(archive_dir)
    out: list[ArchiveFile] = []
    for p in (root / DETAIL_DIR).glob(f"[0-9][0-9][0-9][0-9]/[0-9][0-9]/*{DETAIL_SUFFIX}"):
        m = _DETAIL_RE.match(p.name)
        if m is None:
            continue
        try:
            day = datetime(int(p.parent.parent.name), int(p.parent.name), int(m.group(1)), tzinfo=UTC)
        except ValueError:
            continue
        out.append(ArchiveFile(p, p.relative_to(root).as_posix(), int(day.timestamp()) * 1000 + DAY_MS - HOUR_MS,
                               int(m.group(2) or 0)))
    out.sort(key=lambda f: (f.hour_ms, f.seq))
    return out


def is_detail_entry(entry: Mapping[str, Any]) -> bool:
    return entry.get("kind") == "detail"


def closed_files(root: str | os.PathLike[str], *, exclude: tuple[str, ...] = ()
                 ) -> list[tuple[ArchiveFile, dict[str, Any]]]:
    """Archive files that are finished: indexed (not pruned), not in use, and the size on disk
    equals the index (anything else is not trusted for shipping or pruning). Oldest first. A
    worker process indexes its file just before it lets it go: until then (its lock) it is not
    finished."""
    index = _live(read_index(root))
    out: list[tuple[ArchiveFile, dict[str, Any]]] = []
    for f in list_files(root):
        e = index.get(f.rel)
        if e is None or f.rel in exclude:
            continue
        if f.worker is not None and file_in_use(f.path):
            continue
        try:
            if f.path.stat().st_size != e.get("file_bytes"):
                continue
        except OSError:
            continue
        out.append((f, e))
    for f in list_detail_files(root):  # indexed by the roll-off only once written whole
        e = index.get(f.rel)
        if e is None or f.rel in exclude:
            continue
        try:
            if f.path.stat().st_size != e.get("file_bytes"):
                continue
        except OSError:
            continue
        out.append((f, e))
    return out


@dataclass
class _Scan:
    """What reading one file found."""

    complete: bool = False  # the zstd frame ended (the file was finished)
    error: str | None = None
    raw_bytes: int = 0
    lines: int = 0
    partial_tail: int = 0  # bytes of an unfinished last line (a file left by a crash)


def first_record_ms(path: str | os.PathLike[str]) -> int | None:
    """The receive time of a file's first record (reads its first chunk only); None when
    unreadable or empty."""
    try:
        for line in _iter_lines(Path(path), _Scan()):
            m = _PREFIX_RE.match(line)
            return int(m.group(1)) if m else None
    except (OSError, zstandard.ZstdError):
        return None
    return None


def _iter_lines(path: Path, scan: _Scan) -> Iterator[bytes]:
    """The complete lines of one file (a trailing partial line is not yielded, see ``scan``)."""
    dobj = zstandard.ZstdDecompressor().decompressobj()
    tail = b""
    try:
        with open(path, "rb") as fh:
            while True:
                chunk = fh.read(CHUNK_BYTES)
                if not chunk:
                    break
                if dobj.eof:
                    scan.error = "data after the end of the zstd frame"
                    break
                data = dobj.decompress(chunk)
                if not data:
                    continue
                scan.raw_bytes += len(data)
                if tail:
                    data = tail + data
                lines = data.split(b"\n")
                tail = lines.pop()
                scan.lines += len(lines)
                yield from lines
        scan.complete = bool(dobj.eof)
        if scan.complete and dobj.unused_data and scan.error is None:
            scan.error = "data after the end of the zstd frame"
    except zstandard.ZstdError as exc:
        scan.error = f"decompression failed: {exc}"
    except OSError as exc:
        scan.error = f"cannot read: {exc}"
    scan.partial_tail = len(tail)


def _parse(line: bytes, raw_frames: bool) -> dict[str, Any]:
    if raw_frames:
        m = _PREFIX_RE.match(line)
        if m is not None and m.group(2) == b"ws" and line[m.end():m.end() + 1] in (b"{", b"[") and line.endswith(b"}"):
            c = m.group(3)
            return {"t": int(m.group(1)), "k": "ws", "c": None if c == b"null" else int(c),
                    "d": line[m.end():-1].decode("utf-8")}
        rec = json.loads(line)
        return rec
    return json.loads(line)


def _file_records(f: ArchiveFile, raw_frames: bool, start_ms: int | None, end_ms: int | None) -> Iterator[dict]:
    scan = _Scan()
    bad = 0
    w = f.worker
    for line in _iter_lines(f.path, scan):
        if not line:
            continue
        try:
            rec = _parse(line, raw_frames)
            t = rec["t"]
        except (ValueError, KeyError, TypeError):
            bad += 1
            continue
        if start_ms is not None and t < start_ms:
            continue
        if end_ms is not None and t >= end_ms:
            continue
        if w is not None:
            rec["w"] = w
        yield rec
    if bad:
        log.warning("archive: %s: %d malformed line(s) skipped", f.rel, bad)
    if scan.error:
        log.warning("archive: %s: %s (records before it were read)", f.rel, scan.error)


def iter_records(archive_dir: str | os.PathLike[str], start_ms: int | None = None, end_ms: int | None = None,
                 *, raw_frames: bool = False) -> Iterator[dict[str, Any]]:
    """Every record with ``start_ms <= t < end_ms`` in time order across files (the files of one
    hour - restarts, worker processes - are merged by time; each file keeps its own order). Records
    are dicts ``{"t", "k", "c", "d"}`` (and ``"w"``: the worker process, in a worker's file); with ``raw_frames`` the ``d`` of a ``ws`` record is the frame text
    exactly as received (what ``MarketFeed`` parses) instead of the parsed JSON. A file left
    unfinished by a crash is read up to its last flush; malformed lines are skipped (logged)."""
    files = [f for f in list_files(archive_dir)
             if (start_ms is None or f.hour_ms + HOUR_MS > start_ms) and (end_ms is None or f.hour_ms < end_ms)]
    i = 0
    while i < len(files):
        j = i
        while j < len(files) and files[j].hour_ms == files[i].hour_ms:
            j += 1
        group = [_file_records(f, raw_frames, start_ms, end_ms) for f in files[i:j]]
        if len(group) == 1:
            yield from group[0]
        else:
            yield from heapq.merge(*group, key=lambda r: r["t"])
        i = j


def _scan_file(f: ArchiveFile, *, deep: bool) -> dict[str, Any]:
    """Read one file: records by kind, times, drops; with ``deep`` also every record's JSON, time
    order and hour."""
    scan = _Scan()
    kinds: dict[str, int] = {}
    first = last = None
    dropped = bad = back = outside = 0
    prev = None
    for line in _iter_lines(f.path, scan):
        if not line:
            continue
        if deep:
            try:
                rec = json.loads(line)
                t, k = rec["t"], rec["k"]
                if not isinstance(t, int) or isinstance(t, bool) or not isinstance(k, str) or "d" not in rec:
                    raise TypeError
            except (ValueError, KeyError, TypeError):
                bad += 1
                continue
            if k == "drop" and isinstance(rec.get("d"), dict):
                dropped += int(rec["d"].get("records") or 0)
        else:
            m = _PREFIX_RE.match(line)
            if m is None:
                bad += 1
                continue
            t, k = int(m.group(1)), m.group(2).decode()
            if k == "drop":
                with contextlib.suppress(ValueError, KeyError, TypeError):
                    dropped += int(json.loads(line)["d"].get("records") or 0)
        kinds[k] = kinds.get(k, 0) + 1
        if prev is not None and t < prev:
            back += 1
        prev = t
        if not f.hour_ms <= t < f.hour_ms + HOUR_MS:
            outside += 1
        first = t if first is None else min(first, t)
        last = t if last is None else max(last, t)
    return {"path": f.rel, "complete": scan.complete, "error": scan.error, "records": sum(kinds.values()),
            "kinds": kinds, "raw_bytes": scan.raw_bytes, "first_ms": first, "last_ms": last, "dropped": dropped,
            "bad_lines": bad, "time_back": back, "outside_hour": outside, "partial_tail": scan.partial_tail,
            "lines": scan.lines}


def stats(archive_dir: str | os.PathLike[str]) -> dict[str, Any]:
    """Coverage and size of the archive: files (finished / unfinished), UTC days and hours
    covered, records by kind, raw and file bytes, the compression ratio, gaps longer than
    ``GAP_MIN_MS`` between files, and records dropped. Closed files are taken from
    ``index.jsonl``; files not indexed (the one being written, or one left by a crash) are read."""
    root = Path(archive_dir)
    files = list_files(root)
    index = read_index(root)
    rows: list[dict[str, Any]] = []
    for f in files:
        try:
            size = f.path.stat().st_size
        except OSError:
            continue
        e = index.get(f.rel)
        if e is not None and e.get("file_bytes") == size and isinstance(e.get("records"), int):
            rows.append({"path": f.rel, "hour_ms": f.hour_ms, "indexed": True, "complete": e.get("complete", True),
                         "records": e["records"], "kinds": dict(e.get("kinds") or {}),
                         "raw_bytes": int(e.get("raw_bytes") or 0), "file_bytes": size,
                         "first_ms": e.get("first_ms"), "last_ms": e.get("last_ms"),
                         "dropped": int(e.get("dropped") or 0)})
        else:
            s = _scan_file(f, deep=False)
            rows.append({**s, "hour_ms": f.hour_ms, "indexed": False, "file_bytes": size})
    kinds: dict[str, int] = {}
    for r in rows:
        for k, n in r["kinds"].items():
            kinds[k] = kinds.get(k, 0) + int(n)
    raw = sum(r["raw_bytes"] for r in rows)
    disk = sum(r["file_bytes"] for r in rows)
    hours = sorted({r["hour_ms"] for r in rows})
    days: dict[str, int] = {}
    for h in hours:
        day = datetime.fromtimestamp(h / 1000, UTC).strftime("%Y-%m-%d")
        days[day] = days.get(day, 0) + 1
    timed = sorted((r for r in rows if r["first_ms"] is not None and r["last_ms"] is not None),
                   key=lambda r: (r["first_ms"], r["last_ms"]))
    gaps: list[dict[str, Any]] = []
    end = None
    for r in timed:
        if end is not None and r["first_ms"] - end > GAP_MIN_MS:
            gaps.append({"from_ms": end, "to_ms": r["first_ms"], "seconds": (r["first_ms"] - end) / 1000.0})
        end = r["last_ms"] if end is None else max(end, r["last_ms"])
    return {
        "dir": str(root),
        "files": len(rows),
        "unfinished": [r["path"] for r in rows if not r["complete"]],
        "unindexed": [r["path"] for r in rows if not r["indexed"]],
        "first_ms": timed[0]["first_ms"] if timed else None,
        "last_ms": max((r["last_ms"] for r in timed), default=None),
        "days": days,
        "hours": len(hours),
        "records": sum(kinds.values()),
        "kinds": dict(sorted(kinds.items())),
        "raw_bytes": raw,
        "file_bytes": disk,
        "ratio": raw / disk if disk else None,
        "gaps": gaps,
        "dropped": sum(int(r.get("dropped") or 0) for r in rows),
        "missing": sorted(k for k, e in _live(index).items() if not is_detail_entry(e)
                          and k not in {f.rel for f in files}),
    }


def verify(archive_dir: str | os.PathLike[str], deep: bool = False,
           progress: Callable[[dict[str, Any]], None] | None = None) -> dict[str, Any]:
    """Check every file decompresses (and its zstd checksum when finished) and has the number of
    records its index line says; ``deep`` also checks every record's JSON, that times never go
    back within a file and stay inside the file's hour. A file without the end of its zstd frame
    (being written, or left by a crash) is "unfinished", not an error: it is readable up to its
    last flush. Indexed files that are missing are errors."""
    root = Path(archive_dir)
    files = list_files(root)
    index = read_index(root)
    results: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []
    for f in files:
        s = _scan_file(f, deep=deep)
        problems: list[str] = []
        if s["error"]:
            problems.append(s["error"])
        e = index.get(f.rel)
        if s["complete"] and e is not None and e.get("records") != s["records"] + s["bad_lines"]:
            problems.append(f"index says {e.get('records')} records, the file has {s['records'] + s['bad_lines']}")
        if s["complete"] and s["partial_tail"]:
            problems.append(f"{s['partial_tail']} bytes after the last newline")
        if s["bad_lines"]:
            problems.append(f"{s['bad_lines']} malformed record(s)")
        if deep and s["time_back"]:
            problems.append(f"time goes back {s['time_back']} time(s)")
        if deep and s["outside_hour"]:
            problems.append(f"{s['outside_hour']} record(s) outside the file's hour")
        s["status"] = "error" if problems else ("ok" if s["complete"] else "unfinished")
        s["problems"] = problems
        if problems:
            errors.append({"path": f.rel, "error": "; ".join(problems)})
        results.append(s)
        if progress is not None:
            progress(s)
    present = {f.rel for f in files}
    for rel in sorted(set(_live(index)) - present):
        if is_detail_entry(index[rel]):  # observe.db's detail files: `apab observe detail verify`
            continue
        errors.append({"path": rel, "error": "indexed but missing"})
    return {
        "dir": str(root),
        "deep": deep,
        "files": len(files),
        "ok": sum(1 for r in results if r["status"] == "ok"),
        "unfinished": [r["path"] for r in results if r["status"] == "unfinished"],
        "errors": errors,
        "records": sum(r["records"] for r in results),
        "raw_bytes": sum(r["raw_bytes"] for r in results),
    }


