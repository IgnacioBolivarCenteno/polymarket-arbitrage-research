"""The detail roll-off: observe.db's bulky detail rows of closed UTC days leave the laptop as
compressed files beside the raw archive, and come back with an import.

Which rows: :data:`DETAIL_TABLES` (window samples, size ladders, virtual-position marks, the hourly
landscape, the daily traits, and the controller / sweep / timing telemetry), by the UTC day of
their time column, and the CLOSED coverage intervals (:data:`INTERVAL_TABLES`), by the UTC
day they ENDED in: 145 intervals per relationship and day at the laptop's size, 0.6 GB a day.
What STAYS for the whole run: sessions, the universe change log, windows (with their statistics,
delays, ladders at the delays), virtual positions and their outcomes, gaps, the OPEN coverage
intervals and the daily summary of the ones that left (``obs_coverage_days``), the landscape's
daily rows, the panel, ground truth, verification, assignment and worker stats, and this ledger
(``obs_detail_days``).

The universe change log (``obs_universe``) rolls off the same way as the intervals, by the day a
row stopped being in force (``valid_to_ms``), but only a row SUPERSEDED for its relationship (a
later row of it exists): the row in force, and the last row of a relationship that left, stay for
the whole run, so "the latest row of a relationship" reads the same. It has no summary (nothing
on the laptop reads the history but the estimates, which say so) and no key: an import adds the
file's rows again as they were (new rowids).

Coverage intervals (``obs_coverage``), the rules that differ from a detail table's:

* an interval goes whole into the file of the day it ended in (never cut at midnight); an open one
  (no ``end_ms``) stays, and so does the row with the table's largest id (SQLite gives a new row
  the largest id + 1: with that row kept, no id of a file is ever given to another interval);
* an interval that was OPEN when a day's file was written can still get an end inside that day
  (a dead process's intervals are closed at their last checkpoint by the next start; a sleep ends
  them where it began). The file's ledger row lists the intervals open then (``hold``; for the
  universe log also the rows closed in the day and not superseded yet): its delete never touches
  them, and the day's next file takes them;
* before a file's first interval is deleted, what the laptop still needs of ALL its intervals is
  in ``obs_coverage_days``: per relationship and UTC day the covered and blip time inside the
  day (an interval over midnight is split, blips pro rata, exactly as
  :func:`apab.observe.coverage.coverage_bulk` clips it), the intervals ended there by reason,
  the first and last covered instant. These rows are put IN FORCE by one transaction on
  the file's ledger row (``summary_ms`` with ``deleted_rows``, "its delete began"): from that
  transaction a reader counts the file's intervals through the summary (:data:`SUMMARY_IN_FORCE`)
  and no longer the ones still in the table (:func:`under_way`), before it the other way round.
  So no interval leaves before its summary is in force, and none counts twice, at any instant;
  the deletes themselves write the table's pages and nothing else (writing the summary with
  each piece deleted costs a page of it per interval: a third of 209 GB for 14 million intervals);
* the deletes go in rowid order, the order of the table's pages, and a closed interval has no
  index entry (schema 15: no index on the relationship, the index on the end holds the open
  ones only): about 140 bytes written per interval deleted (14,800 with the summary written per piece);
* an import puts the intervals back row for row (their ids included) and removes the file's
  summary rows in the same transaction, so that nothing is counted twice.

Procedure (``roll``: the daily job's steps ``detail`` before ``ship`` and ``rolloff`` after it;
``apab observe detail roll`` by hand):

1. EXPORT every closed UTC day whose end is more than ``observe.db_detail_keep_days`` old and
   that has detail rows not in a file yet: in one read transaction (WAL: nobody waits), into
   ``<archive>/detail/YYYY/MM/DD[.n].detail.jsonl.zst`` (``.part``, fsync, rename); the file is
   read back and its rows counted, then indexed in ``index.jsonl`` (``"kind": "detail"``, its
   SHA-256: ``apab archive ship`` ships it like an hourly file, read back at the destination,
   with a receipt) and written into the ledger with the rows and the largest rowid per table.
2. DELETE, only for a file whose SHA-256 has a receipt (shipped AND verified), the day's rows of
   each table up to that largest rowid, in transactions of :data:`DELETE_CHUNK` rows with a pause
   between (the observer's processes write through the same lock: each hold is milliseconds).
   A day that has rows past the file's rowids (arrived later) gets a second file at the next run.
3. Local files go like the raw ones: ``apab archive prune`` / the disk guard, shipped first.

A crash between any two steps loses nothing: a file not yet indexed is never shipped (the next
export writes a new name); a ledger row without a receipt deletes nothing; a delete stopped
half-way continues at the next run (only rows that are in the shipped file are deleted).

The row with a detail table's largest rowid stays too, whatever its day, and leaves with a
later file of its day once a later row exists (:data:`_MAY_LEAVE`): a table is never emptied, so
no rowid of a file is ever given to another row (``obs_controller`` and ``obs_sweep`` are written
rarely: a night could take all their rows).

File format (version 1), zstd-compressed JSON lines, self-describing:
``{"format": "apab-observe-detail", "version": 1, "day": "YYYY-MM-DD", "day_ms", "until_ms",
"schema_version", "exported_ms", "tables": {table: time column}}`` (version 2: a file may hold
``obs_coverage``, by ``end_ms``; a version-1 reader refuses it rather than skip the table), then per table
``{"table": t, "columns": [...]}``, its rows as JSON arrays in that column order (rowid order; a
BLOB as ``{"$b64": ...}``), ``{"table_end": t, "rows": n}``; last ``{"end": true, "rows": {t: n}}``.
:func:`read_file` reads it back; :func:`import_files` loads files into an observe.db (a copy on the
other machine: ``apab observe detail import --from DIR --into COPY.db``).
"""

from __future__ import annotations

import base64
import contextlib
import json
import logging
import os
import sqlite3
import time
from collections.abc import Callable, Iterable, Iterator, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import zstandard

from apab.observe.archive import (
    DAY_MS,
    DETAIL_DIR,
    DETAIL_SUFFIX,
    INDEX_NAME,
    _dumps,
    append_line,
    file_sha256,
    fsync_dir,
    full_fsync,
    list_detail_files,
    read_index,
)

log = logging.getLogger(__name__)

FORMAT = "apab-observe-detail"
VERSION = 2  # 2: interval tables (obs_coverage by end_ms)
# table -> the column whose UTC day the row belongs to
DETAIL_TABLES: dict[str, str] = {
    "obs_samples": "ts_ms", "obs_ladders": "ts_ms", "obs_vp_marks": "ts_ms", "obs_landscape": "hour_ms",
    "obs_rel_daily": "day_ms", "obs_controller": "ts_ms", "obs_sweep": "ts_ms", "obs_eval_timing": "minute_ms",
}
# closed intervals, by the UTC day they ENDED in (the column is NULL while one is open: never exported)
INTERVAL_TABLES: dict[str, str] = {"obs_coverage": "end_ms", "obs_universe": "valid_to_ms"}
# ... and which of the closed ones may leave; the others stay whatever their age:
# obs_coverage: not the row with the largest id (no id of a file is ever given to another interval);
# obs_universe: only a row SUPERSEDED for its relationship (a later row of it exists): the row in
# force, and the last row of a relationship that left, always stay
_MAY_LEAVE: dict[str, str] = {
    "obs_coverage": 'rowid < (SELECT max(rowid) FROM "obs_coverage")',
    "obs_universe": ('EXISTS (SELECT 1 FROM "obs_universe" AS later WHERE later.relationship_id = '
                     '"obs_universe".relationship_id AND later.rowid > "obs_universe".rowid)'),
}
# the detail tables have the rule coverage has: the row with the table's largest rowid stays, and
# leaves with a later file of its day once a later row exists. A table the roll-off emptied would give
# its next rows the rowids of rows that are in files (SQLite: the largest + 1; the store's own ids
# start again at the largest + 1 when a process starts): an import would take the file's rows for
# present, and a delete continued later would take the new rows for the file's. obs_controller and
# obs_sweep are written rarely: with db_detail_keep_days = 0 a night can hold all their rows.
_MAY_LEAVE.update({t: f'rowid < (SELECT max(rowid) FROM "{t}")' for t in DETAIL_TABLES})
# ... and the closed rows of a day that do NOT leave yet (the complement, written so that no table is read whole)
_HELD_BACK: dict[str, str] = {
    "obs_coverage": 'rowid = (SELECT max(rowid) FROM "obs_coverage")',
    "obs_universe": f'NOT ({_MAY_LEAVE["obs_universe"]})',
}
# no index on their end (schema 15: obs_coverage's holds the open intervals only): their oldest day is
# found by reading the table, which the running observer's status does not do
_UNINDEXED = frozenset(INTERVAL_TABLES)
SUMMARY_TABLE = "obs_coverage_days"  # what stays of them (in force from the moment their delete begins)
# the summary rows a reader counts: those of a file whose delete has begun (see _put_summary)
SUMMARY_IN_FORCE = "file_id IN (SELECT id FROM obs_detail_days WHERE deleted_rows IS NOT NULL)"
DELETE_CHUNK = 2000  # rows per delete transaction
DELETE_PAUSE_S = 0.02  # between two: the observer's flushes get the lock
HOLD_TARGET_MS = 50.0  # a delete transaction that held the lock longer halves the next one's rows
MIN_CHUNK = 100
ZSTD_LEVEL = 9
BUSY_TIMEOUT_S = 60.0


class DetailError(RuntimeError):
    """A detail file that cannot be read or does not match what it says."""


CHECKPOINT_EVERY = 25  # delete transactions between two PASSIVE checkpoints of the roll-off's own


def _connect(db_path: str | os.PathLike[str]) -> sqlite3.Connection:
    """The roll-off's connection. Its commits never run the automatic WAL checkpoint (that would
    happen INSIDE a delete transaction, holding the write lock for a few hundred ms: measured);
    :func:`delete_day` checkpoints PASSIVE between transactions instead, which takes no write lock.
    ``synchronous = NORMAL`` like the observer's own connection: a commit does not wait for
    the disk while it holds the write lock (measured here with FULL, on a table of 12 million
    intervals: single holds of 1.7 and 3.4 s behind the disk's queue); the checkpoints sync. After
    a power cut the last transactions may be undone, each whole (a piece of rows back together
    with its summary; the next run deletes them again): never half."""
    conn = sqlite3.connect(str(db_path), timeout=BUSY_TIMEOUT_S, isolation_level=None)
    conn.execute(f"PRAGMA busy_timeout = {int(BUSY_TIMEOUT_S * 1000)}")
    conn.execute("PRAGMA wal_autocheckpoint = 0")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def _day_text(day_ms: int) -> str:
    return datetime.fromtimestamp(day_ms / 1000, UTC).strftime("%Y-%m-%d")


def _tables(conn: sqlite3.Connection) -> dict[str, str]:
    """The tables that roll off, with their time column. The interval tables only in a database
    that has their summary table and the ledger's ``hold`` and ``summary_ms`` (schema 15: the
    observer's next start migrates an older file; until then its intervals stay)."""
    have = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    out = {t: c for t, c in DETAIL_TABLES.items() if t in have}
    if SUMMARY_TABLE in have and {"hold", "summary_ms"} <= {r[1] for r in conn.execute("PRAGMA table_info(obs_detail_days)")}:
        out.update({t: c for t, c in INTERVAL_TABLES.items() if t in have})
    return out


def _ledger(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    try:
        cur = conn.execute("SELECT * FROM obs_detail_days ORDER BY day_ms, id")
    except sqlite3.OperationalError:  # an observe.db before schema 13
        return []
    cols = [d[0] for d in cur.description]
    out = []
    for r in cur.fetchall():
        e = dict(zip(cols, r, strict=True))
        e["rows"] = json.loads(e["rows"] or "{}")
        e["max_rowid"] = json.loads(e["max_rowid"] or "{}")
        e["hold"] = json.loads(e.get("hold") or "{}")
        out.append(e)
    return out


def _encode(v: Any) -> Any:
    return {"$b64": base64.b64encode(v).decode()} if isinstance(v, bytes) else v


def _decode(v: Any) -> Any:
    return base64.b64decode(v["$b64"]) if isinstance(v, dict) and "$b64" in v else v


# ------------------------------------------------------------------------------------- export
def _new_rel(archive_dir: Path, day_ms: int) -> str:
    """A file name for the day that no file and no index line has had."""
    d = datetime.fromtimestamp(day_ms / 1000, UTC)
    index = read_index(archive_dir)
    for n in range(1000):
        rel = f"{DETAIL_DIR}/{d:%Y}/{d:%m}/{d:%d}{'' if n == 0 else f'.{n}'}{DETAIL_SUFFIX}"
        if rel not in index and not (archive_dir / rel).exists() and not (archive_dir / (rel + ".part")).exists():
            return rel
    raise DetailError(f"no free detail file name for {_day_text(day_ms)}")


def export_day(conn: sqlite3.Connection, archive_dir: str | os.PathLike[str], day_ms: int, *, now_ms: int,
               after_rowid: Mapping[str, int] | None = None, schema_version: str | None = None) -> dict[str, Any] | None:
    """Write the day's detail rows (those with a rowid above ``after_rowid``: what earlier files of
    the day did not hold) to a new file, read it back, index it and enter it in the ledger.
    Returns the ledger entry, or None when the day has no such rows."""
    root = Path(archive_dir)
    tables = _tables(conn)
    after = dict(after_rowid or {})
    lo, hi = int(day_ms), int(day_ms) + DAY_MS
    rows: dict[str, int] = {}
    max_rowid: dict[str, int] = {}
    hold: dict[str, list[int]] = {}
    rel = _new_rel(root, day_ms)
    path = root / rel
    part = path.with_name(path.name + ".part")
    path.parent.mkdir(parents=True, exist_ok=True)
    conn.execute("BEGIN")  # one snapshot of every table (a read: WAL writers go on)
    try:
        with open(part, "wb") as raw:
            with zstandard.ZstdCompressor(level=ZSTD_LEVEL, write_checksum=True).stream_writer(raw, closefd=False) as zw:
                def line(obj: Any) -> None:
                    zw.write(json.dumps(obj, separators=(",", ":")).encode() + b"\n")

                line({"format": FORMAT, "version": VERSION, "day": _day_text(lo), "day_ms": lo, "until_ms": hi,
                      "schema_version": schema_version, "exported_ms": int(now_ms), "tables": tables})
                for table, col in tables.items():
                    first = int(after.get(table, 0))
                    if table in INTERVAL_TABLES:
                        # only the closed ones that may leave (see the module docstring), read in
                        # rowid order from the table itself
                        sql = (f'SELECT rowid, * FROM "{table}" NOT INDEXED WHERE rowid > ? AND "{col}" >= ? '  # noqa: S608
                               f'AND "{col}" < ? AND {_MAY_LEAVE[table]} ORDER BY rowid')
                        last = None
                    else:  # not the row with the table's largest rowid (see _MAY_LEAVE; skipped
                        sql = (f'SELECT rowid, * FROM "{table}" WHERE rowid > ? AND "{col}" >= ? '  # noqa: S608
                               f'AND "{col}" < ? ORDER BY rowid')  # below: the query's plan stays as it was)
                        (last,) = conn.execute(f'SELECT max(rowid) FROM "{table}"').fetchone()  # noqa: S608
                    cur = conn.execute(sql, (first, lo, hi))
                    cols = [d[0] for d in cur.description][1:]
                    line({"table": table, "columns": cols})
                    n, top = 0, 0
                    for r in cur:
                        if r[0] == last:
                            continue
                        top = r[0]
                        line([_encode(v) for v in r[1:]])
                        n += 1
                    line({"table_end": table, "rows": n})
                    if n:
                        rows[table], max_rowid[table] = n, int(top)
                        if table in INTERVAL_TABLES:
                            # in the same snapshot: the rows that could still become "closed in this day and
                            # free to leave" without being in this file: open now, or closed in the day
                            # and held back (not superseded yet)
                            hold[table] = [int(r[0]) for r in conn.execute(
                                f'SELECT rowid FROM "{table}" WHERE "{col}" IS NULL AND rowid <= ?', (int(top),))]  # noqa: S608
                            hold[table] += [int(r[0]) for r in conn.execute(
                                f'SELECT rowid FROM "{table}" WHERE "{col}" >= ? AND "{col}" < ? AND rowid <= ? '  # noqa: S608
                                f'AND {_HELD_BACK[table]}', (lo, hi, int(top)))]
                line({"end": True, "rows": rows})
            raw.flush()
            full_fsync(raw.fileno())
    finally:
        conn.execute("COMMIT")
    if not rows:
        part.unlink()
        return None
    os.replace(part, path)
    fsync_dir(path.parent)
    back = read_file(path, rows_only=True)["rows"]
    if back != rows:
        raise DetailError(f"{rel}: read back {back}, wrote {rows}")
    sha, size = file_sha256(path)
    append_line(root / INDEX_NAME, _dumps({
        "path": rel, "kind": "detail", "day_ms": lo, "first_ms": lo, "last_ms": hi - 1, "closed_ms": int(now_ms),
        "file_bytes": size, "sha256": sha, "records": sum(rows.values()), "rows": rows}))
    entry = {"day_ms": lo, "file": rel, "sha256": sha, "file_bytes": size, "rows": rows, "max_rowid": max_rowid,
             "exported_ms": int(now_ms), "hold": hold}
    if hold:
        cur = conn.execute("INSERT INTO obs_detail_days (day_ms, file, sha256, file_bytes, rows, max_rowid, exported_ms, "
                           "hold) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                           (lo, rel, sha, size, json.dumps(rows), json.dumps(max_rowid), int(now_ms), json.dumps(hold)))
    else:
        cur = conn.execute("INSERT INTO obs_detail_days (day_ms, file, sha256, file_bytes, rows, max_rowid, exported_ms) "
                           "VALUES (?, ?, ?, ?, ?, ?, ?)",
                           (lo, rel, sha, size, json.dumps(rows), json.dumps(max_rowid), int(now_ms)))
    entry["id"] = int(cur.lastrowid)
    log.info("detail: %s exported to %s (%s rows, %.1f MB)", _day_text(lo), rel, sum(rows.values()), size / 1e6,
             extra={"event": "detail_export", "file": rel, "rows": rows})
    return entry


def read_file(path: str | os.PathLike[str], *, rows_only: bool = False) -> dict[str, Any]:
    """A detail file: its header, rows per table (and the rows themselves unless ``rows_only``).
    Raises :class:`DetailError` when it is not one, is cut short, or its counts do not match."""
    header: dict[str, Any] | None = None
    data: dict[str, dict[str, Any]] = {}
    counts: dict[str, int] = {}
    table: str | None = None
    end: dict[str, Any] | None = None
    try:
        with open(path, "rb") as fh, zstandard.ZstdDecompressor().stream_reader(fh) as zr:
            buf = b""
            for chunk in iter(lambda: zr.read(1 << 20), b""):
                buf += chunk
                *lines, buf = buf.split(b"\n")
                for raw in lines:
                    obj = json.loads(raw)
                    if header is None:
                        if not (isinstance(obj, dict) and obj.get("format") == FORMAT):
                            raise DetailError(f"{path}: not an observe.db detail file")
                        if int(obj.get("version") or 0) > VERSION:
                            raise DetailError(f"{path}: format version {obj.get('version')} is newer than this code")
                        header = obj
                    elif isinstance(obj, list):
                        if table is None:
                            raise DetailError(f"{path}: a row outside a table")
                        counts[table] += 1
                        if not rows_only:
                            data[table]["rows"].append([_decode(v) for v in obj])
                    elif "table" in obj:
                        table = str(obj["table"])
                        counts[table] = 0
                        data[table] = {"columns": list(obj["columns"]), "rows": []}
                    elif "table_end" in obj:
                        if obj["table_end"] != table or obj["rows"] != counts.get(table):
                            raise DetailError(f"{path}: {obj['table_end']} ends with {obj['rows']} rows, read "
                                              f"{counts.get(table)}")
                        table = None
                    elif obj.get("end"):
                        end = obj
    except (OSError, ValueError, zstandard.ZstdError) as exc:
        raise DetailError(f"{path}: {type(exc).__name__}: {exc}") from exc
    if header is None or end is None:
        raise DetailError(f"{path}: cut short (no end record)")
    rows = {t: n for t, n in counts.items() if n}
    if end.get("rows") != rows:
        raise DetailError(f"{path}: the end record says {end.get('rows')}, read {rows}")
    return {"header": header, "rows": rows, **({} if rows_only else {"tables": data})}


IMPORT_BATCH = 20_000  # rows handed to SQLite at a time by an import (a day's intervals are millions)


def stream_file(path: str | os.PathLike[str]) -> Iterator[tuple[str, Any, Any]]:
    """A detail file piece by piece, never whole in memory: ("header", header, None), then per
    table ("table", name, columns) and ("rows", name, [rows]) in pieces of :data:`IMPORT_BATCH`,
    last ("end", rows per table, None). Raises :class:`DetailError` like :func:`read_file`, but
    only when it reaches the fault: a reader that writes must be able to undo."""
    header: dict[str, Any] | None = None
    counts: dict[str, int] = {}
    table: str | None = None
    batch: list[list[Any]] = []
    ended = False
    try:
        with open(path, "rb") as fh, zstandard.ZstdDecompressor().stream_reader(fh) as zr:
            buf = b""
            for chunk in iter(lambda: zr.read(1 << 20), b""):
                buf += chunk
                *lines, buf = buf.split(b"\n")
                for raw in lines:
                    obj = json.loads(raw)
                    if header is None:
                        if not (isinstance(obj, dict) and obj.get("format") == FORMAT):
                            raise DetailError(f"{path}: not an observe.db detail file")
                        if int(obj.get("version") or 0) > VERSION:
                            raise DetailError(f"{path}: format version {obj.get('version')} is newer than this code")
                        header = obj
                        yield "header", header, None
                    elif isinstance(obj, list):
                        if table is None:
                            raise DetailError(f"{path}: a row outside a table")
                        counts[table] += 1
                        batch.append([_decode(v) for v in obj])
                        if len(batch) >= IMPORT_BATCH:
                            yield "rows", table, batch
                            batch = []
                    elif "table" in obj:
                        table = str(obj["table"])
                        counts[table] = 0
                        yield "table", table, list(obj["columns"])
                    elif "table_end" in obj:
                        if obj["table_end"] != table or obj["rows"] != counts.get(table):
                            raise DetailError(f"{path}: {obj['table_end']} ends with {obj['rows']} rows, read "
                                              f"{counts.get(table)}")
                        if batch:
                            yield "rows", table, batch
                            batch = []
                        table = None
                    elif obj.get("end"):
                        rows = {t: n for t, n in counts.items() if n}
                        if obj.get("rows") != rows:
                            raise DetailError(f"{path}: the end record says {obj.get('rows')}, read {rows}")
                        ended = True
                        yield "end", rows, None
    except (OSError, ValueError, zstandard.ZstdError) as exc:
        raise DetailError(f"{path}: {type(exc).__name__}: {exc}") from exc
    if not ended:
        raise DetailError(f"{path}: cut short (no end record)")


# ------------------------------------------------------------------------------------- delete
def _receipt_ok(archive_dir: Path, entry: Mapping[str, Any]) -> bool:
    from apab.observe.archive_ship import read_receipts, shipped_receipt  # noqa: PLC0415

    return shipped_receipt(read_receipts(archive_dir), str(entry["file"]), str(entry["sha256"])) is not None


def delete_day(conn: sqlite3.Connection, entry: Mapping[str, Any], *, now_ms: int,
               sleep: Callable[[float], None] = time.sleep, chunk: int = DELETE_CHUNK,
               holds: list[float] | None = None) -> int:
    """Delete the rows the ledger ``entry``'s file holds (its day, rowids up to its largest), in
    transactions of ``chunk`` rows. The caller has checked the receipt. Returns the rows deleted
    (marks the entry deleted). ``holds``: each transaction's lock time (ms) is appended."""
    lo, hi = int(entry["day_ms"]), int(entry["day_ms"]) + DAY_MS
    tables = _tables(conn)
    total = 0
    holds = [] if holds is None else holds
    if "obs_coverage" in tables and "obs_coverage" in entry["max_rowid"]:
        # the file's whole summary first: in force, with "its delete began", in one transaction
        _put_summary(conn, entry, int(entry["max_rowid"]["obs_coverage"]), now_ms=now_ms, sleep=sleep, chunk=chunk,
                     holds=holds)
    # "its delete began": from here a reader is told that rows of this file may be gone (intervals_gone)
    conn.execute("UPDATE obs_detail_days SET deleted_rows = COALESCE(deleted_rows, 0) WHERE file = ?", (str(entry["file"]),))
    for table, top in dict(entry["max_rowid"]).items():
        col = tables.get(table)
        if col is None:
            continue
        if table in INTERVAL_TABLES:
            total += _delete_intervals(conn, entry, table, col, int(top), sleep=sleep, chunk=chunk, holds=holds)
            continue
        start = 0  # rows of the day below the file's own: an earlier file's, shipped and deleted before it
        while True:
            ids = [r[0] for r in conn.execute(  # (never the table's last row: a file of an older version could hold it)
                f'SELECT rowid FROM "{table}" WHERE rowid > ? AND rowid <= ? AND "{col}" >= ? AND "{col}" < ? '  # noqa: S608
                f"AND {_MAY_LEAVE[table]} ORDER BY rowid LIMIT ?", (start, int(top), lo, hi, int(chunk)))]
            if not ids:
                break
            conn.execute("BEGIN IMMEDIATE")
            t0 = time.perf_counter()  # from here the lock is ours (the wait for another writer is not a hold)
            try:
                conn.execute(f'DELETE FROM "{table}" WHERE rowid >= ? AND rowid <= ? AND "{col}" >= ? '  # noqa: S608
                             f'AND "{col}" < ? AND {_MAY_LEAVE[table]}', (ids[0], ids[-1], lo, hi))
                conn.execute("COMMIT")
            except BaseException:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise
            held = (time.perf_counter() - t0) * 1000.0
            holds.append(held)
            if held > HOLD_TARGET_MS:  # smaller pieces while the disk is slow (an index far from the cache)
                chunk = max(MIN_CHUNK, int(chunk) // 2)
            elif chunk < DELETE_CHUNK and held < HOLD_TARGET_MS / 4:
                chunk = min(DELETE_CHUNK, int(chunk) * 2)
            total += len(ids)
            start = ids[-1]
            if len(holds) % CHECKPOINT_EVERY == 0:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchall()
            sleep(DELETE_PAUSE_S)
    conn.execute("UPDATE obs_detail_days SET deleted_ms = ?, deleted_rows = COALESCE(deleted_rows, 0) + ? WHERE file = ?",
                 (int(now_ms), total, str(entry["file"])))
    if entry.get("hold"):  # the list has done its work: the intervals it names are not this file's
        conn.execute("UPDATE obs_detail_days SET hold = NULL WHERE file = ?", (str(entry["file"]),))
    with contextlib.suppress(sqlite3.Error):
        conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchall()
    log.info("detail: %s: %d rows deleted from observe.db (shipped and verified as %s)", _day_text(lo), total,
             entry["file"], extra={"event": "detail_delete", "file": entry["file"], "rows": total})
    return total


def day_parts(start: int, end: int, blip: int) -> Iterator[tuple[int, float, float, int, int]]:
    """An interval's time per UTC day: (day_ms, covered ms, blip ms, first, last instant inside
    the day). The blips are spread pro rata over the interval, as
    :func:`apab.observe.coverage.coverage_bulk` does when it clips one to a range."""
    if end <= start:
        return
    share = 1.0 - min(max(blip, 0), end - start) / (end - start)
    day = start - start % DAY_MS
    while day < end:
        lo, hi = max(start, day), min(end, day + DAY_MS)
        yield day, (hi - lo) * share, (hi - lo) * (1.0 - share), lo, hi
        day += DAY_MS


def summarize(acc: dict[tuple[str, int], list[Any]], rows: Iterable[tuple[Any, ...]]) -> set[tuple[str, int]]:
    """Add intervals (id, relationship_id, start_ms, end_ms, blip_ms, end_reason) to ``acc``:
    (relationship, UTC day) -> [covered_ms, blip_ms, intervals ended, {reason: n}, first_ms, last_ms].
    Returns the keys that changed."""
    changed: set[tuple[str, int]] = set()

    def row(rid: str, day: int) -> list[Any]:
        changed.add((rid, day))
        return acc.setdefault((rid, day), [0.0, 0.0, 0, {}, None, None])

    for _id, rid, start, end, blip, reason in rows:
        rid, start, end = str(rid), int(start), int(end)
        for day, covered, blips, first, last in day_parts(start, end, int(blip or 0)):
            a = row(rid, day)
            a[0] += covered
            a[1] += blips
            a[4] = first if a[4] is None else min(a[4], first)
            a[5] = last if a[5] is None else max(a[5], last)
        a = row(rid, end - end % DAY_MS)  # the day it ended in (an end at midnight: the day that begins)
        a[2] += 1
        key = str(reason) if reason is not None else ""
        a[3][key] = a[3].get(key, 0) + 1
    return changed


def file_intervals(entry: Mapping[str, Any], table: str = "obs_coverage") -> tuple[int, int, int, frozenset[int]] | None:
    """The intervals of ``table`` a ledger entry's file holds, as (day start, day end, largest
    rowid, the rowids not in it): those that ended in its day with a rowid up to its largest,
    except the ones its ``hold`` names. The set never changes once the file is written (a closed
    interval is not written again; the ones open then are in ``hold``). None: the file has none."""
    top = (entry.get("max_rowid") or {}).get(table)
    if top is None:
        return None
    lo = int(entry["day_ms"])
    return lo, lo + DAY_MS, int(top), frozenset(int(i) for i in (entry.get("hold") or {}).get(table, ()))


def under_way(conn: sqlite3.Connection) -> list[tuple[int, int, int, frozenset[int]]]:
    """For a reader that adds the intervals in ``obs_coverage`` and their summary: the files whose
    summary is in force while their delete is not finished (:func:`file_intervals` of each). An
    interval still in the table that is one of theirs (:func:`in_files`) is counted by the summary
    already and must not be counted again."""
    try:
        rows = conn.execute("SELECT day_ms, max_rowid, hold FROM obs_detail_days WHERE summary_ms IS NOT NULL "
                            "AND deleted_ms IS NULL").fetchall()
    except sqlite3.OperationalError:  # before schema 15: the summary was written with each piece deleted
        return []
    out = []
    for day, tops, hold in rows:
        f = file_intervals({"day_ms": day, "max_rowid": json.loads(tops or "{}"), "hold": json.loads(hold or "{}")})
        if f is not None:
            out.append(f)
    return out


def in_files(files: Iterable[tuple[int, int, int, frozenset[int]]], rowid: int, end_ms: int | None) -> bool:
    """Is this interval (its rowid and end) one of the files' (:func:`under_way`)?"""
    if end_ms is None:
        return False
    return any(lo <= end_ms < hi and rowid <= top and rowid not in held for lo, hi, top, held in files)


def _put_summary(conn: sqlite3.Connection, entry: Mapping[str, Any], top: int, *, now_ms: int,
                 sleep: Callable[[float], None], chunk: int, holds: list[float]) -> None:
    """Before the first interval of a file is deleted: what the laptop still needs of ALL the
    file's intervals goes into ``obs_coverage_days`` (per relationship and UTC day, keyed by the
    file), and is then put in force - ``summary_ms`` and ``deleted_rows`` ("its delete began") of
    the ledger row, one transaction. From that transaction on a reader counts the file's
    intervals through the summary (:data:`SUMMARY_IN_FORCE`) and not those still in the table
    (:func:`under_way`); before it, the other way round. So at every instant each interval counts
    once, none can leave before its summary is in force, and the deletes that follow write
    nothing but the table's own pages (writing the summary's pages with every piece deleted costs a
    third of 209 GB).

    The rows are computed in one read (the file's intervals are a fixed set: :func:`file_intervals`)
    and written in the order of their key, in transactions like the delete's. A run stopped while
    it wrote them left rows that are not in force: this run writes the same rows again (same keys,
    same values) and then puts them in force. A delete that an older version began (``deleted_rows`` set,
    no ``summary_ms``: its rows hold the summary of exactly the intervals gone so far, in force)
    gets the remaining intervals added in ONE transaction with ``summary_ms``."""
    if entry.get("summary_ms") is not None:
        return
    lo, hi = int(entry["day_ms"]), int(entry["day_ms"]) + DAY_MS
    fid = int(entry["id"])
    held = {int(i) for i in (entry.get("hold") or {}).get("obs_coverage", ())}
    began_before = entry.get("deleted_rows") is not None
    acc: dict[tuple[str, int], list[Any]] = {}
    conn.execute("BEGIN")  # one snapshot (a read)
    try:
        if began_before:
            acc = {(str(r[0]), int(r[1])): [float(r[2]), float(r[3]), int(r[4]), json.loads(r[5] or "{}"), r[6], r[7]]
                   for r in conn.execute(f"SELECT relationship_id, day_ms, covered_ms, blip_ms, intervals, ends, first_ms, "  # noqa: S608
                                         f"last_ms FROM {SUMMARY_TABLE} WHERE file_id = ?", (fid,))}
        cur = conn.execute(
            'SELECT rowid, relationship_id, start_ms, end_ms, blip_ms, end_reason FROM "obs_coverage" NOT INDEXED '  # noqa: S608
            f'WHERE rowid <= ? AND end_ms >= ? AND end_ms < ? AND {_MAY_LEAVE["obs_coverage"]} ORDER BY rowid', (top, lo, hi))
        changed: set[tuple[str, int]] = set()
        while True:
            batch = cur.fetchmany(50_000)
            if not batch:
                break
            changed |= summarize(acc, (r for r in batch if r[0] not in held))
    finally:
        conn.execute("COMMIT")
    rows = [(k[0], k[1], fid, a[0], a[1], a[2], json.dumps(a[3], sort_keys=True) if a[3] else None, a[4], a[5])
            for k in sorted(changed) for a in (acc[k],)]
    put = (f"INSERT OR REPLACE INTO {SUMMARY_TABLE} (relationship_id, day_ms, file_id, covered_ms, blip_ms, intervals, "  # noqa: S608
           "ends, first_ms, last_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")
    seek = f"SELECT 1 FROM {SUMMARY_TABLE} WHERE relationship_id = ? AND day_ms = ? AND file_id = ?"  # noqa: S608
    force = "UPDATE obs_detail_days SET summary_ms = ?, deleted_rows = COALESCE(deleted_rows, 0) WHERE id = ?"
    at = 0
    while at < len(rows) or began_before:
        piece = rows if began_before else rows[at:at + int(chunk)]
        # the pages these rows go to (one per relationship, across the whole table once it holds weeks)
        # are read BEFORE the lock is taken: measured with a month of rows, one transaction of 2,000 rows
        # held the lock 150 ms reading them from the disk
        for r in piece:
            conn.execute(seek, r[:3]).fetchone()
        conn.execute("BEGIN IMMEDIATE")
        t0 = time.perf_counter()
        try:
            conn.executemany(put, piece)
            if began_before:
                conn.execute(force, (int(now_ms), fid))
            conn.execute("COMMIT")
        except BaseException:
            with contextlib.suppress(sqlite3.Error):
                conn.execute("ROLLBACK")
            raise
        held_ms = (time.perf_counter() - t0) * 1000.0
        holds.append(held_ms)
        if began_before:
            return
        at += len(piece)
        if held_ms > HOLD_TARGET_MS:
            chunk = max(MIN_CHUNK, int(chunk) // 2)
        elif chunk < DELETE_CHUNK and held_ms < HOLD_TARGET_MS / 4:
            chunk = min(DELETE_CHUNK, int(chunk) * 2)
        if len(holds) % CHECKPOINT_EVERY == 0:
            with contextlib.suppress(sqlite3.Error):
                conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchall()
        sleep(DELETE_PAUSE_S)
    conn.execute(force, (int(now_ms), fid))  # (autocommit: one transaction) in force, and its delete has begun


def _delete_intervals(conn: sqlite3.Connection, entry: Mapping[str, Any], table: str, col: str, top: int, *,
                      sleep: Callable[[float], None], chunk: int, holds: list[float]) -> int:
    """Delete the closed intervals the file holds: those of its day (by their end) that may leave,
    with a rowid up to its largest, EXCEPT the ones the file's ``hold`` names (open, or held back,
    when it was written: they are not in the file). In rowid order, the order of the table's
    pages: a closed interval has no index entry (schema 15), so a piece of rows rewrites the few
    pages they lie on and nothing else. For ``obs_coverage`` the file's summary is in force
    before this runs (:func:`_put_summary`). Each transaction deletes by rowid AND end value and
    rolls back when a row is not found as read. A run stopped half-way continues where the rows
    begin."""
    lo, hi = int(entry["day_ms"]), int(entry["day_ms"]) + DAY_MS
    held = {int(i) for i in (entry.get("hold") or {}).get(table, ())}
    at_id = 0  # the last row looked at
    total = 0
    while True:
        rows = conn.execute(
            f'SELECT rowid, "{col}" FROM "{table}" WHERE rowid > ? AND rowid <= ? AND "{col}" >= ? AND "{col}" < ? '  # noqa: S608
            f'AND {_MAY_LEAVE[table]} ORDER BY rowid LIMIT ?', (at_id, top, lo, hi, int(chunk))).fetchall()
        if not rows:
            break
        at_id = int(rows[-1][0])
        mine = [r for r in rows if r[0] not in held]
        if not mine:
            continue
        conn.execute("BEGIN IMMEDIATE")
        t0 = time.perf_counter()
        try:
            cur = conn.executemany(f'DELETE FROM "{table}" WHERE rowid = ? AND "{col}" = ?',  # noqa: S608
                                   [(r[0], r[1]) for r in mine])
            if cur.rowcount != len(mine):  # a row changed under us: nothing of this piece is touched
                raise sqlite3.IntegrityError(f"{table}: {len(mine)} rows to delete, {cur.rowcount} found")
            conn.execute("COMMIT")
        except BaseException:
            with contextlib.suppress(sqlite3.Error):
                conn.execute("ROLLBACK")
            raise
        held_ms = (time.perf_counter() - t0) * 1000.0
        holds.append(held_ms)
        if held_ms > HOLD_TARGET_MS:
            chunk = max(MIN_CHUNK, int(chunk) // 2)
        elif chunk < DELETE_CHUNK and held_ms < HOLD_TARGET_MS / 4:
            chunk = min(DELETE_CHUNK, int(chunk) * 2)
        total += len(mine)
        if len(holds) % CHECKPOINT_EVERY == 0:
            with contextlib.suppress(sqlite3.Error):
                conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchall()
        sleep(DELETE_PAUSE_S)
    return total


# --------------------------------------------------------------------------------------- roll
def _oldest(conn: sqlite3.Connection, table: str, col: str) -> int | None:
    """The earliest time of a row that may leave (not, e.g., the table's last row: _MAY_LEAVE)."""
    if table in INTERVAL_TABLES:
        (v,) = conn.execute(f'SELECT min("{col}") FROM "{table}" WHERE {_MAY_LEAVE[table]}').fetchone()  # noqa: S608
        return int(v) if isinstance(v, int | float) else None
    # a detail table: the plain minimum (from the index on its time), unless that is the
    # time of the table's last row and of no other: then the next one above it
    (v,) = conn.execute(f'SELECT min("{col}") FROM "{table}"').fetchone()  # noqa: S608
    last = conn.execute(f'SELECT rowid, "{col}" FROM "{table}" ORDER BY rowid DESC LIMIT 1').fetchone()  # noqa: S608
    if last is not None and v == last[1] and conn.execute(
            f'SELECT 1 FROM "{table}" WHERE "{col}" = ? AND rowid != ? LIMIT 1', (v, last[0])).fetchone() is None:  # noqa: S608
        (v,) = conn.execute(f'SELECT min("{col}") FROM "{table}" WHERE "{col}" > ?', (v,)).fetchone()  # noqa: S608
    return int(v) if isinstance(v, int | float) else None


def _first_day(conn: sqlite3.Connection, tables: Mapping[str, str]) -> int | None:
    lows = [v for t, c in tables.items() if (v := _oldest(conn, t, c)) is not None]
    return min(lows) - min(lows) % DAY_MS if lows else None


def roll(db_path: str | os.PathLike[str], archive_dir: str | os.PathLike[str], *, keep_days: float,
         now_ms: int | None = None, export: bool = True, delete: bool = True, dry_run: bool = False,
         sleep: Callable[[float], None] = time.sleep) -> dict[str, Any]:
    """Export the closed days older than ``keep_days`` (``export``) and delete the rows of every
    exported file that was shipped and verified (``delete``); see the module docstring. Returns
    {exported, deleted, waiting (files without a receipt), errors, lock_hold_ms_max}."""
    now = int(time.time() * 1000) if now_ms is None else int(now_ms)
    keep = max(0.0, float(keep_days))  # 0: every closed UTC day
    root = Path(archive_dir)
    cutoff = now - int(keep * DAY_MS)  # a day is exported once it ENDED before this
    out: dict[str, Any] = {"keep_days": keep, "exported": [], "deleted": [], "waiting": [], "errors": [],
                           "would_export": [], "lock_hold_ms_max": 0.0}
    conn = _connect(db_path)
    holds: list[float] = []
    try:
        tables = _tables(conn)
        ledger = _ledger(conn)
        (schema,) = conn.execute("SELECT value FROM obs_meta WHERE key = 'schema_version'").fetchone() or (None,)
        if export:
            day = _first_day(conn, tables)
            while day is not None and day + DAY_MS <= cutoff:
                mine = [e for e in ledger if e["day_ms"] == day]
                # a file of the day waits for its receipt: its rows stay as they are. Once earlier files'
                # rows are deleted, what the day still has (rows that came later) goes into a new file.
                if any(e["deleted_ms"] is None for e in mine):
                    day += DAY_MS
                    continue
                if dry_run:
                    out["would_export"].append(_day_text(day))
                else:
                    try:
                        entry = export_day(conn, root, day, now_ms=now, schema_version=schema)
                    except (DetailError, OSError, sqlite3.Error) as exc:
                        log.error("detail: %s could not be exported: %s", _day_text(day), exc)
                        out["errors"].append({"day": _day_text(day), "error": str(exc)})
                        break
                    if entry is not None:
                        entry["deleted_ms"] = None
                        ledger.append(entry)
                        out["exported"].append({"day": _day_text(day), "file": entry["file"], "rows": entry["rows"],
                                                "file_bytes": entry["file_bytes"]})
                day += DAY_MS
        if delete:
            for e in ledger:
                if e["deleted_ms"] is not None:
                    continue
                if not _receipt_ok(root, e):
                    out["waiting"].append(e["file"])
                    continue
                if any(t in INTERVAL_TABLES and t not in tables for t in e["max_rowid"]):
                    # a file with intervals, and a database whose schema does not roll them off yet (the
                    # code was updated, the observer not started since): its rows wait for the start's
                    # migration, all of them (deleting the others would mark the file done)
                    log.warning("detail: %s holds coverage intervals or universe rows and observe.db is not at this "
                                "code's schema yet: its rows stay until the observer has started once", e["file"])
                    out["waiting"].append(e["file"])
                    continue
                if dry_run:
                    out["deleted"].append({"file": e["file"], "rows": None})
                    continue
                t0, before = time.monotonic(), len(holds)
                try:
                    n = delete_day(conn, e, now_ms=now, sleep=sleep, holds=holds)
                except sqlite3.Error as exc:
                    log.error("detail: deleting the rows of %s failed: %s (the next run continues)", e["file"], exc)
                    out["errors"].append({"file": e["file"], "error": str(exc)})
                    continue
                mine = sorted(holds[before:])
                done = {"file": e["file"], "rows": n, "seconds": round(time.monotonic() - t0, 1),
                        "transactions": len(mine), "lock_hold_ms_median": round(mine[len(mine) // 2], 1) if mine else 0.0,
                        "lock_hold_ms_max": round(mine[-1], 1) if mine else 0.0,
                        "holds_over_target": sum(1 for h in mine if h > HOLD_TARGET_MS)}
                log.info("detail: %s", json.dumps(done))  # how the delete went (a slow night shows here: many small pieces)
                out["deleted"].append({"file": e["file"], "rows": n})
                out.setdefault("delete_files", []).append(done)
    finally:
        conn.close()
    out["lock_hold_ms_max"] = round(max(holds, default=0.0), 1)
    out["delete_transactions"] = len(holds)
    out["lock_hold_ms_median"] = round(sorted(holds)[len(holds) // 2], 1) if holds else 0.0
    out["holds_over_target"] = sum(1 for h in holds if h > HOLD_TARGET_MS)
    return out


# ------------------------------------------------------------------------------------- status
def status(db_path: str | os.PathLike[str], archive_dir: str | os.PathLike[str] | None = None, *,
           count_summary: bool = False) -> dict[str, Any]:
    """What the roll-off did and holds: the first UTC day of detail still in observe.db per table,
    the files exported (deleted from the database or waiting for a receipt), the days rolled off
    and not imported back; the days whose coverage intervals and universe rows left
    (:func:`intervals_gone`; ``count_summary``: with the rows of ``obs_coverage_days``, and the
    first day of closed coverage intervals still here - both read a table whole, which the
    running observer's status does not do: the doctor and ``apab observe detail status`` do)."""
    conn = sqlite3.connect(f"file:{Path(db_path)}?mode=ro", uri=True, timeout=30.0)
    try:
        tables = _tables(conn)
        ledger = _ledger(conn)
        held = {}
        for t, c in tables.items():
            if t in _UNINDEXED and not (count_summary and t == "obs_coverage"):
                continue  # (no index on its end: the running observer's status does not read a whole table for it)
            v = _oldest(conn, t, c)
            if v is not None:
                held[t] = _day_text(v - v % DAY_MS)
        gone = intervals_gone(conn, count=count_summary)
    finally:
        conn.close()
    waiting = [e for e in ledger if e["deleted_ms"] is None]
    shipped_wait = []
    if archive_dir is not None:
        shipped_wait = [e["file"] for e in waiting if not _receipt_ok(Path(archive_dir), e)]
    rolled = [e for e in ledger if e["deleted_ms"] is not None and e["imported_ms"] is None]
    return {
        "held_from": held, "held_from_day": min(held.values()) if held else None,
        "files": len(ledger), "rolled_off_days": sorted({_day_text(e["day_ms"]) for e in rolled}),
        "rolled_off_rows": sum(sum(e["rows"].values()) for e in rolled),
        "waiting_delete": [e["file"] for e in waiting], "waiting_ship": shipped_wait,
        "waiting_ship_bytes": sum(e["file_bytes"] for e in waiting if e["file"] in shipped_wait),
        "last_export_ms": max((e["exported_ms"] for e in ledger), default=None),
        "last_delete_ms": max((e["deleted_ms"] or 0 for e in ledger), default=None) or None,
        "intervals_rolled_off_days": gone["days"], "intervals_summary_rows": gone["summary_rows"],
        "universe_rolled_off_days": gone["universe_days"],
    }


def span(conn: sqlite3.Connection) -> dict[str, Any]:
    """For a study (:func:`apab.observe.analysis.build_report`): the UTC days whose detail rows are
    in files, not in this database (rolled off and not imported), with their files."""
    ledger = _ledger(conn)
    gone = [e for e in ledger if e["deleted_ms"] is not None and e["imported_ms"] is None]
    return {"rolled_off_days": sorted({_day_text(e["day_ms"]) for e in gone}),
            "rolled_off_until_ms": max((e["day_ms"] + DAY_MS for e in gone), default=None),
            "files": [e["file"] for e in gone], "tables": sorted(DETAIL_TABLES),
            "intervals": intervals_gone(conn)}


def intervals_gone(conn: sqlite3.Connection, *, count: bool = False) -> dict[str, Any]:
    """For a reader of the coverage intervals or of the universe change log: the UTC days whose
    closed rows (those that ENDED there) are in files and not in this database - ``days`` for
    ``obs_coverage``, ``universe_days`` for the superseded ``obs_universe`` rows. Read from the
    ledger (no table is scanned: the running observer's status asks too): a file that holds such
    rows, whose delete BEGAN (``deleted_rows`` set, so a delete stopped half-way counts) and that
    was not imported back. ``until_ms``: the end of the last such day (a period that begins there
    or later has every row it needs). ``count``: also ``summary_rows``, the rows of
    ``obs_coverage_days`` (a count over the table)."""
    out: dict[str, Any] = {"days": [], "universe_days": [], "until_ms": None, "files": [], "summary": SUMMARY_TABLE,
                           "summary_rows": None}
    try:
        gone = [(int(d), str(f), json.loads(n or "{}")) for d, f, n in conn.execute(
            "SELECT day_ms, file, rows FROM obs_detail_days WHERE deleted_rows IS NOT NULL AND imported_ms IS NULL "
            "ORDER BY day_ms, id")]
        if count:
            (out["summary_rows"],) = conn.execute(f"SELECT count(*) FROM {SUMMARY_TABLE}").fetchone()  # noqa: S608
    except sqlite3.OperationalError:  # an observe.db before schema 14: nothing has left
        return out
    gone = [g for g in gone if any(t in g[2] for t in INTERVAL_TABLES)]
    out["days"] = sorted({_day_text(d) for d, _f, n in gone if "obs_coverage" in n})
    out["universe_days"] = sorted({_day_text(d) for d, _f, n in gone if "obs_universe" in n})
    out["until_ms"] = max((d + DAY_MS for d, _f, _n in gone), default=None)
    out["files"] = [f for _d, f, _n in gone]
    return out


# ------------------------------------------------------------------------------------- import
def find_files(directory: str | os.PathLike[str]) -> list[Path]:
    """Detail files under ``directory`` (an archive directory, a share's copy, or a flat folder)."""
    d = Path(directory)
    files = {f.path for f in list_detail_files(d)}
    files.update(d.rglob(f"*{DETAIL_SUFFIX}"))
    return sorted(files)


def _rel_of(path: Path, directory: Path) -> str:
    with contextlib.suppress(ValueError):
        return path.relative_to(directory).as_posix()
    return path.name


def import_files(db_path: str | os.PathLike[str], directory: str | os.PathLike[str], *,
                 now_ms: int | None = None) -> dict[str, Any]:
    """Load every detail file under ``directory`` into the observe.db at ``db_path`` (a COPY, not the
    running observer's file). A file whose rows the database still holds (its ledger row not
    deleted) or already imported is skipped; rows of tables with a key that are present already
    are kept (INSERT OR IGNORE). Each file in one transaction."""
    now = int(time.time() * 1000) if now_ms is None else int(now_ms)
    d = Path(directory)
    out: dict[str, Any] = {"imported": [], "skipped": [], "errors": []}
    from apab.observe.store import ObservationStore  # noqa: PLC0415 - migrates a copy made before schema 13

    ObservationStore(db_path).close()
    conn = _connect(db_path)
    try:
        ledger = {e["file"]: e for e in _ledger(conn)}
        tables = _tables(conn)
        tables_all = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        for path in find_files(d):
            rel = _rel_of(path, d)
            e = ledger.get(rel)
            if e is not None and (e["deleted_ms"] is None or e["imported_ms"] is not None):
                out["skipped"].append({"file": rel, "why": "rows in the database" if e["deleted_ms"] is None
                                       else "imported already"})
                continue
            conn.execute("BEGIN IMMEDIATE")  # the whole file or nothing (a fault found half-way undoes it)
            try:
                n = 0
                hdr: dict[str, Any] = {}
                counts: dict[str, int] = {}
                ins: str | None = None
                idx: list[int] = []
                dedupe = False
                for kind, a, b in stream_file(path):
                    if kind == "header":
                        hdr = a
                    elif kind == "table":
                        ins = None
                        if a not in tables:
                            continue
                        have = [r[1] for r in conn.execute(f'PRAGMA table_info("{a}")')]
                        keyed = any(r[5] for r in conn.execute(f'PRAGMA table_info("{a}")'))
                        cols = [c for c in b if c in have]
                        idx = [b.index(c) for c in cols]
                        tcol = tables[a]
                        day0 = int(hdr["day_ms"])
                        # a table with a key: a row that is there already is kept (its key says so). One
                        # without: when the day has rows (a copy taken before the roll-off), only rows
                        # not there yet; the usual case is a day with none
                        # (a file whose rows THIS database's delete removed: exactly its rows are missing, the
                        # day's other rows - held back, or come later - are not in it: no comparing)
                        present = None if keyed or e is not None else conn.execute(
                            f'SELECT 1 FROM "{a}" WHERE "{tcol}" >= ? AND "{tcol}" < ? LIMIT 1',  # noqa: S608
                            (day0, day0 + DAY_MS)).fetchone()
                        dedupe = present is not None
                        ins = f'INSERT OR IGNORE INTO "{a}" ({", ".join(cols)}) '  # noqa: S608
                        if dedupe:
                            same = " AND ".join(f'"{c}" IS ?' for c in cols)
                            ins += (f'SELECT {", ".join("?" * len(cols))} WHERE NOT EXISTS '  # noqa: S608
                                    f'(SELECT 1 FROM "{a}" WHERE {same})')
                        else:
                            ins += f'VALUES ({", ".join("?" * len(cols))})'
                    elif kind == "rows":
                        if ins is None:
                            continue
                        conn.executemany(ins, ([r[i] for i in idx] * (2 if dedupe else 1) for r in b))
                        n += len(b)
                    else:
                        counts = a
                if e is None:
                    sha, size = file_sha256(path)
                    conn.execute("INSERT OR IGNORE INTO obs_detail_days (day_ms, file, sha256, file_bytes, rows, "
                                 "max_rowid, exported_ms) VALUES (?, ?, ?, ?, ?, '{}', ?)",
                                 (int(hdr["day_ms"]), rel, sha, size, json.dumps(counts), int(hdr["exported_ms"])))
                elif SUMMARY_TABLE in tables_all:  # its intervals are back: their summary must not count twice
                    conn.execute(f"DELETE FROM {SUMMARY_TABLE} WHERE file_id = ?", (int(e["id"]),))  # noqa: S608
                conn.execute("UPDATE obs_detail_days SET imported_ms = ? WHERE file = ?", (now, rel))
                conn.execute("COMMIT")
            except DetailError as exc:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                out["errors"].append({"file": rel, "error": str(exc)})
                continue
            except BaseException:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise
            out["imported"].append({"file": rel, "rows": n})
    finally:
        conn.close()
    return out


def iter_rows(path: str | os.PathLike[str], table: str) -> Iterator[dict[str, Any]]:
    """The rows of one table of a detail file as dicts (for a reader that does not import)."""
    f = read_file(path)
    block = f["tables"].get(table)
    if block is None:
        return
    for r in block["rows"]:
        yield dict(zip(block["columns"], r, strict=True))
