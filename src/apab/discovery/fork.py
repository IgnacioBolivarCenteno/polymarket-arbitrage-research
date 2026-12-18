"""A fork of the discovery catalog: ``apab discover fork --into PATH --label NAME``.

A second proposer (the Opus pass of profile ``opus_all_x1``) works on a COPY of the run's
catalog, so that the running observation never sees its relationships and a later merge can tell
who found what. The copy is made with SQLite's online backup from a read-only connection: the
source file is never written. A consistent snapshot is copied even while another process (the
nightly job) writes the source: in WAL mode readers and the writer do not block each other, the
copy holds what was committed when it started, and the source's WAL can only not be
checkpointed past the copy while it runs (a few seconds).

Reset in the COPY only (each harmless, see ``docs/discovery_fork.md``):

- ``discovery_seen`` rows other than the title screen's calls (``screen:...``): the "group
  analysed" marks are not per model, so on a copy the second proposer would find every group of
  the first one seen. The screen's marks, ``screen_pairs`` and ``screen_events`` stay (its work
  is model independent and paid for).
- ``llm_calls``: a fresh cost history (the day's cap, the run cap's estimates) and call window
  (``max_calls_per_window``) for the fork. ``proposer_events.call_ids`` and
  ``relationship_provenance.call_id`` of the rows copied keep pointing at the deleted ids; the
  table is AUTOINCREMENT, so no new call ever reuses one of them (the copy keeps
  ``sqlite_sequence``), and nothing reads a call through those ids but the sample report, which
  reads the fork's own new events.
- kv entries of the per-group bookkeeping (``BUDGET_ATTEMPTS_KV``, ``FAILED_RUNS_KV``,
  ``REOPENED_KV``, ``TOP_REPLY_KV``): counts and replies of the first proposer's analyses.

Kept: every relationship with its status and provenance (a proposal with the same id is "found
too" at once), proposer events, analysed group members (``covering_group`` filters by model),
verdict templates, the catalog. Written: ``kv["catalog.fork"]`` = {from, at, label,
max_proposer_event, max_relationship_rowid}: the baseline of a later merge.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from apab.discovery.pipeline import BUDGET_ATTEMPTS_KV, FAILED_RUNS_KV, REOPENED_KV, TOP_REPLY_KV
from apab.storage.db import SCREEN_CALL_PREFIX, Database, utc_now_iso

FORK_KV = "catalog.fork"
RESET_KV_PREFIXES = (BUDGET_ATTEMPTS_KV, FAILED_RUNS_KV, REOPENED_KV, TOP_REPLY_KV)
_SIDE_FILES = ("-wal", "-shm", "-journal")


class ForkError(ValueError):
    """The fork was refused (nothing written)."""


def _size(path: Path) -> int:
    """Bytes of a database file and its WAL."""
    return sum(p.stat().st_size for p in (path, Path(f"{path}-wal")) if p.exists())


def fork_catalog(source: str | Path, into: str | Path, *, label: str, data_dir: str | Path | None = None,
                 busy_timeout_s: float = 60.0) -> dict[str, Any]:
    """Copy the catalog ``source`` to ``into`` and reset the copy's per-proposer bookkeeping
    (module docstring). Refuses (``ForkError``, nothing written) when ``source`` is missing,
    ``into`` (or a WAL / journal of it) exists, is ``source``, or lies directly in ``data_dir``
    (the source's data directory: its discovery lock, logs and observe.db are the run's). Returns
    what was copied and reset."""
    src = Path(source).expanduser().resolve()
    dst = Path(into).expanduser().absolute()
    if not label.strip():
        raise ForkError("--label must not be empty")
    if not src.is_file():
        raise ForkError(f"no catalog at {src}")
    if dst.resolve() == src:
        raise ForkError(f"--into {dst} is the source catalog itself")
    if data_dir is not None and dst.parent.resolve() == Path(data_dir).expanduser().resolve():
        raise ForkError(f"--into {dst} lies in the source's data directory: give the fork a directory of its own")
    if dst.exists() or any(Path(f"{dst}{s}").exists() for s in _SIDE_FILES):
        raise ForkError(f"--into {dst} exists: a fork is made once, into a new file")
    dst.parent.mkdir(parents=True, exist_ok=True)
    reader = sqlite3.connect(f"{src.as_uri()}?mode=ro", uri=True, timeout=busy_timeout_s)
    try:
        writer = sqlite3.connect(str(dst))
        try:
            reader.backup(writer)  # one step: a consistent snapshot of what was committed
        finally:
            writer.close()
    except BaseException:
        for s in ("", *_SIDE_FILES):  # only what this call created (dst did not exist before)
            Path(f"{dst}{s}").unlink(missing_ok=True)
        raise
    finally:
        reader.close()
    db = Database(dst)
    try:
        return _reset(db, src, dst, label.strip())
    finally:
        db.close()


def _reset(db: Database, src: Path, dst: Path, label: str) -> dict[str, Any]:
    with db.transaction() as c:
        n = len(SCREEN_CALL_PREFIX)
        seen = c.execute("DELETE FROM discovery_seen WHERE substr(key, 1, ?) != ?", (n, SCREEN_CALL_PREFIX)).rowcount
        screen_marks = c.execute("SELECT COUNT(*) FROM discovery_seen").fetchone()[0]
        calls = c.execute("DELETE FROM llm_calls").rowcount
        kv = {p: c.execute("DELETE FROM kv WHERE substr(key, 1, ?) = ?", (len(p), p)).rowcount
              for p in RESET_KV_PREFIXES}
        row = c.execute("SELECT (SELECT COALESCE(MAX(id), 0) FROM proposer_events), "
                        "(SELECT COALESCE(MAX(rowid), 0) FROM relationships), (SELECT COUNT(*) FROM relationships), "
                        "(SELECT COUNT(*) FROM screen_pairs), (SELECT COUNT(*) FROM screen_events), "
                        "(SELECT COUNT(*) FROM relationship_provenance)").fetchone()
        baseline = {"from": str(src), "at": utc_now_iso(), "label": label, "max_proposer_event": int(row[0]),
                    "max_relationship_rowid": int(row[1])}
        c.execute("INSERT INTO kv(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                  (FORK_KV, json.dumps(baseline, sort_keys=True)))
    db.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    return {"source": str(src), "into": str(dst), "source_bytes": _size(src), "fork_bytes": _size(dst),
            "baseline": baseline,
            "kept": {"relationships": int(row[2]), "provenance_rows": int(row[5]), "screen_pairs": int(row[3]),
                     "screen_events": int(row[4]), "screen_call_marks": int(screen_marks)},
            "reset": {"group_marks": int(seen), "llm_calls": int(calls), "kv": kv}}


def fork_baseline(db: Database) -> dict[str, Any] | None:
    """``kv["catalog.fork"]`` of a fork (None: not a fork)."""
    raw = db.get_kv(FORK_KV)
    return json.loads(raw) if raw else None


# ------------------------------------------------------------------------------------ refresh

# What `apab discover fork-refresh` copies from the run's catalog, nothing else (never relationships,
# provenance, proposer events, group marks, kv, llm_calls): (table, key columns)
REFRESH_TABLES = (("events", ("event_id",)), ("markets", ("condition_id",)), ("screen_events", ("event_id",)),
                  ("screen_pairs", ("event_a", "event_b")))


def _columns(conn: sqlite3.Connection, schema: str, table: str) -> list[str]:
    return [r[1] for r in conn.execute(f"PRAGMA {schema}.table_info({table})")]


def refresh_fork(fork_db: str | Path, source: str | Path, *, any_source: bool = False,
                 busy_timeout_s: float = 60.0) -> dict[str, Any]:
    """Bring the catalog side of the fork ``fork_db`` up to the run's catalog ``source`` (opened
    read-only, never written): ``events`` and ``markets`` (new rows, and rows that differ:
    the source's row wins), ``market_clarification_checks`` (the later check time wins), the
    title screen's work (``screen_events``, ``screen_pairs``: new and differing rows,
    ``discovery_seen`` rows of the ``screen:`` prefix: new ones). One transaction, the source
    read in one snapshot. Refuses (``ForkError``, nothing written) a catalog that is not a fork,
    the fork itself as source, and a source other than the one the fork was made from unless
    ``any_source``. Returns the rows written per table."""
    dst = Path(fork_db).expanduser().resolve()
    src = Path(source).expanduser().resolve()
    if not src.is_file():
        raise ForkError(f"no catalog at {src}")
    if src == dst:
        raise ForkError("--from is the fork itself")
    conn = sqlite3.connect(dst.as_uri(), uri=True, timeout=busy_timeout_s, isolation_level=None)
    try:
        row = conn.execute("SELECT value FROM kv WHERE key = ?", (FORK_KV,)).fetchone()
        if row is None:
            raise ForkError(f"{dst} is not a fork (no kv {FORK_KV}): fork-refresh is run with the FORK's config")
        made_from = Path(str(json.loads(row[0]).get("from") or "")).expanduser()
        if not any_source and made_from.resolve() != src:
            raise ForkError(f"the fork was made from {made_from}, not {src} (--any-source to refresh from it anyway)")
        conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_s * 1000)}")
        conn.execute("ATTACH DATABASE ? AS src", (f"{src.as_uri()}?mode=ro",))
        counts: dict[str, int] = {}
        conn.execute("BEGIN IMMEDIATE")
        try:
            for table, keys in REFRESH_TABLES:
                cols = [c for c in _columns(conn, "src", table) if c in set(_columns(conn, "main", table))]
                names = ", ".join(cols)
                differs = " OR ".join(f"m.{c} IS NOT s.{c}" for c in cols if c not in keys) or "0"
                join = " AND ".join(f"m.{k} = s.{k}" for k in keys)
                update = ", ".join(f"{c} = excluded.{c}" for c in cols if c not in keys)
                counts[table] = conn.execute(
                    f"INSERT INTO main.{table} ({names}) SELECT {', '.join('s.' + c for c in cols)} FROM src.{table} s "
                    f"LEFT JOIN main.{table} m ON {join} WHERE m.{keys[0]} IS NULL OR {differs} "
                    f"ON CONFLICT({', '.join(keys)}) DO UPDATE SET {update}").rowcount
            counts["market_clarification_checks"] = conn.execute(
                "INSERT INTO main.market_clarification_checks (condition_id, checked_ms) SELECT s.condition_id, "
                "s.checked_ms FROM src.market_clarification_checks s LEFT JOIN main.market_clarification_checks m "
                "ON m.condition_id = s.condition_id WHERE m.condition_id IS NULL OR m.checked_ms < s.checked_ms "
                "ON CONFLICT(condition_id) DO UPDATE SET checked_ms = MAX(checked_ms, excluded.checked_ms)").rowcount
            n = len(SCREEN_CALL_PREFIX)
            counts["discovery_seen (screen:)"] = conn.execute(
                "INSERT OR IGNORE INTO main.discovery_seen (key, ts, result) SELECT key, ts, result FROM "
                "src.discovery_seen WHERE substr(key, 1, ?) = ?", (n, SCREEN_CALL_PREFIX)).rowcount
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        newest = conn.execute("SELECT MAX(checked_ms) FROM src.market_clarification_checks").fetchone()[0]
        conn.execute("DETACH DATABASE src")
    finally:
        conn.close()
    return {"fork": str(dst), "source": str(src), "rows": counts, "newest_check_ms": newest, "at": utc_now_iso()}


def strength_keys(db: Database, settings: Any, strength: str) -> set[str]:
    """Keys of the unseen screened-pair groups of one strength ("likely" / "possible"), ranked
    with the profile's settings: ``apab discover llm --strength`` analyses only these (as
    ``--sample`` does: no title screen; a later run with the same strength goes on)."""
    from apab.discovery.candidates import pair_strength, ranked_candidate_groups  # noqa: PLC0415

    if strength not in ("likely", "possible"):
        raise ForkError(f"--strength {strength!r}: likely or possible")
    return {g.key for g in ranked_candidate_groups(db, settings) if pair_strength(g) == strength
            and not db.was_seen(g.key)}
