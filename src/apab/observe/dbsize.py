"""What observe.db is made of: bytes and rows per table, rows per day, and which tables are
RESULTS (kept for the whole run) and which are TELEMETRY (needed in full for days, not weeks).

``observe.db`` is not shipped anywhere; it grew 0.9 GB a day in the 41-hour dry run (14,000
relationships) and stops taking window samples, size ladders and virtual-position marks past
``observe.max_db_gb``. ``apab observe db-size [--json]`` prints this table on the machine that
runs the observer (read-only; ``dbstat`` walks every page: seconds on a 2 GB file).

Which tables LEAVE (``rolls_off``): the ones the detail roll-off moves to files once their UTC day
is older than ``observe.db_detail_keep_days`` (:mod:`apab.observe.detail`: the detail tables and
the closed coverage intervals). ``growth`` splits the growth per day into what rolls
off (it is in the database for the keep days only) and what STAYS for the whole run: the second
is what fills the file over weeks, and what the doctor's ``observe_db`` projects with.

A delete does not shrink a SQLite file: the pages go to the free list and are reused by later
rows (``freelist`` here); only ``VACUUM`` (a rewrite holding the write lock for the whole file:
not while the observer runs) or ``auto_vacuum = INCREMENTAL`` (set before the first table is
created, or followed by one VACUUM) give them back to the disk.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Mapping
from pathlib import Path
from typing import Any

DAY_MS = 86_400_000

# table -> (class, the column that says when a row was made). RESULTS: what the study reads and
# what the run is for; TELEMETRY: how the observer ran (needed at full detail for days).
TABLES: dict[str, tuple[str, str | None]] = {
    "obs_windows": ("results", "opened_ms"), "obs_samples": ("results", "ts_ms"),
    "obs_ladders": ("results", "ts_ms"), "obs_window_suspensions": ("results", "start_ms"),
    "obs_vpositions": ("results", "opened_ms"), "obs_vp_marks": ("results", "ts_ms"),
    "obs_landscape": ("results", "hour_ms"), "obs_landscape_daily": ("results", "day_ms"),
    "obs_gaps": ("results", "start_ms"), "obs_coverage": ("results", "end_ms"),  # (closed intervals: by their end)
    "obs_coverage_days": ("results", "day_ms"), "obs_detail_days": ("results", "exported_ms"),
    "obs_rel_daily": ("results", "day_ms"), "obs_rel_truth": ("results", "first_seen_ms"),
    "obs_universe": ("results", "loaded_ms"), "obs_sessions": ("results", "started_ms"),
    "obs_panel": ("results", "first_ms"), "obs_panel_rates": ("results", None),
    "obs_panel_rate_history": ("results", "set_ms"), "obs_verify_requests": ("results", "requested_ms"),
    "obs_verify_sample_rates": ("results", "set_ms"), "obs_assignment": ("results", "since_ms"),
    "obs_meta": ("results", None),
    "obs_controller": ("telemetry", "ts_ms"), "obs_sweep": ("telemetry", "ts_ms"),
    "obs_eval_timing": ("telemetry", "minute_ms"), "obs_worker_stats": ("telemetry", "updated_ms"),
    "market_info": ("cache", "fetched_ms"),
}


def _owner(name: str, indexes: Mapping[str, str]) -> str:
    return indexes.get(name, name)


def rolled_tables() -> frozenset[str]:
    """The tables whose rows of closed days leave observe.db (the detail roll-off)."""
    from apab.observe.detail import DETAIL_TABLES, INTERVAL_TABLES  # noqa: PLC0415

    return frozenset(DETAIL_TABLES) | frozenset(INTERVAL_TABLES)


def table_sizes(path: str | Path) -> dict[str, Any]:
    """Per table (its indexes included): bytes, rows, bytes per row, the span of its time column
    and rows per day over it, its class, whether it rolls off; the file's page and free-list
    sizes; ``growth``: MB per day that rolls off and that stays. Read-only."""
    rolled = rolled_tables()
    conn = sqlite3.connect(f"file:{Path(path)}?mode=ro", uri=True, timeout=30.0)
    try:
        page = conn.execute("PRAGMA page_size").fetchone()[0]
        pages = conn.execute("PRAGMA page_count").fetchone()[0]
        free = conn.execute("PRAGMA freelist_count").fetchone()[0]
        vacuum = conn.execute("PRAGMA auto_vacuum").fetchone()[0]
        indexes = {str(n): str(t) for n, t in conn.execute(
            "SELECT name, tbl_name FROM sqlite_master WHERE type = 'index'")}
        try:
            stat = conn.execute("SELECT name, sum(pgsize) FROM dbstat GROUP BY name").fetchall()
        except sqlite3.Error:  # a SQLite built without dbstat: the tables' rows only
            stat = []
        by_table: dict[str, int] = {}
        for name, size in stat:
            owner = _owner(str(name), indexes)
            by_table[owner] = by_table.get(owner, 0) + int(size or 0)
        names = [str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")]
        tables: dict[str, dict[str, Any]] = {}
        for name in names:
            rows = conn.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
            kind, col = TABLES.get(name, ("other", None))
            row: dict[str, Any] = {"class": kind, "rolls_off": name in rolled, "rows": int(rows),
                                   "bytes": by_table.get(name),
                                   "bytes_per_row": round(by_table[name] / rows, 1) if rows and name in by_table else None}
            if col is not None and rows:
                lo, hi = conn.execute(f'SELECT min("{col}"), max("{col}") FROM "{name}"').fetchone()
                if isinstance(lo, int | float) and isinstance(hi, int | float) and hi > lo:
                    days = (hi - lo) / DAY_MS
                    row.update(span_days=round(days, 3))
                    if days >= 1 / 24:
                        row["rows_per_day"] = round(rows / days)
                        if row["bytes"]:
                            row["mb_per_day"] = round(row["bytes"] / 1e6 / days, 2)
            tables[name] = row
    finally:
        conn.close()
    total = page * pages
    classes: dict[str, dict[str, float]] = {}
    for t in tables.values():
        c = classes.setdefault(t["class"], {"bytes": 0, "mb_per_day": 0.0})
        c["bytes"] += t["bytes"] or 0
        c["mb_per_day"] = round(c["mb_per_day"] + (t.get("mb_per_day") or 0.0), 2)
    growth = {"rolls_off_mb_per_day": 0.0, "stays_mb_per_day": 0.0, "rolled_bytes": 0, "kept_bytes": 0}
    for t in tables.values():
        growth["rolls_off_mb_per_day" if t["rolls_off"] else "stays_mb_per_day"] += t.get("mb_per_day") or 0.0
        growth["rolled_bytes" if t["rolls_off"] else "kept_bytes"] += t["bytes"] or 0
    growth = {k: round(v, 2) if isinstance(v, float) else v for k, v in growth.items()}
    return {"path": str(path), "bytes": total, "free_bytes": page * free, "auto_vacuum": int(vacuum),
            "classes": classes, "growth": growth,
            "tables": dict(sorted(tables.items(), key=lambda kv: -(kv[1]["bytes"] or 0)))}


def render(rep: Mapping[str, Any]) -> list[str]:
    lines = [f"{rep['path']}: {rep['bytes'] / 1e9:.2f} GB ({rep['free_bytes'] / 1e6:.0f} MB free for reuse; "
             f"auto_vacuum {rep['auto_vacuum']})"]
    for k, c in sorted(rep["classes"].items()):
        lines.append(f"  {k}: {c['bytes'] / 1e6:,.0f} MB, about {c['mb_per_day']:,.0f} MB/day")
    g = rep.get("growth")
    if g:
        lines.append(f"  rolls off to files after observe.db_detail_keep_days (marked *): {g['rolled_bytes'] / 1e6:,.0f} MB "
                     f"here now, about {g['rolls_off_mb_per_day']:,.0f} MB/day; stays for the whole run: "
                     f"{g['kept_bytes'] / 1e6:,.0f} MB, about {g['stays_mb_per_day']:,.0f} MB/day")
    lines.append(f"  {'table':28s} {'class':9s} {'MB':>9s} {'rows':>12s} {'B/row':>7s} {'MB/day':>8s} {'rows/day':>10s}")
    for name, t in rep["tables"].items():
        b = t["bytes"]
        mark = name + ("*" if t.get("rolls_off") else "")
        lines.append(f"  {mark:28s} {t['class']:9s} {(b or 0) / 1e6:9.1f} {t['rows']:12,d} "
                     f"{t['bytes_per_row'] or 0:7.0f} {t.get('mb_per_day', 0):8.1f} {t.get('rows_per_day', 0):10,d}")
    return lines
