"""``apab observe doctor``: the preflight and health check of an observation run.

Read-only. It never starts the observer, never takes its locks, never reads a key or touches an
order, and writes nothing outside the data directory except the small probe file of the
shipping check, written to the shipping destination and deleted again. Each check is a small
pure function of its inputs (``check_*``), so the tests need no network and no real machine;
the ``read_*`` / ``probe_*`` helpers gather those inputs. :func:`run_checks` puts them together;
the CLI (:mod:`apab.observe.ops_cli`) prints one line per check (``OK`` / ``WARN`` / ``FAIL``,
what was seen, and what to do) or ``--json``, and exits 1 when any check failed.

The only network call is the clock check (CLOB ``GET /time``, through
:func:`apab.polymarket.feed_health.sample_server_clock`); ``offline`` skips it.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import os
import secrets
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from apab.observe.status import (
    JUDGE_OPEN_LABEL,
    STALE_INTERVALS,
    STATUS_FILENAME,
    SUPERVISOR_FILENAME,
    assess,
    judge_open_view,
    lock_held,  # (the flock probe lives with the hold's reader: the coordinator and this check share it)
    observe_dir,
    pid_alive,
    read_json,
    reload_hold_state,
)

OK, WARN, FAIL = "OK", "WARN", "FAIL"
LEVELS = (OK, WARN, FAIL)
GB = 1_000_000_000
HOUR_MS = 3_600_000
DAY_MS = 86_400_000
CATALOG_STALE_H = 36.0  # a catalog synced longer ago than this is out of date (the daily job syncs it)
DEFAULT_ARCHIVE_GB_PER_DAY = 10.0  # when there is neither a measured rate nor a token count to estimate one
# a multi-day trial: 4.70 GB/day on disk for a panel of 3,964 archived tokens (`apab archive status`)
ARCHIVE_GB_PER_DAY_PER_1000_ARCHIVED_TOKENS = 1.19
ARCHIVE_GB_PER_DAY_PER_1000_TOKENS = 1.7  # a live test: 433 MB in 65 min at 5,000 tokens (zstd 9)
SOCKET_MARGIN = 64  # open files besides the feed's sockets (database, logs, HTTP pool, ...)
CLOCK_WARN_MS = 500.0
CLOCK_FAIL_MS = 5000.0
CLOCK_SAMPLES = 4  # CLOB /time samples, 1.125 s apart (about 4 s)
SECRET_ENV = ("POLYMARKET_PRIVATE_KEY", "POLYMARKET_API_KEY", "POLYMARKET_API_SECRET", "POLYMARKET_API_PASSPHRASE")
OBSERVE_DB = "observe.db"  # apab.observe.runtime.observe_db_path (not imported: it pulls the runtime)
PARTITION_KEY = "event:"  # obs_panel.panel_key of a negRisk partition (apab.observe.panel.panel_key)
MONITOR_LOCK = "monitor.lock"  # apab.runtime.core.MONITOR_LOCK_FILENAME (not imported: it pulls the runtime)
LAUNCHD_LABELS = ("com.apab.observe", "com.apab.daily")
BAD_LEVELS = ("overloaded", "emergency")  # controller levels that call for attention
LOW_USABLE_SHARE = 0.9
# One address and the exchange (measured): 458 connections up, every further handshake answered HTTP 429.
CONNECTIONS_FAIL = 400  # planned above this: FAIL whatever polymarket.ws_max_connections says
RESTARTS_WARN_24H = 3


@dataclass(slots=True)
class Check:
    name: str
    level: str  # OK / WARN / FAIL
    detail: str  # what was seen
    remedy: str = ""  # what to do (empty when nothing)
    data: dict[str, Any] = field(default_factory=dict)  # the numbers behind it (--json)


def _ok(name: str, detail: str, **data: Any) -> Check:
    return Check(name, OK, detail, "", data)


# ------------------------------------------------------------------------------------- settings


def check_settings(settings: Any, error: str | None, env: Mapping[str, str], config_path: str | None) -> list[Check]:
    """Settings load and validate; no key is set where a command could
    pick it up (the observer must run without keys: FAIL if one is)."""
    if settings is None:
        return [Check("settings", FAIL, f"the settings do not load: {error}",
                      "fix config.toml (compare with config.example.toml), then run the doctor again")]
    out = [_ok("settings", f"loaded from {config_path}" if config_path else "no config file: built-in defaults",
               config=config_path)]
    if config_path is None:
        out[0] = Check("settings", WARN, "no config file found: built-in defaults (data directory ./data)",
                       "create config.toml from config.example.toml and pass it with --config or APAB_CONFIG")
    keys = [name for name in SECRET_ENV if env.get(name, "").strip()]  # only whether set; values are never read
    out.append(Check("keys", FAIL, "key / API secret variable(s) set in this environment: " + ", ".join(keys),
                     "unset them in this shell and in the LaunchAgent environment: the observer runs without keys",
                     {"set": keys})
               if keys else _ok("keys", "no private key or API secret is set"))
    if getattr(settings.discovery, "verify_requests_change_status", False):
        out.append(Check("verify_status", WARN, "discovery.verify_requests_change_status = true: verifier answers "
                         "change relationship statuses during the run",
                         "set it back to false (docs/observe_runbook.md, what must never be done)"))
    return out


# ------------------------------------------------------------------------------------- catalog


def _iso_ms(value: Any) -> int | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)
    except ValueError:
        return None


def _provenance(source: str) -> str:
    src = (source or "").strip()
    if src.startswith(("code:", "auto:")):
        return "code"
    if src.startswith("import:"):
        return src
    if src.startswith("llm"):
        return "llm"
    return "other"


def _connect_ro(path: Path, timeout: float = 5.0) -> sqlite3.Connection:
    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=timeout)
    conn.row_factory = sqlite3.Row
    return conn


def _tables(conn: sqlite3.Connection) -> set[str]:
    return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}


def read_catalog(path: Path, statuses: Iterable[str]) -> dict[str, Any] | None:
    """What the catalog holds (read-only): the latest market update (the last sync), open
    markets, relationships by status and, among the observed statuses, by provenance. None
    when the file does not exist."""
    if not path.is_file():
        return None
    wanted = {str(s) for s in statuses}
    conn = _connect_ro(path)
    try:
        tables = _tables(conn)
        if not {"markets", "relationships"} <= tables:
            return {"path": str(path), "error": "not an apab catalog (no markets / relationships table)"}
        last = conn.execute("SELECT MAX(updated_at) FROM markets").fetchone()[0]
        open_markets = conn.execute("SELECT COUNT(*) FROM markets WHERE active = 1 AND closed = 0").fetchone()[0]
        by_status: dict[str, int] = {}
        by_provenance: dict[str, int] = {}
        for r in conn.execute("SELECT status, source FROM relationships"):
            status = str(r["status"])
            by_status[status] = by_status.get(status, 0) + 1
            if status in wanted:
                p = _provenance(str(r["source"] or ""))
                by_provenance[p] = by_provenance.get(p, 0) + 1
        return {"path": str(path), "last_sync_ms": _iso_ms(last), "open_markets": int(open_markets),
                "by_status": dict(sorted(by_status.items())), "by_provenance": dict(sorted(by_provenance.items()))}
    except sqlite3.Error as exc:
        return {"path": str(path), "error": f"{type(exc).__name__}: {exc}"}
    finally:
        conn.close()


def check_catalog(info: Mapping[str, Any] | None, statuses: Iterable[str], now_ms: int) -> list[Check]:
    """The catalog exists, was synced in the last ``CATALOG_STALE_H`` hours and holds open markets
    and relationships of the observed statuses (FAIL when there is nothing to observe)."""
    if info is None:
        return [Check("catalog", FAIL, "no catalog database (general.db_path)", "run `apab catalog sync`, then "
                      "`apab daily` (it adds the code-layer relationships)")]
    if info.get("error"):
        return [Check("catalog", FAIL, f"catalog {info.get('path')} unreadable: {info['error']}",
                      "check general.db_path; do not run two syncs at once")]
    wanted = [str(s) for s in statuses]
    observed = sum(int(info["by_status"].get(s, 0)) for s in wanted)
    counts = ", ".join(f"{k} {v:,}" for k, v in info["by_status"].items()) or "none"
    prov = ", ".join(f"{k} {v:,}" for k, v in info["by_provenance"].items()) or "none"
    out: list[Check] = []
    last = info.get("last_sync_ms")
    age_h = None if last is None else (now_ms - last) / HOUR_MS
    if age_h is None:
        out.append(Check("catalog_sync", FAIL, "the catalog holds no market", "run `apab catalog sync`"))
    elif age_h > CATALOG_STALE_H:
        out.append(Check("catalog_sync", WARN, f"last catalog sync {age_h:.0f} h ago",
                         "run `apab daily` (or `apab catalog sync`); check the daily job's log", {"age_h": age_h}))
    else:
        out.append(_ok("catalog_sync", f"last catalog sync {age_h:.1f} h ago", age_h=round(age_h, 2)))
    data = {"open_markets": info["open_markets"], "by_status": info["by_status"], "by_provenance": info["by_provenance"],
            "observed": observed}
    if not info["open_markets"] or not observed:
        out.append(Check("catalog", FAIL, f"nothing to observe: {info['open_markets']:,} open market(s), {observed:,} "
                         f"relationship(s) in {'/'.join(wanted)} (by status: {counts})",
                         "run `apab daily` (sync + code-layer discovery); check observe.statuses", data))
    else:
        out.append(Check("catalog", OK, f"{info['open_markets']:,} open markets; relationships {counts}; observed "
                         f"by provenance: {prov}", "", data))
    return out


# ------------------------------------------------------------------------------------- panel and sample rates


def read_observe_db(path: Path) -> dict[str, Any] | None:
    """The panel and the verification sample rates recorded in observe.db (read-only): members
    by stratum, the rate in force per stratum, the sample rate per group (with when it was set)
    and the panel members per group. None when observe.db does not exist yet."""
    from apab.observe.verify_requests import sample_group  # noqa: PLC0415

    if not path.is_file():
        return None
    conn = _connect_ro(path)
    try:
        tables = _tables(conn)
        rates: dict[str, float] = {}
        strata: dict[str, dict[str, Any]] = {}
        members_by_group: dict[str, int] = {}
        keys_by_group: dict[str, set[str]] = {}
        if {"obs_panel", "obs_panel_rates"} <= tables:
            rates = {str(r[0]): float(r[1]) for r in conn.execute("SELECT stratum, pi FROM obs_panel_rates")}
            for stratum, u, key in conn.execute("SELECT stratum, u, panel_key FROM obs_panel"):
                s = strata.setdefault(str(stratum), {"relationships": 0, "members": 0,
                                                     "pi": rates.get(str(stratum), 0.0)})
                s["relationships"] += 1
                if float(u) < s["pi"]:
                    s["members"] += 1
                    g = sample_group(str(stratum))
                    members_by_group[g] = members_by_group.get(g, 0) + 1
                    if key and not str(key).startswith(PARTITION_KEY):  # a negRisk partition is never sampled
                        keys_by_group.setdefault(g, set()).add(str(key))
        sample: dict[str, dict[str, Any]] = {}
        if "obs_verify_sample_rates" in tables:
            for r in conn.execute("SELECT grp, q, set_ms, keys, target, reason FROM obs_verify_sample_rates "
                                  "ORDER BY set_ms, id"):
                prev = sample.get(str(r["grp"]))
                sample[str(r["grp"])] = {"q": float(r["q"]), "set_ms": r["set_ms"], "keys": r["keys"],
                                         "target": r["target"], "reason": r["reason"],
                                         "changes": (prev["changes"] + 1) if prev else 1}
        schema = None
        if "obs_meta" in tables:
            row = conn.execute("SELECT value FROM obs_meta WHERE key = 'schema_version'").fetchone()
            schema = row[0] if row else None
        return {"path": str(path), "schema_version": schema, "strata": dict(sorted(strata.items())),
                "sample_rates": dict(sorted(sample.items())), "members_by_group": dict(sorted(members_by_group.items())),
                "keys_by_group": {g: len(k) for g, k in sorted(keys_by_group.items())}}
    except sqlite3.Error as exc:
        return {"path": str(path), "error": f"{type(exc).__name__}: {exc}"}
    finally:
        conn.close()


def sample_rate_rows(info: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    """One row per verification group: q in force, panel members now (relationships) and their
    sample keys (panel keys that need a judgement: negRisk partitions are never sampled), the
    expected sample size (q x keys), when and why the rate was set."""
    if not info or info.get("error"):
        return []
    members = info.get("members_by_group") or {}
    keys = info.get("keys_by_group") or {}
    rows = []
    for g in sorted(set(members) | set(info.get("sample_rates") or {})):
        r = (info.get("sample_rates") or {}).get(g) or {}
        q = r.get("q")
        n, k = int(members.get(g, 0)), int(keys.get(g, 0))
        rows.append({"group": g, "q": q, "members": n, "keys": k, "expected": None if q is None else q * k,
                     "set_ms": r.get("set_ms"), "reason": r.get("reason"), "keys_when_set": r.get("keys"),
                     "changes": r.get("changes", 0)})
    return rows


def check_panel(info: Mapping[str, Any] | None, panel_rates: Mapping[str, float], per_group: int,
                code_schema: int | None = None) -> list[Check]:
    """observe.db's schema, the panel (members by stratum) and the verification sample rates:
    WARN for a group whose rate is 1.0 although it has more than twice ``verify_sample_per_group``
    sample keys (the panel members it samples among; the rate was fixed while the group was
    small; `apab observe sample-rate set` changes it)."""
    if info is None:
        return [_ok("panel", "no observe.db yet: the panel and the sample rates are recorded at the first run"
                    + ("" if panel_rates else " (observe.panel_rates is empty: no panel)"))]
    if info.get("error"):
        return [Check("panel", FAIL, f"observe.db unreadable: {info['error']}",
                      "is another program writing it? do not edit observe.db by hand")]
    strata = info.get("strata") or {}
    out: list[Check] = []
    stored, code = info.get("schema_version"), code_schema
    if stored is not None and code is not None and str(stored).isdigit() and int(stored) > int(code):
        out.append(Check("observe_db", WARN, f"observe.db schema {stored} was written by newer code (this "
                         f"checkout: {code})", "pull the branch before starting (docs/observe_runbook.md, updating)",
                         {"schema_version": stored, "code_schema": code}))
    else:
        out.append(_ok("observe_db", f"schema {stored or '-'} (this code: {code if code is not None else '-'})",
                       schema_version=stored, code_schema=code))
    if not strata:
        level = WARN if panel_rates else OK
        out.append(Check("panel", level, "no panel recorded in observe.db" + (" although observe.panel_rates is set"
                                                                              if panel_rates else ""),
                         "it is recorded at the next start of the observer" if panel_rates else "",
                         {"strata": {}}))
    else:
        members = sum(s["members"] for s in strata.values())
        by = ", ".join(f"{k} {s['members']}" for k, s in strata.items() if s["members"])
        out.append(_ok("panel", f"{members:,} member(s) in {len(strata)} strata, rates stored ({by or 'none'})",
                       strata=strata))
    rows = sample_rate_rows(info)
    if not rows:
        out.append(_ok("sample_rates", "no verification sample rate recorded yet (set at the first universe load)"))
        return out
    small = [r for r in rows if r["q"] == 1.0 and r["keys"] > 2 * per_group]
    text = ", ".join(f"{r['group']} q={r['q']:.4g} ({r['keys']} keys, {r['members']} members)" if r["q"] is not None
                     else f"{r['group']} rate not fixed yet ({r['keys']} keys)" for r in rows)
    if small:
        names = ", ".join(f"{r['group']} ({r['keys']} keys)" for r in small)
        out.append(Check("sample_rates", WARN, f"rate 1.0 fixed while small, now > {2 * per_group} keys: {names}",
                         f"between tests, `apab observe sample-rate set <group> {per_group}/<keys>` "
                         "(see `apab observe sample-rate list`); never edit the table", {"rows": rows}))
    else:
        out.append(Check("sample_rates", OK, text, "", {"rows": rows}))
    return out


# ------------------------------------------------------------------------------------- disk


DB_GB_PER_DAY_PER_1000_RELATIONSHIPS = 0.065  # the dry run: 0.9 GB a day with 14,000 relationships
DB_WARN_DAYS = 7.0  # observe_db: WARN when the database reaches observe.max_db_gb within this many days


def db_growth_gb_per_day(status: Mapping[str, Any] | None, relationships: int | None) -> tuple[float, str]:
    """observe.db's growth: the running observer's measured one (status ``storage``),
    else an estimate from the relationships (:data:`DB_GB_PER_DAY_PER_1000_RELATIONSHIPS`)."""
    st = (status or {}).get("storage") if isinstance(status, Mapping) else None
    g = _num(st.get("observe_db_growth_mb_per_day")) if isinstance(st, Mapping) else None
    if g is not None and g > 0:
        return g / 1000.0, f"measured, {st.get('observe_db_growth_basis')}"
    if relationships:
        return relationships / 1000.0 * DB_GB_PER_DAY_PER_1000_RELATIONSHIPS, \
            f"estimated for {relationships:,} relationships"
    return 0.0, "unknown"


def _db_used_and_detail(path: Path, settings: Any) -> tuple[int | None, dict[str, Any] | None]:
    """observe.db's bytes in use (pages not free, + WAL) and the detail roll-off's state."""
    if not path.is_file():
        return None, None
    used = None
    try:
        conn = _connect_ro(path)
        try:
            page = conn.execute("PRAGMA page_size").fetchone()[0]
            used = page * (conn.execute("PRAGMA page_count").fetchone()[0] - conn.execute("PRAGMA freelist_count").fetchone()[0])
        finally:
            conn.close()
        with contextlib.suppress(OSError):
            used += os.path.getsize(str(path) + "-wal")
    except sqlite3.Error:
        used = None
    held = None
    with contextlib.suppress(Exception):
        from apab.observe.archive import archive_directory  # noqa: PLC0415
        from apab.observe.detail import status as detail_status  # noqa: PLC0415

        held = detail_status(path, archive_directory(settings))
    return used, held


DETAIL_LATE_DAYS = 2.0  # observe_db: WARN when the detail held is this many days older than db_detail_keep_days


ROLL_WAIT_DAYS = 1.5  # besides the keep days: the running UTC day and a night's ship before a day's rows leave


def roll_projection(sizes: Mapping[str, Any] | None, used_gb: float, cap_gb: float, keep_days: float
                    ) -> dict[str, float] | None:
    """Days until observe.db reaches its limit when the roll-off works: only what STAYS fills
    it (``apab.observe.dbsize``'s ``growth``, by table), above the rows that wait for their turn to
    leave (the growth that rolls off x (keep days + :data:`ROLL_WAIT_DAYS`)). None when the sizes
    cannot say (no ``dbstat``, no table an hour old)."""
    g = sizes.get("growth") if isinstance(sizes, Mapping) else None
    if not isinstance(g, Mapping) or not (g.get("rolls_off_mb_per_day") or g.get("stays_mb_per_day")):
        return None
    rolls, stays = float(g["rolls_off_mb_per_day"]) / 1000.0, float(g["stays_mb_per_day"]) / 1000.0
    waiting = rolls * (max(0.0, keep_days) + ROLL_WAIT_DAYS)
    kept_now = max(0.0, used_gb - float(g.get("rolled_bytes") or 0) / GB)
    room = cap_gb - kept_now - waiting
    days = 0.0 if room <= 0 else (room / stays if stays > 0 else math.inf)
    return {"rolls_off_gb_per_day": round(rolls, 3), "stays_gb_per_day": round(stays, 3),
            "waiting_gb": round(waiting, 3), "days": days}


def check_observe_db(db_bytes: int | None, observe: Any, gb_per_day: float, how: str, *, used_bytes: int | None = None,
                     detail: Mapping[str, Any] | None = None, status: Mapping[str, Any] | None = None,
                     sizes: Callable[[], Mapping[str, Any] | None] | None = None) -> list[Check]:
    """observe.db against ``observe.max_db_gb`` (the bytes IN USE: the roll-off's freed pages
    are reused): past it the size guard drops detail (each tier under a ``detail_dropped`` gap):
    FAIL. WARN when the limit is less than :data:`DB_WARN_DAYS` away at the growth (the measured
    growth of the bytes in use: with the roll-off working, the summaries' growth only), or when the
    roll-off lags (detail held well past ``db_detail_keep_days``, files waiting for a ship).
    The measured growth is everything written (before the first roll-off, and for a day after
    each start): when IT says the limit is near, ``sizes`` (the table sizes, read only then: it
    walks the file) splits it into what rolls off and what stays, and the limit is projected with
    what stays (:func:`roll_projection`)."""
    if db_bytes is None:
        return []
    cap = float(observe.max_db_gb)
    gb = (used_bytes if used_bytes is not None else db_bytes) / GB
    days = (cap - gb) / gb_per_day if gb_per_day > 0 else math.inf
    data: dict[str, Any] = {
        "db_gb": round(gb, 3), "file_gb": round(db_bytes / GB, 3), "max_db_gb": cap,
        "growth_gb_per_day": round(gb_per_day, 3), "growth_source": how.split(",")[0].split(" ")[0],
        "days_to_max": None if math.isinf(days) else round(days, 1)}
    split = ""
    if sizes is not None and days < DB_WARN_DAYS and gb < cap:
        proj = None
        with contextlib.suppress(Exception):
            proj = roll_projection(sizes(), gb, cap, float(getattr(observe, "db_detail_keep_days", 2.0)))
        if proj is not None:
            days = proj.pop("days")
            data.update(proj, days_to_max=None if math.isinf(days) else round(days, 1), projection="by table")
            split = (f"; by table {proj['rolls_off_gb_per_day']:.2f} GB/day rolls off to files after "
                     f"{float(getattr(observe, 'db_detail_keep_days', 2.0)):g} day(s) (about {proj['waiting_gb']:.2f} GB "
                     f"waits its turn here), {proj['stays_gb_per_day']:.2f} GB/day stays")
    when = "never at this growth" if math.isinf(days) or days > 365 else f"in {max(0.0, days):.1f} day(s)"
    what = (f"observe.db {gb:.2f} GB in use (file {db_bytes / GB:.2f} GB) of observe.max_db_gb {cap:g} GB, growing "
            f"{gb_per_day:.2f} GB/day ({how}){split}: the limit {when}")
    late = None
    if detail is not None:
        keep = float(getattr(observe, "db_detail_keep_days", 2.0))
        first = detail.get("held_from_day")
        data.update(detail_held_from=first, detail_rolled_off_days=len(detail.get("rolled_off_days") or []),
                    detail_waiting_ship=len(detail.get("waiting_ship") or []),
                    detail_waiting_ship_mb=round((detail.get("waiting_ship_bytes") or 0) / 1e6, 1))
        what += (f"; detail held from {first or '-'}, {data['detail_rolled_off_days']} day(s) rolled off, "
                 f"{data['detail_waiting_ship']} file(s) wait for a ship")
        if first:
            age = (time.time() * 1000 - datetime.strptime(first, "%Y-%m-%d").replace(tzinfo=UTC).timestamp() * 1000
                   ) / 86_400_000 - 1.0
            if age > keep + DETAIL_LATE_DAYS:
                late = (f"the oldest detail held ended {age:.1f} days ago (observe.db_detail_keep_days {keep:g}): the "
                        "roll-off lags")
    tier = _num(((status or {}).get("storage") or {}).get("observe_db_drop_tier")) if isinstance(status, Mapping) else None
    remedy = ("the daily job's detail / ship / rolloff steps move old detail off the laptop (only once shipped and "
              "verified): is the share reachable (`apab archive status`, `apab observe detail status`)? Run "
              "`apab daily --only detail,ship,rolloff` when it is; raise observe.max_db_gb only if the disk allows it "
              "(doctor `disk`); runbook section 4, 'observe.db near its limit'")
    if gb >= cap or (tier or 0) > 0:
        return [Check("observe_db", FAIL, what + " - OVER: detail is NOT WRITTEN (detail_dropped gaps)", remedy, data)]
    if days < DB_WARN_DAYS or late:
        return [Check("observe_db", WARN, what + (f"; {late}" if late else ""), remedy, data)]
    return [_ok("observe_db", what, **data)]


def check_disk(free_bytes: float | None, observe: Any, archive_gb_per_day: float | None,
               archive_on: bool, *, archived_tokens: int | None = None, db_gb_per_day: float = 0.0) -> list[Check]:
    """Free space of the data drive against the archive settings: how many days of archive fit
    above ``archive_min_free_gb`` at the MEASURED rate (``archive_gb_per_day``: what the archive
    files grew by on disk over the time they cover in the last 24 h, as ``apab archive status``
    says), else an ESTIMATE from the number of archived tokens (the panel's with the default
    scope; ``ARCHIVE_GB_PER_DAY_PER_1000_ARCHIVED_TOKENS``), else ``DEFAULT_ARCHIVE_GB_PER_DAY``."""
    if free_bytes is None:
        return [Check("disk", WARN, "free space of the data directory unknown", "check that the data directory exists")]
    free_gb = free_bytes / GB
    floor = float(observe.archive_min_free_gb)
    data = {"free_gb": round(free_gb, 2), "archive_min_free_gb": floor, "archive_max_gb": observe.archive_max_gb,
            "archive_keep_days": observe.archive_keep_days}
    db_rate = max(0.0, float(db_gb_per_day or 0.0))  # observe.db is not shipped: it stays on this disk
    data["db_gb_per_day"] = round(db_rate, 3)
    if not archive_on:
        level = WARN if free_gb < 5.0 else OK
        return [Check("disk", level, f"{free_gb:.1f} GB free (raw archive off)"
                      + (f"; observe.db grows {db_rate:.2f} GB/day" if db_rate else ""),
                      "free some space: observe.db and the logs grow too" if level == WARN else "", data)]
    measured = bool(archive_gb_per_day and archive_gb_per_day > 0)
    if measured:
        rate, how = float(archive_gb_per_day or 0.0), "measured"
    elif archived_tokens:
        rate = archived_tokens / 1000.0 * ARCHIVE_GB_PER_DAY_PER_1000_ARCHIVED_TOKENS
        how = f"estimated for {archived_tokens:,} archived tokens"
    else:
        rate, how = DEFAULT_ARCHIVE_GB_PER_DAY, "assumed"
    room = max(0.0, min(free_gb - floor, float(observe.archive_max_gb)))  # the guard keeps both limits
    days = room / (rate + db_rate)  # the database takes its share of the same room
    data.update(archive_gb_per_day=round(rate, 2), rate_measured=measured, rate_source=how.split(" ")[0],
                days_fit=round(days, 2))
    guard = (f"guard: floor {floor:g} GB, resume above {floor + float(observe.archive_resume_margin_gb):g} GB, "
             f"max {float(observe.archive_max_gb):g} GB, keep {float(observe.archive_keep_days):g} days")
    what = (f"{free_gb:.1f} GB free; {days:.1f} day(s) of archive fit at {rate:.1f} GB/day "
            f"({how})" + (f" plus observe.db's {db_rate:.2f} GB/day" if db_rate else "") + f"; {guard}")
    if free_gb < floor:
        return [Check("disk", FAIL, what, "below archive_min_free_gb: archiving pauses. Ship and prune "
                      "(`apab archive ship`, `apab archive prune`) or free space", data)]
    if days < float(observe.archive_keep_days) + 1.0:
        return [Check("disk", WARN, what, "fewer days fit than archive_keep_days + 1: ship daily (`apab daily`), "
                      "lower archive_keep_days or free space", data)]
    return [Check("disk", OK, what, "", data)]


# ------------------------------------------------------------------------------------- shipping


def check_archive_scope(observe: Any, scope_state: Mapping[str, Any] | None, tokens_subscribed: int,
                        archive_gb_per_day: float | None) -> list[Check]:
    """``observe.archive_scope``: "panel" without a panel archives nothing (WARN); "all" WARNs
    when the projected size of a day (the measured rate, else ``ARCHIVE_GB_PER_DAY_PER_1000_TOKENS``
    per 1,000 subscribed tokens) exceeds ``archive_max_gb``."""
    if not observe.archive:
        return []
    scope = str(getattr(observe, "archive_scope", "all"))
    cap = float(observe.archive_max_gb)
    covered = (scope_state or {}).get("tokens")
    data: dict[str, Any] = {"scope": scope, "tokens_covered": covered, "archive_max_gb": cap}
    if scope == "panel":
        rates = observe.panel_rates or {}
        if not any(float(v) > 0 for v in rates.values()):
            return [Check("archive_scope", WARN, "observe.archive_scope = \"panel\" and there is no panel "
                          "(observe.panel_rates is empty or all 0): NOTHING is archived",
                          "set observe.panel_rates (`apab panel plan`), or archive_scope = \"all\" if the disk "
                          "allows it", data)]
        n = f"{covered} token(s)" if isinstance(covered, int) else "its tokens (count known once the observer ran)"
        return [_ok("archive_scope", f"panel only: {n} archived (a token outside it is not archived)", **data)]
    per_day = archive_gb_per_day if archive_gb_per_day and archive_gb_per_day > 0 else (
        tokens_subscribed / 1000.0 * ARCHIVE_GB_PER_DAY_PER_1000_TOKENS)
    data["projected_gb_per_day"] = round(per_day, 2)
    if per_day > cap:
        return [Check("archive_scope", WARN, f"observe.archive_scope = \"all\": about {per_day:.0f} GB a day, more "
                      f"than archive_max_gb ({cap:g} GB) within a day", "archive_scope = \"panel\" (the default)",
                      data)]
    return [_ok("archive_scope", f"all subscribed tokens: about {per_day:.1f} GB a day", **data)]


def probe_destination(dest: str, archive_dir: Path) -> dict[str, Any]:
    """Is the shipping destination there, on another drive, writable, and does a small file
    written there read back identical? The probe file is deleted again."""
    if ":" in dest and not dest.startswith("/") and not (len(dest) > 1 and dest[1] == ":"):
        return {"dest": dest, "mode": "rsync"}
    d = Path(dest).expanduser()
    out: dict[str, Any] = {"dest": dest, "mode": "directory", "exists": d.is_dir()}
    if not d.is_dir():
        return out
    try:
        out["same_drive"] = os.stat(d).st_dev == os.stat(archive_dir if archive_dir.exists() else
                                                       archive_dir.parent).st_dev
    except OSError:
        out["same_drive"] = None
    out["mount"] = os.path.ismount(d)
    probe = d / f".apab-doctor-{os.getpid()}-{secrets.token_hex(4)}.tmp"
    payload = secrets.token_bytes(4096)
    try:
        with open(probe, "wb") as f:
            f.write(payload)
            f.flush()
            with contextlib.suppress(OSError):
                os.fsync(f.fileno())  # a network share may refuse it: the read-back is the proof
        out["writable"] = True
        out["readback"] = probe.read_bytes() == payload
    except OSError as exc:
        out["writable"] = False
        out["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        with contextlib.suppress(OSError):
            probe.unlink()
    return out


def check_shipping(dest: str, probe: Mapping[str, Any] | None) -> list[Check]:
    """``observe.archive_ship_to``: configured, mounted (not on the archive's own drive),
    writable, and a probe file reads back identical. WARN when it is not configured or not
    reachable now (the receiving machine is off: shipping simply waits), FAIL when it is there but broken."""
    if not dest:
        return [Check("shipping", WARN, "observe.archive_ship_to is not set: the archive is not shipped",
                      "set observe.archive_ship_to to the mounted share (docs/observe_archive.md)")]
    if probe is None:
        return [_ok("shipping", f"not checked ({dest})")]
    if probe.get("mode") == "rsync":
        return [_ok("shipping", f"{dest}: an rsync destination, not probed (`apab archive ship` checks it)",
                    **dict(probe))]
    if not probe.get("exists"):
        return [Check("shipping", WARN, f"{dest} does not exist or is not mounted", "mount the share (Finder Cmd-K, "
                      "or the osascript line in docs/observe_archive.md); the receiving machine may be asleep", dict(probe))]
    if probe.get("same_drive"):
        return [Check("shipping", WARN, f"{dest} is on the archive's own drive: the share is not mounted there",
                      "mount the share; `apab archive ship` refuses a destination on the same drive", dict(probe))]
    if not probe.get("writable"):
        return [Check("shipping", FAIL, f"{dest} is not writable: {probe.get('error')}",
                      "check the share's permissions (Change + Read for the account this machine signs in with)",
                      dict(probe))]
    if not probe.get("readback"):
        return [Check("shipping", FAIL, f"a file written to {dest} read back different", "check the share and the "
                      "network; do not prune until `apab archive ship` verifies again", dict(probe))]
    return [_ok("shipping", f"{dest}: on another drive{' (a mount point)' if probe.get('mount') else ''}, "
                "writable, read-back identical", **dict(probe))]


# ------------------------------------------------------------------------------------- operating system


def check_open_files(soft: int | None, hard: int | None, tokens: int, per_socket: int) -> list[Check]:
    """The open-file limit against the feed's sockets (``ceil(tokens / per_socket)`` + a margin).
    The observer raises its soft limit itself up to the hard one; the LaunchAgent sets 8192."""
    need = math.ceil(max(0, tokens) / max(1, per_socket)) + SOCKET_MARGIN
    data = {"soft": soft, "hard": hard, "needed": need, "tokens": tokens, "tokens_per_socket": per_socket}
    if soft is None:
        return [_ok("open_files", "open-file limit not available on this system", **data)]
    if soft >= need:
        return [_ok("open_files", f"open-file limit {soft:,} >= {need:,} needed ({tokens:,} tokens)", **data)]
    if hard is None or hard < 0 or hard >= need:  # (RLIM_INFINITY is -1 on some systems)
        return [Check("open_files", WARN, f"soft open-file limit {soft:,} < {need:,} needed; the observer raises it "
                      f"(hard limit {'unlimited' if hard is None or hard < 0 else f'{hard:,}'})",
                      "run it through the LaunchAgent (8192) or `ulimit -n 8192` in the shell", data)]
    return [Check("open_files", FAIL, f"hard open-file limit {hard:,} < {need:,} needed for {tokens:,} tokens",
                  "raise the limit (`ulimit -n`, launchctl limit maxfiles) or observe fewer markets", data)]


def read_nofile() -> tuple[int | None, int | None]:
    try:
        import resource  # noqa: PLC0415 - not on Windows
    except ImportError:
        return None, None
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    inf = resource.RLIM_INFINITY
    return (None if soft == inf else int(soft)), (-1 if hard == inf else int(hard))


def check_power(platform: str, caffeinate: str | None, pmset: str | None) -> list[Check]:
    """macOS: ``caffeinate`` exists (the supervisor holds it so the machine does not sleep) and the
    machine is on AC power (``pmset -g batt``: WARN on battery)."""
    if platform != "darwin":
        return [_ok("power", f"not macOS ({platform}): caffeinate and AC power not checked")]
    out = [_ok("caffeinate", f"found at {caffeinate}") if caffeinate else
           Check("caffeinate", WARN, "caffeinate not found: the machine may sleep during the run",
                 "it is part of macOS (/usr/bin/caffeinate); check PATH")]
    text = pmset or ""
    if "AC Power" in text:
        out.append(_ok("power", "on AC power"))
    elif "Battery Power" in text:
        out.append(Check("power", WARN, "running on battery", "plug the machine in: on battery it sleeps and throttles"))
    else:
        out.append(Check("power", WARN, "power source unknown (`pmset -g batt` gave nothing)", "check that it is "
                         "plugged in"))
    return out


def check_launchd(platform: str, installed: Mapping[str, bool]) -> list[Check]:
    """Informational: which LaunchAgents are installed (never a failure)."""
    if platform != "darwin":
        return [_ok("launchd", "not macOS: no LaunchAgents")]
    text = ", ".join(f"{k} {'installed' if v else 'not installed'}" for k, v in installed.items())
    return [_ok("launchd", text, **{k: bool(v) for k, v in installed.items()})]


def read_launchd(home: Path, labels: Iterable[str] = LAUNCHD_LABELS) -> dict[str, bool]:
    return {label: (home / "Library" / "LaunchAgents" / f"{label}.plist").is_file() for label in labels}


def read_launchd_loaded(label: str, run: Callable[..., Any] = subprocess.run) -> bool | None:
    """Whether launchd has ``label`` loaded in this user's GUI domain (``launchctl print``, 5 s at
    most); None off macOS or when it cannot be told. Only reads."""
    if sys.platform != "darwin" or shutil.which("launchctl") is None:
        return None
    try:
        done = run(["launchctl", "print", f"gui/{os.getuid()}/{label}"], capture_output=True, text=True, timeout=5)
    except (OSError, subprocess.SubprocessError):
        return None
    return done.returncode == 0


# ------------------------------------------------------------------- the judge on the first window

JUDGE_ERRORS_MIN = 3  # errors over half of today's attempts WARN only from this many errors on


def check_judge_open(view: Mapping[str, Any] | None, *, loaded: bool | None = None, now_ms: int | None = None
                     ) -> list[Check]:
    """``judge_open`` (docs/judge_open.md): nothing when the judge is off and never ran here; OK off; FAIL on together with verify_requests_change_status; WARN a
    watcher not running or not beating (watch mode), no tick for a while (tick mode), a crash
    loop, a login / backend refusal, errors over half of today's attempts, a watcher above
    JUDGE_OPEN_RSS_WARN_MB; OK with a note (the "info" levels) when paused or backing off after
    a usage limit; else OK. From the view of ``status.judge_open_view`` (files only)."""
    if view is None:
        return []
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    lim = view.get("limits") or {}
    t = view.get("today") or {}
    data = {k: view.get(k) for k in ("enabled", "mode", "installed", "watcher_running", "state", "beat_age_s", "rss_mb",
                                     "rss_peak_mb", "tick_peak_mb", "backoff_until_ms", "backoff_reason",
                                     "last_tick_ms", "last_result", "last_error")} | {"today": dict(t),
                                                                                      "loaded": loaded}
    if not view.get("enabled"):
        return [_ok("judge_open", "off" + ("; a watcher still runs (it idles until the config switches it on)"
                                           if view.get("watcher_running") else ""), **data)]
    label = JUDGE_OPEN_LABEL
    look = (f"`launchctl print gui/$(id -u)/{label}`, `tail` of <data_dir>/observe/logs/judge-open.err.log; "
            "see runbook section 4")
    if view.get("change_status"):
        return [Check("judge_open", FAIL, "on together with discovery.verify_requests_change_status = true: the "
                      "judge refuses to run (it must never change a status)", "set it back to false "
                      "(runbook section 6)", data)]
    warns: list[tuple[str, str]] = []
    notes: list[str] = []
    if view.get("state") == "crash loop":
        warns.append((f"crash loop (sleeps until {_utc_hhmm(view.get('crash_until_ms'))}); last error: "
                      f"{str(view.get('last_error') or '-')[:200]}", look))
    if view.get("mode") == "tick":
        last = view.get("last_tick_ms")
        limit_s = 3 * float(lim.get("interval_s") or 120.0) + float(lim.get("max_tick_s") or 300.0)
        if not isinstance(last, int) or (now_ms - last) / 1000.0 > limit_s:
            age = "yet" if not isinstance(last, int) else f"for {(now_ms - last) / 60_000.0:.0f} min"
            warns.append((f"tick mode: no tick {age} (limit {limit_s / 60.0:.0f} min)"
                          + ("" if view.get("installed") else f"; {label} is not installed"), look))
    elif not view.get("watcher_running"):
        why = ("not installed" if view.get("installed") is None
               else "not loaded" if loaded is False else "installed" if loaded is None else "loaded")
        warns.append((f"watcher not running ({label} {why}; state {view.get('state') or '-'}"
                      + (f", last error: {str(view.get('last_error'))[:200]}" if view.get("last_error") else "") + ")",
                      look))
    else:
        age = view.get("beat_age_s")
        hang = float(lim.get("hang_s") or 1020.0)
        if not isinstance(age, int | float) or age > hang + 60.0:
            warns.append((f"watcher's beat is stale ({age if age is not None else '?'} s old, limit {hang + 60.0:.0f} s)",
                          look))
    reason = str(view.get("backoff_reason") or "")
    if view.get("backoff_until_ms") and reason.startswith(("auth", "backend")):
        warns.append((f"the model backend refused: {reason[:200]} (waits until "
                      f"{_utc_hhmm(view.get('backoff_until_ms'))})", "the account owner logs the backend in again; the "
                      "judge waits by itself"))
    errors, judged = int(t.get("errors") or 0), int(t.get("judged") or 0)
    if errors >= JUDGE_ERRORS_MIN and 2 * errors > errors + judged:
        warns.append((f"{errors} of today's {errors + judged} judgements failed", "check the "
                      "`grep '\"event\": \"tick\"'` lines of today's judge-open log"))
    rss = view.get("rss_mb")
    if view.get("mode") != "tick" and isinstance(rss, int | float) and rss > float(lim.get("rss_warn_mb") or 300.0):
        warns.append((f"watcher memory {rss:.0f} MB, above {float(lim.get('rss_warn_mb') or 300.0):.0f} MB: "
                      "consider tick mode", "switching mode: "
                      "runbook section 4"))
    if view.get("paused"):
        notes.append(f"paused (until {(view.get('paused') or {}).get('until') or 'resumed'}; the operator's or a "
                     "low-memory pause: leave it)")
    if view.get("backoff_until_ms") and not reason.startswith(("auth", "backend")):
        notes.append(f"backing off ({reason or '?'}) until {_utc_hhmm(view.get('backoff_until_ms'))}: it resumes "
                     "by itself")
    if view.get("night_judge"):
        notes.append("the nightly verify step judges now")
    summary = (f"today {judged} judged, {errors} failed; mode {view.get('mode')}"
               + (f", watcher {_fmt_mb(rss)}" if view.get("mode") != "tick" else ""))
    if warns:
        return [Check("judge_open", WARN, "; ".join(w for w, _ in warns) + "; " + summary,
                      "; ".join(dict.fromkeys(r for _, r in warns)), data)]
    head = "on, " + ("ticking" if view.get("mode") == "tick" else f"watcher beating ({view.get('beat_age_s')} s ago)")
    return [_ok("judge_open", "; ".join([head, *notes, summary]), **data)]


def _fmt_mb(value: Any) -> str:
    return f"{value:.0f} MB" if isinstance(value, int | float) else "? MB"


def add_judge_memory(checks: list[Check], view: Mapping[str, Any] | None) -> None:
    """The ``memory`` check gains the judge's own figures when it is on: the watcher's resident
    memory and the last tick's peak (the tick's process alone)."""
    if view is None or not view.get("enabled"):
        return
    for c in checks:
        if c.name == "memory":
            c.detail += ("; judge on open: " + ("" if view.get("mode") == "tick" else
                                                 f"watcher {_fmt_mb(view.get('rss_mb'))}, ")
                         + f"last tick peak {_fmt_mb(view.get('tick_peak_mb'))}")
            c.data["judge_open_rss_mb"] = view.get("rss_mb")
            c.data["judge_open_tick_peak_mb"] = view.get("tick_peak_mb")


def read_pmset() -> str | None:
    exe = shutil.which("pmset")
    if exe is None:
        return None
    try:
        return subprocess.run([exe, "-g", "batt"], capture_output=True, text=True, timeout=5).stdout
    except (OSError, subprocess.SubprocessError):
        return None


# ------------------------------------------------------------------------------------- clock


def check_clock(offset_ms: float | None, error_ms: float | None, failure: str | None, *,
                offline: bool = False) -> list[Check]:
    """The local clock against the exchange's HTTP time: WARN above 500 ms, FAIL above 5 s."""
    if offline:
        return [_ok("clock", "not checked (--offline)")]
    if offset_ms is None:
        return [Check("clock", WARN, f"the exchange time could not be read: {failure or 'no sample'}",
                      "check the network (`curl -sS https://clob.polymarket.com/time`); run the doctor again")]
    data = {"offset_ms": round(offset_ms, 1), "error_ms": None if error_ms is None else round(error_ms, 1)}
    what = f"local clock {offset_ms:+.0f} ms off the exchange (+/- {error_ms or 0:.0f} ms)"
    if abs(offset_ms) > CLOCK_FAIL_MS:
        return [Check("clock", FAIL, what, "fix the time sync (System Settings > General > Date & Time: set "
                      "automatically) before starting", data)]
    if abs(offset_ms) > CLOCK_WARN_MS:
        return [Check("clock", WARN, what, "turn on automatic time sync; the feed corrects lag for the offset, "
                      "but a drifting clock blurs it", data)]
    return [Check("clock", OK, what, "", data)]


async def measure_clock(settings: Any, samples: int = CLOCK_SAMPLES) -> tuple[float | None, float | None, str | None]:
    """(offset ms, error ms, failure) from CLOB ``GET /time`` samples (the feed's estimator)."""
    from apab.polymarket.clob import ClobPublicClient  # noqa: PLC0415 - only when the clock is checked
    from apab.polymarket.feed_health import ClockOffset, sample_server_clock  # noqa: PLC0415

    pm = settings.polymarket
    clob = ClobPublicClient(pm.clob_url, pm.request_timeout_s, pm.max_requests_per_second)
    try:
        batch = await sample_server_clock(clob.server_time, lambda: time.time() * 1000.0, asyncio.sleep, n=samples)
    except Exception as exc:
        return None, None, f"{type(exc).__name__}: {exc}"
    finally:
        with contextlib.suppress(Exception):
            await clob.aclose()
    if not batch:
        return None, None, "every /time request failed"
    est = ClockOffset()
    est.add_http_batch(batch)
    return est.http_ms, est.http_error_ms, None


# ------------------------------------------------------------------------------------- a running observer


def _utc_hhmm(ms: Any) -> str:
    return time.strftime("%H:%M UTC", time.gmtime(ms / 1000.0)) if isinstance(ms, int | float) else "?"


def check_reload_hold(hold: Mapping[str, Any] | None, daily_running: bool | None) -> list[Check]:
    """The reload hold (``<data_dir>/observe/reload_hold.json``, ``apab daily``): OK when there is
    no hold file in force or its job stands behind it; WARN when nobody does (``daily_running``
    False: ``status.reload_hold_state`` said ``holder_gone``, the same test the coordinator
    makes) - the hold is VOID then, the observer reloads as usual, but the job ended without
    cleaning up (``kill -9``, a crash: a stopped job removes its hold) and its run may have no
    record. Never FAIL."""
    if hold is None:
        return [_ok("reload_hold", "no reload hold in force")]
    data = {k: hold.get(k) for k in ("by", "pid", "since_ms", "until_ms")}
    since = f"by {hold.get('by')} (pid {hold.get('pid')}) since {_utc_hhmm(hold.get('since_ms'))}"
    if daily_running is False:
        return [Check("reload_hold", WARN, f"a void reload hold file is left ({since}): no `apab daily` stands behind "
                      "it (pid gone or daily.lock free); the observer ignores it and reloads as usual",
                      "nothing to do for the hold: it is harmless and the next job overwrites it; never delete the "
                      "file by hand. The job ended without cleaning up (killed with -9 or crashed): check that "
                      "today's daily record exists (runbook section 4)", {**data, "void": "holder_gone"})]
    what = f"universe reload held {since}, until at most {_utc_hhmm(hold.get('until_ms'))}"
    return [_ok("reload_hold", what + (" (the daily job runs)" if daily_running else ""), **data)]


def read_rss_bytes(pid: Any) -> int | None:
    """Resident memory of ``pid`` from ``ps`` (macOS and Linux), None when unknown."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0 or shutil.which("ps") is None:
        return None
    try:
        out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True, timeout=5).stdout
        return int(out.strip()) * 1024 if out.strip().isdigit() else None
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def _num(value: Any) -> float | None:
    return float(value) if isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(
        value) else None


def _feed_lag_ms(status: Mapping[str, Any]) -> float | None:
    from apab.observe.dashboard import feed_value  # noqa: PLC0415 - the one place that knows the feed's keys

    return feed_value(status, "lag_ms")


def check_observer(held: bool | None, status: Mapping[str, Any] | None, supervisor: Mapping[str, Any] | None,
                   now_ms: int, *, rss_bytes: int | None = None, max_lag_ms: float = 1500.0,
                   alive: Callable[[Any], bool] = pid_alive) -> list[Check]:
    """When an observer runs (monitor lock held, or a fresh status file): its level, feed lag,
    usable share, evaluation backlog, memory, last error and supervisor restarts in the last
    24 h. FAIL when the lock is held but the status is older than three status periods (hung).
    Without an observer: one OK line saying so (the doctor starts nothing)."""
    verdict = assess(status, now_ms=now_ms, alive=alive) if status is not None else None
    restarts = []
    if isinstance(supervisor, Mapping) and isinstance(supervisor.get("restarts"), list):
        restarts = [r for r in supervisor["restarts"] if isinstance(r, Mapping)
                    and (_num(r.get("at_ms")) or 0) >= now_ms - DAY_MS and r.get("reason") in ("crash", "hang")]
    sup_alive = bool(isinstance(supervisor, Mapping) and alive(supervisor.get("pid"))
                     and supervisor.get("state") != "exited")
    sup_text = ("supervisor running" if sup_alive else "no supervisor running") + f", {len(restarts)} crash/hang " \
        "restart(s) in 24 h"
    running = bool(held) or bool(verdict and verdict["alive"] and not verdict["stale"]
                                 and (status or {}).get("state") != "stopped")
    if not running:
        if isinstance(supervisor, Mapping) and sup_alive and supervisor.get("want") == "running":
            return [Check("observer", WARN, f"no observer running although the supervisor wants it running "
                          f"({supervisor.get('state')}; {sup_text})",
                          "`apab observe status`; the supervisor restarts it after its backoff", {"running": False})]
        return [_ok("observer", f"no observer running ({sup_text})", running=False)]
    age = verdict["heartbeat_age_s"] if verdict else None
    every = _num(((status or {}).get("process") or {}).get("status_every_s")) or 5.0
    if held and (verdict is None or age is None or age > STALE_INTERVALS * every):
        return [Check("observer", FAIL, f"the observer holds the lock but its status is "
                      f"{'missing' if age is None else f'{age:.0f} s old'}: hung",
                      "the supervisor restarts it after observe.hang_timeout_s; else `apab observe restart`",
                      {"running": True, "heartbeat_age_s": age})]
    st = status or {}
    ctrl = st.get("controller") if isinstance(st.get("controller"), Mapping) else {}
    level = ctrl.get("level") if isinstance(ctrl, Mapping) else None
    signals = ctrl.get("signals") if isinstance(ctrl, Mapping) and isinstance(ctrl.get("signals"), Mapping) else {}
    backlog_ms = _num(signals.get("backlog_age_ms")) if signals else None
    feed = st.get("feed") if isinstance(st.get("feed"), Mapping) else {}
    sub, usable = _num(feed.get("tokens_subscribed")), _num(feed.get("tokens_usable"))
    share = usable / sub if sub and usable is not None else None
    lag = _feed_lag_ms(st)
    errors = []
    jobs = st.get("jobs") if isinstance(st.get("jobs"), Mapping) else {}
    for name, j in jobs.items():
        if isinstance(j, Mapping) and j.get("last_error"):
            errors.append((_num(j.get("last_error_ms")) or 0, f"{name}: {j.get('last_error')}"))
    last_error = max(errors)[1] if errors else None
    data = {"running": True, "level": level, "feed_lag_ms": lag, "usable_share": share, "backlog_age_ms": backlog_ms,
            "rss_bytes": rss_bytes, "last_error": last_error, "restarts_24h": len(restarts),
            "heartbeat_age_s": age}
    parts = [f"level {level or '-'}", f"lag {'-' if lag is None else f'{lag:.0f} ms'}",
             f"usable {'-' if share is None else f'{share:.0%}'}",
             f"backlog {'-' if backlog_ms is None else f'{backlog_ms / 1000:.1f} s'}",
             f"memory {'-' if rss_bytes is None else f'{rss_bytes / 1e9:.2f} GB'}",
             f"last error {last_error or 'none'}", sup_text]
    guard = st.get("memory_guard") or (supervisor or {}).get("memory_guard")  # observe.*rss_restart_mb
    if isinstance(guard, Mapping) and guard.get("rss_restart_mb"):
        last = guard.get("last") if isinstance(guard.get("last"), Mapping) else None
        data["memory_guard"] = dict(guard)
        parts.append(f"memory restart above {guard['rss_restart_mb']:g} MB: {guard.get('restarts') or 0} so far"
                     + (f", last {(now_ms - int(last['at_ms'])) / 3.6e6:.1f} h ago ({last.get('rss_mb')} MB)"
                        if last and isinstance(last.get("at_ms"), int) else ""))
    what = "running: " + "; ".join(parts)
    worry = []
    if level in BAD_LEVELS:
        worry.append(f"controller {level}")
    if lag is not None and max_lag_ms > 0 and lag > max_lag_ms:
        worry.append("feed lag above polymarket.max_feed_lag_ms")
    if share is not None and share < LOW_USABLE_SHARE:
        worry.append("usable share low")
    if len(restarts) >= RESTARTS_WARN_24H:
        worry.append("restarts")
    down = (verdict or {}).get("workers_down")
    if down:  # worker processes: some of them (their relationships) are not followed now
        data["workers_down"] = down
        what += "; workers not at work: " + ", ".join(
            f"w{x.get('index')} ({x.get('state')}, last exit {(x.get('last_exit') or {}).get('reason')})"
            for x in st.get("workers") or [] if isinstance(x, Mapping) and x.get("index") in down)
        worry.append("worker processes down")
    if worry:
        return [Check("observer", WARN, what, "see the symptom table of docs/observe_runbook.md: " + ", ".join(worry),
                      data)]
    return [Check("observer", OK, what, "", data)]


# ------------------------------------------------------------------------------------- worker processes

WORKER_LOCK_GLOB = "worker-*.lock"  # apab.observe.workers.worker_lock_path (not imported: light doctor)
WORKERS_DIR = "workers"  # <data_dir>/observe/workers
# Memory projection of a run (RSS, measured): the coordinator about 0.7 GB, every process a
# floor of about 0.25 GB (interpreter, imports, session), then about 0.045 MB per token followed
# (books, gap functions, LP states). A live soak (K = 3, 12,000 tokens, 90 min) held 1.85 GB
# (this projects 2.0); the whole market (about 115,000 tokens) at K = 4 is extrapolated at 5-6.5 GB
# (this projects 6.9). The one process: the floor + tokens.
COORDINATOR_GB = 0.7
PROCESS_FLOOR_GB = 0.25
def planned_connections(tokens_per_process: Iterable[int], per_connection: int) -> int:
    """The feed's connections: per process ``ceil(tokens / per_connection)`` (the feed rounds the
    limit down to an even number: a market's two tokens share a connection), summed."""
    per = max(2, int(per_connection) // 2 * 2)
    return sum(math.ceil(max(0, int(t)) / per) for t in tokens_per_process)


STALL_WARN_MS = 1000.0  # a stall this long reaches the controller's backlog mark (one stall can shed)


def check_solver_threads(setting: int, status: Mapping[str, Any] | None,
                         problem: Callable[[int], str | None]) -> list[Check]:
    """``observe.solver_threads``: FAIL when it says 1 and this scipy does not pass HiGHS'
    threads option (the observer would not start), else OK with what will run and, from the
    status, what runs (``process.cpu.plan.highs_threads``, each worker's)."""
    data: dict[str, Any] = {"setting": int(setting)}
    if setting:
        why = problem(int(setting))
        if why:
            data["problem"] = why
            return [Check("solver_threads", FAIL, f"observe.solver_threads = {setting} but {why}: the observer would "
                          "not start", "set observe.solver_threads = 0 (docs/observe_operations.md)", data)]
    plans = [((status or {}).get("process") or {}).get("cpu")]
    plans += [w.get("cpu") for w in (status or {}).get("workers") or [] if isinstance(w, Mapping)]
    now = sorted({str(c["plan"].get("highs_threads")) for c in plans if isinstance(c, Mapping)
                  and isinstance(c.get("plan"), Mapping) and c["plan"].get("highs_threads") is not None})
    data["running"] = now
    will = "one thread" if setting else "its own threads"
    text = f"HiGHS (the plan solver) will run on {will} (observe.solver_threads = {setting})"
    if now:
        text += f"; running now: {'/'.join(now)}"
    return [Check("solver_threads", OK, text, "", data)]


def check_core(setting: str, available: bool, version: str | None, import_error: str | None,
               status: Mapping[str, Any] | None, *, sockets: str = "python", sockets_available: bool = False,
               proxy: str | None = None, core_eval: str = "python", eval_available: bool = False) -> list[Check]:
    """``observe.core`` (docs/core_build.md): FAIL when it says "rust" and the compiled core does
    not import (the observer would not start), or ``observe.core_sockets`` / ``observe.core_eval``
    says "rust" and cannot be; else OK with what will run (and what runs now, from the status: the
    coordinator's feed, or each worker's)."""
    running = None
    f = (status or {}).get("feed")
    if isinstance(f, Mapping) and isinstance(f.get("core"), Mapping):
        running = f["core"].get("kind")
    kinds = sorted({str(w.get("core")) for w in (status or {}).get("workers") or []
                    if isinstance(w, Mapping) and w.get("core")})
    if kinds:
        running = "/".join(kinds)
    data = {"setting": setting, "available": available, "version": version, "running": running,
            "import_error": import_error}
    now = f"; running now: {running}" if running else ""
    if setting == "rust" and not available:
        return [Check("core", FAIL, f"observe.core = \"rust\" but the compiled core does not import ({import_error})",
                      "build it (docs/core_build.md) or set observe.core = \"python\"", data)]
    will = "rust " + str(version) if available and setting != "python" else "python"
    why = "" if available or setting == "python" else f" (the compiled core is not installed: {import_error})"
    # observe.core_sockets: the core's actors need the core store, their module and no proxy
    data["sockets_setting"] = sockets
    no_core_sockets = None
    if will == "python":
        no_core_sockets = "observe.core does not resolve to the compiled core"
    elif not sockets_available:
        no_core_sockets = "the compiled core has no sockets (apab_core 0.2.0 or later)"
    elif proxy:
        no_core_sockets = f"a proxy is configured for the feed's URL ({proxy})"
    if sockets == "rust" and no_core_sockets:
        return [Check("core", FAIL, f"observe.core_sockets = \"rust\" but {no_core_sockets}: the observer would not start",
                      "set observe.core_sockets = \"python\" (docs/core_build.md)", data)]
    sk = "python" if sockets == "python" or no_core_sockets else "rust"
    data["sockets_will_be"] = sk
    sk_now = sorted({str(w.get("core_sockets")) for w in (status or {}).get("workers") or []
                     if isinstance(w, Mapping) and w.get("core_sockets")})
    if not sk_now and isinstance(f, Mapping) and isinstance(f.get("core"), Mapping) \
            and isinstance(f["core"].get("sockets"), Mapping):
        sk_now = [str(f["core"]["sockets"].get("kind"))]
    data["sockets_running"] = "/".join(sk_now) or None
    sk_text = f"; the sockets will be {sk} (observe.core_sockets = {sockets})" + (
        f", running now: {'/'.join(sk_now)}" if sk_now else "")
    # observe.core_eval: the evaluation's cost reading in the core needs the core store 0.3.0
    data["eval_setting"] = core_eval
    no_core_eval = None
    if will == "python":
        no_core_eval = "observe.core does not resolve to the compiled core"
    elif not eval_available:
        no_core_eval = "the compiled core has no evaluation (apab_core 0.3.0 or later)"
    if core_eval == "rust" and no_core_eval:
        return [Check("core", FAIL, f"observe.core_eval = \"rust\" but {no_core_eval}: the observer would not start",
                      "set observe.core_eval = \"python\" (docs/core_build.md)", data)]
    ev = "python" if core_eval == "python" or no_core_eval else "rust"
    data["eval_will_be"] = ev
    ev_now = sorted({str(w.get("core_eval")) for w in (status or {}).get("workers") or []
                     if isinstance(w, Mapping) and w.get("core_eval")})
    if not ev_now and isinstance(f, Mapping) and isinstance(f.get("core"), Mapping) \
            and isinstance(f["core"].get("eval"), Mapping):
        ev_now = [str(f["core"]["eval"].get("kind"))]
    data["eval_running"] = "/".join(ev_now) or None
    ev_text = f"; the evaluation will be {ev} (observe.core_eval = {core_eval})" + (
        f", running now: {'/'.join(ev_now)}" if ev_now else "")
    return [_ok("core", f"observe.core = {setting}: the book store will be {will}{why}{now}{sk_text}{ev_text}", **data)]


def check_stalls(status: Mapping[str, Any] | None) -> list[Check]:
    """The stall recorder's last hour (``stall`` of the status; with workers the worst worker):
    WARN when a stall reached :data:`STALL_WARN_MS`, else OK with the worst and the top cause."""
    st = (status or {}).get("stall")
    if not isinstance(st, Mapping) or not st:
        return []
    hour = st.get("last_hour") if isinstance(st.get("last_hour"), Mapping) else {}
    worst, n = _num(hour.get("worst_ms")), int(_num(hour.get("count")) or 0)
    causes = [c for c in st.get("causes") or [] if isinstance(c, Mapping)]
    top = ", ".join(f"{c.get('cause')} x{c.get('n')}" for c in causes[:3]) or "none"
    where = f" (worker {hour['worst_worker']})" if hour.get("worst_worker") is not None else ""
    text = (f"event loop: {n} stall(s) over the threshold in the last hour, worst "
            f"{'-' if worst is None else f'{worst:.0f} ms'}{where}; causes this session: {top}")
    states = st.get("states") if isinstance(st.get("states"), Mapping) else {}
    waiting = [w for w in st.get("waiting_for") or [] if isinstance(w, Mapping)]
    if states:  # busy (the loop computed) / waiting (for another thread) / not_run (the system)
        text += "; by state: " + ", ".join(f"{k} x{v}" for k, v in states.items())
    if waiting:
        text += f"; waited most for thread {waiting[0].get('thread')} x{waiting[0].get('n')}"
    data = {"last_hour_count": n, "last_hour_worst_ms": worst, "causes": causes[:5], "states": dict(states),
            "waiting_for": waiting[:3]}
    if worst is not None and worst >= STALL_WARN_MS:
        return [Check("loop_stall", WARN, text, "grep the `loop_stall` events (runbook section 4, \"the loop "
                      "stalls\") and note the worst with its job and frames in the day's report", data)]
    return [_ok("loop_stall", text, **data)]


def check_connections(planned: int, budget: int, per_connection: int, *, tokens: int, processes: int,
                      open_now: int | None = None, running: int | None = None,
                      tokens_from_budget: bool = False) -> list[Check]:
    """The planned connections against the budget of one address (``polymarket.ws_max_connections``;
    the exchange refused every handshake above 458 in a measurement): WARN above the budget, FAIL above
    :data:`CONNECTIONS_FAIL`. ``open_now`` / ``running``: the running observer's open and planned
    connections (its status)."""
    data: dict[str, Any] = {"planned": planned, "budget": budget, "tokens": tokens, "processes": processes,
                            "tokens_per_connection": per_connection, "open": open_now, "running_planned": running,
                            "tokens_from_budget": tokens_from_budget}
    what = (f"{planned:,} connection(s) planned for {tokens:,} tokens ({per_connection} per connection, "
            f"{processes} process(es){'; the market budget, an upper bound' if tokens_from_budget else ''}), "
            f"budget {budget:,}")
    if open_now is not None and running is not None:
        what += f"; running: {open_now:,} of {running:,} open"
    remedy = ("raise polymarket.ws_max_assets_per_connection (500 was held for 12 hours by the probe) or lower "
              "observe.max_markets; the exchange refuses connections above its ceiling (HTTP 429, 458 seen)")
    if planned > CONNECTIONS_FAIL:
        return [Check("connections", FAIL, what + f" (above {CONNECTIONS_FAIL})", remedy, data)]
    if planned > budget:
        return [Check("connections", WARN, what + " (above the budget)", remedy, data)]
    return [_ok("connections", what, **data)]


def check_universe_budget(skipped: Mapping[str, Any] | None, total: Any, source: str) -> list[Check]:
    """``observe.max_markets`` is a cap: relationships left out for the budget (``skipped["budget"]``
    of the running universe, or of the last one recorded in observe.db) are not followed."""
    n = skipped.get("budget") if isinstance(skipped, Mapping) else None
    data = {"skipped_budget": n, "relationships_total": total, "source": source}
    if not isinstance(n, int) or isinstance(n, bool):
        return [_ok("universe", f"no universe known yet ({source})", **data)]
    of = f" of {total:,}" if isinstance(total, int) and not isinstance(total, bool) else ""
    if n > 0:
        return [Check("universe", WARN, f"`observe.max_markets` is a cap: {n:,}{of} relationships are not followed "
                      f"({source})", "raise observe.max_markets if the connections and the memory allow it (checks "
                      "connections, memory)", data)]
    return [_ok("universe", f"no relationship left out for the budget ({source})", **data)]


def read_last_universe(path: Path) -> dict[str, Any] | None:
    """The universe counts of the latest session in observe.db (read-only; None when unknown)."""
    if not path.is_file():
        return None
    try:
        conn = _connect_ro(path)
    except sqlite3.Error:
        return None
    try:
        if "obs_sessions" not in _tables(conn):
            return None
        row = conn.execute("SELECT universe FROM obs_sessions WHERE universe IS NOT NULL ORDER BY id DESC LIMIT 1"
                           ).fetchone()
        data = json.loads(row[0]) if row and row[0] else None
        return data if isinstance(data, dict) else None
    except (sqlite3.Error, ValueError):
        return None
    finally:
        conn.close()


GB_PER_TOKEN = 4.5e-5
MEMORY_WARN_SHARE = 0.8  # projected above this share of the memory available: WARN (above all of it: FAIL)


def projected_memory_gb(workers: int, tokens: int) -> float:
    """What a run of ``workers`` processes (1: the one process) following ``tokens`` is expected
    to hold in memory, all processes together."""
    k = max(1, int(workers))
    return (COORDINATOR_GB if k > 1 else 0.0) + k * PROCESS_FLOOR_GB + max(0, int(tokens)) * GB_PER_TOKEN


def read_available_memory() -> int | None:
    """Bytes of memory available to a new program (Linux: MemAvailable; macOS: free + inactive +
    speculative + purgeable pages of ``vm_stat``); None when unknown."""
    try:
        with open("/proc/meminfo") as fh:
            for line in fh:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    if sys.platform != "darwin" or shutil.which("vm_stat") is None:
        return None
    try:
        out = subprocess.run(["vm_stat"], capture_output=True, text=True, timeout=5).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    page = 4096
    pages = 0
    for line in out.splitlines():
        if "page size of" in line:
            with contextlib.suppress(ValueError, IndexError):
                page = int(line.split("page size of")[1].split()[0])
        name, _, value = line.partition(":")
        if name.strip() in ("Pages free", "Pages inactive", "Pages speculative", "Pages purgeable"):
            with contextlib.suppress(ValueError):
                pages += int(value.strip().rstrip("."))
    return pages * page if pages else None


def check_workers_setup(workers: int, cores: int | None, tokens: int, available_bytes: int | None,
                        running_rss_bytes: int | None, *, tokens_from_budget: bool = False) -> list[Check]:
    """``observe.workers`` (K) against the cores (a worker is one event loop: more workers than
    cores - 1 leave none for the coordinator, TLS and the system) and the memory the run is
    projected to need against what is available (the running observer's own memory counts as
    available: it is what a restart gives back). ``tokens_from_budget``: no run says how many tokens
    are followed, ``tokens`` is the market budget's upper bound: at most a WARN."""
    k = max(1, int(workers))
    proj = projected_memory_gb(k, tokens)
    data: dict[str, Any] = {"workers": k, "cores": cores, "tokens": tokens, "projected_gb": round(proj, 2),
                            "tokens_from_budget": tokens_from_budget}
    out: list[Check] = []
    if k == 1:
        out.append(_ok("workers", "observe.workers = 1: one process", **data))
    elif cores is not None and k > max(1, cores - 1):
        out.append(Check("workers", WARN, f"observe.workers = {k} on {cores} cores: no core left for the "
                         "coordinator, TLS and the system", f"observe.workers = {max(1, cores - 1)} at most", data))
    else:
        out.append(_ok("workers", f"observe.workers = {k} on {cores if cores is not None else '?'} cores", **data))
    if available_bytes is None:
        out.append(_ok("memory", f"projected {proj:.1f} GB for {tokens} tokens; memory available unknown", **data))
        return out
    avail = (available_bytes + (running_rss_bytes or 0)) / GB
    data["available_gb"] = round(avail, 2)
    what = f"projected {proj:.1f} GB for {tokens} tokens{' (the market budget: an upper bound)' if tokens_from_budget else ''} over {k} process(es){' + coordinator' if k > 1 else ''}, " \
           f"{avail:.1f} GB available"
    if proj > avail and not tokens_from_budget:
        out.append(Check("memory", FAIL, what, "fewer tokens (observe.max_markets) or free memory before starting",
                         data))
    elif proj > MEMORY_WARN_SHARE * avail:
        out.append(Check("memory", WARN, what, "little memory to spare: watch memory daily (runbook section 4)"
                         + ("; run it and look again (the number of tokens followed is known then)"
                            if tokens_from_budget else ""), data))
    else:
        out.append(_ok("memory", what, **data))
    return out


def read_worker_locks(data_dir: Path) -> dict[str, bool | None]:
    """``observe/workers/worker-<i>.lock`` -> held by a live process (None: unknown)."""
    d = observe_dir(data_dir) / WORKERS_DIR
    if not d.is_dir():
        return {}
    return {p.name: lock_held(p) for p in sorted(d.glob(WORKER_LOCK_GLOB))}


def check_worker_processes(status: Mapping[str, Any] | None, coordinator_held: bool | None,
                           worker_locks: Mapping[str, bool | None], workers: int) -> list[Check]:
    """With worker processes: every worker alive (while the coordinator runs), and no worker lock
    held without a coordinator (an orphan worker: it stops by itself, and the next start waits for
    it then kills it - a lock file is never deleted by hand)."""
    held = sorted(name for name, h in worker_locks.items() if h)
    if held and not coordinator_held:
        return [Check("worker_procs", FAIL, f"worker lock(s) {', '.join(held)} held with no coordinator running: "
                      "a worker process of an earlier run is still alive",
                      "wait observe.stop_timeout_s + 10 s and check again (it stops by itself; the next start "
                      "waits for it, then ends it); never delete a lock file", {"held": held})]
    st = status if isinstance(status, Mapping) else {}
    rows = [w for w in st.get("workers") or [] if isinstance(w, Mapping)]
    if not coordinator_held or not rows:
        if int(workers) > 1:
            return [_ok("worker_procs", "no coordinator running; every worker lock free", held=held)]
        return [_ok("worker_procs", "one process (observe.workers = 1)", held=held)]
    down = [w for w in rows if not w.get("alive") and w.get("state") != "stopping"]
    restarts = {int(w.get("index", -1)): int(w.get("restarts") or 0) for w in rows}
    data = {"workers": len(rows), "down": [w.get("index") for w in down], "restarts": restarts}
    what = ", ".join(f"w{w.get('index')} {w.get('state')}" + (f" ({w.get('restarts')} restarts)"
                                                                if w.get("restarts") else "") for w in rows)
    if down:
        return [Check("worker_procs", WARN, f"not every worker at work: {what}",
                      "runbook section 4: one worker down or restarting", data)]
    if any(n >= RESTARTS_WARN_24H for n in restarts.values()):
        return [Check("worker_procs", WARN, f"a worker restarted {max(restarts.values())} times this session: {what}",
                      "runbook section 4: a worker restarting in a loop", data)]
    return [_ok("worker_procs", f"every worker alive: {what}", **data)]


# ------------------------------------------------------------------------------------- dashboard port


def probe_port(port: int, host: str = "127.0.0.1", timeout: float = 1.0) -> dict[str, Any]:
    """Is something listening on ``port``, and is it our dashboard (``/api/status`` answers JSON
    with a ``summary``)? Only connects; binds nothing."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            pass
    except OSError:
        return {"port": port, "listening": False}
    import urllib.request  # noqa: PLC0415

    ours = False
    try:
        req = urllib.request.Request(f"http://{host}:{port}/api/status", headers={"Host": f"localhost:{port}"})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(req, timeout=timeout) as r:
            ours = isinstance(json.loads(r.read(1_000_000)).get("summary"), dict)
    except Exception:
        ours = False
    return {"port": port, "listening": True, "ours": ours}


def check_dashboard_port(probe: Mapping[str, Any]) -> list[Check]:
    port = probe.get("port")
    if not probe.get("listening"):
        return [_ok("dashboard_port", f"port {port} is free (`apab observe dashboard` can use it)", **dict(probe))]
    if probe.get("ours"):
        return [_ok("dashboard_port", f"port {port}: our dashboard is running (http://127.0.0.1:{port}/)",
                    **dict(probe))]
    return [Check("dashboard_port", WARN, f"port {port} is taken by another program",
                  "start the dashboard with another port: `apab observe dashboard --port 8766`", dict(probe))]


# ------------------------------------------------------------------------------------- all together


def exit_code(checks: Iterable[Check]) -> int:
    return 1 if any(c.level == FAIL for c in checks) else 0


def report(checks: list[Check]) -> dict[str, Any]:
    counts = {lv: sum(1 for c in checks if c.level == lv) for lv in LEVELS}
    return {"ok": counts[FAIL] == 0, "exit_code": exit_code(checks), "counts": counts,
            "checks": [asdict(c) for c in checks]}


def render_lines(checks: Iterable[Check]) -> list[str]:
    out = []
    for c in checks:
        line = f"{c.level:<4}  {c.name:<15} {c.detail}"
        if c.remedy and c.level != OK:
            line += f"  -> {c.remedy}"
        out.append(line)
    return out


def _archive_files_rate(settings: Any) -> float | None:
    """GB/day the archive FILES grew by on disk over the time they cover in the last 24 h
    (:func:`apab.observe.archive_ship.status`, what ``apab archive status`` prints as the write
    rate); None without archive files. Not the status file's ``archive_mb_per_day``: that one is
    the compressor's output over the last status interval only (seconds), an instantaneous figure."""
    obs = settings.observe
    if not obs.archive:
        return None
    from apab.observe.archive import archive_directory  # noqa: PLC0415
    from apab.observe.archive_ship import status as archive_status  # noqa: PLC0415

    root = Path(archive_directory(settings))
    if not root.exists():
        return None
    s = archive_status(root, max_bytes=None, min_free_bytes=None, keep_days=float(obs.archive_keep_days))
    rate = _num(s.get("write_bytes_per_day"))
    return rate / GB if rate is not None and rate > 0 else None


def _archived_tokens(settings: Any, status: Mapping[str, Any] | None) -> int | None:
    """How many tokens the archive covers: the scope's count (the panel's, default scope), else
    with scope "all" the subscribed tokens; None when unknown."""
    obs = settings.observe
    if not obs.archive:
        return None
    from apab.observe.archive import SCOPE_STATE_NAME, archive_directory  # noqa: PLC0415

    state = read_json(Path(archive_directory(settings)) / SCOPE_STATE_NAME)
    covered = (state or {}).get("tokens") if isinstance(state, Mapping) else None
    if isinstance(covered, int) and not isinstance(covered, bool) and covered > 0:
        return covered
    if str(getattr(obs, "archive_scope", "all")) == "all" and isinstance(status, Mapping):
        feed = status.get("feed") if isinstance(status.get("feed"), Mapping) else {}
        n = _num(feed.get("tokens_subscribed")) if feed else None
        return int(n) if n else None
    return None


def _archive_rate(status: Mapping[str, Any] | None) -> float | None:
    """GB/day the archive grows by, if the status file has a measured rate."""
    if not isinstance(status, Mapping):
        return None
    st = status.get("storage") if isinstance(status.get("storage"), Mapping) else {}
    for key, factor in (("archive_gb_per_day", 1.0), ("archive_mb_per_day", 1e-3)):
        v = _num(st.get(key)) if isinstance(st, Mapping) else None
        if v is not None and v > 0:
            return v * factor
    return None


def run_checks(settings: Any, *, error: str | None = None, config_path: str | None = None, offline: bool = False,
               port: int = 8765, env: Mapping[str, str] | None = None, now_ms: int | None = None,
               clock: Callable[[Any], tuple[float | None, float | None, str | None]] | None = None) -> list[Check]:
    """Every check, in order. Nothing here starts, stops or locks anything."""
    env = os.environ if env is None else env
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    checks = check_settings(settings, error, env, config_path)
    if settings is None:
        return checks
    obs = settings.observe
    data_dir = Path(settings.general.data_dir)
    od = observe_dir(data_dir)
    status = read_json(od / STATUS_FILENAME)
    supervisor = read_json(od / SUPERVISOR_FILENAME)

    def guarded(name: str, fn: Callable[[], list[Check]]) -> list[Check]:
        try:
            return fn()
        except Exception as exc:  # one broken check never hides the others
            return [Check(name, WARN, f"the check itself failed: {type(exc).__name__}: {exc}", "report it")]

    db_path = settings.general.db_path
    checks += guarded("catalog", lambda: check_catalog(
        None if db_path == ":memory:" else read_catalog(Path(db_path), obs.statuses), obs.statuses, now_ms))
    from apab.observe.store import SCHEMA_VERSION  # noqa: PLC0415

    checks += guarded("panel", lambda: check_panel(read_observe_db(data_dir / OBSERVE_DB), obs.panel_rates,
                                                    obs.verify_sample_per_group, SCHEMA_VERSION))

    def disk() -> list[Check]:
        free = None
        for p in (data_dir, data_dir.parent):
            with contextlib.suppress(OSError):
                free = shutil.disk_usage(p).free
                break
        return check_disk(free, obs, _archive_files_rate(settings), bool(obs.archive),
                          archived_tokens=_archived_tokens(settings, status), db_gb_per_day=db_rate()[0])

    def db_rate() -> tuple[float, str]:
        uni = (status or {}).get("universe") if isinstance(status, Mapping) else None
        rels = _num(uni.get("relationships_tracked")) if isinstance(uni, Mapping) else None
        return db_growth_gb_per_day(status, int(rels) if rels else None)

    def observe_db() -> list[Check]:
        p = data_dir / OBSERVE_DB
        size = None
        for suffix in ("", "-wal"):
            with contextlib.suppress(OSError):
                size = (size or 0) + os.path.getsize(str(p) + suffix)
        used, held = _db_used_and_detail(p, settings)

        def sizes() -> Mapping[str, Any] | None:
            from apab.observe.dbsize import table_sizes  # noqa: PLC0415

            return table_sizes(p)

        return check_observe_db(size, obs, *db_rate(), used_bytes=used, detail=held, status=status, sizes=sizes)

    checks += guarded("disk", disk)
    checks += guarded("observe_db", observe_db)

    def shipping() -> list[Check]:
        dest = str(obs.archive_ship_to or "")
        if not dest:
            return check_shipping("", None)
        from apab.observe.archive import archive_directory  # noqa: PLC0415

        return check_shipping(dest, probe_destination(dest, Path(archive_directory(settings))))

    checks += guarded("shipping", shipping)

    def scope() -> list[Check]:
        from apab.observe.archive import SCOPE_STATE_NAME, archive_directory  # noqa: PLC0415

        feed = status.get("feed") if isinstance(status, Mapping) and isinstance(status.get("feed"), Mapping) else {}
        tokens = int(_num(feed.get("tokens_subscribed")) or 0) if feed else 0
        if not tokens:
            tokens = int(obs.max_markets) * (1 if settings.polymarket.single_token_per_market else 2)
        state = read_json(Path(archive_directory(settings)) / SCOPE_STATE_NAME) if obs.archive else None
        return check_archive_scope(obs, state, tokens, _archive_rate(status))

    checks += guarded("archive_scope", scope)

    def limits() -> list[Check]:
        pm = settings.polymarket
        feed = status.get("feed") if isinstance(status, Mapping) and isinstance(status.get("feed"), Mapping) else {}
        tokens = int(_num(feed.get("tokens_subscribed")) or 0) if feed else 0
        if not tokens:  # not running yet: the budget (2 tokens per market, 1 with single_token_per_market)
            tokens = int(obs.max_markets) * (1 if pm.single_token_per_market else 2)
        soft, hard = read_nofile()
        return (check_open_files(soft, hard, tokens, pm.tokens_per_socket)
                + check_power(sys.platform, shutil.which("caffeinate"), read_pmset() if sys.platform == "darwin"
                              else None)
                + check_launchd(sys.platform, read_launchd(Path.home(), LAUNCHD_LABELS + (
                    (JUDGE_OPEN_LABEL,) if settings.discovery.judge_open else ()))))

    checks += guarded("os", limits)

    def clock_check() -> list[Check]:
        if offline:
            return check_clock(None, None, None, offline=True)
        offset, err, failure = (clock or (lambda s: asyncio.run(measure_clock(s))))(settings)
        return check_clock(offset, err, failure)

    checks += guarded("clock", clock_check)

    def observer() -> list[Check]:
        held = lock_held(data_dir / MONITOR_LOCK)
        pid = ((status or {}).get("process") or {}).get("pid") if isinstance(status, Mapping) else None
        rss = read_rss_bytes(pid) if pid_alive(pid) else None
        total = _num(((status or {}).get("process") or {}).get("rss_mb_total")) if isinstance(status, Mapping) else None
        if rss is not None and total is not None:  # worker processes: the coordinator's status sums them all
            rss = int(total * 1e6)
        return check_observer(held, status, supervisor, now_ms, rss_bytes=rss,
                              max_lag_ms=float(settings.polymarket.max_feed_lag_ms))

    checks += guarded("observer", observer)
    checks += guarded("loop_stall", lambda: check_stalls(status if isinstance(status, Mapping) else None))
    def reload_hold() -> list[Check]:
        hold, void = reload_hold_state(data_dir, now_ms)
        return check_reload_hold(hold, None if hold is None else void is None)

    checks += guarded("reload_hold", reload_hold)

    def core() -> list[Check]:
        from apab.observe.gap import core_eval_available  # noqa: PLC0415
        from apab.polymarket.books_core import core_available, core_import_error, core_version  # noqa: PLC0415
        from apab.polymarket.core_sockets import core_sockets_available, proxy_for  # noqa: PLC0415

        sockets = str(getattr(obs, "core_sockets", "python"))
        return check_core(str(obs.core), core_available(), core_version(), core_import_error(),
                          status if isinstance(status, Mapping) else None, sockets=sockets,
                          sockets_available=core_sockets_available(),
                          proxy=proxy_for(settings.polymarket.ws_market_url) if sockets != "python" else None,
                          core_eval=str(getattr(obs, "core_eval", "python")), eval_available=core_eval_available())

    checks += guarded("core", core)

    def solver_threads() -> list[Check]:
        from apab.arb.solver import highs_threads_problem  # noqa: PLC0415

        return check_solver_threads(int(getattr(obs, "solver_threads", 0) or 0),
                                    status if isinstance(status, Mapping) else None, highs_threads_problem)

    checks += guarded("solver_threads", solver_threads)

    def workers() -> list[Check]:
        k = int(getattr(obs, "workers", 1) or 1)
        feed = status.get("feed") if isinstance(status, Mapping) and isinstance(status.get("feed"), Mapping) else {}
        tokens = int(_num(feed.get("tokens_subscribed")) or 0) if feed else 0
        budget = not tokens
        if budget:
            tokens = int(obs.max_markets) * (1 if settings.polymarket.single_token_per_market else 2)
        held = lock_held(data_dir / MONITOR_LOCK)
        total = _num(((status or {}).get("process") or {}).get("rss_mb_total")) if isinstance(status, Mapping) else None
        if total is None and isinstance(status, Mapping):
            total = _num((status.get("process") or {}).get("rss_mb"))
        rss = int(total * 1e6) if held and total is not None else None
        return (check_workers_setup(k, os.cpu_count(), tokens, read_available_memory(), rss, tokens_from_budget=budget)
                + check_worker_processes(status, held, read_worker_locks(data_dir), k))

    checks += guarded("workers", workers)
    try:
        jview = judge_open_view(settings, now_ms)
    except Exception as exc:  # noqa: BLE001 - the judge's check reports it below
        jview, jerror = None, f"{type(exc).__name__}: {exc}"
    else:
        jerror = None
    add_judge_memory(checks, jview)

    def connections() -> list[Check]:
        pm = settings.polymarket
        k = int(getattr(obs, "workers", 1) or 1)
        feed = status.get("feed") if isinstance(status, Mapping) and isinstance(status.get("feed"), Mapping) else {}
        rows = [w for w in (status or {}).get("workers") or [] if isinstance(w, Mapping)] \
            if isinstance(status, Mapping) else []
        per_process = [int(_num(w.get("tokens_subscribed")) or 0) for w in rows]
        if not any(per_process):
            n = int(_num(feed.get("tokens_subscribed")) or 0) if feed else 0
            per_process = [n] if n else []
        budget = not per_process
        if budget:  # not run yet: the market budget split over the processes
            total = int(obs.max_markets) * (1 if pm.single_token_per_market else 2)
            per_process = [total // k + (1 if i < total % k else 0) for i in range(k)]
        elif pm.single_token_per_market:  # one token per market on the wire
            per_process = [t // 2 for t in per_process]
        stats = feed.get("stats") if isinstance(feed.get("stats"), Mapping) else {}
        live = isinstance(status, Mapping) and status.get("state") != "stopped" and assess(
            status, now_ms=now_ms).get("alive")
        return check_connections(planned_connections(per_process, pm.ws_max_assets_per_connection),
                                 int(pm.ws_max_connections), max(2, int(pm.ws_max_assets_per_connection) // 2 * 2),
                                 tokens=sum(per_process), processes=len(per_process),
                                 open_now=int(stats["connected"]) if live and isinstance(stats.get("connected"), int)
                                 else None,
                                 running=int(stats["connections"]) if live and isinstance(stats.get("connections"), int)
                                 else None, tokens_from_budget=budget)

    checks += guarded("connections", connections)

    def universe() -> list[Check]:
        u = status.get("universe") if isinstance(status, Mapping) and isinstance(status.get("universe"), Mapping) \
            else None
        if u is not None and isinstance(u.get("skipped"), Mapping):
            return check_universe_budget(u["skipped"], u.get("relationships_total"), "the running universe")
        last = read_last_universe(data_dir / OBSERVE_DB)
        if last is not None:
            return check_universe_budget(last.get("skipped"), last.get("candidates"),
                                         "the last universe recorded in observe.db")
        return check_universe_budget(None, None, "no run recorded")

    checks += guarded("universe", universe)

    def judge() -> list[Check]:
        if jerror is not None:
            if not settings.discovery.judge_open:
                return []
            raise RuntimeError(jerror)
        loaded = None
        if jview is not None and jview.get("enabled") and jview.get("mode") != "tick" \
                and not jview.get("watcher_running"):
            loaded = read_launchd_loaded(JUDGE_OPEN_LABEL)
        return check_judge_open(jview, loaded=loaded, now_ms=now_ms)

    checks += guarded("judge_open", judge)
    checks += guarded("dashboard_port", lambda: check_dashboard_port(probe_port(port)))
    return checks
