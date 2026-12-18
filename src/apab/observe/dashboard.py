"""``apab observe dashboard``: a small local web page for the observation run (docs/observe_dashboard.md).

A separate process, standard library only. It reads what the observer and the supervisor already
write - ``<data_dir>/observe/status.json``, ``supervisor.json`` and ``<data_dir>/observe.db``
(opened read-only, ``mode=ro``, short queries with a deadline) - and never imports the runtime,
so it works while the observer is stopped, starting, hung or has never run. The only thing it
changes is the supervisor's control file, through :func:`~apab.observe.supervisor.write_control`
(the same path as ``apab observe start|stop|restart``), and its own history file
``<data_dir>/observe/dashboard_history.jsonl`` (a sample of the status every 30 s, 8 days kept),
which feeds the charts.

Safety: binds to 127.0.0.1 by default. Every request must carry a ``Host`` this machine answers
to (no DNS rebinding); a POST needs the random token embedded in the page and a same-origin
``Origin``. Bound to another interface, the page is read-only unless ``allow_control``.
"""

from __future__ import annotations

import bisect
import contextlib
import dataclasses
import functools
import hmac
import ipaddress
import json
import logging
import math
import os
import plistlib
import secrets
import shutil
import socket
import sqlite3
import threading
import time
from array import array
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import resources
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, urlsplit

from apab.observe.machine import MachineSampler, other_cpu, other_traffic
from apab.observe.status import (
    CONTROL_FILENAME,
    GB,
    STATUS_FILENAME,
    SUPERVISOR_FILENAME,
    assess,
    judge_open_status,
    observe_dir,
    opportunity_groups,
    read_json,
    supervisor_summary,
)
from apab.observe.supervisor import write_control

log = logging.getLogger("apab.observe.dashboard")

OBSERVE_DB_FILENAME = "observe.db"  # in general.data_dir (apab.observe.runtime, not imported here)
HISTORY_FILENAME = "dashboard_history.jsonl"
WORKERS_DIRNAME = "workers"  # apab.observe.workers (not imported here): each worker's own status file
HISTORY_EVERY_S = 10.0  # a 10-s stall shows; 8 days of samples stay about 20 MB (docs)
LEGACY_EVERY_S = 30.0  # the older history format sampled every 30 s
HISTORY_KEEP_MS = 8 * 86_400_000
HISTORY_TRIM_SLACK_MS = 3_600_000  # the file is rewritten (trimmed) once its oldest line is this much too old
HISTORY_MAX_POINTS = 720  # a chart gets at most this many points (bucket means)
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765
QUERY_DEADLINE_S = 1.0  # one observe.db query is aborted after this long
COVERAGE_SCAN_DEADLINE_S = 5.0  # ... but the relationship page's read of the coverage intervals (no index; the page gives up after 8 s)
DB_BUSY_TIMEOUT_S = 0.5
MAX_BODY_BYTES = 4096
MAX_PAUSE_MIN = 7 * 24 * 60  # a timed pause from the page: at most a week
LOW_FREE_DISK_GB = 10.0  # below this the banner warns
TOKEN_HEADER = "X-Dashboard-Token"
LOOPBACK_NAMES = frozenset({"localhost", "127.0.0.1", "::1"})

# Where the numbers of the feed are, by candidate key, in order: the feed's own stats() keys grow
# (lag, Mbit/s, loop delay are being added), so the page looks them up here and nowhere else.
# Each candidate is (key, factor to the unit of the name); a mapping value (p50 / p95 / max) gives
# its first present SUBKEYS entry. ``feed.stats`` is searched first, then ``feed``, then the
# controller's signals.
FEED_KEYS: dict[str, tuple[tuple[str, float], ...]] = {
    "mbit_s": (("mbit_s", 1.0), ("mbps", 1.0), ("in_mbit_s", 1.0), ("bytes_per_s", 8e-6), ("bytes_s", 8e-6)),
    "lag_ms": (("lag_ms", 1.0), ("feed_lag_ms", 1.0), ("lag_p50_ms", 1.0), ("lag_s", 1000.0)),
    "loop_delay_ms": (("loop_delay_p95_ms", 1.0), ("loop_delay_ms", 1.0), ("loop_lag_ms", 1.0)),
}
SUBKEYS = ("p95", "p50", "value", "max")
SHARD_LIST_KEYS = ("shards",)  # per-socket entries: the worst socket's lag_ms when there is no total

# Optional tables (other packages add them): the relationship column may be named either way.
REL_COLUMNS = ("relationship_id", "rid")


# ------------------------------------------------------------------------------------- numbers


def _num(value: Any) -> float | int | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return value if math.isfinite(value) else None


def _section(doc: Mapping[str, Any] | None, name: str) -> Mapping[str, Any]:
    value = doc.get(name) if isinstance(doc, Mapping) else None
    return value if isinstance(value, Mapping) else {}


def _pick(where: Mapping[str, Any], candidates: Iterable[tuple[str, float]]) -> float | None:
    for key, factor in candidates:
        value = where.get(key)
        if isinstance(value, Mapping):
            value = next((value[k] for k in SUBKEYS if _num(value.get(k)) is not None), None)
        n = _num(value)
        if n is not None:
            return n * factor
    return None


def feed_value(doc: Mapping[str, Any] | None, name: str) -> float | None:
    """``name`` (a key of :data:`FEED_KEYS`) from the status, wherever the feed put it; None when
    absent."""
    feed = _section(doc, "feed")
    stats = _section(feed, "stats")
    candidates = FEED_KEYS[name]
    for where in (stats, feed):
        value = _pick(where, candidates)
        if value is not None:
            return value
    if name == "lag_ms":  # no total: the worst socket
        for key in SHARD_LIST_KEYS:
            shards = stats.get(key)
            if isinstance(shards, list):
                lags = [v for s in shards if isinstance(s, Mapping) and (v := _num(s.get("lag_ms"))) is not None]
                if lags:
                    return max(lags)
    return _pick(_section(_section(doc, "controller"), "signals"), candidates)


# ------------------------------------------------------------------------------------- summary


def _local_midnight_ms(now_ms: int) -> int:
    d = datetime.fromtimestamp(now_ms / 1000).replace(hour=0, minute=0, second=0, microsecond=0)
    return int(d.timestamp() * 1000)


def summarize(doc: Mapping[str, Any] | None, verdict: Mapping[str, Any], sup: Mapping[str, Any] | None,
              sup_doc: Mapping[str, Any] | None, *, now_ms: int, db_bytes: int | None = None,
              free_gb: float | None = None) -> dict[str, Any]:
    """The few numbers the page shows, in plain units, with the state word and its tone (``ok`` /
    ``warn`` / ``stop``) and the reasons for a warning. Every value is None when unknown."""
    proc = _section(doc, "process")
    uni = _section(doc, "universe")
    win = _section(doc, "windows")
    gaps = _section(doc, "gaps")
    store = _section(doc, "storage")
    ctrl = _section(doc, "controller")
    jobs = _section(doc, "jobs")
    issues: list[str] = []
    state = doc.get("state") if isinstance(doc, Mapping) else None
    running = False
    if doc is None:
        word, tone, detail = "never run", "stop", "No status file: the observer has not run with this data directory."
    elif state == "stopped":
        word, tone = "stopped", "stop"
        detail = f"Stopped ({proc.get('end_reason') or 'no reason given'})."
    elif verdict.get("alive") is False:
        word, tone = "not running", "stop"
        detail = f"The observer process is gone (last state: {state}); it did not write a final status."
    elif verdict.get("stale"):
        word, tone = "stale", "warn"
        age = _num(verdict.get("heartbeat_age_s"))
        detail = (f"No heartbeat for {age:,.0f} s: the observer may be hung." if age is not None
                  else "No heartbeat in the status file.")
    elif state in ("starting", "stopping"):
        word, tone, detail = str(state), "warn", ("Loading the relationships." if state == "starting"
                                                  else "Shutting down cleanly.")
    else:
        word, tone, detail, running = "running", "ok", "Running and keeping up.", True

    supervised = bool(sup and sup.get("alive") and sup.get("state") != "exited")
    if not supervised:
        issues.append("No supervisor is running: the buttons record the wish, but nothing acts on it "
                      "until `apab observe supervise` (or the LaunchAgent) runs.")
    elif sup and sup.get("want") == "stopped" and word in ("stopped", "not running", "never run"):
        detail = "Stopped on request (Start runs it again)."
    elif sup and sup.get("state") == "backoff" and not running:
        nxt = _num(sup.get("next_start_ms"))
        detail += f" The supervisor restarts it in {max(0.0, (nxt - now_ms) / 1000):.0f} s." if nxt else ""

    outages = []
    open_gaps = gaps.get("open")
    if running and isinstance(open_gaps, Mapping):
        for kind, g in sorted(open_gaps.items()):
            since = _num(g.get("since_ms")) if isinstance(g, Mapping) else None
            workers = g.get("workers") if isinstance(g, Mapping) and isinstance(g.get("workers"), list) else None
            outages.append({"kind": kind, "since_ms": since, "workers": workers,
                            "age_s": None if since is None else max(0.0, (now_ms - since) / 1000)})
            who = f" (worker {', '.join(str(i) for i in workers)})" if workers else ""  # with observe.workers >= 2
            issues.append(f"Outage open: {kind}{who}"
                          + (f" for {_dur(max(0.0, (now_ms - since) / 1000))}." if since else "."))
    if running:
        for name, j in sorted(jobs.items()):
            if isinstance(j, Mapping) and j.get("state") not in ("running", "ended", None):
                err = f": {j.get('last_error')}" if j.get("last_error") else ""
                issues.append(f"Job {name} is {j.get('state')}{err}")
        level = ctrl.get("level")
        if level not in (None, "ok"):
            issues.append(f"Load controller level: {level}.")
        if _section(store, "archive_guard").get("paused"):
            issues.append("The raw-feed archive is paused by the disk guard.")
        errors = sorted(k for k, v in doc.items() if isinstance(v, Mapping) and set(v) == {"error"})
        for k in errors:
            issues.append(f"Status section {k} failed: {doc[k]['error']}")
    free = free_gb if free_gb is not None else _num(store.get("free_disk_gb"))
    if free is not None and free < LOW_FREE_DISK_GB:
        issues.append(f"Only {free:.1f} GB free on the data disk.")
    if tone == "ok" and any(not i.startswith("No supervisor") for i in issues):
        tone, detail = "warn", "Running, with the warnings below."
    if tone == "ok" and not supervised:
        tone = "warn"

    restarts_today = None
    if isinstance(sup_doc, Mapping) and isinstance(sup_doc.get("restarts"), list):
        midnight = _local_midnight_ms(now_ms)
        restarts_today = sum(1 for r in sup_doc["restarts"] if isinstance(r, Mapping)
                             and (_num(r.get("at_ms")) or 0) >= midnight
                             and r.get("reason") in ("crash", "hang", "restart"))
    job_restarts = sum(int(j.get("restarts") or 0) for j in jobs.values() if isinstance(j, Mapping)) if jobs else None

    panel = _section(uni, "panel")
    members, ptracked = _num(panel.get("members")), _num(panel.get("tracked"))
    live = running  # numbers of a stopped / stale observer are not "now"
    db_b = db_bytes if db_bytes is not None else _num(store.get("observe_db_bytes"))
    return {
        "state": word, "tone": tone, "detail": detail, "issues": issues, "supervised": supervised,
        "healthy": bool(verdict.get("healthy")), "heartbeat_age_s": _num(verdict.get("heartbeat_age_s")),
        "uptime_s": _num(proc.get("uptime_s")) if live else None,
        "restarts_today": restarts_today, "restarts_total": _num(sup.get("restart_count")) if sup else None,
        "job_restarts": job_restarts, "controller_level": ctrl.get("level"), "outages": outages,
        # of the relationships whose markets are open for trading (the catalog keeps the ended ones: status.open_universe)
        "share_tracked": _num(uni.get("share_tracked_open") if uni.get("share_tracked_open") is not None
                              else uni.get("share_tracked")),
        "relationships_ended": _num(uni.get("relationships_ended")),
        "share_panel": ptracked / members if members and ptracked is not None else None,
        "relationships_tracked": _num(uni.get("relationships_tracked")),
        "relationships_total": _num(uni.get("relationships_total")),
        "panel_tracked": ptracked, "panel_members": members,
        "tokens_subscribed": _num(_section(doc, "feed").get("tokens_subscribed")),
        "mbit_s": feed_value(doc, "mbit_s") if live else None,
        "feed_lag_ms": feed_value(doc, "lag_ms") if live else None,
        "loop_delay_ms": feed_value(doc, "loop_delay_ms") if live else None,
        "eval_lag_p95_ms": _num(gaps.get("lag_p95_ms")) if live else None,
        "profitable_now": _num(win.get("open_now")) if live else None,
        "profit_now_usd": _num(win.get("profit_now_usd")) if live else None,
        # each opportunity once (None from an observer that does not write them: the page shows per-relationship figures)
        "distinct_now": _num(win.get("distinct_now")) if live else None,
        "profit_distinct_usd": _num(win.get("profit_distinct_usd")) if live else None,
        "opened_last_hour": _num(win.get("opened_last_hour")),
        "opened_today": _num(win.get("opened_today_utc")),
        "archive_gb": _num(store.get("archive_gb")),
        "observe_db_gb": None if db_b is None else db_b / GB,
        "free_disk_gb": free,
        "written_ms": _num(doc.get("written_ms")) if isinstance(doc, Mapping) else None,
    }


def _dur(seconds: float) -> str:
    s = int(seconds)
    if s < 120:
        return f"{s} s"
    if s < 7200:
        return f"{s // 60} min"
    if s < 172800:
        return f"{s // 3600} h {s % 3600 // 60} min"
    return f"{s // 86400} days"


# ------------------------------------------------------------------------------------- observe.db


class DbUnavailable(Exception):
    """observe.db is missing (never written) - not an error."""


def connect_ro(path: Path, *, deadline_s: float = QUERY_DEADLINE_S) -> sqlite3.Connection:
    """A read-only connection (``mode=ro``: SQLite refuses any write) whose statements are
    aborted after ``deadline_s``. Raises :class:`DbUnavailable` when the file does not exist."""
    if not path.is_file():
        raise DbUnavailable(str(path))
    conn = sqlite3.connect(f"file:{quote(str(path.absolute()))}?mode=ro", uri=True, timeout=DB_BUSY_TIMEOUT_S,
                           check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = 1")
    end = time.monotonic() + deadline_s
    conn.set_progress_handler(lambda: 1 if time.monotonic() > end else 0, 20_000)
    return conn


def table_columns(conn: sqlite3.Connection, table: str) -> list[str]:
    """The columns of ``table`` (empty when it does not exist)."""
    return [r[1] for r in conn.execute("SELECT * FROM pragma_table_info(?)", (table,))]


def select(conn: sqlite3.Connection, table: str, columns: Iterable[str] | None = None, *,
           where: Mapping[str, Any] | None = None, order: str | None = None, limit: int = 50
           ) -> list[dict[str, Any]] | None:
    """Rows of ``table`` (None when the table does not exist). Identifiers come only from the
    table's own schema (unknown ones are dropped); values are bound as parameters."""
    have = table_columns(conn, table)
    if not have:
        return None
    cols = [c for c in (columns or have) if c in have] or have
    sql = f"SELECT {', '.join(cols)} FROM {table}"
    params: list[Any] = []
    if where:
        conds = []
        for col, value in where.items():
            if col not in have:
                return []
            conds.append(f"{col} = ?")
            params.append(value)
        sql += " WHERE " + " AND ".join(conds)
    if order:
        col, _, direction = order.partition(" ")
        if col in have or col == "rowid":
            sql += f" ORDER BY {col} {'ASC' if direction.upper() == 'ASC' else 'DESC'}"
    sql += " LIMIT ?"
    params.append(max(1, int(limit)))
    return [{k: _cell(v) for k, v in zip(r.keys(), r, strict=True)} for r in conn.execute(sql, params)]


def _cell(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, bytes):
        return None
    if isinstance(value, str) and value[:1] in "[{":
        with contextlib.suppress(ValueError):
            return json.loads(value)
    return value


def _rel_column(conn: sqlite3.Connection, table: str) -> str | None:
    have = table_columns(conn, table)
    return next((c for c in REL_COLUMNS if c in have), None)


WINDOW_COLUMNS = ("id", "relationship_id", "kind", "opened_ms", "closed_ms", "last_seen_ms", "close_reason",
                  "open_profit", "peak_profit", "open_cost", "open_roi", "peak_roi", "open_gap", "observations",
                  "tw_profit")
GAP_COLUMNS = ("id", "session_id", "kind", "start_ms", "end_ms", "detail")


# ------------------------------------------------------------------------------------- history


class RelationshipTitles:
    """Relationship id -> (title, kind) from the catalog (``general.db_path``), opened read-only
    per lookup and cached; an id it does not know, a missing catalog or a failed query gives
    (None, None), so the page falls back to the id. Failures are not cached."""

    MAX_CACHED = 100_000

    def __init__(self, path: str | os.PathLike[str] | None):
        self.path = Path(path) if path else None
        self._cache: dict[str, tuple[str | None, str | None]] = {}
        self._lock = threading.Lock()

    def lookup(self, ids: Iterable[Any]) -> dict[str, tuple[str | None, str | None]]:
        wanted = {str(i) for i in ids if i is not None}
        with self._lock:
            missing = sorted(i for i in wanted if i not in self._cache)
        found: dict[str, tuple[str | None, str | None]] = {}
        if missing and self.path is not None:
            try:
                conn = connect_ro(self.path)
            except (DbUnavailable, sqlite3.Error):
                conn = None
            if conn is not None:
                try:
                    if table_columns(conn, "relationships"):
                        for i in range(0, len(missing), 500):
                            chunk = missing[i:i + 500]
                            for r in conn.execute("SELECT id, title, kind FROM relationships WHERE id IN "
                                                  f"({','.join('?' * len(chunk))})", chunk):
                                found[str(r["id"])] = (r["title"], r["kind"])
                        with self._lock:
                            if len(self._cache) > self.MAX_CACHED:
                                self._cache.clear()
                            for i in missing:
                                self._cache[i] = found.get(i, (None, None))
                except sqlite3.Error:
                    pass
                finally:
                    conn.close()
        with self._lock:
            return {i: self._cache.get(i) or found.get(i) or (None, None) for i in wanted}

    def annotate(self, rows: list[dict[str, Any]] | None, id_key: str, *, title_key: str = "title") -> None:
        """Add ``title_key`` (and ``kind`` where the row has none) to each row, in place."""
        if not rows:
            return
        names = self.lookup(r.get(id_key) for r in rows if isinstance(r, dict))
        for r in rows:
            if not isinstance(r, dict):
                continue
            title, kind = names.get(str(r.get(id_key)), (None, None))
            if not r.get(title_key):
                r[title_key] = title
            if not r.get("kind"):
                r["kind"] = kind


# The history keeps, per sample (every HISTORY_EVERY_S), the observer's health and the machine's
# state. In memory it is columnar (one float32 array per series): 8 days of 10-s samples are
# about 10 MB, where a list of dicts would be ten times that. In the file each sample is one JSON
# line with short keys (SERIES), rounded, nulls and zero counts left out.

STATES = ("", "running", "starting", "stopping", "stopped", "stale", "not running", "never run", "paused")
LEVEL_ORDER = ("ok", "hold", "recovering", "overloaded", "emergency")  # apab.observe.status.LEVEL_ORDER
BEHIND_LEVELS = ("overloaded", "emergency")
BEHIND_GAPS = ("lag", "overload", "feed_down")  # an open gap of these kinds: the observer is behind
OPEN_BITS = {"lag": 1, "overload": 2, "feed_down": 4}  # open_mask; any other kind open: 8
OTHER_OPEN_BIT = 8


@dataclass(frozen=True)
class Series:
    """One history series: ``name`` (API), ``key`` (file), ``agg`` per bucket - ``mean`` (the mean,
    and the max as ``<name>_max``), ``max``, ``min`` (the mean, and the min as ``<name>_min``),
    ``sum`` (events in the bucket), ``or`` (bit flags) - and the decimals kept in the file."""

    name: str
    key: str
    agg: str
    nd: int


SERIES = (
    # the observer (from status.json; None while it does not run)
    Series("mbit_s", "mb", "mean", 2), Series("feed_lag_ms", "fl", "mean", 0),
    Series("feed_lag_max_ms", "flx", "max", 0), Series("loop_delay_ms", "ld", "mean", 1),
    Series("loop_delay_max_ms", "ldx", "max", 0), Series("eval_lag_p95_ms", "el", "mean", 0),
    Series("share_tracked", "sh", "mean", 4), Series("usable_share", "us", "min", 4),
    Series("profitable_now", "pn", "mean", 0), Series("profit_now_usd", "pu", "mean", 3),
    Series("distinct_now", "dn", "mean", 0), Series("profit_distinct_usd", "pd", "mean", 3),  # (older lines: null)
    # the distinct profit by the judge's verdict known when the sample was taken (older lines: null)
    Series("profit_judged_valid_usd", "pjv", "mean", 3), Series("profit_judged_invalid_usd", "pji", "mean", 3),
    Series("level", "lv", "max", 0), Series("shed", "sd", "max", 0), Series("sheds", "ss", "sum", 0),
    Series("reconnects", "rc", "sum", 0), Series("lagging", "lg", "max", 0),
    Series("g_lag", "gl", "sum", 0), Series("g_overload", "go", "sum", 0), Series("g_feed_down", "gf", "sum", 0),
    Series("g_other", "gx", "sum", 0), Series("open_mask", "om", "or", 0), Series("obs_cpu", "oc", "mean", 3),
    # the machine (MachineSampler; None where the platform cannot give it)
    Series("cores", "nc", "max", 0), Series("load1", "la", "mean", 2), Series("cpu", "cpu", "mean", 3),
    Series("other_cpu", "xc", "mean", 3), Series("speed_limit", "sl", "min", 0), Series("therm", "th", "max", 0),
    Series("mem_free_gb", "mf", "min", 2), Series("mem_pressure", "mp", "max", 0),
    Series("net_in", "ni", "mean", 2), Series("net_out", "no", "mean", 2), Series("other_net", "xn", "mean", 2),
    Series("wifi_dbm", "wf", "mean", 0),
    Series("dt", "dt", "sum", 1),  # seconds this sample stands for
)
SERIES_BY_NAME = {s.name: s for s in SERIES}
KEY_TO_NAME = {s.key: s.name for s in SERIES}
MACHINE_SERIES = ("cores", "load1", "cpu", "other_cpu", "speed_limit", "therm", "mem_free_gb", "mem_pressure",
                  "net_in", "net_out", "other_net", "wifi_dbm")
HISTORY_SERIES = tuple(s.name for s in SERIES)  # (the old name: the chart's series)
DB_STEP_MS = 60_000  # a hole in the history is filled from observe.db minute by minute
DB_FILL_CACHE_S = 60.0
NAN = float("nan")


def _fnum(v: Any) -> float:
    n = _num(v)
    return NAN if n is None else float(n)


def _encode(sample: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {"t": int(sample["t"])}
    if sample.get("state"):
        out["state"] = sample["state"]
    for s in SERIES:
        v = _num(sample.get(s.name))
        if v is None or (s.agg in ("sum", "or") and v == 0 and s.name != "dt"):
            continue
        out[s.key] = round(v, s.nd) if s.nd else int(round(v))
    return out


def _decode(obj: Any) -> dict[str, Any] | None:
    """A file line (new short keys, or the old long names of the 30-s history) -> a sample."""
    if not isinstance(obj, dict) or not isinstance(obj.get("t"), int | float):
        return None
    out: dict[str, Any] = {"t": int(obj["t"]), "state": obj.get("state") if isinstance(obj.get("state"), str) else None}
    for k, v in obj.items():
        name = KEY_TO_NAME.get(k) or (k if k in SERIES_BY_NAME else None)
        if name is not None:
            out[name] = _num(v)
    if "dt" not in obj:  # a line of the older format: one sample every 30 s, no counters
        out["dt"] = LEGACY_EVERY_S
        return out
    for s in SERIES:
        if s.agg in ("sum", "or") and out.get(s.name) is None:
            out[s.name] = 0  # left out of the line because zero
    return out


@dataclass
class History:
    """``dashboard_history.jsonl``: one JSON line per sample, kept ``keep_ms`` (the dashboard's
    own file; lines it cannot parse are skipped; lines of the older 30-s format load too). Kept in
    memory as columns, for the charts and the comparisons."""

    path: Path
    keep_ms: int = HISTORY_KEEP_MS
    trim_slack_ms: int = HISTORY_TRIM_SLACK_MS

    def __post_init__(self) -> None:
        self._lock = threading.Lock()
        self._clear()

    def _clear(self) -> None:
        self.t = array("q")
        self.state = bytearray()
        self.cols: dict[str, array] = {s.name: array("f") for s in SERIES}

    def __len__(self) -> int:
        return len(self.t)

    def _append(self, sample: Mapping[str, Any]) -> None:
        if self.t and sample["t"] < self.t[-1]:  # out of order (clock step back): keep the order
            return
        self.t.append(int(sample["t"]))
        st = sample.get("state")
        self.state.append(STATES.index(st) if st in STATES else 0)
        for name, col in self.cols.items():
            col.append(_fnum(sample.get(name)))

    def _row(self, i: int) -> dict[str, Any]:
        out: dict[str, Any] = {"t": self.t[i], "state": STATES[self.state[i]] or None}
        for name, col in self.cols.items():
            v = col[i]
            out[name] = None if v != v else v
        return out

    @property
    def samples(self) -> list[dict[str, Any]]:
        """Every sample as a dict (tests and small reads; the charts use :meth:`rows`)."""
        with self._lock:
            return [self._row(i) for i in range(len(self.t))]

    def load(self, now_ms: int) -> None:
        out = []
        with contextlib.suppress(OSError), open(self.path, encoding="utf-8") as f:
            for line in f:
                with contextlib.suppress(ValueError):
                    s = _decode(json.loads(line))
                    if s is not None and s["t"] >= now_ms - self.keep_ms:
                        out.append(s)
        out.sort(key=lambda s: s["t"])
        with self._lock:
            self._clear()
            for s in out:
                self._append(s)

    def _trim(self, since_ms: int) -> None:
        i = bisect.bisect_left(self.t, since_ms)
        self.t = self.t[i:]
        self.state = self.state[i:]
        self.cols = {k: v[i:] for k, v in self.cols.items()}

    def add(self, sample: dict[str, Any]) -> None:
        now = int(sample["t"])
        with self._lock:
            self._append(sample)
            trim = bool(self.t) and self.t[0] < now - self.keep_ms - self.trim_slack_ms
            if trim:
                self._trim(now - self.keep_ms)
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                if trim:
                    tmp = self.path.with_name(f".{self.path.name}.{os.getpid()}.tmp")
                    with open(tmp, "w", encoding="utf-8") as f:
                        f.writelines(json.dumps(_encode(self._row(i)), allow_nan=False, separators=(",", ":")) + "\n"
                                     for i in range(len(self.t)))
                    os.replace(tmp, self.path)
                else:
                    with open(self.path, "a", encoding="utf-8") as f:
                        f.write(json.dumps(_encode(sample), allow_nan=False, separators=(",", ":")) + "\n")
            except (OSError, ValueError) as exc:
                log.warning("dashboard: cannot write %s: %s", self.path, exc)

    def rows(self, start_ms: int, end_ms: int) -> list[dict[str, Any]]:
        """The samples with ``start_ms <= t < end_ms`` (``t`` is the end of the interval a sample
        stands for)."""
        with self._lock:
            i, j = bisect.bisect_left(self.t, start_ms), bisect.bisect_left(self.t, end_ms)
            return [self._row(k) for k in range(i, j)]

    def times(self, start_ms: int, end_ms: int) -> list[int]:
        with self._lock:
            i, j = bisect.bisect_left(self.t, start_ms), bisect.bisect_left(self.t, end_ms)
            return list(self.t[i:j])

    def series(self, hours: float, now_ms: int, max_points: int = HISTORY_MAX_POINTS,
               fill: Callable[[int, int, list[tuple[int, int]]], list[dict[str, Any]]] | None = None
               ) -> dict[str, Any]:
        """The samples of the last ``hours`` in at most ``max_points`` buckets of ``step_ms``:
        per series the mean, and the max (``<name>_max``) / min (``<name>_min``) / sum as
        :data:`SERIES` says. A bucket without a sample is absent (the chart breaks its line there),
        unless ``fill`` gives rows from observe.db for the holes (those buckets carry ``src: db``)."""
        hours = min(max(float(hours), 0.1), self.keep_ms / 3_600_000)
        start = now_ms - int(hours * 3_600_000)
        step = max(int(HISTORY_EVERY_S * 1000), math.ceil((now_ms - start) / max_points))
        rows = self.rows(start, now_ms + 1)
        if fill is not None:
            gaps = holes([r["t"] for r in rows], start, now_ms, HOLE_MS)
            if gaps:
                rows = sorted(rows + fill(start, now_ms, gaps), key=lambda r: r["t"])
        last = max(0, math.ceil((now_ms - start) / step) - 1)  # a sample at now_ms joins the last bucket
        buckets: dict[int, list[dict[str, Any]]] = {}
        for s in rows:
            buckets.setdefault(min(int((s["t"] - start) // step), last), []).append(s)
        points = [{"t": start + b * step + step // 2, **aggregate(buckets[b])} for b in sorted(buckets)]
        return {"hours": hours, "start_ms": start, "end_ms": now_ms, "step_ms": step, "points": points}


HOLE_MS = int(3 * HISTORY_EVERY_S * 1000)  # no sample for this long: the dashboard was not running


def holes(times: Iterable[int], start_ms: int, end_ms: int, gap_ms: int = HOLE_MS) -> list[tuple[int, int]]:
    """The stretches of [start_ms, end_ms) longer than ``gap_ms`` without a sample."""
    out = []
    prev = start_ms
    for t in times:
        if t - prev > gap_ms:
            out.append((prev, t))
        prev = max(prev, t)
    if end_ms - prev > gap_ms:
        out.append((prev, end_ms))
    return out


def aggregate(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """One chart point from the samples of a bucket (see :class:`Series`); ``paused`` and
    ``measured`` are the shares of the bucket's time paused and with the machine measured,
    ``src`` is ``db`` when every row came from observe.db."""
    p: dict[str, Any] = {"state": rows[-1].get("state")}
    if rows and all(r.get("src") == "db" for r in rows):
        p["src"] = "db"
    total = sum(_num(r.get("dt")) or 0.0 for r in rows) or None
    weights = [(_num(r.get("dt")) or 0.0) for r in rows]
    p["paused"] = (sum(w for r, w in zip(rows, weights, strict=True) if r.get("state") == "paused") / total
                   if total else None)
    p["measured"] = (sum(w for r, w in zip(rows, weights, strict=True) if _num(r.get("cores")) is not None) / total
                     if total else None)
    for s in SERIES:
        vals = [v for r in rows if (v := _num(r.get(s.name))) is not None]
        if s.agg == "sum":
            p[s.name] = sum(vals) if vals else None
            continue
        if s.agg == "or":
            p[s.name] = int(functools.reduce(lambda a, b: a | int(b), vals, 0)) if vals else None
            continue
        if not vals:
            p[s.name] = None
            if s.agg in ("mean", "min"):
                p[f"{s.name}_{'max' if s.agg == 'mean' else 'min'}"] = None
            continue
        if s.agg == "max":
            p[s.name] = max(vals)
        else:
            p[s.name] = sum(vals) / len(vals)
            p[f"{s.name}_{'max' if s.agg == 'mean' else 'min'}"] = max(vals) if s.agg == "mean" else min(vals)
    return p


# ------------------------------------------------------------------------------------- one sample


def level_rank(level: Any) -> int | None:
    return LEVEL_ORDER.index(level) if level in LEVEL_ORDER else None


def pause_state(control: Mapping[str, Any] | None, sup_doc: Mapping[str, Any] | None, now_ms: int) -> dict[str, Any]:
    """Is the run paused by the operator (the last control action is ``pause``), until when (None:
    until resumed), and is the time to resume already past (the supervisor is about to start it)."""
    paused = bool(isinstance(control, Mapping) and control.get("action") == "pause" and control.get("want") == "stopped")
    until = None
    if paused:
        until = _num(control.get("resume_at_ms")) if isinstance(control, Mapping) else None
        if until is None and isinstance(sup_doc, Mapping):
            until = _num(sup_doc.get("paused_until_ms"))
    return {"paused": paused, "until_ms": int(until) if until is not None else None,
            "since_ms": _num(control.get("ts_ms")) if paused and isinstance(control, Mapping) else None,
            "resuming": bool(paused and until is not None and until <= now_ms)}


def _shards(doc: Mapping[str, Any] | None) -> list[Mapping[str, Any]]:
    shards = _section(_section(doc, "feed"), "stats").get("shards")
    return [s for s in shards if isinstance(s, Mapping)] if isinstance(shards, list) else []


@dataclass
class ObserverTracker:
    """Turns successive status documents into one history sample of the observer: counters
    (reconnects, gaps opened, relationships shed) become events in the interval, CPU seconds
    (the coordinator's and every worker's ``cpu_s``) become cores in use."""

    prev_reconnects: float | None = None
    prev_counts: dict[str, float] = field(default_factory=dict)
    prev_shed: float | None = None
    prev_cpu: dict[str, float] = field(default_factory=dict)
    prev_written: float | None = None
    worker_cpu: dict[int, float | None] = field(default_factory=dict)  # worker index -> cores, latest

    def reset(self) -> None:
        self.prev_reconnects, self.prev_counts, self.prev_shed = None, {}, None
        self.prev_cpu, self.prev_written, self.worker_cpu = {}, None, {}

    @staticmethod
    def _delta(now: float | None, prev: float | None) -> float | None:
        if now is None or prev is None:
            return None
        return now - prev if now >= prev else now  # a new process counts from 0

    def sample(self, doc: Mapping[str, Any] | None, summary: Mapping[str, Any], *,
               shed_total: float | None = None) -> dict[str, Any]:
        out: dict[str, Any] = {k: summary.get(k) for k in ("mbit_s", "feed_lag_ms", "loop_delay_ms", "eval_lag_p95_ms",
                                                             "share_tracked", "profitable_now", "profit_now_usd",
                                                             "distinct_now", "profit_distinct_usd")}
        live = summary.get("state") in ("running",) and isinstance(doc, Mapping)
        if not live:
            self.reset()
            return out
        feed = _section(doc, "feed")
        stats = _section(feed, "stats")
        ctrl = _section(doc, "controller")
        gaps = _section(doc, "gaps")
        lags = [v for s in _shards(doc) for k in ("lag_max_ms", "lag_ms") if (v := _num(s.get(k))) is not None]
        out["feed_lag_max_ms"] = max(lags) if lags else out.get("feed_lag_ms")
        loop = stats.get("loop_delay_ms")
        out["loop_delay_max_ms"] = _num(loop.get("max")) if isinstance(loop, Mapping) else None
        sub, usable = _num(feed.get("tokens_subscribed")), _num(feed.get("tokens_usable"))
        out["usable_share"] = usable / sub if sub and usable is not None else None
        out["level"] = level_rank(ctrl.get("level"))
        shed = _num(ctrl.get("shed"))
        out["shed"] = shed if shed is not None else shed_total
        lag_n = _num(stats.get("lagging"))
        if lag_n is None and isinstance(stats.get("sockets_by_state"), Mapping):
            lag_n = _num(stats["sockets_by_state"].get("lagging"))
        out["lagging"] = lag_n
        mask = 0
        for kind in (gaps.get("open") or {}) if isinstance(gaps.get("open"), Mapping) else ():
            mask |= OPEN_BITS.get(kind, OTHER_OPEN_BIT)
        out["open_mask"] = mask
        # events since the previous sample
        rec = _num(stats.get("reconnects"))
        if rec is None:
            per = [v for s in _shards(doc) if (v := _num(s.get("reconnects"))) is not None]
            rec = float(sum(per)) if per else None
        out["reconnects"] = self._delta(rec, self.prev_reconnects)
        self.prev_reconnects = rec
        counts = gaps.get("counts") if isinstance(gaps.get("counts"), Mapping) else {}
        now_counts = {k: float(v) for k, v in counts.items() if _num(v) is not None}
        if self.prev_written is not None:
            ev = {"g_lag": 0.0, "g_overload": 0.0, "g_feed_down": 0.0, "g_other": 0.0}
            for kind, n in now_counts.items():
                d = self._delta(n, self.prev_counts.get(kind, 0.0)) or 0.0
                ev[f"g_{kind}" if kind in BEHIND_GAPS else "g_other"] += d
            out.update(ev)
            out["sheds"] = (max(0.0, out["shed"] - self.prev_shed) if out["shed"] is not None
                            and self.prev_shed is not None else None)
        self.prev_counts = now_counts
        self.prev_shed = out["shed"]
        # CPU: coordinator / single process and each worker, by pid
        written = _num(doc.get("written_ms"))
        proc = _section(doc, "process")
        cpu_now: dict[str, float] = {}
        if (v := _num(proc.get("cpu_s"))) is not None:
            cpu_now[f"p{proc.get('pid')}"] = v
        workers = doc.get("workers") if isinstance(doc.get("workers"), list) else []
        windex: dict[str, int] = {}
        for w in workers:
            if isinstance(w, Mapping) and (v := _num(w.get("cpu_s"))) is not None and w.get("pid") is not None:
                key = f"w{w.get('index')}:{w.get('pid')}"
                cpu_now[key] = v
                if isinstance(w.get("index"), int):
                    windex[key] = w["index"]
        dt_s = (written - self.prev_written) / 1000 if written is not None and self.prev_written is not None else None
        if dt_s is not None and dt_s >= 2.0 and dt_s <= 120.0:
            total = 0.0
            self.worker_cpu = {}
            for key, v in cpu_now.items():
                d = self._delta(v, self.prev_cpu.get(key, 0.0 if self.prev_cpu else None))
                cores = None if d is None else max(0.0, d / dt_s)
                total += cores or 0.0
                if key in windex:
                    self.worker_cpu[windex[key]] = cores
            out["obs_cpu"] = total if cpu_now else None
        if dt_s is None or dt_s >= 2.0:  # a status not rewritten yet: compare with the older one next time
            self.prev_cpu, self.prev_written = cpu_now, written
        return out


# ------------------------------------------------------------------------------------- the two tiles


@dataclass(frozen=True)
class Thresholds:
    """The marks of the two tiles. The observer's are the load controller's own (from the config
    when the CLI starts the dashboard); the machine's are the dashboard's (docs/observe_dashboard.md)."""

    high_lag_ms: float = 1000.0  # observe.controller.high_lag_ms
    high_loop_ms: float = 250.0  # observe.controller.high_loop_ms
    emergency_lag_ms: float = 1500.0  # observe.controller.emergency_lag_ms, or polymarket.max_feed_lag_ms
    busy_other_cpu_share: float = 0.25  # other programs use at least this share of the cores
    busy_other_net_mbit: float = 5.0  # other traffic in + out, Mbit/s
    low_free_mem_gb: float = 2.0  # the stop rule of the trial runs


def thresholds_from(settings: Any) -> Thresholds:
    """The observer's marks from the settings (read by attribute: the dashboard does not import
    the runtime); a value missing from them keeps the default."""
    ctl = getattr(getattr(settings, "observe", None), "controller", None)
    d = Thresholds()

    def val(obj: Any, name: str, default: float) -> float:
        v = _num(getattr(obj, name, None))
        return float(v) if v is not None and v > 0 else default

    emergency = val(ctl, "emergency_lag_ms", 0.0) or val(getattr(settings, "polymarket", None), "max_feed_lag_ms",
                                                         d.emergency_lag_ms)
    return Thresholds(high_lag_ms=val(ctl, "high_lag_ms", d.high_lag_ms),
                      high_loop_ms=val(ctl, "high_loop_ms", d.high_loop_ms), emergency_lag_ms=emergency)


def _hm(ms: float | None) -> str:
    return datetime.fromtimestamp(ms / 1000).strftime("%H:%M") if ms is not None else "-"


def observer_verdict(summary: Mapping[str, Any], doc: Mapping[str, Any] | None, pause: Mapping[str, Any],
                     th: Thresholds, *, shed: float | None = None, now_ms: int) -> dict[str, Any]:
    """"keeping up" / "behind" / "partly followed" / "network late" (with the reasons), or paused /
    starting / not running. The word "behind" is the controller's own rule: the observer is
    behind when its lateness is sustained (level overloaded or emergency) or an ``overload`` gap
    (the minute's evaluation delay p95 above 1 s) is open. Relationships set aside (shed) while
    it keeps up: "partly followed". A late connection (the feed delay above the high mark, a
    ``lag`` / ``feed_down`` gap) is the network's lateness, not the observer's: "network late"."""
    state = summary.get("state")
    ctrl = _section(doc, "controller")
    sig = _section(ctrl, "signals")
    lag = _num(sig.get("lag_ms"))
    lag = lag if lag is not None else summary.get("feed_lag_ms")
    loop = _num(sig.get("loop_delay_p95_ms"))
    loop = loop if loop is not None else summary.get("loop_delay_ms")
    shed = _num(ctrl.get("shed")) if _num(ctrl.get("shed")) is not None else shed
    backlog = _num(sig.get("backlog_p50_ms"))
    backlog = backlog if backlog is not None else _num(sig.get("backlog_age_ms"))
    numbers = {"feed_lag_ms": lag, "loop_delay_ms": loop, "eval_lag_p95_ms": summary.get("eval_lag_p95_ms"),
               "level": ctrl.get("level"), "shed": shed, "frame_wait_ms": _num(sig.get("wait_ms")),
               "backlog_ms": backlog, "state": ctrl.get("state") or _first_state(ctrl)}
    if pause.get("paused"):
        until = pause.get("until_ms")
        detail = ("Paused by you until resumed (press Resume)." if until is None else
                  f"Paused by you until {_hm(until)} (resumes by itself)." if not pause.get("resuming") else
                  "The pause has ended: the supervisor is starting the observer.")
        return {"word": "paused", "tone": "neutral", "detail": detail, "reasons": [], "numbers": numbers,
                "until_ms": until}
    if state != "running":
        word = {"starting": "starting", "stopping": "stopping", "stale": "not answering"}.get(str(state), "not running")
        return {"word": word, "tone": "neutral" if state in ("starting", "stopping") else "stop",
                "detail": summary.get("detail"), "reasons": [], "numbers": numbers}
    reasons = []  # "behind": the controller's rule
    level = ctrl.get("level")
    if level in BEHIND_LEVELS:
        reasons.append(f"The load controller is {level}: " + (numbers["state"] or "its lateness is sustained") + ".")
    network: list[str] = []
    for o in summary.get("outages") or []:
        if o.get("kind") in BEHIND_GAPS:
            age = o.get("age_s")
            text = f"An outage of kind {o['kind']} is open" + (f" for {_dur(age)}." if age is not None else ".")
            (reasons if o.get("kind") == "overload" else network).append(text)
    if lag is not None and lag > th.high_lag_ms:
        network.append(f"The worst connection is {lag:,.0f} ms behind the exchange (the network and the exchange; "
                       f"its books are unusable while it is: a lag gap, never a shed).")
    if loop is not None and loop > th.high_loop_ms:
        network.append(f"The event loop's delay p95 is {loop:,.0f} ms (high mark {th.high_loop_ms:,.0f} ms).")
    partly = []
    if shed:
        partly.append(f"{shed:,.0f} relationships are set aside (shed) by the load controller"
                      + (f": {numbers['state']}." if numbers["state"] else "."))
    hold = ctrl.get("hold")
    if not reasons and level == "hold" and isinstance(hold, str) and hold.startswith("startup"):
        return {"word": "starting", "tone": "neutral", "detail": "Loading the order books (startup).", "reasons": [],
                "numbers": numbers}
    if reasons:
        reasons += partly + network
        return {"word": "behind", "tone": "warn", "detail": reasons[0], "reasons": reasons, "numbers": numbers}
    if partly:
        return {"word": "partly followed", "tone": "warn", "detail": partly[0], "reasons": partly + network,
                "numbers": numbers}
    if network:
        return {"word": "network late", "tone": "warn", "detail": network[0], "reasons": network, "numbers": numbers}
    return {"word": "keeping up", "tone": "ok", "detail": "No sign of falling behind.", "reasons": [],
            "numbers": numbers}


def _first_state(ctrl: Mapping[str, Any]) -> str | None:
    """With worker processes: the first worker's sentence that is not "keeping up"."""
    states = ctrl.get("states")
    if isinstance(states, Mapping):
        for w in sorted(states, key=str):
            if isinstance(states[w], str) and states[w] != "keeping up":
                return f"w{w}: {states[w]}"
    return None


def machine_verdict(m: Mapping[str, Any] | None, th: Thresholds) -> dict[str, Any]:
    """"quiet" / "busy" / "hot" (with the numbers), from the latest machine sample. Hot: the CPU
    speed is limited or a thermal warning is recorded. Busy: other programs use at least
    ``busy_other_cpu_share`` of the cores, or memory pressure is warning / critical or free memory
    is under ``low_free_mem_gb``, or other traffic is at least ``busy_other_net_mbit``, or the load
    average is above the number of cores."""
    m = m or {}
    keys = ("cpu", "mem_free_gb", "net_in", "speed_limit", "therm", "load1")
    numbers = {k: m.get(k) for k in ("cores", "cpu", "other_cpu", "obs_cpu", "load1", "speed_limit", "therm",
                                     "mem_free_gb", "mem_pressure", "net_in", "net_out", "other_net", "wifi_dbm")}
    if not any(_num(m.get(k)) is not None for k in keys):
        return {"word": "not measured", "tone": "neutral", "reasons": [], "busy": [], "hot": [], "numbers": numbers,
                "detail": "No machine sample yet (the first one takes 10 s)."}
    hot, busy = [], []
    speed, therm = _num(m.get("speed_limit")), _num(m.get("therm"))
    if speed is not None and speed < 100:
        hot.append(f"CPU speed limited to {speed:.0f} % (heat).")
    if therm:
        hot.append(f"Thermal warning level {therm:.0f}.")
    cores, other = _num(m.get("cores")), _num(m.get("other_cpu"))
    if other is not None and cores and other >= th.busy_other_cpu_share * cores:
        busy.append(f"Other programs use {other:.1f} of {cores:.0f} cores.")
    pressure = _num(m.get("mem_pressure"))
    if pressure is not None and pressure >= 1:
        busy.append(f"Memory pressure: {('normal', 'warning', 'critical')[int(min(2, pressure))]}.")
    free = _num(m.get("mem_free_gb"))
    if free is not None and free < th.low_free_mem_gb:
        busy.append(f"Only {free:.1f} GB of memory free.")
    net = _num(m.get("other_net"))
    if net is not None and net >= th.busy_other_net_mbit:
        busy.append(f"Other network traffic {net:.1f} Mbit/s.")
    load = _num(m.get("load1"))
    if load is not None and cores and load > cores:
        busy.append(f"Load average {load:.1f} on {cores:.0f} cores.")
    word, tone = ("hot", "warn") if hot else ("busy", "busy") if busy else ("quiet", "ok")
    return {"word": word, "tone": tone, "reasons": hot + busy, "hot": hot, "busy": busy, "numbers": numbers,
            "detail": (hot + busy)[0] if hot + busy else "Other programs, memory, heat and network are low."}


def together(obs: Mapping[str, Any], mach: Mapping[str, Any]) -> str | None:
    """One sentence on whether the two tiles coincide (never a cause)."""
    if obs.get("word") == "behind" and mach.get("word") == "quiet":
        return ("The observer is behind while the machine is quiet: this does not coincide with your use of the "
                "machine (stalls with a quiet machine usually come from the network or the exchange).")
    if obs.get("word") == "behind" and mach.get("word") in ("busy", "hot"):
        return (f"The observer is behind while the machine is {mach['word']}: the two coincide. Compare a period "
                "(below) to see whether it is also behind without that use.")
    if obs.get("word") == "keeping up" and mach.get("word") in ("busy", "hot"):
        return f"The machine is {mach['word']} and the observer keeps up."
    return None


# ------------------------------------------------------------------------------------- observe.db fill


def db_fill_rows(conn: sqlite3.Connection, start_ms: int, end_ms: int, gaps: list[tuple[int, int]], now_ms: int
                 ) -> list[dict[str, Any]]:
    """Rows of the observer's series for the holes of the history, minute by minute, from what
    observe.db records anyway: sessions (running / stopped / paused), the controller's level
    changes and sheds (``obs_controller``) and the gaps (``obs_gaps``: opened by kind, open, and a
    lag gap's ``peak_lag_ms``). The machine's series stay None there ("not measured"). Each row
    has ``src: db``. With worker processes the level is the worst level any process reported in
    the minute (the rows do not say which worker)."""
    minutes: list[int] = []
    for a, b in gaps:
        m = (max(a, start_ms) // DB_STEP_MS) * DB_STEP_MS
        while m < min(b, end_ms):
            if m + DB_STEP_MS > a:
                minutes.append(m)
            m += DB_STEP_MS
    if not minutes or not table_columns(conn, "obs_sessions"):
        return []
    minutes = sorted(set(minutes))
    lo, hi = minutes[0], minutes[-1] + DB_STEP_MS
    sessions = [dict(r) for r in conn.execute(
        "SELECT id, started_ms, ended_ms, end_reason FROM obs_sessions WHERE started_ms < ? ORDER BY started_ms",
        (hi,))]
    spans: list[tuple[int, int, str]] = []  # (from, to, state)
    for i, s in enumerate(sessions):
        nxt = sessions[i + 1]["started_ms"] if i + 1 < len(sessions) else None
        end = s["ended_ms"] or nxt or now_ms
        spans.append((s["started_ms"], end, "running"))
        if s["ended_ms"] and "pause" in str(s.get("end_reason") or ""):
            spans.append((s["ended_ms"], nxt or now_ms, "paused"))
    rows = {m: {"t": m + DB_STEP_MS, "src": "db", "dt": DB_STEP_MS / 1000, "state": "stopped", "g_lag": 0,
                "g_overload": 0, "g_feed_down": 0, "g_other": 0, "open_mask": 0} for m in minutes}
    for a, b, state in spans:
        for m in minutes:
            if a < m + DB_STEP_MS and b > m and (state == "running" or rows[m]["state"] != "running"):
                rows[m]["state"] = state
    if table_columns(conn, "obs_controller"):
        prev = conn.execute("SELECT level FROM obs_controller WHERE action = 'level' AND ts_ms < ? "
                            "ORDER BY ts_ms DESC LIMIT 1", (lo,)).fetchone()
        current = level_rank(prev[0]) if prev else None
        changes: dict[int, list[int]] = {}
        for ts, level in conn.execute("SELECT ts_ms, level FROM obs_controller WHERE action = 'level' AND ts_ms >= ? "
                                      "AND ts_ms < ? ORDER BY ts_ms LIMIT 200000", (lo, hi)):
            r = level_rank(level)
            if r is not None:
                changes.setdefault((ts // DB_STEP_MS) * DB_STEP_MS, []).append(r)
        mset = set(minutes)
        for m in sorted(set(changes) | mset):
            got = changes.get(m, [])
            if m in mset and rows[m]["state"] == "running":
                lv = [x for x in [current, *got] if x is not None]
                rows[m]["level"] = max(lv) if lv else None
            if got:
                current = got[-1]
        for m, n in conn.execute("SELECT (ts_ms / ?) * ?, COUNT(*) FROM obs_controller WHERE action = 'shed' "
                                 "AND ts_ms >= ? AND ts_ms < ? GROUP BY 1", (DB_STEP_MS, DB_STEP_MS, lo, hi)):
            if m in rows:
                rows[m]["sheds"] = n
    if table_columns(conn, "obs_gaps"):
        for kind, a, b, detail in conn.execute(
                "SELECT kind, start_ms, end_ms, detail FROM obs_gaps WHERE start_ms < ? AND (end_ms IS NULL OR "
                "end_ms >= ?) ORDER BY start_ms LIMIT 50000", (hi, lo)):
            if not isinstance(a, int | float):
                continue
            m0 = (int(a) // DB_STEP_MS) * DB_STEP_MS
            if m0 in rows:
                key = f"g_{kind}" if kind in BEHIND_GAPS else "g_other"
                rows[m0][key] += 1
            peak = None
            if kind == "lag" and isinstance(detail, str):
                with contextlib.suppress(ValueError, TypeError, AttributeError):
                    peak = _num(json.loads(detail).get("peak_lag_ms"))
            bit = OPEN_BITS.get(kind, OTHER_OPEN_BIT)
            end = int(b) if isinstance(b, int | float) else now_ms
            i = bisect.bisect_left(minutes, m0)
            while i < len(minutes) and minutes[i] < end:
                r = rows[minutes[i]]
                r["open_mask"] |= bit
                if peak is not None:
                    r["feed_lag_max_ms"] = max(peak, r.get("feed_lag_max_ms") or 0.0)
                i += 1
    return [rows[m] for m in minutes]


# ------------------------------------------------------------------------------------- compare a period


COMPARE_ROWS: tuple[tuple[str, str, str, str], ...] = (
    # key, label, unit, group
    ("observer_share", "Observer data for the period", "share", "coverage"),
    ("machine_share", "Machine measured for the period", "share", "coverage"),
    ("paused_min", "Paused by you", "min", "coverage"),
    ("feed_lag_mean", "Feed delay, worst connection: mean", "ms", "observer"),
    ("feed_lag_p95", "Feed delay, worst connection: p95", "ms", "observer"),
    ("feed_lag_max", "Feed delay, worst connection: max", "ms", "observer"),
    ("eval_lag_mean", "Evaluation delay p95: mean", "ms", "observer"),
    ("eval_lag_max", "Evaluation delay p95: max", "ms", "observer"),
    ("loop_max", "Event-loop delay: max", "ms", "observer"),
    ("reconnects", "Reconnects", "count", "observer"),
    ("g_lag", "Outages opened: lag", "count", "observer"),
    ("g_overload", "Outages opened: overload", "count", "observer"),
    ("g_feed_down", "Outages opened: feed down", "count", "observer"),
    ("g_other", "Outages opened: other kinds", "count", "observer"),
    ("level_behind", "Time the controller was overloaded or in emergency", "share", "observer"),
    ("level_recovering", "Time the controller was recovering", "share", "observer"),
    ("level_worst", "Worst controller level", "level", "observer"),
    ("sheds", "Relationships shed", "count", "observer"),
    ("shed_max", "Most relationships set aside at once", "count", "observer"),
    ("usable_mean", "Usable share of the books: mean", "share", "observer"),
    ("usable_min", "Usable share of the books: lowest", "share", "observer"),
    ("obs_cpu_mean", "Observer CPU: mean", "cores", "observer"),
    ("obs_cpu_max", "Observer CPU: max", "cores", "observer"),
    ("other_cpu_mean", "Other programs' CPU: mean", "cores", "machine"),
    ("other_cpu_max", "Other programs' CPU: max", "cores", "machine"),
    ("load_max", "Load average: max", "", "machine"),
    ("speed_min", "CPU speed limit: lowest", "%", "machine"),
    ("therm_max", "Thermal warning level: highest (0 = none)", "level", "machine"),
    ("mem_free_min", "Free memory: lowest", "GB", "machine"),
    ("pressure_max", "Memory pressure: worst", "pressure", "machine"),
    ("other_net_mean", "Other network traffic: mean", "Mbit/s", "machine"),
    ("other_net_max", "Other network traffic: max", "Mbit/s", "machine"),
)


def _vals(rows: Iterable[Mapping[str, Any]], key: str) -> list[float]:
    return [float(v) for r in rows if (v := _num(r.get(key))) is not None]


def _p95(vals: list[float]) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    return s[min(len(s) - 1, int(math.ceil(0.95 * len(s))) - 1)]


def period_stats(rows: list[dict[str, Any]], start_ms: int, end_ms: int) -> dict[str, Any]:
    """The figures of one period (see :data:`COMPARE_ROWS`). The observer's figures leave out the
    time paused by the operator; a figure without any sample is None."""
    length = max(1, end_ms - start_ms) / 1000

    def dt(r: Mapping[str, Any]) -> float:
        return _num(r.get("dt")) or 0.0

    paused = [r for r in rows if r.get("state") == "paused"]
    obs = [r for r in rows if r.get("state") != "paused"]
    running = [r for r in obs if r.get("state") == "running"]
    mach = [r for r in rows if _num(r.get("cores")) is not None]
    run_s = sum(dt(r) for r in running)

    def share_of_running(pred: Callable[[float], bool]) -> float | None:
        known = [r for r in running if _num(r.get("level")) is not None]
        tot = sum(dt(r) for r in known)
        return sum(dt(r) for r in known if pred(float(r["level"]))) / tot if tot else None

    def mx(key: str, rs: list[dict[str, Any]] = obs) -> float | None:
        v = _vals(rs, key)
        return max(v) if v else None

    def mean(key: str, rs: list[dict[str, Any]] = obs) -> float | None:
        v = _vals(rs, key)
        return sum(v) / len(v) if v else None

    def total(key: str) -> float | None:
        v = _vals(running, key)
        return sum(v) if v else None

    lag_max = [x for x in (mx("feed_lag_max_ms"), mx("feed_lag_ms")) if x is not None]
    level = mx("level")
    usable = _vals(obs, "usable_share")
    return {
        "from_ms": start_ms, "to_ms": end_ms,
        "observer_share": min(1.0, run_s / length), "machine_share": min(1.0, sum(dt(r) for r in mach) / length),
        "paused_min": sum(dt(r) for r in paused) / 60,
        "feed_lag_mean": mean("feed_lag_ms"), "feed_lag_p95": _p95(_vals(obs, "feed_lag_ms")),
        "feed_lag_max": max(lag_max) if lag_max else None,
        "eval_lag_mean": mean("eval_lag_p95_ms"), "eval_lag_max": mx("eval_lag_p95_ms"),
        "loop_max": max([x for x in (mx("loop_delay_max_ms"), mx("loop_delay_ms")) if x is not None], default=None),
        "reconnects": total("reconnects"),
        "g_lag": total("g_lag"), "g_overload": total("g_overload"), "g_feed_down": total("g_feed_down"),
        "g_other": total("g_other"),
        "level_behind": share_of_running(lambda lv: lv >= LEVEL_ORDER.index("overloaded")),
        "level_recovering": share_of_running(lambda lv: lv == LEVEL_ORDER.index("recovering")),
        "level_worst": LEVEL_ORDER[int(level)] if level is not None and 0 <= level < len(LEVEL_ORDER) else None,
        "sheds": total("sheds"), "shed_max": mx("shed"),
        "usable_mean": sum(usable) / len(usable) if usable else None, "usable_min": min(usable) if usable else None,
        "obs_cpu_mean": mean("obs_cpu"), "obs_cpu_max": mx("obs_cpu"),
        "other_cpu_mean": mean("other_cpu", mach), "other_cpu_max": mx("other_cpu", mach),
        "load_max": mx("load1", mach),
        "speed_min": min(_vals(mach, "speed_limit"), default=None), "therm_max": mx("therm", mach),
        "mem_free_min": min(_vals(mach, "mem_free_gb"), default=None), "pressure_max": mx("mem_pressure", mach),
        "other_net_mean": mean("other_net", mach), "other_net_max": mx("other_net", mach),
    }


def parse_time(text: str) -> int:
    """Epoch ms, or ISO 8601 (``2026-11-24T21:00``, ``...Z``, ``+01:00``; without a zone: UTC)."""
    t = str(text).strip()
    if not t:
        raise ValueError("empty time")
    with contextlib.suppress(ValueError):
        v = float(t)
        if math.isfinite(v):
            return int(v if v > 1e11 else v * 1000)  # seconds or ms
    d = datetime.fromisoformat(t.replace("Z", "+00:00").replace(" ", "T"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=UTC)
    return int(d.timestamp() * 1000)


# ------------------------------------------------------------------------------------- the judge's verdicts

# The nightly judge (apab.discovery.verify) records a verdict per relationship in the catalog's
# ``verification_results``; it changes no status, so the observer keeps recording windows of
# relationships judged invalid. The page splits the profit it shows by that verdict. Everything
# here runs in the dashboard's own process, from what the observer already writes (status.json,
# observe.db) and the catalog, all opened read-only: the run's observer (older code) is never
# touched or restarted for it (docs/observe_dashboard.md, "What the judge says").

DOUBTFUL_ROI = 0.5  # judged valid with a return (profit / cost) above this: probably a judge error
REL_CLASSES = ("valid", "invalid", "unclear", "unjudged")  # the verdict of a relationship
CLASSES = ("valid", "valid_doubtful", "invalid", "unclear", "unjudged")  # of an opportunity, of a figure
VERDICTS_EVERY_S = 90.0  # the verdict map is re-read at most this often (one short query)
OPEN_STALE_S = 30.0  # the open-window split: the sampler refreshes it every sample; a request only when older
RECORDED_EVERY_S = 600.0  # "recorded so far": in the sampler's thread, at most this often
OPEN_SCAN_DEADLINE_S = 5.0
CHUNK_DEADLINE_S = 5.0  # one piece (statement) of a long read
OPEN_PIECE = 5_000  # rows walked per piece of the open windows' first read
RECORDED_CHUNK = 5_000  # rows per piece of the recorded fold
PIECE_MIN = 250  # a piece cut by its deadline halves the next ones, down to this
PIECE_PAUSE_S = 0.02  # between two pieces: the observer's processes get the disk
OPEN_BUDGET_S = 2.0  # the open windows' first read, per sampler tick (the rest at the next tick)
REQUEST_BUDGET_S = 0.5  # ... on a request (only when no sampler runs)
RECORDED_BUDGET_S = 2.0  # the recorded fold, per sampler tick
KEY_MIN = -(2 ** 62)
FOLD_MARGIN_MS = 15 * 60_000  # a window opened longer ago than this is in the file (the store flushes in seconds)
VERDICT_ROWS_MAX = 500_000
ISSUE_LINES = 3
VERIFY_UID_KEY = "verify_uid"  # obs_meta (apab.observe.verify_requests.UID_KEY): this run's rows in the catalog


@dataclass(frozen=True)
class Verdict:
    """A relationship's latest verdict of the judge (``verification_results``, by ``done_ms``)."""

    verdict: str  # valid | invalid | uncertain
    category: str | None
    confidence: str | None
    done_ms: int | None
    trigger: str | None


def relationship_class(v: Verdict | None) -> str:
    """``valid`` / ``invalid`` / ``unclear`` (uncertain) / ``unjudged`` (no verdict)."""
    if v is None:
        return "unjudged"
    return v.verdict if v.verdict in ("valid", "invalid") else "unclear"


def opportunity_class(holders: Iterable[Verdict | None]) -> str:
    """The verdict of one opportunity from those of the relationships holding it: ``invalid`` when
    every judged holder is invalid; ``valid`` when one is valid and none invalid; ``unclear`` when
    valid and invalid meet (the judge contradicts itself) or the only verdicts are uncertain (or
    invalid next to uncertain); ``unjudged`` when no holder has a verdict."""
    seen = {relationship_class(v) for v in holders} - {"unjudged"}
    if not seen:
        return "unjudged"
    if "valid" in seen:
        return "unclear" if "invalid" in seen else "valid"
    return "invalid" if seen == {"invalid"} else "unclear"


def with_doubt(cls: str, roi: Any, threshold: float = DOUBTFUL_ROI) -> str:
    """``valid_doubtful`` for a valid one whose return is above ``threshold``: real arbitrage of this
    kind returns a few percent; every judged-valid case above 50 % so far was a judge error."""
    r = _num(roi)
    return "valid_doubtful" if cls == "valid" and r is not None and r > threshold else cls


def _deadline(conn: sqlite3.Connection, seconds: float) -> None:
    """A new deadline for the next statements of ``conn`` (connect_ro's is fixed at connect)."""
    end = time.monotonic() + seconds
    conn.set_progress_handler(lambda: 1 if time.monotonic() > end else 0, 20_000)


def read_verify_uid(conn: sqlite3.Connection) -> str | None:
    """observe.db's ``verify_uid`` (obs_meta): the key of this run's rows in the catalog."""
    if not table_columns(conn, "obs_meta"):
        return None
    row = conn.execute("SELECT value FROM obs_meta WHERE key = ?", (VERIFY_UID_KEY,)).fetchone()
    return str(row[0]) if row and row[0] else None


def read_verdicts(conn: sqlite3.Connection, uid: str | None) -> dict[str, Verdict] | None:
    """Per relationship its latest verdict without an error (by ``done_ms``), of this run's rows
    (``obs_uid`` = observe.db's verify_uid; every row when observe.db has none). None: the catalog
    has no ``verification_results`` (older than the judge)."""
    have = table_columns(conn, "verification_results")
    if not have:
        return None
    where, params = ["verdict IS NOT NULL"], []
    if "error" in have:
        where.append("(error IS NULL OR error = '')")
    if uid is not None:
        where.append("obs_uid = ?")
        params.append(uid)
    out: dict[str, Verdict] = {}
    for r in conn.execute("SELECT rid, trigger, verdict, failure_category, confidence, done_ms FROM "  # noqa: S608
                          f"verification_results WHERE {' AND '.join(where)} ORDER BY done_ms, req_id LIMIT ?",
                          (*params, VERDICT_ROWS_MAX)):
        out[str(r["rid"])] = Verdict(str(r["verdict"]), r["failure_category"], r["confidence"],
                                     _num(r["done_ms"]), r["trigger"])  # type: ignore[arg-type]
    return out


def verdict_rows(conn: sqlite3.Connection, rid: str, uid: str | None, limit: int = 20) -> list[dict[str, Any]] | None:
    """The relationship view: its judge rows, newest first (``issues``: the first lines only)."""
    have = table_columns(conn, "verification_results")
    if not have:
        return None
    cols = [c for c in ("trigger", "verdict", "failure_category", "confidence", "done_ms", "requested_ms", "error",
                        "issues", "model", "reused") if c in have]
    sql = f"SELECT {', '.join(cols)} FROM verification_results WHERE rid = ?"  # noqa: S608
    params: list[Any] = [rid]
    if uid is not None:
        sql += " AND obs_uid = ?"
        params.append(uid)
    out = []
    for r in conn.execute(sql + " ORDER BY done_ms DESC LIMIT ?", (*params, limit)):
        row = {k: r[k] for k in cols}
        issues = row.get("issues")
        with contextlib.suppress(ValueError, TypeError):
            issues = json.loads(issues) if isinstance(issues, str) else issues
        lines = [str(i) for i in issues] if isinstance(issues, list) else ([str(issues)] if issues else [])
        row["issues"] = lines[:ISSUE_LINES]
        row["issues_more"] = max(0, len(lines) - ISSUE_LINES)
        row["class"] = relationship_class(Verdict(str(row["verdict"]), None, None, None, None)) if row.get(
            "verdict") else None
        out.append(row)
    return out


@dataclass(frozen=True)
class OpenWindow:
    """An open ``obs_windows`` row with its current probe values and where they come from
    (``source``: :data:`VALUE_SOURCES`)."""

    id: int
    rid: str
    opened_ms: int
    tokens: tuple[str, ...] | None  # basket_sig: the OPENING basket (the observer groups by the current one)
    profit: float | None
    cost: float | None
    roi: float | None
    source: str = "sample"


# Where an open window's current profit comes from, best first. obs_samples and obs_ladders are
# detail: the nightly roll-off exports every completed UTC day and deletes its rows, windows still
# open included (apab.observe.detail), and both are written only when the values change. So a
# window open since before 00:00 UTC whose profit has not changed has neither left: the status
# file's ``top`` row (current, at most 20 relationships) comes next, then the window's own
# re-evaluations at opened + 10 s / 1 s / 100 ms, then the opening values. The last two are
# counted ("stale") on the page.
VALUE_SOURCES = ("sample", "status", "ladder", "delay", "opening")
STALE_SOURCES = ("delay", "opening")
WINDOW_READ_COLUMNS = ("id", "relationship_id", "opened_ms", "closed_ms", "basket_sig", "open_profit", "open_cost",
                       "open_roi", "p_10s", "p_1s", "p_100ms")


def _tokens(sig: Any) -> tuple[str, ...] | None:
    return (tuple(t for t in str(sig).split(",") if t) or None) if sig else None


def probe_budget(conn: sqlite3.Connection) -> float | None:
    """observe.probe_budget_usd of the latest session (``obs_sessions.settings``): the ladder entry
    at this budget is the probe's plan. None when not recorded."""
    if "settings" not in table_columns(conn, "obs_sessions"):
        return None
    row = conn.execute("SELECT settings FROM obs_sessions ORDER BY started_ms DESC LIMIT 1").fetchone()
    with contextlib.suppress(ValueError, TypeError, AttributeError):
        return _num(json.loads(row[0])["observe"]["probe_budget_usd"]) if row and row[0] else None
    return None


def current_values(conn: sqlite3.Connection, base: Mapping[str, Any], *, top: Mapping[str, tuple[Any, Any]],
                   budget: float | None, samples: bool, ladders: bool) -> tuple[Any, Any, Any, str]:
    """(profit, cost, roi, source) of one open window, in the order of :data:`VALUE_SOURCES`."""
    wid = base["id"]
    if samples:
        r = conn.execute("SELECT profit, cost, roi FROM obs_samples WHERE window_id = ? ORDER BY ts_ms DESC LIMIT 1",
                         (wid,)).fetchone()
        if r is not None and _num(r[0]) is not None:
            return r[0], r[1], r[2], "sample"
    t = top.get(base["relationship_id"])
    if t is not None and _num(t[0]) is not None:
        p, size = _num(t[0]), _num(t[1])
        return p, size, (p / size if p is not None and size else None), "status"
    if ladders and budget is not None:
        r = conn.execute("SELECT ladder FROM obs_ladders WHERE window_id = ? ORDER BY ts_ms DESC LIMIT 1",
                         (wid,)).fetchone()
        with contextlib.suppress(ValueError, TypeError):
            entries = json.loads(r[0]) if r is not None and isinstance(r[0], str) else None
            for e in entries if isinstance(entries, list) else ():
                if isinstance(e, Mapping) and _num(e.get("budget")) == budget and _num(e.get("profit")) is not None:
                    return e.get("profit"), e.get("cost"), e.get("roi"), "ladder"
    for k in ("p_10s", "p_1s", "p_100ms"):
        p = _num(base.get(k))
        if p is not None:
            c = _num(base.get("open_cost"))
            return p, c, (p / c if c else None), "delay"
    return base.get("open_profit"), base.get("open_cost"), base.get("open_roi"), "opening"


class OpenWindows:
    """The windows open now in observe.db (``closed_ms`` NULL). The observer (or the coordinator)
    closes every window left open before it sets its start (``close_open_windows`` "restart"), so
    no open row is older than ``process.started_ms``. The FIRST read walks the rows since then on
    the ``opened_ms`` index in pieces (keyset (opened_ms, id), :attr:`piece` rows scanned, a
    deadline each; a piece cut by its deadline halves the next ones), resumable across calls and
    across a failed call; :attr:`complete` once it reached the end. From then on a read takes only
    the windows opened since the first read began (less :data:`FOLD_MARGIN_MS`) plus the known open
    ones by id."""

    def __init__(self) -> None:
        self.since_ms: int | None = None
        self.cursor: tuple[int, int] = (KEY_MIN, KEY_MIN)
        self.complete = False
        self.scanned_ms: int | None = None  # the first read: when it began; later: the latest read
        self.read_rows = 0  # rows walked by the first read so far
        self.piece = OPEN_PIECE
        self._base: dict[int, dict[str, Any]] = {}
        self.rows: list[OpenWindow] = []

    def _cols(self, conn: sqlite3.Connection) -> str:
        have = table_columns(conn, "obs_windows")
        return ", ".join(c for c in WINDOW_READ_COLUMNS if c in have)

    def _first_read(self, conn: sqlite3.Connection, now_ms: int, budget_s: float) -> bool:
        if self.scanned_ms is None:
            self.scanned_ms = now_ms
        cols = self._cols(conn)
        end = time.monotonic() + budget_s
        while True:
            t, i = self.cursor
            _deadline(conn, CHUNK_DEADLINE_S)
            try:
                rows = conn.execute(f"SELECT {cols} FROM obs_windows WHERE opened_ms >= ? AND NOT (opened_ms = ? "  # noqa: S608
                                    "AND id <= ?) ORDER BY opened_ms, id LIMIT ?",
                                    (max(self.since_ms or 0, t), t, i, self.piece)).fetchall()
            except sqlite3.OperationalError:
                self.piece = max(PIECE_MIN, self.piece // 2)  # cut by its deadline: smaller pieces
                raise
            for r in rows:
                if r["closed_ms"] is None:
                    self._base[int(r["id"])] = dict(r)
            self.read_rows += len(rows)
            if rows:
                self.cursor = (int(rows[-1]["opened_ms"]), int(rows[-1]["id"]))
            if len(rows) < self.piece:
                self.complete = True
                return True
            if time.monotonic() >= end:
                return False
            time.sleep(PIECE_PAUSE_S)

    def refresh(self, conn: sqlite3.Connection, since_ms: int, now_ms: int, *, budget_s: float = OPEN_BUDGET_S,
                top: Mapping[str, tuple[Any, Any]] | None = None, probe: float | None = None
                ) -> list[OpenWindow] | None:
        """The open windows with their current values; None while the first read is not complete."""
        if since_ms != self.since_ms:  # a new start of the observer: read again (the piece size learnt stays)
            piece = self.piece
            self.__init__()  # type: ignore[misc]
            self.since_ms, self.piece = since_ms, piece
        if not self.complete and not self._first_read(conn, now_ms, budget_s):
            return None
        # the windows opened since the previous read (or since the first read began: rows that reached
        # the file behind its cursor), less the margin; then every known one by id (some have closed)
        lo = max(since_ms, self.scanned_ms - FOLD_MARGIN_MS)  # type: ignore[operator]
        cols = self._cols(conn)
        _deadline(conn, CHUNK_DEADLINE_S)
        found = {int(r["id"]): dict(r) for r in conn.execute(
            f"SELECT {cols} FROM obs_windows WHERE opened_ms >= ? AND closed_ms IS NULL", (lo,))}  # noqa: S608
        base = {i: v for i, v in self._base.items() if i not in found}
        if base:
            ids = sorted(base)
            still: set[int] = set()
            _deadline(conn, CHUNK_DEADLINE_S)
            for k in range(0, len(ids), 500):
                chunk = ids[k:k + 500]
                still.update(int(r[0]) for r in conn.execute(
                    f"SELECT id FROM obs_windows WHERE closed_ms IS NULL AND id IN ({','.join('?' * len(chunk))})",  # noqa: S608
                    chunk))
            base = {i: v for i, v in base.items() if i in still}
        base.update(found)
        samples, ladders = bool(table_columns(conn, "obs_samples")), bool(table_columns(conn, "obs_ladders"))
        rows = []
        _deadline(conn, CHUNK_DEADLINE_S)
        for i, b in base.items():
            p, c, r, src = current_values(conn, b, top=top or {}, budget=probe, samples=samples, ladders=ladders)
            rows.append(OpenWindow(i, str(b["relationship_id"]), int(b["opened_ms"]), _tokens(b.get("basket_sig")),
                                   _num(p), _num(c), _num(r), src))
        self._base, self.scanned_ms, self.rows = base, now_ms, rows
        return rows


def _roi(w: OpenWindow) -> float | None:
    if w.roi is not None:
        return w.roi
    return w.profit / w.cost if w.profit is not None and w.cost else None


def judge_split(windows: Iterable[OpenWindow], verdicts: Mapping[str, Verdict], threshold: float = DOUBTFUL_ROI
                ) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """The open windows as opportunities (the observer's own rule, :func:`opportunity_groups`:
    baskets sharing a token are one trade, its profit the largest), each with the verdict of its
    representative's basket (:func:`opportunity_class` over the relationships holding exactly that
    basket: a relationship with another basket in the group lends no verdict; ``valid_doubtful``
    by the representative's return): counts and
    profit per class; per relationship the class of the opportunity it holds; and how much rests
    on values from the opening (``stale_values``: windows, and the profit of the opportunities
    whose representative's value is that old)."""
    by_rid: dict[str, OpenWindow] = {}
    for w in windows:  # one open window per relationship; a duplicate row: the latest
        if w.rid not in by_rid or w.opened_ms > by_rid[w.rid].opened_ms:
            by_rid[w.rid] = w
    groups = opportunity_groups({rid: (w.tokens, w.profit) for rid, w in by_rid.items()})
    by_class = {c: {"count": 0, "profit_usd": 0.0} for c in CLASSES}
    marks: dict[str, dict[str, Any]] = {}
    total, stale_usd = 0.0, 0.0
    for g in groups:
        rep = by_rid[g.rep]
        # A group is every window whose basket shares a token with another's (the same money), but
        # a verdict speaks only for the basket of its own relationship: the profit counted is the
        # representative's, so only the holders of ITS basket decide the class; a member with
        # another basket gets the class of its own basket's holders as its row mark.
        same: dict[Any, list[str]] = {}
        for r in g.members:
            t = by_rid[r].tokens
            same.setdefault(frozenset(t) if t else ("alone", r), []).append(r)
        classes = {key: opportunity_class(verdicts.get(r) for r in rids) for key, rids in same.items()}
        for key, rids in same.items():
            for r in rids:
                marks[r] = {"class": with_doubt(classes[key], _roi(by_rid[r]), threshold), "group": g.rep,
                            "group_size": len(g.members)}
        cls = marks[g.rep]["class"]
        p = g.profit or 0.0
        by_class[cls]["count"] += 1
        by_class[cls]["profit_usd"] += p
        total += p
        if rep.source in STALE_SOURCES:
            stale_usd += p
    for v in by_class.values():
        v["profit_usd"] = round(v["profit_usd"], 4)
    sources = {s: sum(1 for w in by_rid.values() if w.source == s) for s in VALUE_SOURCES}
    return {"opportunities": len(groups), "profit_usd": round(total, 4), "windows": len(by_rid),
            "by_class": by_class, "value_sources": sources,
            "stale_values": {"windows": sum(sources[s] for s in STALE_SOURCES), "profit_usd": round(stale_usd, 4)}}, marks


class RecordedWindows:
    """Per relationship over the run: its windows and its LARGEST ``peak_profit`` (with that
    window's ``peak_roi``). Incremental, so the database is read once: windows opened more than
    :data:`FOLD_MARGIN_MS` ago are folded in pieces (``opened_ms`` index, keyset (opened_ms, id),
    a deadline each, at most ``budget_s`` per call with a short pause between pieces: the rest at
    the next call); a folded window still open is re-read by id until it closes (its peak can
    still grow); the newer ones are read each time. :attr:`complete` once the fold reached the
    margin; a call before that gives None."""

    def __init__(self) -> None:
        self.base: dict[str, list[Any]] = {}  # rid -> [windows, peak, roi] of closed folded windows
        self.pending: set[int] = set()  # folded windows open when read
        self.cursor: tuple[int, int] = (KEY_MIN, KEY_MIN)  # (opened_ms, id) of the last folded row
        self.first_ms: int | None = None
        self.complete = False
        self.folded_rows = 0
        self.piece = RECORDED_CHUNK

    @staticmethod
    def _add(agg: dict[str, list[Any]], rid: str, peak: Any, roi: Any, n: int = 1) -> None:
        a = agg.get(rid)
        p = _num(peak)
        if a is None:
            agg[rid] = [n, p, _num(roi)]
            return
        a[0] += n
        if p is not None and (a[1] is None or p > a[1]):
            a[1], a[2] = p, _num(roi)

    def fold(self, conn: sqlite3.Connection, now_ms: int, budget_s: float = RECORDED_BUDGET_S) -> bool:
        """Fold what is older than the margin, within ``budget_s``; True once nothing older is left."""
        until = now_ms - FOLD_MARGIN_MS
        cols = "id, relationship_id, opened_ms, closed_ms, peak_profit, peak_roi"
        end = time.monotonic() + budget_s
        while self.cursor[0] < until:
            _deadline(conn, CHUNK_DEADLINE_S)
            t, i = self.cursor
            try:
                rows = conn.execute(f"SELECT {cols} FROM obs_windows WHERE opened_ms >= ? AND opened_ms < ? "  # noqa: S608
                                    "AND NOT (opened_ms = ? AND id <= ?) ORDER BY opened_ms, id LIMIT ?",
                                    (t, until, t, i, self.piece)).fetchall()
            except sqlite3.OperationalError:
                self.piece = max(PIECE_MIN, self.piece // 2)
                raise
            for r in rows:
                if self.first_ms is None:
                    self.first_ms = int(r[2])
                if r[3] is None:
                    self.pending.add(int(r[0]))
                else:
                    self._add(self.base, str(r[1]), r[4], r[5])
            self.folded_rows += len(rows)
            if rows:
                self.cursor = (int(rows[-1][2]), int(rows[-1][0]))
            if len(rows) < self.piece:
                self.cursor = (until, KEY_MIN)
                break
            if time.monotonic() >= end:
                return False
            time.sleep(PIECE_PAUSE_S)
        self.complete = True
        return True

    def refresh(self, conn: sqlite3.Connection, now_ms: int, budget_s: float = RECORDED_BUDGET_S
                ) -> tuple[dict[str, list[Any]], dict[str, list[Any]]] | None:
        """(all, last 24 h): relationship -> [windows, largest peak_profit, its peak_roi]; None
        while the fold is not done. A failing statement raises (the caller keeps its last table)."""
        if not self.fold(conn, now_ms, budget_s):
            return None
        until = now_ms - FOLD_MARGIN_MS
        cols = "id, relationship_id, opened_ms, closed_ms, peak_profit, peak_roi"
        current: dict[str, list[Any]] = {}
        ids = sorted(self.pending)
        closed: list[Any] = []
        for k in range(0, len(ids), 500):
            chunk = ids[k:k + 500]
            _deadline(conn, CHUNK_DEADLINE_S)
            for r in conn.execute(f"SELECT {cols} FROM obs_windows WHERE id IN ({','.join('?' * len(chunk))})",  # noqa: S608
                                  chunk):
                if r[3] is None:
                    self._add(current, str(r[1]), r[4], r[5])
                else:
                    closed.append(r)
        _deadline(conn, CHUNK_DEADLINE_S)
        tail = conn.execute(f"SELECT {cols} FROM obs_windows WHERE opened_ms >= ?", (until,)).fetchall()  # noqa: S608
        _deadline(conn, CHUNK_DEADLINE_S)
        day: dict[str, list[Any]] = {}
        # (a bare column next to MAX() takes the row of the maximum: SQLite's documented rule)
        for r in conn.execute("SELECT relationship_id, COUNT(*), MAX(peak_profit), peak_roi FROM obs_windows "
                              "WHERE opened_ms >= ? GROUP BY relationship_id", (now_ms - 86_400_000,)):
            day[str(r[0])] = [int(r[1]), _num(r[2]), _num(r[3])]
        for r in closed:  # every read succeeded: the closed pending windows join the folded part
            self._add(self.base, str(r[1]), r[4], r[5])
            self.pending.discard(int(r[0]))
        for r in tail:
            if self.first_ms is None or r[2] < self.first_ms:
                self.first_ms = int(r[2])
            self._add(current, str(r[1]), r[4], r[5])
        everything = {rid: list(v) for rid, v in self.base.items()}
        for rid, (n, p, roi) in current.items():
            self._add(everything, rid, p, roi, n)
        return everything, day


def recorded_table(per_rid: Mapping[str, list[Any]], verdicts: Mapping[str, Verdict],
                   threshold: float = DOUBTFUL_ROI) -> dict[str, Any]:
    """Relationships with a window, windows, and the sum over relationships of each one's largest
    ``peak_profit``, in all and per class (valid_doubtful: valid with that window's ``peak_roi``
    above ``threshold``)."""
    by_class = {c: {"relationships": 0, "windows": 0, "peak_sum_usd": 0.0} for c in CLASSES}
    for rid, (n, peak, roi) in per_rid.items():
        b = by_class[with_doubt(relationship_class(verdicts.get(rid)), roi, threshold)]
        b["relationships"] += 1
        b["windows"] += n
        b["peak_sum_usd"] += peak or 0.0
    for b in by_class.values():
        b["peak_sum_usd"] = round(b["peak_sum_usd"], 4)
    return {"relationships": sum(b["relationships"] for b in by_class.values()),
            "windows": sum(b["windows"] for b in by_class.values()),
            "peak_sum_usd": round(sum(b["peak_sum_usd"] for b in by_class.values()), 4), "by_class": by_class}


class JudgeView:
    """The verdict map (cached, :data:`VERDICTS_EVERY_S`), the split of the open opportunities
    (refreshed by the history sampler every sample; a request refreshes it only when it is older
    than :data:`OPEN_STALE_S`, i.e. no sampler runs) and the "recorded so far" table (sampler only,
    :data:`RECORDED_EVERY_S`). A failure keeps the last good value and is reported, never raised.
    Without verdicts (no catalog, no table, no row) nothing else is read and every figure is None:
    the page is as it was before the judge."""

    def __init__(self, catalog: Path | None, observe_db: Path, threshold: float = DOUBTFUL_ROI):
        self.catalog = catalog
        self.observe_db = observe_db
        self.threshold = threshold
        self._lock = threading.Lock()
        self.verdicts: dict[str, Verdict] = {}
        self.verdicts_state = "not read yet"
        self.verdicts_ms: int | None = None
        self._verdicts_mono: float | None = None
        self.uid: str | None = None
        self.open = OpenWindows()
        self.split: dict[str, Any] | None = None
        self.marks: dict[str, dict[str, Any]] = {}
        self._split_mono: float | None = None
        self.split_error: str | None = None
        self.recorder = RecordedWindows()
        self.recorded: dict[str, Any] | None = None
        self._recorded_mono: float | None = None
        self.recorded_error: str | None = None
        self.probe_usd: float | None = None
        self._probe_since: int | None = None
        self.reading = False  # the open windows' first read is under way

    # ---------------------------------------------------------------- refreshing
    def _refresh_verdicts(self, now_ms: int) -> None:
        if self.catalog is None:
            self.verdicts, self.verdicts_state = {}, "no catalog"
            return
        with contextlib.suppress(DbUnavailable, sqlite3.Error):
            conn = connect_ro(self.observe_db)
            try:
                self.uid = read_verify_uid(conn)
            finally:
                conn.close()
        try:
            conn = connect_ro(self.catalog, deadline_s=2.0)
        except DbUnavailable:
            self.verdicts, self.verdicts_state = {}, "no catalog"
            return
        except sqlite3.Error as exc:
            self.verdicts_state = f"error: {exc}"
            return
        try:
            got = read_verdicts(conn, self.uid)
        except sqlite3.Error as exc:  # locked, deadline: keep the last map
            self.verdicts_state = f"error: {type(exc).__name__}: {exc}"
            return
        finally:
            conn.close()
        self.verdicts = got or {}
        self.verdicts_state = "no table" if got is None else "ok"
        self.verdicts_ms = now_ms

    def _since_ms(self, doc: Mapping[str, Any] | None, conn: sqlite3.Connection) -> int:
        started = _num(_section(doc, "process").get("started_ms"))
        if started is not None:
            return int(started)
        # no start in the status: the oldest session without an end (a crashed one included)
        row = conn.execute("SELECT MIN(started_ms) FROM obs_sessions WHERE ended_ms IS NULL").fetchone() \
            if table_columns(conn, "obs_sessions") else None
        return int(row[0]) if row and row[0] is not None else 0

    def _refresh_split(self, doc: Mapping[str, Any] | None, live: bool, now_ms: int, budget_s: float) -> None:
        self._split_mono = time.monotonic()
        if not live or not self.verdicts:
            self.split, self.marks, self.split_error, self.reading = None, {}, None, False
            return
        try:
            conn = connect_ro(self.observe_db, deadline_s=OPEN_SCAN_DEADLINE_S)
        except (DbUnavailable, sqlite3.Error) as exc:
            self.split, self.marks, self.split_error = None, {}, str(exc)
            return
        top = {str(t["id"]): (t.get("profit"), t.get("size")) for t in (doc or {}).get("top") or []
               if isinstance(t, Mapping) and t.get("window_open") and t.get("id") is not None} \
            if isinstance(doc, Mapping) and isinstance(doc.get("top"), list) else {}
        try:
            since = self._since_ms(doc, conn)
            if since != self._probe_since:
                self.probe_usd, self._probe_since = probe_budget(conn), since
            rows = self.open.refresh(conn, since, now_ms, budget_s=budget_s, top=top, probe=self.probe_usd)
        except sqlite3.Error as exc:  # keep the last split (its as_of_ms says how old); a first read goes on later
            self.split_error = f"{type(exc).__name__}: {exc}"
            self.reading = not self.open.complete
            return
        finally:
            conn.close()
        if rows is None:  # the first read is still under way: no split yet (not an error)
            self.split, self.marks, self.split_error, self.reading = None, {}, None, True
            return
        self.reading = False
        split, marks = judge_split(rows, self.verdicts, self.threshold)
        self.split = {**split, "as_of_ms": now_ms, "source": "observe.db (open windows)",
                      "doubtful_roi": self.threshold}
        self.marks, self.split_error = marks, None

    def _refresh_recorded(self, now_ms: int) -> None:
        if not self.verdicts:
            return
        try:
            conn = connect_ro(self.observe_db, deadline_s=CHUNK_DEADLINE_S)
        except (DbUnavailable, sqlite3.Error) as exc:
            self.recorded_error = str(exc)
            return
        try:
            got = self.recorder.refresh(conn, now_ms, RECORDED_BUDGET_S)
        except sqlite3.Error as exc:  # the last good table stays (its as_of_ms); the fold goes on from its cursor
            self.recorded_error = f"{type(exc).__name__}: {exc}"
            return
        finally:
            conn.close()
        if got is None:  # the fold goes on at the next tick
            return
        self._recorded_mono = time.monotonic()  # complete: next time in RECORDED_EVERY_S
        everything, day = got
        self.recorded = {"as_of_ms": now_ms, "since_ms": self.recorder.first_ms, "doubtful_roi": self.threshold,
                         "day": recorded_table(day, self.verdicts, self.threshold),
                         "all": recorded_table(everything, self.verdicts, self.threshold)}
        self.recorded_error = None

    def _due(self, mono: float | None, every_s: float) -> bool:
        return mono is None or time.monotonic() - mono >= every_s

    def tick(self, doc: Mapping[str, Any] | None, live: bool, now_ms: int) -> None:
        """The history sampler's turn: everything that is due (the split every time)."""
        with self._lock:
            if self._due(self._verdicts_mono, VERDICTS_EVERY_S):
                self._verdicts_mono = time.monotonic()
                self._refresh_verdicts(now_ms)
            self._refresh_split(doc, live, now_ms, OPEN_BUDGET_S)
            if self._due(self._recorded_mono, RECORDED_EVERY_S):  # every tick until the first fold is done
                self._refresh_recorded(now_ms)

    def ensure_verdicts(self, now_ms: int) -> None:
        """The verdict map only, when due (the windows table and the relationship view)."""
        if not self._lock.acquire(blocking=False):
            return
        try:
            if self._due(self._verdicts_mono, VERDICTS_EVERY_S):
                self._verdicts_mono = time.monotonic()
                self._refresh_verdicts(now_ms)
        finally:
            self._lock.release()

    def ensure(self, doc: Mapping[str, Any] | None, live: bool, now_ms: int) -> None:
        """A request's turn: the verdict map and the split only when stale (no sampler running),
        never "recorded so far", never waiting for the sampler's refresh."""
        if not self._lock.acquire(blocking=False):
            return
        try:
            if self._due(self._verdicts_mono, VERDICTS_EVERY_S):
                self._verdicts_mono = time.monotonic()
                self._refresh_verdicts(now_ms)
            if self._due(self._split_mono, OPEN_STALE_S) or (not live and self.split is not None):
                self._refresh_split(doc, live, now_ms, REQUEST_BUDGET_S)
        finally:
            self._lock.release()

    # ---------------------------------------------------------------- what the page gets
    @property
    def active(self) -> bool:
        return bool(self.verdicts)

    def mark(self, rid: Any, *, roi: Any = None) -> dict[str, Any]:
        """A relationship's own verdict as the row mark (``class``: with doubt by ``roi``)."""
        v = self.verdicts.get(str(rid))
        own = relationship_class(v)
        return {"class": with_doubt(own, roi, self.threshold), "own": own,
                "category": v.category if v is not None else None,
                "confidence": v.confidence if v is not None else None,
                "done_ms": v.done_ms if v is not None else None}

    def mark_top(self, top: list[Any]) -> None:
        """Each row of the status ``top`` gets ``verdict``: an open window the class of its
        opportunity's basket (from the observe.db split; a window newer than it: its own verdict),
        a row without a window its relationship's verdict."""
        for t in top:
            if not isinstance(t, dict) or t.get("id") is None:
                continue
            m = self.mark(t["id"])
            if t.get("window_open"):
                hit = self.marks.get(str(t["id"]))
                if hit is not None:
                    m["class"] = hit["class"]
                else:
                    # the status does not say which of the group hold the same basket: its own verdict
                    size, profit = _num(t.get("size")), _num(t.get("profit"))
                    m["class"] = with_doubt(m["own"], profit / size if profit is not None and size else None,
                                            self.threshold)
            t["verdict"] = m

    def summary(self) -> dict[str, Any] | None:
        """``summary.judge`` of /api/status: None without verdicts or without a running observer;
        while the first read of the open windows is under way ``reading`` (no ``by_class``)."""
        if not self.active:
            return None
        counts = {"valid": 0, "invalid": 0, "unclear": 0}
        for v in self.verdicts.values():
            c = relationship_class(v)
            counts[c] = counts.get(c, 0) + 1
        common = {"verdicts": len(self.verdicts), "relationships_by_verdict": counts,
                  "verdicts_read_ms": self.verdicts_ms, "error": self.split_error}
        if self.split is not None:
            return {**self.split, **common, "reading": None}
        if self.reading:
            return {**common, "reading": self.progress()["open_windows"]}
        return None

    def progress(self) -> dict[str, Any]:
        """How far the two long reads are (``judge_progress`` of /api/status)."""
        o, r = self.open, self.recorder
        return {"open_windows": {"complete": o.complete, "rows_read": o.read_rows,
                                 "read_to_ms": o.cursor[0] if o.cursor[0] != KEY_MIN else None},
                "recorded": {"complete": r.complete, "rows_folded": r.folded_rows,
                             "folded_to_ms": r.cursor[0] if r.cursor[0] != KEY_MIN else None,
                             "error": self.recorded_error}}


# ------------------------------------------------------------------------------------- the app


def _is_loopback(host: str) -> bool:
    if host.lower() in LOOPBACK_NAMES:
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _host_of(netloc: str) -> str:
    """``name:port`` / ``[v6]:port`` -> the lower-case name."""
    netloc = netloc.strip().lower()
    if netloc.startswith("["):
        return netloc[1:].split("]", 1)[0]
    return netloc.rsplit(":", 1)[0] if netloc.count(":") == 1 else netloc


@dataclass
class Response:
    status: int
    body: bytes
    content_type: str = "application/json; charset=utf-8"


def _json(status: int, data: Any) -> Response:
    return Response(status, json.dumps(data, default=str, allow_nan=False).encode())


class Dashboard:
    """The endpoints, independent of the HTTP server (tests call :meth:`get` / :meth:`post`)."""

    def __init__(self, data_dir: str | os.PathLike[str], *, host: str = DEFAULT_HOST, allow_control: bool = False,
                 token: str | None = None, wall_ms: Callable[[], int] | None = None,
                 catalog: str | os.PathLike[str] | None = None, machine: MachineSampler | None = None,
                 thresholds: Thresholds | None = None, settings: Any = None):
        self.data_dir = Path(data_dir)
        self.settings = settings  # the config: the judge on the first window's line (None: no line)
        self.titles = RelationshipTitles(catalog)  # the catalog, read-only: titles of the windows' relationships
        self.judge = JudgeView(Path(catalog) if catalog else None, Path(data_dir) / OBSERVE_DB_FILENAME)
        self.observe_path = observe_dir(self.data_dir)
        self.db_path = self.data_dir / OBSERVE_DB_FILENAME
        self.host = host
        self.loopback_only = _is_loopback(host)
        self.control_enabled = self.loopback_only or allow_control
        self.token = token or secrets.token_urlsafe(24)
        self.wall_ms = wall_ms or (lambda: int(time.time() * 1000))
        self.history = History(self.observe_path / HISTORY_FILENAME)
        self.history.load(self.wall_ms())
        self.machine = machine if machine is not None else MachineSampler()
        self.thresholds = thresholds or Thresholds()
        self.tracker = ObserverTracker()
        self.latest: dict[str, Any] | None = None  # the newest history sample (the machine tile)
        self._fill_cache: dict[tuple[int, int, int], tuple[float, list[dict[str, Any]]]] = {}
        self.allowed_hosts = set(LOOPBACK_NAMES)
        if not self.loopback_only:
            name = socket.gethostname().lower()
            self.allowed_hosts |= {name, name.split(".")[0], name.split(".")[0] + ".local", host.lower()}

    # -------------------------------------------------------------------------- checks
    def host_allowed(self, host_header: str | None) -> bool:
        """The ``Host`` a request was sent to must be this machine: a loopback name, or (bound to
        another interface) an IP literal or this machine's name. Blocks DNS rebinding."""
        if not host_header:
            return False
        h = _host_of(host_header)
        if h in self.allowed_hosts:
            return True
        if self.loopback_only:
            return False
        try:
            ipaddress.ip_address(h)
            return True
        except ValueError:
            return False

    # -------------------------------------------------------------------------- reading
    def _status_parts(self) -> tuple[dict[str, Any] | None, dict[str, Any], dict[str, Any] | None,
                                     dict[str, Any] | None, int]:
        now = self.wall_ms()
        doc = read_json(self.observe_path / STATUS_FILENAME)
        verdict = assess(doc, now_ms=now)
        sup = supervisor_summary(self.observe_path)
        sup_doc = read_json(self.observe_path / SUPERVISOR_FILENAME)
        return doc, verdict, sup, sup_doc, now

    def _db_bytes(self) -> int | None:
        total, seen = 0, False
        for suffix in ("", "-wal"):
            with contextlib.suppress(OSError):
                total += (self.db_path.parent / (self.db_path.name + suffix)).stat().st_size
                seen = True
        return total if seen else None

    def _free_gb(self) -> float | None:
        for p in (self.data_dir, self.data_dir.parent):
            with contextlib.suppress(OSError):
                return shutil.disk_usage(p).free / GB
        return None

    def status(self) -> dict[str, Any]:
        doc, verdict, sup, sup_doc, now = self._status_parts()
        summary = summarize(doc, verdict, sup, sup_doc, now_ms=now, db_bytes=self._db_bytes(),
                            free_gb=self._free_gb())
        control = read_json(self.observe_path / CONTROL_FILENAME)
        top = doc.get("top") if isinstance(doc, dict) else None
        if isinstance(top, list) and any(isinstance(t, dict) and not t.get("label") for t in top):
            self.titles.annotate(top, "id", title_key="label")
        # the judge's verdicts: computed here from the status, observe.db and the catalog (read-only)
        self.judge.ensure(doc, summary.get("state") == "running", now)
        summary["judge"] = self.judge.summary()
        if self.judge.active and isinstance(top, list):
            self.judge.mark_top(top)
        pause = pause_state(control, sup_doc, now)
        latest = self.latest if self.latest and now - self.latest["t"] <= 3 * HISTORY_EVERY_S * 1000 else None
        obs = observer_verdict(summary, doc, pause, self.thresholds, now_ms=now,
                               shed=latest.get("shed") if latest else None)
        mach = machine_verdict(latest, self.thresholds)
        return {"now_ms": now, "summary": summary, "status": doc, "verdict": verdict, "supervisor": sup,
                "control_file": control, "control": self.control_info(), "pause": pause, "observer": obs,
                "machine": {**mach, "sampled_ms": latest["t"] if latest else None, "sampler_cost": self.sampler_cost()},
                "together": together(obs, mach), "workers": self.workers_table(doc, summary),
                "thresholds": dataclasses.asdict(self.thresholds), "history_every_s": HISTORY_EVERY_S,
                "judge_recorded": self.judge.recorded if self.judge.active else None,
                "judge_progress": self.judge.progress() if self.judge.active else None} | self.judge_open(now)

    def judge_open(self, now: int) -> dict[str, Any]:
        """``judge_open`` of /api/status: the judge on the first window from its state file (files
        and config only); no key when it is off and never ran here, or without a config."""
        view = judge_open_status(self.settings, now) if self.settings is not None else None
        return {} if view is None else {"judge_open": view}

    def sampler_cost(self) -> dict[str, Any]:
        """The machine sampler's own CPU (with its subprocesses): per sample and as a share of one
        core at the sampling interval."""
        c = self.machine.cost
        n = c.get("samples") or 0
        per = (c.get("cpu_s") or 0.0) / n if n else None
        return {"samples": n, "cpu_ms_per_sample": None if per is None else per * 1000,
                "share_of_one_core": None if per is None else per / HISTORY_EVERY_S}

    def workers_table(self, doc: Mapping[str, Any] | None, summary: Mapping[str, Any]) -> list[dict[str, Any]]:
        """One row per worker process (or one for the single process): state, restarts, last exit,
        memory, CPU, lag p95, controller level, tokens, open gaps."""
        if not isinstance(doc, Mapping):
            return []
        rows = []
        workers = doc.get("workers")
        if isinstance(workers, list) and workers:
            for w in workers:
                if not isinstance(w, Mapping):
                    continue
                last = w.get("last_exit") if isinstance(w.get("last_exit"), Mapping) else None
                rows.append({"name": f"worker {w.get('index')}", "index": w.get("index"), "state": w.get("state"),
                             "restarts": _num(w.get("restarts")),
                             "last_exit": (last.get("reason") or (f"exit {last.get('exit_code')}"
                                                                   if last.get("exit_code") is not None else None))
                             if last else None, "last_exit_ms": _num(last.get("at_ms")) if last else None,
                             "rss_mb": _num(w.get("rss_mb")), "cpu": self.tracker.worker_cpu.get(w.get("index")),
                             "lag_p95_ms": _num(w.get("lag_p95_ms")), "level": w.get("controller_level"),
                             "tokens": _num(w.get("tokens_subscribed")), "tokens_usable": _num(w.get("tokens_usable")),
                             "gaps_open": w.get("gaps_open") if isinstance(w.get("gaps_open"), list) else []})
            return rows
        proc = _section(doc, "process")
        feed = _section(doc, "feed")
        latest = self.latest or {}
        return [{"name": "observer (one process)", "index": None, "state": summary.get("state"),
                 "restarts": summary.get("restarts_total"), "last_exit": None, "last_exit_ms": None,
                 "rss_mb": _num(proc.get("rss_mb")), "cpu": latest.get("obs_cpu"),
                 "lag_p95_ms": summary.get("eval_lag_p95_ms"), "level": _section(doc, "controller").get("level"),
                 "tokens": _num(feed.get("tokens_subscribed")), "tokens_usable": _num(feed.get("tokens_usable")),
                 "gaps_open": sorted(_section(_section(doc, "gaps"), "open"))}]

    def control_info(self) -> dict[str, Any]:
        return {"enabled": self.control_enabled,
                "reason": None if self.control_enabled else
                f"Read-only: the dashboard listens on {self.host} without --allow-control."}

    def _workers_shed(self, doc: Mapping[str, Any] | None) -> float | None:
        """Relationships shed over the workers' own status files (the coordinator's controller
        section carries only the levels)."""
        workers = doc.get("workers") if isinstance(doc, Mapping) else None
        if not isinstance(workers, list) or not workers:
            return None
        total, seen = 0.0, False
        for w in workers:
            if isinstance(w, Mapping) and isinstance(w.get("index"), int):
                wdoc = read_json(self.observe_path / WORKERS_DIRNAME / f"worker-{w['index']}.json")
                v = _num(_section(wdoc, "controller").get("shed"))
                if v is not None:
                    total, seen = total + v, True
        return total if seen else None

    def sample_history(self) -> dict[str, Any]:
        """One history sample: the observer's health from the status files, the machine's state
        from the sampler, and the two differences (other programs' CPU, other traffic)."""
        doc, verdict, sup, sup_doc, now = self._status_parts()
        summary = summarize(doc, verdict, sup, sup_doc, now_ms=now)
        pause = pause_state(read_json(self.observe_path / CONTROL_FILENAME), sup_doc, now)
        ctrl_shed = _num(_section(doc, "controller").get("shed"))
        obs = self.tracker.sample(doc, summary, shed_total=None if ctrl_shed is not None else self._workers_shed(doc))
        try:
            mach = self.machine.sample()
        except Exception:  # the sampler never raises; if it does, the machine is "not measured"
            log.exception("dashboard: machine sample failed")
            mach = {}
        state = summary.get("state")
        if pause["paused"] and state not in ("running", "starting", "stopping"):
            state = "paused"
        sample: dict[str, Any] = {"t": now, "state": state, **obs,
                                  **{k: mach.get(k) for k in MACHINE_SERIES if k in mach}, "dt": HISTORY_EVERY_S}
        sample["other_cpu"] = other_cpu(mach.get("cpu"), obs.get("obs_cpu"))
        sample["other_net"] = other_traffic(mach.get("net_in"), mach.get("net_out"), obs.get("mbit_s"))
        try:  # the verdicts known now: a past sample keeps the verdicts of its time
            self.judge.tick(doc, summary.get("state") == "running", now)
            split = self.judge.split if self.judge.active else None
            if split is not None:
                sample["profit_judged_valid_usd"] = split["by_class"]["valid"]["profit_usd"]
                sample["profit_judged_invalid_usd"] = split["by_class"]["invalid"]["profit_usd"]
        except Exception:  # the history goes on without the split
            log.exception("dashboard: the judge's split failed")
        self.latest = sample
        self.history.add(sample)
        return sample

    def db_fill(self, start_ms: int, end_ms: int, gaps: list[tuple[int, int]]) -> list[dict[str, Any]]:
        """:func:`db_fill_rows` on a read-only connection (cached a minute; nothing on any error)."""
        key = (start_ms // DB_STEP_MS, end_ms // DB_STEP_MS, len(gaps))
        hit = self._fill_cache.get(key)
        if hit is not None and time.monotonic() - hit[0] < DB_FILL_CACHE_S:
            return hit[1]
        try:
            conn = connect_ro(self.db_path, deadline_s=2.0)
        except (DbUnavailable, sqlite3.Error):
            return []
        try:
            rows = db_fill_rows(conn, start_ms, end_ms, gaps, self.wall_ms())
        except sqlite3.Error as exc:
            log.info("dashboard: cannot fill the history from observe.db: %s", exc)
            rows = []
        finally:
            conn.close()
        if len(self._fill_cache) > 32:
            self._fill_cache.clear()
        self._fill_cache[key] = (time.monotonic(), rows)
        return rows

    def period_rows(self, start_ms: int, end_ms: int) -> list[dict[str, Any]]:
        rows = self.history.rows(start_ms, end_ms)
        gaps = holes([r["t"] for r in rows], start_ms, end_ms, HOLE_MS)
        if gaps:
            rows = sorted(rows + [r for r in self.db_fill(start_ms, end_ms, gaps) if start_ms <= r["t"] - 1 < end_ms],
                          key=lambda r: r["t"])
        return rows

    def compare(self, start_ms: int, end_ms: int) -> dict[str, Any]:
        """A period against the same length just before and just after it (the after part ends
        at now at the latest): the figures of :data:`COMPARE_ROWS` for each."""
        now = self.wall_ms()
        if end_ms <= start_ms:
            raise ValueError("the end must be after the start")
        length = end_ms - start_ms
        parts = {"before": (start_ms - length, start_ms), "during": (start_ms, min(end_ms, now)),
                 "after": (end_ms, min(end_ms + length, now))}
        stats = {name: (period_stats(self.period_rows(a, b), a, b) if b > a else None) for name, (a, b) in parts.items()}
        rows = [{"key": k, "label": label, "unit": unit, "group": group,
                 **{name: (st or {}).get(k) for name, st in stats.items()}} for k, label, unit, group in COMPARE_ROWS]
        notes = []
        if end_ms > now:
            notes.append("The period has not ended yet: 'during' stops at now and there is no 'after'.")
        elif end_ms + length > now:
            notes.append("'After' is shorter than the period: it ends now.")
        for name, st in stats.items():
            if st is not None and st["machine_share"] < 0.5:
                notes.append(f"The machine was measured for only {st['machine_share'] * 100:.0f} % of '{name}' "
                             "(the dashboard was not running): its machine figures are partial or empty.")
        return {"from_ms": start_ms, "to_ms": end_ms, "now_ms": now,
                "periods": {k: {"from_ms": a, "to_ms": b} for k, (a, b) in parts.items()},
                "rows": rows, "notes": notes,
                "rule": "The same length just before and just after the period. Observer figures leave out time "
                        "paused by you; where the dashboard was not running, the observer's levels, sheds and "
                        "outages come from observe.db and the machine is not measured."}

    def _db(self, fn: Callable[[sqlite3.Connection], dict[str, Any]]) -> dict[str, Any]:
        """``fn`` on a read-only connection; ``db`` says ``ok`` / ``missing`` / the error."""
        try:
            conn = connect_ro(self.db_path)
        except DbUnavailable:
            return {"db": "missing"}
        except sqlite3.Error as exc:
            return {"db": f"error: {exc}"}
        try:
            return {"db": "ok", **fn(conn)}
        except sqlite3.Error as exc:  # locked, interrupted (deadline), corrupt ...
            return {"db": f"error: {type(exc).__name__}: {exc}"}
        finally:
            conn.close()

    @staticmethod
    def _sections(conn: sqlite3.Connection, parts: Mapping[str, Callable[[], Any]]) -> dict[str, Any]:
        """Each part on its own: a failing one is null with its error in ``errors``."""
        out: dict[str, Any] = {"errors": {}}
        for name, part in parts.items():
            try:
                out[name] = part()
            except sqlite3.Error as exc:
                out[name] = None
                out["errors"][name] = f"{type(exc).__name__}: {exc}"
        return out

    def windows(self, limit: int = 50) -> dict[str, Any]:
        out = self._db(lambda c: self._sections(c, {"windows": lambda: select(
            c, "obs_windows", WINDOW_COLUMNS, order="opened_ms DESC", limit=min(limit, 500))}))
        self.titles.annotate(out.get("windows"), "relationship_id")
        self._mark_windows(out.get("windows"))
        return out

    def _mark_windows(self, rows: list[dict[str, Any]] | None) -> None:
        """each window row gets its relationship's verdict (doubtful by the window's peak_roi)."""
        self.judge.ensure_verdicts(self.wall_ms())
        if not rows or not self.judge.active:
            return
        for w in rows:
            if isinstance(w, dict):
                w["verdict"] = self.judge.mark(w.get("relationship_id"), roi=w.get("peak_roi"))

    def gaps(self, limit: int = 20) -> dict[str, Any]:
        return self._db(lambda c: self._sections(c, {"gaps": lambda: select(
            c, "obs_gaps", GAP_COLUMNS, order="id DESC", limit=min(limit, 500))}))

    def controller(self, limit: int = 20) -> dict[str, Any]:
        return self._db(lambda c: self._sections(c, {"decisions": lambda: select(
            c, "obs_controller", None, order="id DESC" if "id" in table_columns(c, "obs_controller") else "rowid DESC",
            limit=min(limit, 500))}))

    def relationship(self, rid: str) -> dict[str, Any]:
        """Everything observe.db holds about one relationship (bounded); the id is only ever a
        bound parameter."""
        def parts(c: sqlite3.Connection) -> dict[str, Any]:
            def optional(table: str, order: str, limit: int) -> list[dict[str, Any]] | None:
                col = _rel_column(c, table)
                return None if col is None else select(c, table, None, where={col: rid}, order=order, limit=limit)

            def coverage() -> dict[str, Any] | None:
                # no index on (relationship_id, start_ms) (it cost the workers a page per
                # interval): this reads the table, on its own connection with a longer deadline - about
                # 1 s for 14 million intervals, for a page a person opens
                from apab.observe.detail import SUMMARY_IN_FORCE, in_files, under_way  # noqa: PLC0415

                try:
                    scan = connect_ro(self.db_path, deadline_s=COVERAGE_SCAN_DEADLINE_S)
                except DbUnavailable:
                    return None
                try:
                    rows = select(scan, "obs_coverage", None, where={"relationship_id": rid}, order="start_ms DESC",
                                  limit=200)
                    files = under_way(scan)
                finally:
                    scan.close()
                if rows is None:
                    return None
                now = self.wall_ms()
                week = now - 7 * 86_400_000
                covered = 0.0
                for r in rows:
                    start = r.get("start_ms")
                    end = r.get("end_ms") or r.get("last_alive_ms") or now
                    if files and in_files(files, int(r.get("id") or 0), r.get("end_ms")):
                        continue  # its file's delete is under way: its time is in `days` already
                    if isinstance(start, int | float) and isinstance(end, int | float):
                        covered += max(0.0, min(end, now) - max(start, week))
                out = {"intervals": rows[:50], "covered_ms_7d": covered, "share_7d": covered / (now - week)}
                # closed intervals of older days are in detail files: their daily summary stays
                # (in force from the moment the file's delete begins)
                days = None
                if table_columns(c, "obs_coverage_days"):
                    days = [{k: _cell(v) for k, v in zip(r.keys(), r, strict=True)} for r in c.execute(
                        "SELECT day_ms, covered_ms, blip_ms, intervals, ends, first_ms, last_ms FROM obs_coverage_days "  # noqa: S608
                        f"WHERE relationship_id = ? AND {SUMMARY_IN_FORCE} ORDER BY day_ms DESC LIMIT 120", (rid,))]
                if days:
                    daily = 0.0
                    for d in days:  # a day the week's start cuts: pro rata (said in the note)
                        lo, hi = max(d["day_ms"], week), min(d["day_ms"] + 86_400_000, now)
                        if hi > lo:
                            # (the page counts an interval's whole length, its blips included)
                            daily += (float(d["covered_ms"] or 0.0) + float(d["blip_ms"] or 0.0)) * (hi - lo) / 86_400_000
                    out.update(covered_ms_7d=covered + daily, share_7d=(covered + daily) / (now - week), days=days,
                               covered_ms_7d_from_days=daily,
                               note="closed intervals of the UTC days up to "
                                    + datetime.fromtimestamp(max(d["day_ms"] for d in days) / 1000, UTC).strftime("%Y-%m-%d")
                                    + " are in detail files (not listed here): their time is in `days`, per UTC "
                                      "day; the 7-day figure adds them (the day the 7 days begin in pro rata)")
                return out

            return self._sections(c, {
                "universe": lambda: select(c, "obs_universe", None, where={"relationship_id": rid},
                                           order="loaded_ms DESC", limit=1),
                "panel": lambda: select(c, "obs_panel", None, where={"relationship_id": rid}, limit=1),
                "windows": lambda: select(c, "obs_windows", WINDOW_COLUMNS, where={"relationship_id": rid},
                                          order="opened_ms DESC", limit=50),
                "landscape_hourly": lambda: select(
                    c, "obs_landscape", ("hour_ms", "gap_min", "gap_mean", "gap_last", "min_gap_yes",
                                         "best_profit", "usable_ms", "gap_ms", "evaluations"),
                    where={"relationship_id": rid}, order="hour_ms DESC", limit=168),
                "landscape_daily": lambda: select(c, "obs_landscape_daily", None, where={"relationship_id": rid},
                                                  order="day_ms DESC", limit=60),
                "coverage": coverage,
                "verify_requests": lambda: optional("obs_verify_requests", "requested_ms DESC", 20),
                "truth": lambda: optional("obs_rel_truth", "learned_ms DESC", 1),
                "controller": lambda: optional("obs_controller", "ts_ms DESC", 20),
            })

        out = self._db(parts)
        doc = read_json(self.observe_path / STATUS_FILENAME)
        top = doc.get("top") if isinstance(doc, dict) else None
        now_row = next((t for t in top if isinstance(t, dict) and t.get("id") == rid), None) if isinstance(
            top, list) else None
        title, kind = self.titles.lookup([rid]).get(rid, (None, None))
        return {"id": rid, "now": now_row, "title": title, "catalog_kind": kind, **out, **self._judge_rows(rid)}

    def _judge_rows(self, rid: str) -> dict[str, Any]:
        """the relationship's judge rows from the catalog (one indexed query) and the class the
        page uses; nothing when the catalog has no verdict at all (the view without verdicts)."""
        self.judge.ensure_verdicts(self.wall_ms())
        if not self.judge.active or self.judge.catalog is None:
            return {}
        rows, error = None, None
        try:
            conn = connect_ro(self.judge.catalog)
            try:
                rows = verdict_rows(conn, rid, self.judge.uid)
            finally:
                conn.close()
        except (DbUnavailable, sqlite3.Error) as exc:
            error = f"{type(exc).__name__}: {exc}"
        return {"verdict": self.judge.mark(rid), "verdicts": rows, "verdicts_error": error}

    # -------------------------------------------------------------------------- HTTP
    def page(self) -> Response:
        html = resources.files("apab.observe").joinpath("dashboard_static/index.html").read_text(encoding="utf-8")
        config = {"control": self.control_info(), "token": self.token if self.control_enabled else None}
        blob = json.dumps(config).replace("<", "\\u003c")
        return Response(200, html.replace("/*__CONFIG__*/null", blob).encode(), "text/html; charset=utf-8")

    def get(self, path: str, query: Mapping[str, list[str]]) -> Response:
        def arg(name: str, default: str = "") -> str:
            return (query.get(name) or [default])[0]

        def int_arg(name: str, default: int) -> int:
            try:
                return int(float(arg(name, str(default))))
            except ValueError:
                return default

        if path in ("/", "/index.html"):
            return self.page()
        if path == "/api/status":
            return _json(200, self.status())
        if path == "/api/history":
            try:
                hours = float(arg("hours", "24"))
            except ValueError:
                return _json(400, {"error": "hours must be a number"})
            if not math.isfinite(hours):
                return _json(400, {"error": "hours must be a number"})
            return _json(200, self.history.series(hours, self.wall_ms(), fill=self.db_fill))
        if path == "/api/compare":
            try:
                start, end = parse_time(arg("from")), parse_time(arg("to"))
                return _json(200, self.compare(start, end))
            except ValueError as exc:
                return _json(400, {"error": f"from / to: epoch ms or ISO time, the end after the start ({exc})"})
        if path == "/api/relationship":
            rid = arg("id")
            if not rid or len(rid) > 2000:
                return _json(400, {"error": "id is required"})
            return _json(200, self.relationship(rid))
        if path == "/api/windows":
            return _json(200, self.windows(int_arg("limit", 50)))
        if path == "/api/gaps":
            return _json(200, self.gaps(int_arg("limit", 20)))
        if path == "/api/controller":
            return _json(200, self.controller(int_arg("limit", 20)))
        if path == "/favicon.ico":
            return Response(204, b"", "image/x-icon")
        return _json(404, {"error": "not found"})

    def post(self, path: str, headers: Mapping[str, str], body: bytes) -> Response:
        if path != "/api/control":
            return _json(404, {"error": "not found"})
        if not self.control_enabled:
            return _json(403, {"error": self.control_info()["reason"]})
        origin = headers.get("Origin")
        host = headers.get("Host") or ""
        if origin is not None:
            o = urlsplit(origin)
            if o.scheme != "http" or o.netloc.lower() != host.lower():
                return _json(403, {"error": "foreign origin"})
        if headers.get("Sec-Fetch-Site") not in (None, "same-origin", "none"):
            return _json(403, {"error": "foreign origin"})
        token = headers.get(TOKEN_HEADER) or ""
        if not hmac.compare_digest(token.encode(), self.token.encode()):
            return _json(403, {"error": "missing or wrong token (reload the page)"})
        try:
            data = json.loads(body or b"{}")
        except ValueError:
            return _json(400, {"error": "body must be JSON"})
        action = data.get("action") if isinstance(data, dict) else None
        if action not in ("start", "stop", "restart", "pause", "resume"):
            return _json(400, {"error": "action must be start, stop, restart, pause or resume"})
        if action == "pause":
            minutes = data.get("minutes")
            if minutes is not None and (isinstance(minutes, bool) or not isinstance(minutes, int)
                                        or not 1 <= minutes <= MAX_PAUSE_MIN):
                return _json(400, {"error": f"minutes must be a whole number from 1 to {MAX_PAUSE_MIN}, or null"})
            resume_at = None if minutes is None else self.wall_ms() + minutes * 60_000
            doc = write_control(self.observe_path, "pause", resume_at_ms=resume_at)
        else:
            doc = write_control(self.observe_path, "start" if action == "resume" else action)
        sup = supervisor_summary(self.observe_path)
        acting = bool(sup and sup.get("alive") and sup.get("state") != "exited")
        if action == "pause":
            action = "pause until resumed" if doc.get("resume_at_ms") is None else \
                f"pause until {_hm(doc['resume_at_ms'])}"
        msg = (f"{action}: asked the supervisor (pid {sup.get('pid')}); it acts within a second." if acting and sup else
               f"{action}: recorded, but no supervisor is running here: start one with `apab observe supervise`.")
        log.info("dashboard: control %s", action, extra={"event": "dashboard_control"})
        return _json(200, {"ok": True, "want": doc["want"], "action": data["action"], "supervisor_running": acting,
                           "resume_at_ms": doc.get("resume_at_ms"), "message": msg})


class _Handler(BaseHTTPRequestHandler):
    server: DashboardServer
    protocol_version = "HTTP/1.1"
    server_version = "apab-dashboard"
    sys_version = ""

    def _send(self, r: Response) -> None:
        self.send_response(r.status)
        self.send_header("Content-Type", r.content_type)
        self.send_header("Content-Length", str(len(r.body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy",
                         "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
                         "connect-src 'self'; img-src data:; base-uri 'none'; form-action 'none'; "
                         "frame-ancestors 'none'")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(r.body)

    def _guard(self) -> bool:
        if self.server.app.host_allowed(self.headers.get("Host")):
            return True
        self._send(_json(HTTPStatus.MISDIRECTED_REQUEST, {"error": "unknown Host"}))
        return False

    def do_GET(self) -> None:  # noqa: N802 - http.server's naming
        if not self._guard():
            return
        url = urlsplit(self.path)
        try:
            r = self.server.app.get(url.path, parse_qs(url.query))
        except Exception as exc:  # never a broken page: the error as JSON
            log.exception("dashboard: GET %s failed", url.path)
            r = _json(500, {"error": f"{type(exc).__name__}: {exc}"})
        self._send(r)

    do_HEAD = do_GET  # noqa: N815

    def do_POST(self) -> None:  # noqa: N802
        if not self._guard():
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = -1
        if length < 0 or length > MAX_BODY_BYTES:
            self.close_connection = True
            self._send(_json(413, {"error": "body too large"}))
            return
        body = self.rfile.read(length) if length else b""
        headers = {k: self.headers.get(k) for k in ("Origin", "Host", "Sec-Fetch-Site", TOKEN_HEADER)
                   if self.headers.get(k) is not None}
        try:
            r = self.server.app.post(urlsplit(self.path).path, headers, body)
        except Exception as exc:
            log.exception("dashboard: POST failed")
            r = _json(500, {"error": f"{type(exc).__name__}: {exc}"})
        self._send(r)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - the base class's name
        log.debug("dashboard: " + format, *args)


class DashboardServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, app: Dashboard, port: int = DEFAULT_PORT):
        self.app = app
        if ":" in app.host:
            self.address_family = socket.AF_INET6
        super().__init__((app.host, port), _Handler)


class HistorySampler:
    """Samples the status into the history file every ``every_s`` in a daemon thread."""

    def __init__(self, app: Dashboard, every_s: float = HISTORY_EVERY_S):
        self.app = app
        self.every_s = every_s
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="dashboard-history", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.app.sample_history()
            except Exception:  # the page goes on without its history
                log.exception("dashboard: history sample failed")
            self._stop.wait(self.every_s)


def serve(data_dir: str | os.PathLike[str], *, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT,
          allow_control: bool = False, ready: Callable[[str], None] | None = None,
          catalog: str | os.PathLike[str] | None = None, thresholds: Thresholds | None = None,
          settings: Any = None) -> None:
    """Run the dashboard until interrupted (``catalog``: the relationship titles, read-only;
    ``thresholds``: the load controller's marks, from the config; ``settings``: the config, for
    the judge on the first window's line)."""
    app = Dashboard(data_dir, host=host, allow_control=allow_control, catalog=catalog, thresholds=thresholds,
                    settings=settings)
    server = DashboardServer(app, port)
    sampler = HistorySampler(app)
    sampler.start()
    shown = "127.0.0.1" if host in ("0.0.0.0", "::") else host
    url = f"http://{'[' + shown + ']' if ':' in shown else shown}:{server.server_address[1]}/"
    if ready is not None:
        ready(url)
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        sampler.stop()
        server.server_close()


# ------------------------------------------------------------------------------------- the CLI's helpers


def compare_offline(data_dir: str | os.PathLike[str], start_ms: int, end_ms: int,
                    wall_ms: Callable[[], int] | None = None) -> dict[str, Any]:
    """``apab observe dashboard-compare``: the page's "compare a period" from the same history
    file and observe.db, without a running dashboard (nothing is sampled or written)."""
    app = Dashboard(data_dir, wall_ms=wall_ms, machine=MachineSampler())
    return app.compare(start_ms, end_ms)


def format_value(unit: str, v: Any) -> str:
    """A compare figure in words ("-" when unknown)."""
    if v is None:
        return "-"
    if unit in ("level", "") and isinstance(v, str):
        return v
    if unit == "level":
        return f"{v:.0f}" if isinstance(v, int | float) else str(v)
    n = _num(v)
    if n is None:
        return str(v)
    if unit == "share":
        return f"{n * 100:.1f} %"
    if unit == "pressure":
        return ("normal", "warning", "critical")[int(min(2, max(0, n)))]
    if unit == "count":
        return f"{n:,.0f}"
    if unit == "cores":
        return f"{n:.2f} cores"
    if unit == "min":
        return f"{n:,.0f} min"
    digits = 0 if abs(n) >= 100 else 1 if abs(n) >= 10 else 2
    return f"{n:,.{digits}f}" + (f" {unit}" if unit else "")


def render_compare(result: Mapping[str, Any]) -> list[str]:
    """The compare table as text lines (times in UTC)."""
    def utc(ms: Any) -> str:
        return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%d %H:%M UTC") if _num(ms) is not None else "-"

    per = result["periods"]
    lines = [f"compare {utc(result['from_ms'])} - {utc(result['to_ms'])}",
             *(f"  {k:<7} {utc(v['from_ms'])} - {utc(v['to_ms'])}" for k, v in per.items()), ""]
    width = max(len(r["label"]) for r in result["rows"])
    lines.append(f"{'':<{width}}  {'before':>16}  {'during':>16}  {'after':>16}")
    for r in result["rows"]:
        lines.append(f"{r['label']:<{width}}  " + "  ".join(f"{format_value(r['unit'], r[k]):>16}"
                                                             for k in ("before", "during", "after")))
    lines += ["", result["rule"], *result["notes"]]
    return lines


DASHBOARD_LAUNCHD_LABEL = "com.apab.dashboard"


def launchd_plist(*, program: Iterable[str], working_dir: Path, log_dir: Path,
                  label: str = DASHBOARD_LAUNCHD_LABEL) -> bytes:
    """A per-user LaunchAgent that keeps the dashboard running (so the history has no holes
    while nobody looks): on 127.0.0.1 only and never with ``--allow-control``; a background,
    low-priority process, so it never competes with the observer."""
    args = list(program)
    if "--allow-control" in args or any(a in ("0.0.0.0", "::") for a in args):
        raise ValueError("the dashboard's LaunchAgent listens on 127.0.0.1 only, without --allow-control")
    data = {
        "Label": label,
        "ProgramArguments": args,
        "WorkingDirectory": str(working_dir),
        "RunAtLoad": True,
        "KeepAlive": True,
        "ProcessType": "Background",  # lowest scheduling priority: the observer comes first
        "LowPriorityIO": True,
        "Nice": 10,
        "ThrottleInterval": 60,
        "StandardOutPath": str(log_dir / "dashboard.out.log"),
        "StandardErrorPath": str(log_dir / "dashboard.err.log"),
        "EnvironmentVariables": {"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "PYTHONUNBUFFERED": "1"},
    }
    return plistlib.dumps(data)
