"""Analysis of the observation study (``observe.db``): ``apab study report``, ``export``, ``replay``.

Read-only. ``observe.db`` is opened with SQLite's ``mode=ro`` (``apab observe`` may be writing it:
WAL lets one writer and readers work side by side) and each analysis reads one consistent
snapshot (a single read transaction). Event tags and relationship statuses come from the catalog
(``apab.db``), opened read-only too, when it is available. Nothing here places, signs or sends an
order.

What is counted (the verified-only rule). ``apab observe`` also observes PROPOSED relationships
(``observe.statuses``), so ``observe.db`` holds windows of relationships nobody has verified. The
report and the replay count only the windows, virtual positions and landscape rows of
relationships whose CURRENT status in the catalog database is ``verified`` or ``active`` (a
relationship verified or activated after it was observed counts from then on, for everything
recorded; one since suspended, retired or rejected no longer counts). Everything left out is
reported by status (``proposed``, ``rejected``, ``suspended``, ``retired``, ``unknown`` = not in
the catalog) in a ``selection`` block and in every section. ``include_unverified`` also counts
``proposed`` ones (marked in the output; provisional). Coverage (sessions, gaps, clean hours) is
about the observer and is not affected. If the catalog cannot be read, nothing is excluded and the
output says so loudly (``selection["mode"] == "unchecked"``): a number from such a report must not
be read as a verified-only number. The CSV export keeps every row and adds a ``status`` column.

Report (:func:`build_report` -> plain dict, :func:`render_report` -> text):

* coverage: sessions, hours observed, gaps by kind. "Clean" hours are the observed hours minus
  the union of every observation gap (feed_down, stale, lag, sleep, overload: overlapping gaps
  count once). The raw-feed archive's ``archive_*`` gaps do not stop observing: they are listed,
  not subtracted. A session without an end (still running, or killed) counts up to its last
  record: the universe reload (every 5 minutes), a gap or a window.
* windows: per UTC day; breakdowns by stratum, k bucket, event-liquidity bucket, fees, first
  tag and days-to-resolution bucket (with the relationship-hours observed in the same group, from
  the landscape); profit / ROI at each ladder budget at opening; minimum capital; durations; the
  strategy verdict and the gates that block.
* virtual positions: the share reaching break-even / 25 / 50 / 75 / 90 % / full within 1 min /
  1 h / 1 day / before resolution, and the median time.
* landscape (the near misses, the main result while windows are rare): hourly minimum
  top-of-book gaps (p1 / p10 / p50) by stratum, k bucket, liquidity bucket and tag, and the
  closest relationship-hours. Two rows of one relationship-hour (a restart within the hour) are
  merged first.

Replay: :func:`replay` (portfolio simulation over the recorded windows; see its docstring).
Export: :func:`export_tables` (one CSV per table plus README.txt).
"""

from __future__ import annotations

import csv
import heapq
import json
import math
import sqlite3
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from rich.console import Console
from rich.markup import escape
from rich.table import Table

from apab.observe.virtual import MILESTONES as VP_MILESTONES

HOUR_MS = 3_600_000
DAY_MS = 86_400_000
SLOT_MS = 1_000  # replay: windows opening in the same second compete
_EPS = 1e-9
_FAR = 2**62  # "no upper bound" for range queries

TABLES = ("obs_meta", "obs_sessions", "obs_universe", "obs_windows", "obs_samples", "obs_ladders",
          "obs_vpositions", "obs_vp_marks", "obs_landscape", "obs_gaps", "market_info")
STRATA = ("top", "sample", "ai")
UNKNOWN = "unknown"
COUNTED_STATUSES = ("verified", "active")  # the study counts relationships in these statuses (by default)
UNVERIFIED_STATUSES = ("proposed",)  # counted too with include_unverified (provisional)
NOT_IN_CATALOG = "unknown"  # the status label of a relationship the catalog does not have
UNCHECKED = "unchecked"  # the status label when the catalog could not be read
_STATUS_ORDER = ("verified", "active", "proposed", "rejected", "suspended", "retired", NOT_IN_CATALOG, UNCHECKED)
SELECTION_RULE = "counted: relationships verified or active now (current status in the catalog database)"
NATURAL_CLOSES = frozenset({"gone", "excluded"})  # the market closed the window (not the runtime)
DURATION_SHARES_S = (0.25, 1.0, 5.0, 60.0)
HORIZONS: tuple[tuple[str, int], ...] = (("1 min", 60_000), ("1 h", HOUR_MS), ("1 day", DAY_MS))
MILESTONE_NAMES = {"ms_to_breakeven": "break-even", "ms_to_25": "25%", "ms_to_50": "50%", "ms_to_75": "75%",
                   "ms_to_90": "90%", "ms_to_full": "full"}
EXIT_COLUMNS: dict[float, str] = {share: column for column, share in VP_MILESTONES}  # --exit-at -> milestone
RULES = ("first", "profit", "roi", "annualized", "fastest")
K_BUCKETS: tuple[tuple[float, str], ...] = ((2, "<=2"), (5, "3-5"), (10, "6-10"), (20, "11-20"), (50, "21-50"),
                                            (math.inf, "51+"))
LIQUIDITY_BUCKETS: tuple[tuple[float, str], ...] = ((1e3, "<1k"), (1e4, "1k-10k"), (1e5, "10k-100k"),
                                                    (1e6, "100k-1M"), (math.inf, "1M+"))
DAYS_BUCKETS: tuple[tuple[float, str], ...] = ((1.0, "<1 d"), (7.0, "1-7 d"), (30.0, "7-30 d"), (90.0, "30-90 d"),
                                               (365.0, "90-365 d"), (math.inf, "365+ d"))
VP_NOTE = ("A position's exit value counts the legs of markets that already resolved at their final price, so a "
           "milestone can be reached through early resolutions. resolved_ms is when the runtime learned of the "
           "resolution (it checks every 10 minutes).")


class StudyError(RuntimeError):
    """The observation database cannot be analysed (missing, unreadable, not an observe.db)."""


# ---------------------------------------------------------------------------------------- reading


def open_readonly(path: str | Path) -> sqlite3.Connection:
    """``observe.db`` opened read-only (never created or written)."""
    p = Path(path).expanduser()
    if not p.is_file():
        raise StudyError(f"no observation database at {p} (run `apab observe` first, or pass --db)")
    try:
        conn = sqlite3.connect(p.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 5000")
        conn.execute("PRAGMA query_only = 1")
    except sqlite3.Error as exc:
        raise StudyError(f"cannot open {p} read-only: {exc}") from exc
    return conn


class _Reader:
    """A read-only connection and the schema the file actually has (older files lack columns)."""

    def __init__(self, conn: sqlite3.Connection, path: str):
        self.conn = conn
        self.path = path
        self.tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        self._columns: dict[str, list[str]] = {}

    def columns(self, table: str) -> list[str]:
        if table not in self._columns:
            self._columns[table] = (
                [r[1] for r in self.conn.execute(f'PRAGMA table_info("{table}")')] if table in self.tables else []
            )
        return self._columns[table]

    def select(self, table: str, columns: Iterable[str], alias: str = "") -> str:
        """A SELECT list naming every wanted column; a column the file lacks reads as NULL."""
        have = set(self.columns(table))
        prefix = f"{alias}." if alias else ""
        return ", ".join(f"{prefix}{c}" if c in have else f"NULL AS {c}" for c in columns)

    def rows(self, sql: str, params: Iterable[Any] = ()) -> list[sqlite3.Row]:
        return self.conn.execute(sql, tuple(params)).fetchall()


@contextmanager
def _reading(source: str | Path | sqlite3.Connection) -> Iterator[_Reader]:
    if isinstance(source, sqlite3.Connection):
        conn, path, own = source, "", False
    else:
        conn, path, own = open_readonly(source), str(Path(source).expanduser()), True
    try:
        started = not conn.in_transaction
        if started:
            conn.execute("BEGIN")  # one read transaction: a consistent snapshot while observe writes
        try:
            reader = _Reader(conn, path)
            if "obs_sessions" not in reader.tables:
                raise StudyError(f"{path or 'the database'} is not an observation database (no obs_sessions table)")
            yield reader
        finally:
            if started and conn.in_transaction:
                conn.execute("COMMIT")
    except sqlite3.DatabaseError as exc:
        raise StudyError(f"cannot read {path or 'the observation database'}: {exc}") from exc
    finally:
        if own:
            conn.close()


# ---------------------------------------------------------------------------------------- small helpers


def parse_time(text: str) -> int:
    """An ISO 8601 date or date-time (UTC unless it has an offset; "Z" works) or epoch
    milliseconds -> epoch ms. Raises ValueError."""
    t = str(text).strip()
    if t.isdigit():
        return int(t)
    try:
        dt = datetime.fromisoformat(t)
    except ValueError as exc:
        raise ValueError(f"not an ISO 8601 date or time: {text!r} (e.g. 2026-11-08 or 2026-11-08T14:00)") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int(dt.timestamp() * 1000)


def utc_text(ms: float | None, *, seconds: bool = False) -> str:
    if ms is None:
        return "-"
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%d %H:%M:%S" if seconds else "%Y-%m-%d %H:%M")


def _day(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%d")


def _f(x: Any) -> float | None:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def _i(x: Any) -> int | None:
    v = _f(x)
    return int(v) if v is not None else None


def _json(text: Any, default: Any) -> Any:
    if text is None:
        return default
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return default


def _quantile(values: Sequence[float], q: float) -> float | None:
    """Linear interpolation between order statistics (``values`` sorted)."""
    n = len(values)
    if n == 0:
        return None
    pos = q * (n - 1)
    lo = int(math.floor(pos))
    hi = min(lo + 1, n - 1)
    return values[lo] + (values[hi] - values[lo]) * (pos - lo)


def _median(values: Iterable[float | None]) -> float | None:
    return _quantile(sorted(v for v in values if v is not None), 0.5)


def _dist(values: Iterable[float | None], qs: Sequence[float] = (0.1, 0.5, 0.9)) -> dict[str, Any]:
    vals = sorted(v for v in values if v is not None)
    out: dict[str, Any] = {"n": len(vals)}
    for q in qs:
        out[f"p{q * 100:g}"] = _quantile(vals, q)
    out["min"] = vals[0] if vals else None
    out["max"] = vals[-1] if vals else None
    return out


def _share(part: int, whole: int) -> float | None:
    return part / whole if whole else None


def _bucket(value: Any, buckets: Sequence[tuple[float, str]], *, inclusive: bool) -> str:
    v = _f(value)
    if v is None:
        return UNKNOWN
    for limit, label in buckets:
        if (v <= limit) if inclusive else (v < limit):
            return label
    return buckets[-1][1]


def k_bucket(k: Any) -> str:
    return _bucket(k, K_BUCKETS, inclusive=True)


def liquidity_bucket(usd: Any) -> str:
    return _bucket(usd, LIQUIDITY_BUCKETS, inclusive=False)


def days_bucket(days: Any) -> str:
    return _bucket(days, DAYS_BUCKETS, inclusive=False)


def _order(labels: Sequence[str]) -> dict[str, int]:
    return {label: i for i, label in enumerate([*labels, UNKNOWN])}


_K_ORDER = _order([b[1] for b in K_BUCKETS])
_LIQ_ORDER = _order([b[1] for b in LIQUIDITY_BUCKETS])
_DAYS_ORDER = _order([b[1] for b in DAYS_BUCKETS])
_STRATUM_ORDER = _order(STRATA)


# ---------------------------------------------------------------------------------------- intervals


def _merge(intervals: Iterable[tuple[int, int]]) -> list[tuple[int, int]]:
    out: list[tuple[int, int]] = []
    for a, b in sorted(i for i in intervals if i[1] > i[0]):
        if out and a <= out[-1][1]:
            if b > out[-1][1]:
                out[-1] = (out[-1][0], b)
        else:
            out.append((a, b))
    return out


def _length(merged: Iterable[tuple[int, int]]) -> int:
    return sum(b - a for a, b in merged)


def _intersect(x: Sequence[tuple[int, int]], y: Sequence[tuple[int, int]]) -> list[tuple[int, int]]:
    out: list[tuple[int, int]] = []
    i = j = 0
    while i < len(x) and j < len(y):
        a, b = max(x[i][0], y[j][0]), min(x[i][1], y[j][1])
        if b > a:
            out.append((a, b))
        if x[i][1] < y[j][1]:
            i += 1
        else:
            j += 1
    return out


def _per_day(merged: Iterable[tuple[int, int]]) -> dict[int, int]:
    """ms per UTC day (key: the day's start)."""
    out: dict[int, int] = defaultdict(int)
    for a, b in merged:
        while a < b:
            day = a - a % DAY_MS
            cut = min(b, day + DAY_MS)
            out[day] += cut - a
            a = cut
    return out


# ---------------------------------------------------------------------------------------- sessions, coverage


def _sessions(r: _Reader) -> list[dict[str, Any]]:
    """Every session with its end: ``ended_ms``, else its last record (``end_estimated``)."""
    cols = ("id", "started_ms", "ended_ms", "end_reason", "apab_version", "universe")
    rows = r.rows(f"SELECT {r.select('obs_sessions', cols)} FROM obs_sessions ORDER BY started_ms, id")
    last: dict[int, int] = defaultdict(int)
    if "obs_gaps" in r.tables:
        for sid, ts in r.rows("SELECT session_id, MAX(MAX(start_ms, COALESCE(end_ms, start_ms))) FROM obs_gaps "
                              "WHERE session_id IS NOT NULL GROUP BY session_id"):
            last[int(sid)] = max(last[int(sid)], int(ts or 0))
    if "obs_windows" in r.tables:
        for sid, ts in r.rows("SELECT session_id, MAX(MAX(last_seen_ms, COALESCE(closed_ms, last_seen_ms))) "
                              "FROM obs_windows WHERE session_id IS NOT NULL GROUP BY session_id"):
            last[int(sid)] = max(last[int(sid)], int(ts or 0))
    out: list[dict[str, Any]] = []
    for n, s in enumerate(rows):
        sid, started = int(s["id"]), int(s["started_ms"])
        universe = _json(s["universe"], {})
        universe = universe if isinstance(universe, dict) else {}
        ended = _i(s["ended_ms"])
        if ended is not None:
            end, estimated = ended, False
        else:
            end = max(started, _i(universe.get("loaded_ms")) or 0, last.get(sid, 0))
            if n + 1 < len(rows):
                end = min(end, int(rows[n + 1]["started_ms"]))
            estimated = True
        out.append({"id": sid, "started_ms": started, "ended_ms": ended, "end_ms": max(end, started),
                    "end_estimated": estimated, "end_reason": s["end_reason"], "apab_version": s["apab_version"],
                    "universe": universe})
    return out


def _is_observation_gap(kind: str) -> bool:
    """Archive gaps (the raw archive) and detail gaps (``detail_dropped``: observe.db's size guard
    did not write samples / ladders / marks) take nothing from the observed time: windows, gaps and
    coverage were recorded. A study of the detail reads them (the report's ``detail`` block)."""
    return not str(kind).startswith(("archive", "detail"))


def _partial_gap(kind: str, detail: Mapping[str, Any]) -> float | None:
    """The share of the connections a ``lag`` / ``feed_down`` gap covered at most, when it never
    covered every connection at once (None otherwise: the gap is time lost for everything, as is
    a row without the number of connections, written by an older version). Only that share of the
    observation is lost while it lasts: :func:`_partial_loss`."""
    conns = _f(detail.get("connections"))
    if not conns:
        return None
    if kind == "lag":
        hit = _f(detail.get("max_sockets"))
    elif kind == "feed_down":
        hit = _f(detail.get("max_down", detail.get("down")))
    else:
        return None
    return max(0.0, hit / conns) if hit is not None and hit < conns else None


def _partial_loss(partial: Iterable[tuple[int, int, float]], full: Sequence[tuple[int, int]],
                  spans: Sequence[tuple[int, int]]) -> dict[int, float]:
    """Equivalent ms lost per UTC day to partial gaps ((start, end, share)), exactly: at each
    instant inside the observed ``spans`` and outside the ``full`` gaps, the sum of the shares of
    the partial gaps open then, capped at 1 (never more lost than the time itself, never less
    than any one of them)."""
    events: list[tuple[int, float]] = []
    for a, b, share in partial:
        for x, y in _intersect(_merge([(a, b)]), spans):
            events += [(x, share), (y, -share)]
    if not events:
        return {}
    events.sort()
    out: dict[int, float] = defaultdict(float)
    level, prev = 0.0, events[0][0]
    for t, delta in events:
        if t > prev and level > 1e-12:
            free = [(prev, t)]
            for fa, fb in full:  # minus the time already lost for everything
                free = [seg for x, y in free for seg in ((x, min(y, fa)), (max(x, fb), y)) if seg[1] > seg[0]]
            for day, ms in _per_day(free).items():
                out[day] += ms * min(1.0, level)
        level += delta
        prev = t
    return out


def _coverage(r: _Reader, sessions: list[dict[str, Any]], lo: int, hi: int) -> dict[str, Any]:
    spans = _merge((max(s["started_ms"], lo), min(s["end_ms"], hi)) for s in sessions)
    in_range = [s for s in sessions if min(s["end_ms"], hi) > max(s["started_ms"], lo)
                or lo <= s["started_ms"] < hi]
    observed = _length(spans)
    session_end = {s["id"]: s["end_ms"] for s in sessions}
    kinds: dict[str, dict[str, Any]] = {}
    intervals: dict[str, list[tuple[int, int]]] = defaultdict(list)
    # a gap of ONE worker process (observe.workers >= 2: its ``worker``) concerns only that worker's
    # relationships (their coverage says it): counted apart, never as time lost for everything
    worker_intervals: dict[tuple[str, int], list[tuple[int, int]]] = defaultdict(list)
    partial_intervals: dict[str, list[tuple[int, int, float]]] = defaultdict(list)  # (start, end, share)
    sleep = {"suspend": 0, "stall": 0}
    feed_share: list[float] = []
    if "obs_gaps" in r.tables:
        cols = ("id", "session_id", "kind", "start_ms", "end_ms", "detail", "worker")
        for g in r.rows(f"SELECT {r.select('obs_gaps', cols)} FROM obs_gaps WHERE start_ms < ? ORDER BY start_ms",
                        (hi,)):
            start = int(g["start_ms"])
            end = _i(g["end_ms"])
            if end is None:
                end = session_end.get(_i(g["session_id"]) or -1, start)
            end = max(end, start)
            if end < lo or (end == lo and start < lo):
                continue
            kind = str(g["kind"])
            k = kinds.setdefault(kind, {"kind": kind, "gaps": 0, "open_at_end": 0, "observation": _is_observation_gap(kind)})
            if g["worker"] is not None:  # one worker process's own copy or share: counted apart, once
                k["worker_gaps"] = k.get("worker_gaps", 0) + 1  # (a sleep is the coordinator's gap AND each
                worker_intervals[(kind, int(g["worker"]))].append((max(start, lo), min(end, hi)))  # worker's)
                continue
            k["gaps"] += 1
            detail = _json(g["detail"], {})
            detail = detail if isinstance(detail, dict) else {}
            if g["end_ms"] is None or detail.get("open_at_end"):
                k["open_at_end"] += 1
            if kind == "sleep":
                wall, mono = _f(detail.get("wall_s")), _f(detail.get("monotonic_s"))
                suspended = wall is not None and mono is not None and mono < 0.5 * wall
                sleep["suspend" if suspended else "stall"] += 1
            elif kind == "feed_down":
                conns, down = _f(detail.get("connections")), _f(detail.get("max_down", detail.get("down")))
                if conns and down is not None:
                    feed_share.append(down / conns)
            share = _partial_gap(kind, detail)
            if share is not None:  # some connections only: that share of the time is lost
                k["partial_gaps"] = k.get("partial_gaps", 0) + 1
                partial_intervals[kind].append((max(start, lo), min(end, hi), share))
                continue
            intervals[kind].append((max(start, lo), min(end, hi)))
    gap_union: list[tuple[int, int]] = []
    for (kind, _w), ivs in worker_intervals.items():  # summed over workers: worker-hours, partial by nature
        k = kinds[kind]
        k["worker_hours"] = k.get("worker_hours", 0.0) + _length(_intersect(_merge(ivs), spans)) / HOUR_MS
    for kind, ivs in partial_intervals.items():
        kinds[kind]["partial_hours"] = _length(_intersect(_merge((a, b) for a, b, _s in ivs), spans)) / HOUR_MS
        kinds[kind]["partial_lost_hours"] = sum(_partial_loss(ivs, [], spans).values()) / HOUR_MS  # (alone)
    for kind, k in kinds.items():
        merged = _intersect(_merge(intervals[kind]), spans)
        k["hours"] = _length(merged) / HOUR_MS
        if k["observation"]:
            gap_union.extend(merged)
    lost = _merge(gap_union)
    partial_day = _partial_loss((iv for ivs in partial_intervals.values() for iv in ivs), lost, spans)
    partial_lost = sum(partial_day.values())
    clean = observed - _length(lost) - partial_lost
    if "sleep" in kinds:
        kinds["sleep"].update(suspends=sleep["suspend"], stalls=sleep["stall"])
    if feed_share:
        kinds["feed_down"]["max_share_down_p50"] = _median(feed_share)
    obs_day, lost_day = _per_day(spans), _per_day(lost)
    days = [{"day": _day(d), "day_ms": d, "observed_h": obs_day[d] / HOUR_MS,
             "clean_h": (obs_day[d] - lost_day.get(d, 0) - partial_day.get(d, 0.0)) / HOUR_MS} for d in sorted(obs_day)]
    ends = Counter(str(s["end_reason"]) if not s["end_estimated"] else "open (no end recorded)" for s in in_range)
    latest = in_range[-1]["universe"] if in_range else {}
    universe = {k: latest.get(k) for k in ("relationships", "markets", "by_stratum", "markets_by_stratum")
                if k in latest}
    return {
        "sessions": len(in_range),
        "open_sessions": sum(1 for s in in_range if s["end_estimated"]),
        "end_reasons": dict(sorted(ends.items())),
        "first_start_ms": in_range[0]["started_ms"] if in_range else None,
        "last_end_ms": max((s["end_ms"] for s in in_range), default=None),
        "observed_h": observed / HOUR_MS,
        "gap_h": (_length(lost) + partial_lost) / HOUR_MS,
        "partial_lost_h": partial_lost / HOUR_MS,  # of gap_h: the share of partial lag / feed_down gaps
        "clean_h": clean / HOUR_MS,
        "clean_share": _share(clean, observed),
        "gaps": sorted(kinds.values(), key=lambda k: (not k["observation"], k["kind"])),
        "days": days,
        "universe": universe,
        "session_list": [{k: s[k] for k in ("id", "started_ms", "ended_ms", "end_ms", "end_estimated", "end_reason",
                                            "apab_version")} for s in in_range],
        "workers": _worker_stats(r, [s["id"] for s in in_range]),
        "_spans": spans,
        "_lost": lost,
    }


def _worker_stats(r: _Reader, session_ids: list[int]) -> list[dict[str, Any]]:
    """``obs_worker_stats`` of the sessions (worker processes): one row per session and worker."""
    if "obs_worker_stats" not in r.tables or not session_ids:
        return []
    marks = ",".join("?" * len(session_ids))
    return [dict(x) for x in r.rows(f"SELECT * FROM obs_worker_stats WHERE session_id IN ({marks}) "
                                    "ORDER BY session_id, worker", tuple(session_ids))]


# ---------------------------------------------------------------------------------------- windows

_WINDOW_COLS = ("id", "session_id", "relationship_id", "kind", "stratum", "k", "opened_ms", "last_seen_ms",
                "closed_ms", "close_reason", "observations", "basket_changes", "settlement", "deadline_ms",
                "open_cost", "open_payout", "open_profit", "open_roi", "open_edge", "open_profit_at_limits",
                "peak_profit", "peak_roi", "peak_ms", "gate_failures", "strategy_ok", "strategy_reason",
                "fee_checked", "vp_id")
_TRAIT_PATHS = (("t_liquidity", "$.event_liquidity"), ("t_tag", "$.events[0].tags[0]"), ("t_tag_any", "$.tags[0]"),
                ("t_days", "$.days_to_resolution"), ("t_member_alias", "$.members.alias"),
                ("t_member_fees", "$.members.fees_enabled"), ("t_leg_alias", "$.legs.alias"),
                ("t_annualized", "$.annualized_return"))


def _fees_label(member_alias: Any, member_fees: Any, leg_alias: Any) -> str:
    aliases, fees, legs = _json(member_alias, None), _json(member_fees, None), _json(leg_alias, None)
    if not isinstance(fees, list) or not fees:
        return UNKNOWN
    values: list[Any] = list(fees)
    if isinstance(aliases, list) and isinstance(legs, list) and legs and len(aliases) == len(fees):
        by_alias = dict(zip(aliases, fees, strict=True))
        values = [by_alias.get(a) for a in legs]
    known = [bool(v) for v in values if v is not None]
    if not known:
        return UNKNOWN
    return "on" if any(known) else "off"


def _windows(r: _Reader, lo: int, hi: int, sel: Selection) -> list[dict[str, Any]]:
    """The windows opened in [lo, hi) of the relationships ``sel`` counts (each window is tallied in
    ``sel`` as counted or excluded by status); ``status`` is the relationship's current status."""
    if "obs_windows" not in r.tables:
        return []
    if "traits" in r.columns("obs_windows"):
        traits = ", ".join(f"CASE WHEN json_valid(traits) THEN json_extract(traits, '{path}') END AS {name}"
                           for name, path in _TRAIT_PATHS)
    else:
        traits = ", ".join(f"NULL AS {name}" for name, _ in _TRAIT_PATHS)
    rows = r.rows(f"SELECT {r.select('obs_windows', _WINDOW_COLS)}, {traits} FROM obs_windows "
                  "WHERE opened_ms >= ? AND opened_ms < ? ORDER BY opened_ms, id", (lo, hi))
    out: list[dict[str, Any]] = []
    for row in rows:
        w = {c: row[c] for c in _WINDOW_COLS}
        rid = str(w["relationship_id"])
        sel.tally("windows", rid)
        if not sel.keep(rid):
            continue
        w["status"] = sel.status(rid)
        opened = int(w["opened_ms"])
        closed = _i(w["closed_ms"])
        if closed is not None and closed >= hi:  # closed after the range: still open inside it
            closed = None
        w["closed_ms"] = closed
        w["close_reason"] = w["close_reason"] if closed is not None else None
        w["duration_ms"] = closed - opened if closed is not None else None
        w["stratum"] = str(w["stratum"]) if w["stratum"] is not None else UNKNOWN
        w["k_bucket"] = k_bucket(w["k"])
        w["liquidity_bucket"] = liquidity_bucket(row["t_liquidity"])
        tag = row["t_tag"] if row["t_tag"] is not None else row["t_tag_any"]
        w["tag"] = str(tag) if tag is not None else UNKNOWN
        days = _f(row["t_days"])
        deadline = _i(w["deadline_ms"])
        if days is None and deadline is not None:
            days = (deadline - opened) / DAY_MS
        w["days"] = days
        w["days_bucket"] = days_bucket(days)
        w["fees"] = _fees_label(row["t_member_alias"], row["t_member_fees"], row["t_leg_alias"])
        gates = _json(w["gate_failures"], None)
        w["gates"] = [str(g) for g in gates] if isinstance(gates, list) else None
        ok = _i(w["strategy_ok"])
        w["strategy_ok"] = None if ok is None else bool(ok)
        out.append(w)
    return out


def _ladder_entries(text: Any) -> list[tuple[float, float | None, float | None, float | None, float | None]]:
    """(budget, cost, payout, profit, roi) per ladder entry, sorted by budget; None values where
    the budget had no plan."""
    data = _json(text, [])
    out = []
    for e in data if isinstance(data, list) else []:
        if not isinstance(e, dict) or _f(e.get("budget")) is None:
            continue
        cost, payout = _f(e.get("cost")), _f(e.get("payout"))
        profit = _f(e.get("profit"))
        if profit is None and cost is not None and payout is not None:
            profit = payout - cost
        roi = _f(e.get("roi"))
        if roi is None and profit is not None and cost:
            roi = profit / cost
        if cost is None or payout is None:
            cost = payout = profit = roi = None
        out.append((float(e["budget"]), cost, payout, profit, roi))
    out.sort(key=lambda e: e[0])
    return out


def _ladders(r: _Reader, lo: int, hi: int) -> dict[int, dict[str, Any]]:
    """Per window (opened in the range): its opening ladder and the best profit per budget over
    its ladders (rows before ``hi``)."""
    out: dict[int, dict[str, Any]] = {}
    if "obs_ladders" not in r.tables or "obs_windows" not in r.tables:
        return out
    cur = r.conn.execute(
        "SELECT l.window_id, l.ts_ms, l.ladder FROM obs_ladders l JOIN obs_windows w ON w.id = l.window_id "
        "WHERE w.opened_ms >= ? AND w.opened_ms < ? AND l.ts_ms < ? ORDER BY l.window_id, l.ts_ms", (lo, hi, hi))
    for wid, _ts, text in cur:
        entries = _ladder_entries(text)
        st = out.get(int(wid))
        if st is None:
            out[int(wid)] = st = {"open": entries, "best": {}}
        best = st["best"]
        for budget, _c, _p, profit, _roi in entries:
            if profit is not None and (budget not in best or profit > best[budget]):
                best[budget] = profit
    return out


def _durations(ws: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    vals = sorted(w["duration_ms"] / 1000 for w in ws if w["duration_ms"] is not None)
    return {"n": len(vals), "p50_s": _quantile(vals, 0.5), "p90_s": _quantile(vals, 0.9),
            "max_s": vals[-1] if vals else None,
            "share_at_least": {f"{t:g}": _share(sum(1 for v in vals if v >= t), len(vals)) for t in DURATION_SHARES_S}}


def _breakdown(windows: Sequence[Mapping[str, Any]], key: str, order: Mapping[str, int] | None,
               rel_hours: Mapping[str, int] | None) -> list[dict[str, Any]]:
    groups: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for w in windows:
        groups[str(w[key])].append(w)
    keys = set(groups) | set(rel_hours or {})
    total = len(windows)
    rows = []
    for k in keys:
        ws = groups.get(k, [])
        ok = [w["strategy_ok"] for w in ws if w["strategy_ok"] is not None]
        rh = rel_hours.get(k) if rel_hours is not None else None
        rows.append({
            "key": k, "windows": len(ws), "share": _share(len(ws), total), "rel_hours": rh,
            "per_1k_rel_hours": len(ws) * 1000 / rh if rh else None,
            "median_open_profit": _median(_f(w["open_profit"]) for w in ws),
            "median_open_roi": _median(_f(w["open_roi"]) for w in ws),
            "median_peak_profit": _median(_f(w["peak_profit"]) for w in ws),
            "median_duration_s": _median(w["duration_ms"] / 1000 for w in ws if w["duration_ms"] is not None),
            "strategy_ok_share": _share(sum(ok), len(ok)),
        })
    if order is not None:
        rows.sort(key=lambda x: (order.get(x["key"], len(order)), x["key"]))
    else:
        rows.sort(key=lambda x: (-x["windows"], -(x["rel_hours"] or 0), x["key"]))
    return rows


def _window_section(windows: list[dict[str, Any]], ladders: Mapping[int, Mapping[str, Any]],
                    coverage: Mapping[str, Any], landscape_hours: Mapping[str, Mapping[str, int]],
                    vp_first_window: Mapping[int, int | None]) -> dict[str, Any]:
    n = len(windows)
    per_day: dict[str, int] = Counter(_day(int(w["opened_ms"])) for w in windows)
    days = {d["day"]: d for d in coverage["days"]}
    day_rows = []
    for day in sorted(set(per_day) | set(days)):
        clean = days.get(day, {}).get("clean_h", 0.0)
        day_rows.append({"day": day, "windows": per_day.get(day, 0),
                         "observed_h": days.get(day, {}).get("observed_h", 0.0), "clean_h": clean,
                         "per_24h": per_day.get(day, 0) * 24 / clean if clean > 0 else None})
    closed = [w for w in windows if w["closed_ms"] is not None]
    natural = [w for w in closed if w["close_reason"] in NATURAL_CLOSES]
    with_ladder = [w for w in windows if w["id"] in ladders]
    budgets = sorted({e[0] for w in with_ladder for e in ladders[w["id"]]["open"]})
    ladder_rows = []
    for b in budgets:
        opens = [e for w in with_ladder for e in ladders[w["id"]]["open"] if e[0] == b and e[3] is not None]
        best = [ladders[w["id"]]["best"][b] for w in with_ladder if b in ladders[w["id"]]["best"]]
        ladder_rows.append({"budget": b, "windows": len(opens), "share": _share(len(opens), len(with_ladder)),
                            "profit": _dist([e[3] for e in opens]), "roi": _dist([e[4] for e in opens]),
                            "best_profit_p50": _median(best)})
    min_capital: Counter[str] = Counter()
    for w in windows:
        lad = ladders.get(w["id"])
        if lad is None:
            min_capital["no ladder recorded"] += 1
            continue
        planned = [e[0] for e in lad["open"] if e[3] is not None]
        min_capital[f"{min(planned):g}" if planned else "no plan at any budget"] += 1
    capital_rows = sorted(({"budget": k, "windows": v, "share": _share(v, n)} for k, v in min_capital.items()),
                          key=lambda x: (_f(x["budget"]) is None, _f(x["budget"]) or 0.0, x["budget"]))
    known = [w for w in windows if w["gates"] is not None]
    gates: Counter[str] = Counter(g for w in known for g in w["gates"])
    sole: Counter[str] = Counter(w["gates"][0] for w in known if len(w["gates"]) == 1)
    verdicts = [w for w in windows if w["strategy_ok"] is not None]
    reasons: Counter[str] = Counter(str(w["strategy_reason"] or "-") for w in verdicts if not w["strategy_ok"])
    linked = sum(1 for w in windows if w["vp_id"] is not None
                 and vp_first_window.get(int(w["vp_id"])) not in (None, w["id"]))
    return {
        "total": n,
        "still_open": n - len(closed),
        "close_reasons": dict(sorted(Counter(str(w["close_reason"]) for w in closed).items())),
        "per_clean_hour": n / coverage["clean_h"] if coverage["clean_h"] > 0 else None,
        "per_day": day_rows,
        "open_profit": _dist(_f(w["open_profit"]) for w in windows),
        "open_roi": _dist(_f(w["open_roi"]) for w in windows),
        "peak_profit": _dist(_f(w["peak_profit"]) for w in windows),
        "breakdowns": {
            "stratum": _breakdown(windows, "stratum", _STRATUM_ORDER, landscape_hours.get("stratum")),
            "k": _breakdown(windows, "k_bucket", _K_ORDER, landscape_hours.get("k_bucket")),
            "liquidity": _breakdown(windows, "liquidity_bucket", _LIQ_ORDER, landscape_hours.get("liquidity_bucket")),
            "fees": _breakdown(windows, "fees", _order(["on", "off"]), None),
            "status": _breakdown(windows, "status", _order(["verified", "active", "proposed", UNCHECKED]), None),
            "tag": _breakdown(windows, "tag", None, landscape_hours.get("tag")),
            "days_to_resolution": _breakdown(windows, "days_bucket", _DAYS_ORDER, None),
        },
        "ladder": ladder_rows,
        "ladder_windows": len(with_ladder),
        "min_capital": capital_rows,
        "durations": {"market_closed": _durations(natural), "all_closed": _durations(closed)},
        "strategy": {
            "verdicts": len(verdicts),
            "ok": sum(1 for w in verdicts if w["strategy_ok"]),
            "ok_share": _share(sum(1 for w in verdicts if w["strategy_ok"]), len(verdicts)),
            "no_gate_failed": sum(1 for w in known if not w["gates"]),
            "gates": [{"gate": g, "windows": c, "share": _share(c, len(known)), "only_gate": sole.get(g, 0)}
                      for g, c in gates.most_common()],
            "reasons": [{"reason": k, "windows": v} for k, v in reasons.most_common(10)],
        },
        "linked_to_earlier_position": linked,
    }


# ---------------------------------------------------------------------------------------- virtual positions

_VP_COLS = ("id", "relationship_id", "opened_ms", "window_id", "entry_cost", "guaranteed_payout", "deadline_ms",
            "max_exit_value", "max_exit_ms", *(c for c, _ in VP_MILESTONES), "closed_ms", "close_reason",
            "final_payout", "resolved_ms")


def _vp_section(r: _Reader, lo: int, hi: int, end: int, sel: Selection) -> dict[str, Any]:
    if "obs_vpositions" not in r.tables:
        return {"total": 0, "milestones": [], "note": VP_NOTE}
    rows = []
    for v in r.rows(f"SELECT {r.select('obs_vpositions', _VP_COLS)} FROM obs_vpositions "
                    "WHERE opened_ms >= ? AND opened_ms < ? ORDER BY opened_ms, id", (lo, hi)):
        sel.tally("virtual_positions", str(v["relationship_id"]))
        if sel.keep(str(v["relationship_id"])):
            rows.append(v)
    total = len(rows)
    reasons: Counter[str] = Counter()
    resolve_ms: list[float] = []
    ratios: list[float] = []
    gain_share: list[float] = []
    for v in rows:
        closed = _i(v["closed_ms"])
        reasons[str(v["close_reason"]) if closed is not None and closed <= end else "open"] += 1
        resolved = _i(v["resolved_ms"])
        if v["close_reason"] == "resolved" and resolved is not None and resolved <= end:
            resolve_ms.append(resolved - int(v["opened_ms"]))
            final, payout = _f(v["final_payout"]), _f(v["guaranteed_payout"])
            if final is not None and payout:
                ratios.append(final / payout)
        entry, payout, best = _f(v["entry_cost"]), _f(v["guaranteed_payout"]), _f(v["max_exit_value"])
        if entry is not None and payout is not None and best is not None and payout > entry:
            gain_share.append((best - entry) / (payout - entry))
    milestones = []
    for column, _share_of_gain in VP_MILESTONES:
        reached: list[int] = []
        within = {label: [0, 0] for label, _ in HORIZONS}
        before = [0, 0]
        for v in rows:
            opened = int(v["opened_ms"])
            ms = _i(v[column])
            if ms is not None and opened + ms > end:  # reached after the analysed range
                ms = None
            closed = _i(v["closed_ms"])
            stop = closed if closed is not None and closed <= end else end
            span = max(0, stop - opened)
            if ms is not None:
                reached.append(ms)
            for label, horizon in HORIZONS:
                if ms is not None and ms <= horizon:
                    within[label][0] += 1
                    within[label][1] += 1
                elif span >= horizon:
                    within[label][1] += 1
            resolved = _i(v["resolved_ms"])
            if v["close_reason"] == "resolved" and resolved is not None and resolved <= end:
                before[1] += 1
                before[0] += ms is not None
        milestones.append({
            "milestone": MILESTONE_NAMES.get(column, column), "column": column, "reached": len(reached),
            "median_ms": _median(reached),
            "within": {label: {"reached": a, "eligible": b, "share": _share(a, b)} for label, (a, b) in within.items()},
            "before_resolution": {"reached": before[0], "eligible": before[1], "share": _share(before[0], before[1])},
        })
    return {
        "total": total,
        "close_reasons": dict(sorted(reasons.items())),
        "resolved": len(resolve_ms),
        "median_resolution_ms": _median(resolve_ms),
        "final_over_guaranteed": _dist(ratios),
        "max_gain_share_p50": _median(gain_share),
        "milestones": milestones,
        "note": VP_NOTE,
    }


# ---------------------------------------------------------------------------------------- landscape


def _universe_attrs(r: _Reader) -> dict[str, dict[str, Any]]:
    """The latest universe row of every relationship (stratum, k, event, liquidity)."""
    if "obs_universe" not in r.tables:
        return {}
    cols = r.select("obs_universe", ("relationship_id", "kind", "stratum", "k", "event_id", "event_liquidity"))
    rows = r.rows(f"SELECT {cols}, MAX(loaded_ms) AS loaded_ms FROM obs_universe GROUP BY relationship_id")
    return {str(row["relationship_id"]): dict(row) for row in rows}


def catalog_first_tags(catalog_path: str | Path | None, event_ids: Iterable[str]) -> tuple[dict[str, str], str | None]:
    """The first tag (Gamma's order) of each event in the catalog database, read-only; and a note
    when the catalog cannot be read (then no tags)."""
    ids = sorted({str(e) for e in event_ids if e})
    if not ids:
        return {}, None
    if not catalog_path or str(catalog_path) == ":memory:":
        return {}, "no catalog database: tags unknown"
    p = Path(catalog_path).expanduser()
    if not p.is_file():
        return {}, f"catalog {p} not found: tags unknown"
    out: dict[str, str] = {}
    try:
        conn = sqlite3.connect(p.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0)
        try:
            conn.execute("PRAGMA busy_timeout = 5000")
            for i in range(0, len(ids), 500):
                chunk = ids[i:i + 500]
                marks = ",".join("?" * len(chunk))
                for eid, tags in conn.execute(f"SELECT event_id, tags FROM events WHERE event_id IN ({marks})", chunk):
                    t = _json(tags, [])
                    out[str(eid)] = str(t[0]) if isinstance(t, list) and t else "none"
        finally:
            conn.close()
    except sqlite3.Error as exc:
        return {}, f"catalog {p} unreadable ({exc}): tags unknown"
    return out, None


def catalog_statuses(catalog_path: str | Path | None, relationship_ids: Iterable[str]
                     ) -> tuple[dict[str, str] | None, str | None]:
    """The CURRENT status of each relationship in the catalog database (read-only), and a note.

    Returns ``(statuses, None)``: a dict with an entry for every id the catalog has (an id missing
    from it is not in the catalog). Returns ``(None, why)`` when the catalog cannot be used (no
    path, ``:memory:``, no such file, unreadable, no ``relationships`` table): the caller must not
    guess statuses then."""
    if not catalog_path or str(catalog_path) == ":memory:":
        return None, "no catalog database to read the relationship statuses from"
    p = Path(catalog_path).expanduser()
    if not p.is_file():
        return None, f"catalog {p} not found"
    ids = sorted({str(i) for i in relationship_ids})
    out: dict[str, str] = {}
    try:
        conn = sqlite3.connect(p.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0)
        try:
            conn.execute("PRAGMA busy_timeout = 5000")
            conn.execute("SELECT status FROM relationships LIMIT 0")  # no table: sqlite3.Error -> unusable
            for i in range(0, len(ids), 500):
                chunk = ids[i:i + 500]
                marks = ",".join("?" * len(chunk))
                for rid, status in conn.execute(f"SELECT id, status FROM relationships WHERE id IN ({marks})", chunk):
                    out[str(rid)] = str(status)
        finally:
            conn.close()
    except sqlite3.Error as exc:
        return None, f"catalog {p} unreadable ({exc})"
    return out, None


def _status_sort(status: str) -> tuple[int, str]:
    return (_STATUS_ORDER.index(status) if status in _STATUS_ORDER else len(_STATUS_ORDER), status)


class Selection:
    """Which relationships the study counts, and the tally of what it left out.

    ``statuses`` maps relationship id -> current status in the catalog (None: the catalog could
    not be read, so nothing is excluded: mode ``unchecked``). ``keep`` says whether a
    relationship's rows are counted; ``tally(section, rid)`` records one row (a window, a
    position, a relationship-hour) of ``section`` as counted or excluded by status;
    :meth:`summary` is the JSON block of the report."""

    def __init__(self, statuses: Mapping[str, str] | None, *, include_unverified: bool = False,
                 catalog: str | Path | None = None, note: str | None = None):
        self.statuses = statuses
        self.include_unverified = include_unverified
        self.catalog = str(catalog) if catalog else None
        self.note = note
        self.counted = frozenset(COUNTED_STATUSES + (UNVERIFIED_STATUSES if include_unverified else ()))
        self._rows: dict[str, Counter[tuple[str, bool]]] = defaultdict(Counter)
        self._rels: dict[str, str] = {}

    @property
    def mode(self) -> str:
        if self.statuses is None:
            return "unchecked"
        return "include_unverified" if self.include_unverified else "verified"

    def status(self, rid: str) -> str:
        if self.statuses is None:
            return UNCHECKED
        return self.statuses.get(rid, NOT_IN_CATALOG)

    def keep(self, rid: str) -> bool:
        return self.statuses is None or self.status(rid) in self.counted

    def tally(self, section: str, rid: str) -> None:
        self._rows[section][(self.status(rid), self.keep(rid))] += 1
        self._rels[rid] = self.status(rid)

    def rule(self) -> str:
        if self.statuses is None:
            return ("NOT FILTERED: the catalog cannot be read, so every relationship is counted whatever its "
                    "status (proposed ones included)")
        if self.include_unverified:
            return SELECTION_RULE.replace("verified or active now", "verified or active now, PLUS proposed "
                                          "(--include-unverified: provisional)")
        return SELECTION_RULE

    def _block(self, rows: Mapping[tuple[str, bool], int]) -> dict[str, Any]:
        counted: Counter[str] = Counter()
        excluded: Counter[str] = Counter()
        for (status, kept), n in rows.items():
            (counted if kept else excluded)[status] += n
        return {"counted": sum(counted.values()), "excluded": sum(excluded.values()),
                "counted_by_status": {k: counted[k] for k in sorted(counted, key=_status_sort)},
                "excluded_by_status": {k: excluded[k] for k in sorted(excluded, key=_status_sort)}}

    def section(self, name: str) -> dict[str, Any]:
        return self._block(self._rows.get(name, {}))

    def summary(self) -> dict[str, Any]:
        rels: Counter[tuple[str, bool]] = Counter((st, self.statuses is None or st in self.counted)
                                                  for st in self._rels.values())
        return {
            "mode": self.mode, "rule": self.rule(), "include_unverified": self.include_unverified,
            "counted_statuses": sorted(self.counted, key=_status_sort) if self.statuses is not None else [],
            "catalog": self.catalog, "note": self.note,
            "relationships": self._block(rels),
            "windows": self.section("windows"),
            "virtual_positions": self.section("virtual_positions"),
            "landscape": self.section("landscape"),
        }


def _observed_relationships(r: _Reader) -> set[str]:
    out: set[str] = set()
    for table in ("obs_windows", "obs_vpositions", "obs_landscape"):
        if table in r.tables and "relationship_id" in r.columns(table):
            out.update(str(x[0]) for x in r.rows(f"SELECT DISTINCT relationship_id FROM {table}")
                       if x[0] is not None)
    return out


def _selection(r: _Reader, catalog_path: str | Path | None, include_unverified: bool) -> Selection:
    statuses, note = catalog_statuses(catalog_path, _observed_relationships(r))
    return Selection(statuses, include_unverified=include_unverified, catalog=catalog_path, note=note)


def _excluded_text(block: Mapping[str, Any]) -> str:
    by = block["excluded_by_status"]
    return f"{block['excluded']} excluded" + (f" ({', '.join(f'{k} {v}' for k, v in by.items())})" if by else "")


def _merge_hour(a: dict[str, Any], b: Mapping[str, Any]) -> None:
    """Merge two rows of one relationship-hour (a restart within the hour) into ``a``."""
    for c in ("evaluations", "book_updates", "opportunity_ms"):
        if a[c] is not None or b[c] is not None:
            a[c] = (a[c] or 0) + (b[c] or 0)
    if b["best_profit"] is not None and (a["best_profit"] is None or b["best_profit"] > a["best_profit"]):
        a["best_profit"] = b["best_profit"]
    for side in ("yes", "no"):
        mn, md, n = f"min_gap_{side}", f"med_gap_{side}", f"n_gap_{side}"
        if b[mn] is not None and (a[mn] is None or b[mn] < a[mn]):
            a[mn] = b[mn]
        wa = a[n] if a[n] else (1 if a[md] is not None else 0)
        wb = b[n] if b[n] else (1 if b[md] is not None else 0)
        if a[md] is None:
            a[md] = b[md]
        elif b[md] is not None and wa + wb > 0:
            a[md] = (a[md] * wa + b[md] * wb) / (wa + wb)
        if a[n] is not None or b[n] is not None:
            a[n] = (a[n] or 0) + (b[n] or 0)


_LANDSCAPE_COLS = ("relationship_id", "hour_ms", "evaluations", "book_updates", "opportunity_ms", "best_profit",
                   "min_gap_yes", "med_gap_yes", "min_gap_no", "med_gap_no", "n_gap_yes", "n_gap_no")


def _gap_group(recs: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    gaps = sorted(x["gap_min"] for x in recs if x["gap_min"] is not None)
    neg = sum(1 for g in gaps if g < 0)
    return {
        "rel_hours": len(recs), "relationships": len({x["relationship_id"] for x in recs}),
        "with_gap": len(gaps), "negative": neg, "share_negative": _share(neg, len(gaps)),
        "min": gaps[0] if gaps else None, "p1": _quantile(gaps, 0.01), "p10": _quantile(gaps, 0.10),
        "p50": _quantile(gaps, 0.5), "median_of_medians": _median(x["gap_med"] for x in recs),
        "opportunity_hours": sum(1 for x in recs if (x["opportunity_ms"] or 0) > 0),
    }


def _landscape(r: _Reader, lo: int, hi: int, attrs: Mapping[str, Mapping[str, Any]], tag_of: Any,
               closest: int, sel: Selection) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    if "obs_landscape" not in r.tables:
        return {"rows": 0, "rel_hours": 0, "merged_rows": 0, "groups": {}, "closest": []}, []
    all_rows = r.rows(f"SELECT {r.select('obs_landscape', _LANDSCAPE_COLS)} FROM obs_landscape "
                      "WHERE hour_ms >= ? AND hour_ms < ? ORDER BY relationship_id, hour_ms, rowid",
                      (lo - lo % HOUR_MS, hi))
    rows = [row for row in all_rows if sel.keep(str(row["relationship_id"]))]
    for rid_hour in {(str(row["relationship_id"]), int(row["hour_ms"])) for row in all_rows}:
        sel.tally("landscape", rid_hour[0])  # one tally per relationship-hour (restart rows merged)
    merged: dict[tuple[str, int], dict[str, Any]] = {}
    duplicates = 0
    for row in rows:
        key = (str(row["relationship_id"]), int(row["hour_ms"]))
        new = {c: row[c] for c in _LANDSCAPE_COLS}
        if key in merged:
            duplicates += 1
            _merge_hour(merged[key], new)
        else:
            merged[key] = new
    recs = []
    for (rid, hour), m in merged.items():
        at = attrs.get(rid, {})
        sides = [(m["min_gap_yes"], "yes"), (m["min_gap_no"], "no")]
        known = [(g, s) for g, s in sides if g is not None]
        gap_min, side = min(known) if known else (None, None)
        meds = [g for g in (m["med_gap_yes"], m["med_gap_no"]) if g is not None]
        recs.append({
            "relationship_id": rid, "hour_ms": hour, "stratum": str(at.get("stratum") or UNKNOWN),
            "k": at.get("k"), "k_bucket": k_bucket(at.get("k")), "liquidity_bucket": liquidity_bucket(
                at.get("event_liquidity")), "tag": tag_of(rid), "gap_min": gap_min, "side": side,
            "gap_med": min(meds) if meds else None, "min_gap_yes": m["min_gap_yes"], "min_gap_no": m["min_gap_no"],
            "evaluations": m["evaluations"], "book_updates": m["book_updates"],
            "opportunity_ms": m["opportunity_ms"], "best_profit": m["best_profit"],
            "n_gap": m["n_gap_no"] if side == "no" else m["n_gap_yes"] if side == "yes" else None,
        })
    groups: dict[str, list[dict[str, Any]]] = {}
    for dim, key, order in (("stratum", "stratum", _STRATUM_ORDER), ("k", "k_bucket", _K_ORDER),
                            ("liquidity", "liquidity_bucket", _LIQ_ORDER), ("tag", "tag", None)):
        by: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for x in recs:
            by[str(x[key])].append(x)
        out = [{"key": k, **_gap_group(v)} for k, v in by.items()]
        if order is not None:
            out.sort(key=lambda g, o=order: (o.get(g["key"], len(o)), g["key"]))
        else:
            out.sort(key=lambda g: (-g["rel_hours"], g["key"]))
        groups[dim] = out
    ranked = sorted((x for x in recs if x["gap_min"] is not None),
                    key=lambda x: (x["gap_min"], x["relationship_id"], x["hour_ms"]))
    yes = [x["min_gap_yes"] for x in recs if x["min_gap_yes"] is not None]
    no = [x["min_gap_no"] for x in recs if x["min_gap_no"] is not None]
    section = {
        "rows": len(rows), "merged_rows": duplicates, "rel_hours": len(recs),
        "relationships": len({x["relationship_id"] for x in recs}), "hours": len({x["hour_ms"] for x in recs}),
        "evaluations": sum(x["evaluations"] or 0 for x in recs),
        "overall": _gap_group(recs),
        "gap_no": {"rel_hours": len(no), "negative": sum(1 for g in no if g < 0), **_dist(no, (0.01, 0.1, 0.5))},
        "gap_yes": {"rel_hours": len(yes), "negative": sum(1 for g in yes if g < 0), **_dist(yes, (0.01, 0.1, 0.5))},
        "opportunity_hours": sum((x["opportunity_ms"] or 0) for x in recs) / HOUR_MS,
        "best_profit_max": max((x["best_profit"] for x in recs if x["best_profit"] is not None), default=None),
        "groups": groups,
        "closest": [{k: x[k] for k in ("relationship_id", "hour_ms", "stratum", "k", "tag", "side", "gap_min",
                                         "gap_med", "evaluations", "n_gap")} for x in ranked[:max(0, closest)]],
    }
    return section, recs


# ---------------------------------------------------------------------------------------- report


def _data_end(sessions: Sequence[Mapping[str, Any]]) -> int | None:
    return max((s["end_ms"] for s in sessions), default=None)


def build_report(source: str | Path | sqlite3.Connection, *, since_ms: int | None = None,
                 until_ms: int | None = None, catalog_path: str | Path | None = None, now_ms: int | None = None,
                 closest: int = 20, include_unverified: bool = False) -> dict[str, Any]:
    """The study report as a plain (JSON-ready) dict; see the module docstring. ``since_ms`` /
    ``until_ms`` bound the range ([since, until)); windows and positions are counted by opening
    time, sessions and gaps clipped to it.

    ``catalog_path`` is the catalog database: relationship statuses and event tags are read from
    it. Only relationships whose current status there is verified or active are counted;
    ``include_unverified`` adds proposed ones. The ``selection`` block (and the ``excluded`` entry
    of the windows, virtual_positions and landscape sections) says how many rows and
    relationships were left out, by status. Without a usable catalog nothing can be excluded: all
    relationships are counted and ``selection["mode"]`` is ``"unchecked"``. Raises
    :class:`StudyError`."""
    now = int(now_ms if now_ms is not None else datetime.now(UTC).timestamp() * 1000)
    with _reading(source) as r:
        sessions = _sessions(r)
        data_end = _data_end(sessions)
        lo = since_ms if since_ms is not None else (sessions[0]["started_ms"] if sessions else 0)
        q_hi = until_ms if until_ms is not None else _FAR
        if until_ms is not None:
            end = min(until_ms, data_end) if data_end is not None else until_ms
        else:
            end = data_end if data_end is not None else lo
        end = max(end, lo)
        coverage = _coverage(r, sessions, lo, end)
        sel = _selection(r, catalog_path, include_unverified)
        windows = _windows(r, lo, q_hi, sel)
        ladders = _ladders(r, lo, q_hi)
        attrs = _universe_attrs(r)
        tags, tag_note = catalog_first_tags(catalog_path, (a.get("event_id") for a in attrs.values()))
        window_tags = {str(w["relationship_id"]): w["tag"] for w in windows if w["tag"] != UNKNOWN}

        def tag_of(rid: str) -> str:
            eid = attrs.get(rid, {}).get("event_id")
            if eid is not None and str(eid) in tags:
                return tags[str(eid)]
            return window_tags.get(rid, UNKNOWN)

        landscape, recs = _landscape(r, lo, q_hi, attrs, tag_of, closest, sel)
        hours: dict[str, dict[str, int]] = {}
        for key in ("stratum", "k_bucket", "liquidity_bucket", "tag"):
            hours[key] = dict(Counter(str(x[key]) for x in recs))
        for w in windows:  # without traits: the relationship's catalog tag and universe liquidity
            if w["tag"] == UNKNOWN:
                w["tag"] = tag_of(str(w["relationship_id"]))
            if w["liquidity_bucket"] == UNKNOWN:
                w["liquidity_bucket"] = liquidity_bucket(attrs.get(str(w["relationship_id"]), {}).get("event_liquidity"))
        first_window = ({int(i): _i(wid) for i, wid in r.rows("SELECT id, window_id FROM obs_vpositions")}
                        if "obs_vpositions" in r.tables else {})
        window_section = _window_section(windows, ladders, coverage, hours, first_window)
        vps = _vp_section(r, lo, q_hi, end, sel)
        detail_block = _detail_span(r, coverage, lo, end)
    window_section["excluded"] = sel.section("windows")
    vps["excluded"] = sel.section("virtual_positions")
    landscape["excluded"] = sel.section("landscape")
    coverage.pop("_spans", None)
    coverage.pop("_lost", None)
    landscape["tag_source"] = tag_note or "catalog (first tag of the event, Gamma's order)"
    return {
        "db": r.path,
        "generated_ms": now,
        "range": {"since_ms": since_ms, "until_ms": until_ms, "start_ms": lo, "end_ms": end, "data_end_ms": data_end},
        "selection": sel.summary(),
        "coverage": coverage,
        "windows": window_section,
        "virtual_positions": vps,
        "landscape": landscape,
        "detail": detail_block,
    }


def _detail_span(r: _Reader, coverage: Mapping[str, Any], lo: int, end: int) -> dict[str, Any]:
    """Which part of the range the DETAIL tables (samples, ladders, marks, the hourly landscape,
    daily traits, telemetry) cover in this file: the UTC days rolled off to files (and not imported
    back) and the hours the size guard did not write them (``detail_dropped`` gaps). Windows,
    positions, gaps and coverage are complete either way."""
    out: dict[str, Any] = {"rolled_off_days": [], "files": [], "complete": True}
    if "obs_detail_days" in r.tables:
        from apab.observe.detail import span  # noqa: PLC0415

        sp = span(r.conn)
        days = [d for d in sp["rolled_off_days"] if lo <= parse_time(d) + DAY_MS and parse_time(d) < max(end, lo + 1)]
        out.update(rolled_off_days=days, files=sp["files"] if days else [], tables=sp["tables"])
    dropped = next((g for g in coverage.get("gaps") or [] if g["kind"] == "detail_dropped"), None)
    out["dropped_h"] = (dropped.get("hours", 0.0) + dropped.get("worker_hours", 0.0)) if dropped else 0.0
    out["complete"] = not out["rolled_off_days"] and not out["dropped_h"]
    return out


# ---------------------------------------------------------------------------------------- report text


def _num(x: Any, digits: int = 4) -> str:
    v = _f(x)
    return "-" if v is None else f"{v:.{digits}f}"


def _pct(x: Any, digits: int = 1) -> str:
    v = _f(x)
    return "-" if v is None else f"{v * 100:.{digits}f}%"


def _dur(ms: Any) -> str:
    v = _f(ms)
    if v is None:
        return "-"
    s = v / 1000
    if s < 60:
        return f"{s:.2f} s" if s < 10 else f"{s:.1f} s"
    if s < 3600:
        return f"{s / 60:.1f} min"
    if s < 86400:
        return f"{s / 3600:.1f} h"
    return f"{s / 86400:.1f} d"


def _cell(x: Any) -> str:
    return escape(str(x)) if x is not None else "-"


def _table(title: str, columns: Sequence[str], rows: Iterable[Sequence[Any]], *, right_from: int = 1) -> Table:
    t = Table(title=title, title_justify="left")
    for n, c in enumerate(columns):
        t.add_column(c, justify="right" if n >= right_from else "left", overflow="fold")
    for row in rows:
        t.add_row(*[_cell(v) if not isinstance(v, str) else escape(v) for v in row])
    return t


def _print_selection(sel: Mapping[str, Any] | None, out: Console) -> None:
    """The header lines saying what the numbers count (the verified-only rule) and what was left out."""
    if not sel:
        return
    if sel["mode"] == "unchecked":
        out.print(f"[bold red]WARNING: {escape(sel['rule'])}[/bold red]")
        out.print(f"  reason: {escape(str(sel['note']))}. Do not read these numbers as verified-only results.")
        return
    where = f" (status read from {escape(str(sel['catalog']))})" if sel.get("catalog") else ""
    if sel["include_unverified"]:
        out.print(f"[bold yellow]{escape(sel['rule'])}[/bold yellow]{where}")
    else:
        out.print(f"[bold]{escape(sel['rule'])}[/bold]{where}")
    parts = [f"{label} {_excluded_text(sel[key])}" for label, key in (
        ("windows", "windows"), ("virtual positions", "virtual_positions"), ("landscape relationship-hours",
                                                                            "landscape"),
        ("relationships", "relationships"))]
    out.print("  " + "; ".join(parts))


def _print_excluded(block: Mapping[str, Any] | None, out: Console, unit: str, mode: str) -> None:
    if block is None or mode == "unchecked":
        return
    out.print(f"{unit} excluded by current status: {_excluded_text(block)}" if block["excluded"]
              else f"{unit} excluded by current status: none")


def render_report(rep: Mapping[str, Any], out: Console) -> None:
    """The report as text (rich tables)."""
    rng, cov, win = rep["range"], rep["coverage"], rep["windows"]
    vps, land = rep["virtual_positions"], rep["landscape"]
    out.print(f"[bold]observation study[/bold]: {escape(str(rep['db']))}")
    bounds = " (--since/--until)" if rng["since_ms"] is not None or rng["until_ms"] is not None else ""
    out.print(f"range: {utc_text(rng['start_ms'])} .. {utc_text(rng['end_ms'])} UTC{bounds}; "
              f"report made {utc_text(rep['generated_ms'])} UTC")
    _print_selection(rep.get("selection"), out)
    if win["total"]:
        per_day = win["total"] * 24 / cov["clean_h"] if cov["clean_h"] > 0 else None
        out.print(f"[bold]{win['total']} opportunity windows[/bold] in {cov['clean_h']:.2f} clean hours "
                  f"({_num(per_day, 1)} per clean day)")
    else:
        out.print(f"[bold]0 opportunity windows[/bold] in {cov['clean_h']:.2f} clean hours: the near-miss picture "
                  "(landscape, last section) is the main result")

    out.rule("coverage")
    out.print(f"sessions: {cov['sessions']} ({', '.join(f'{k}={v}' for k, v in cov['end_reasons'].items()) or '-'})"
              f", {utc_text(cov['first_start_ms'])} .. {utc_text(cov['last_end_ms'])} UTC")
    if cov["open_sessions"]:
        out.print(f"  {cov['open_sessions']} session(s) without an end (running, or killed): counted up to their "
                  "last record")
    out.print(f"observed {cov['observed_h']:.2f} h; observation gaps {cov['gap_h']:.2f} h (overlaps counted once); "
              f"clean {cov['clean_h']:.2f} h ({_pct(cov['clean_share'])})")
    u = cov["universe"]
    if u:
        strata = ", ".join(f"{k} {v}" for k, v in (u.get("by_stratum") or {}).items())
        out.print(f"universe (latest session): {u.get('relationships', '-')} relationships, "
                  f"{u.get('markets', '-')} markets ({escape(strata) or '-'})")
    if cov["gaps"]:
        rows = []
        for g in cov["gaps"]:
            note = []
            if g["kind"] == "sleep":
                note.append(f"{g.get('suspends', 0)} suspends, {g.get('stalls', 0)} event-loop stalls")
            if g["kind"] == "feed_down" and g.get("max_share_down_p50") is not None:
                note.append(f"median share of connections down {_pct(g['max_share_down_p50'])}")
            if not g["observation"]:
                note.append("detail only (samples / ladders / marks not written): not subtracted"
                            if str(g["kind"]).startswith("detail") else "archive only: not subtracted")
            rows.append((g["kind"], g["gaps"], f"{g['hours']:.3f}", g["open_at_end"], "; ".join(note) or ""))
        out.print(_table("gaps by kind", ("kind", "gaps", "hours", "open at end", "note"), rows))
    else:
        out.print("gaps: none")
    for w in cov.get("workers") or []:  # worker processes: one line per session and worker
        out.print(f"session {w['session_id']} worker {w['worker']}: {w.get('processes')} process(es), "
                  f"{w.get('restarts')} restart(s), {_num(w.get('frames'), 0)} frames, "
                  f"{_num(w.get('evaluations'), 0)} evaluations, CPU {_num(w.get('cpu_s'), 0)} s, "
                  f"peak {_num(w.get('peak_rss_mb'), 0)} MB; observe.db {_num(w.get('transactions'), 0)} transactions, "
                  f"lock waits {_num(w.get('lock_wait_ms_total'), 0)} ms (max {_num(w.get('lock_wait_ms_max'), 1)}, "
                  f"{_num(w.get('lock_waits_over_100ms'), 0)} over 100 ms)")
    out.print(_table("per UTC day", ("day", "observed h", "clean h", "windows", "per clean 24 h"),
                     ((d["day"], f"{d['observed_h']:.2f}", f"{d['clean_h']:.2f}", d["windows"], _num(d["per_24h"], 1))
                      for d in win["per_day"])))

    det = rep.get("detail") or {}
    if det.get("rolled_off_days"):
        out.print(f"DETAIL ROLLED OFF: samples, ladders, marks, hourly landscape, daily traits and telemetry of "
                  f"{len(det['rolled_off_days'])} UTC day(s) ({det['rolled_off_days'][0]} .. {det['rolled_off_days'][-1]}) "
                  "are in files, not in this database: the ladder and landscape numbers below leave those days out. "
                  "Whole run: copy observe.db, `apab observe detail import --from <share> --into <copy>`, "
                  "`apab study report --db <copy>`.")
    if det.get("dropped_h"):
        out.print(f"DETAIL NOT WRITTEN for {det['dropped_h']:.2f} h (observe.db at observe.max_db_gb: "
                  "detail_dropped gaps)")
    mode = (rep.get("selection") or {}).get("mode", "unchecked")
    out.rule("opportunity windows")
    _print_excluded(win.get("excluded"), out, "windows", mode)
    if not win["total"]:
        out.print("no opportunity windows in this range.")
    else:
        out.print(f"{win['total']} windows ({win['still_open']} still open); close reasons: "
                  f"{escape(', '.join(f'{k}={v}' for k, v in win['close_reasons'].items()) or '-')}; "
                  f"{win['linked_to_earlier_position']} linked to an earlier virtual position (same basket)")
        out.print(f"open profit (probe budget) p10/p50/p90/max: {_num(win['open_profit']['p10'])} / "
                  f"{_num(win['open_profit']['p50'])} / {_num(win['open_profit']['p90'])} / "
                  f"{_num(win['open_profit']['max'])}; open ROI p50 {_pct(win['open_roi']['p50'], 2)}")
        titles = {"stratum": "by stratum", "k": "by k (markets per relationship)", "liquidity": "by event liquidity (USD)",
                  "fees": "by fees (bought legs)", "status": "by current status", "tag": "by first tag",
                  "days_to_resolution": "by days to resolution"}
        for dim, rows in win["breakdowns"].items():
            out.print(_table(titles[dim], ("group", "windows", "share", "rel-hours", "per 1k rel-h", "p50 open profit",
                                           "p50 ROI", "p50 duration", "strategy ok"),
                             ((g["key"], g["windows"], _pct(g["share"]), g["rel_hours"], _num(g["per_1k_rel_hours"], 2),
                               _num(g["median_open_profit"]), _pct(g["median_open_roi"], 2),
                               "-" if g["median_duration_s"] is None else f"{g['median_duration_s']:.2f} s",
                               _pct(g["strategy_ok_share"])) for g in rows[:20])))
        out.print(_table(f"at each ladder budget, at opening ({win['ladder_windows']} windows with a ladder)",
                         ("budget", "with a plan", "profit p10", "p50", "p90", "max", "ROI p10", "p50", "p90",
                          "best profit p50"),
                         ((f"{x['budget']:g}", f"{x['windows']} ({_pct(x['share'])})", _num(x["profit"]["p10"]),
                           _num(x["profit"]["p50"]), _num(x["profit"]["p90"]), _num(x["profit"]["max"]),
                           _pct(x["roi"]["p10"], 2), _pct(x["roi"]["p50"], 2), _pct(x["roi"]["p90"], 2),
                           _num(x["best_profit_p50"])) for x in win["ladder"])))
        out.print(_table("minimum capital (smallest budget with a plan at opening)", ("budget", "windows", "share"),
                         ((x["budget"], x["windows"], _pct(x["share"])) for x in win["min_capital"])))
        out.print(_table("durations", ("windows", "n", "p50", "p90", "max", *(f">= {t:g} s" for t in DURATION_SHARES_S)),
                         ((label, d["n"], _dur(None if d["p50_s"] is None else d["p50_s"] * 1000),
                           _dur(None if d["p90_s"] is None else d["p90_s"] * 1000),
                           _dur(None if d["max_s"] is None else d["max_s"] * 1000),
                           *(_pct(d["share_at_least"][f"{t:g}"]) for t in DURATION_SHARES_S))
                          for label, d in (("closed by the market (gone/excluded)", win["durations"]["market_closed"]),
                                           ("all closed", win["durations"]["all_closed"])))))
        s = win["strategy"]
        out.print(f"today's strategy would take {s['ok']} of {s['verdicts']} ({_pct(s['ok_share'])}); "
                  f"{s['no_gate_failed']} failed no gate")
        if s["gates"]:
            out.print(_table("blocking gates (a window can fail several)", ("gate", "windows", "share", "only gate"),
                             ((g["gate"], g["windows"], _pct(g["share"]), g["only_gate"]) for g in s["gates"])))
        if s["reasons"]:
            out.print(_table("strategy reasons (not taken)", ("reason", "windows"),
                             ((x["reason"], x["windows"]) for x in s["reasons"]), right_from=1))

    out.rule("virtual positions")
    _print_excluded(vps.get("excluded"), out, "positions", mode)
    if not vps["total"]:
        out.print("no virtual positions in this range.")
    else:
        out.print(f"{vps['total']} positions; {escape(', '.join(f'{k}={v}' for k, v in vps['close_reasons'].items()))}; "
                  f"resolved {vps['resolved']} (median {_dur(vps['median_resolution_ms'])} after opening; final / "
                  f"guaranteed payout p50 {_num(vps['final_over_guaranteed']['p50'], 3)}, min "
                  f"{_num(vps['final_over_guaranteed']['min'], 3)})")
        out.print(_table("milestones: share reaching it (reached / positions observed that long)",
                         ("milestone", *(f"within {label}" for label, _ in HORIZONS), "before resolution",
                          "median time"),
                         ((m["milestone"], *(f"{_pct(m['within'][label]['share'])} ({m['within'][label]['reached']}/"
                                             f"{m['within'][label]['eligible']})" for label, _ in HORIZONS),
                           f"{_pct(m['before_resolution']['share'])} ({m['before_resolution']['reached']}/"
                           f"{m['before_resolution']['eligible']})", _dur(m["median_ms"])) for m in vps["milestones"])))
        out.print(f"({escape(vps['note'])})")

    out.rule("landscape: near misses (negRisk partitions, top of book)")
    _print_excluded(land.get("excluded"), out, "relationship-hours", mode)
    if not land.get("rel_hours"):
        out.print("no landscape rows in this range.")
        return
    o = land["overall"]
    out.print(f"{land['rel_hours']} relationship-hours ({land['relationships']} relationships, {land['hours']} hours; "
              f"{land['merged_rows']} duplicate rows merged), {land['evaluations']} evaluations; tags: "
              f"{escape(land['tag_source'])}")
    out.print(f"hourly minimum gap (best of the YES / NO baskets; < 0 = a profitable top-of-book basket): "
              f"p1 {_num(o['p1'])}, p10 {_num(o['p10'])}, p50 {_num(o['p50'])}, min {_num(o['min'])}; "
              f"relationship-hours below 0: {o['negative']} of {o['with_gap']} ({_pct(o['share_negative'], 2)})")
    out.print(f"NO baskets: {land['gap_no']['rel_hours']} rel-hours, {land['gap_no']['negative']} below 0; "
              f"YES baskets (exactly-one partitions only): {land['gap_yes']['rel_hours']} rel-hours, "
              f"{land['gap_yes']['negative']} below 0; time with an open window {land['opportunity_hours']:.3f} "
              f"rel-hours; best profit {_num(land['best_profit_max'])}")
    titles = {"stratum": "by stratum", "k": "by k (markets per relationship)", "liquidity": "by event liquidity (USD)",
              "tag": "by first tag (top 20 by relationship-hours)"}
    for dim, rows in land["groups"].items():
        out.print(_table(f"hourly minimum gap {titles[dim]}", ("group", "rel-hours", "with a gap", "rels", "p1", "p10",
                                                                "p50", "median gap", "< 0", "with a window"),
                         ((g["key"], g["rel_hours"], g["with_gap"], g["relationships"], _num(g["p1"]), _num(g["p10"]),
                           _num(g["p50"]), _num(g["median_of_medians"]),
                           f"{g['negative']} ({_pct(g['share_negative'], 2)})", g["opportunity_hours"])
                          for g in rows[:20])))
    out.print(_table("closest relationship-hours", ("relationship", "hour (UTC)", "stratum", "k", "tag", "side",
                                                    "min gap", "median gap", "evaluations"),
                     ((x["relationship_id"], utc_text(x["hour_ms"]), x["stratum"], x["k"], x["tag"], x["side"],
                       _num(x["gap_min"]), _num(x["gap_med"]), x["evaluations"]) for x in land["closest"]),
                     right_from=6))


# ---------------------------------------------------------------------------------------- export

STATUS_TABLES = ("obs_windows", "obs_vpositions", "obs_landscape")  # exported with a ``status`` column
_STATUS_DOC = ("the relationship's CURRENT status in the catalog database (verified | active | proposed | rejected | "
               "suspended | retired | unknown = not in the catalog; unchecked = no catalog was available). The study "
               "counts verified and active only")


_TABLE_DOCS: dict[str, tuple[str, dict[str, str]]] = {
    "obs_meta": ("file metadata", {"key": "name (schema_version)", "value": "value"}),
    "obs_sessions": ("one row per `apab observe` run", {
        "id": "session id", "started_ms": "start", "ended_ms": "end (empty: still running, or killed)",
        "end_reason": "why it ended (stopped, duration, error, ...)", "apab_version": "APAB version",
        "settings": "JSON: the observe, strategy, polymarket and risk settings of the run; `evaluation`: the loop's"
                    " intervals that are not settings (debounce_s = open debounce, window_recheck_s, tick, reload,"
                    " resolution and status intervals, eval_min_interval_ms, tokens_per_socket, the relaxed"
                    " strategy); `code`: apab_version and git_commit (null: not a git checkout) - schema 9",
        "universe": "JSON: counts of the latest universe load (relationships, markets, by_stratum, skipped ...)",
        "counters": "JSON: the run's counters at its end (universe, observer, runtime, store)"}),
    "obs_universe": ("the observed relationships: one row per relationship per (re)load that changed the universe", {
        "session_id": "session", "relationship_id": "relationship", "kind": "relationship kind",
        "stratum": "top (most liquid negRisk events) | sample (pseudo-random others) | ai (LLM-found)",
        "k": "member markets", "event_id": "event (negRisk partitions)", "event_liquidity": "event liquidity, USD",
        "event_volume": "event volume, USD", "loaded_ms": "load time"}),
    "obs_windows": ("opportunity windows: one per stretch of time a relationship had a profitable basket", {
        "id": "window id", "session_id": "session", "relationship_id": "relationship", "kind": "relationship kind",
        "stratum": "universe stratum", "k": "member markets", "opened_ms": "first evaluation with a basket",
        "last_seen_ms": "last evaluation with a basket", "closed_ms": "close time (empty: still open)",
        "close_reason": "gone | stale | excluded | unloaded | stopped | restart",
        "observations": "evaluations with a basket", "basket_sig": "bought token ids, sorted, joined by commas",
        "basket_changes": "times the bought token set changed", "settlement": "settlement of the basket",
        "deadline_ms": "resolution deadline (latest member end date; empty: unknown)",
        "open_cost": "basket cost at opening (probe budget)", "open_payout": "guaranteed payout at opening",
        "open_profit": "guaranteed profit at opening", "open_roi": "profit / cost at opening",
        "open_edge": "profit per 1 USD of payout at opening", "open_profit_at_limits": "profit with every leg at its limit price",
        "open_book_age_ms": "oldest book silence among the bought legs at opening",
        "peak_profit": "best profit seen", "peak_roi": "ROI at the best profit", "peak_ms": "time of the best profit",
        "gate_failures": "JSON list: today's strategy gates the opening plan fails",
        "strategy_ok": "1 if today's bot (risk.max_cost_per_trade_usd) would take it", "strategy_reason": "why not",
        "fee_checked": "1 if every basket market had a CLOB market-info record", "fee_info_age_s": "age of the oldest",
        "vp_id": "virtual position (opened by this window or an earlier one with the same basket)",
        "traits": "JSON: events (liquidity, volume, tags), members and bought legs (columnar), days to resolution",
        "end_unseen": "1: the close followed a suspension with outcome gone (books back, no plan): the end happened"
                      " unseen between last_seen_ms and end_bound_ms; 0: seen; empty: before schema 9 or still open",
        "end_bound_ms": "when the books came back after the last suspension (outcome gone or replaced); empty: no"
                        " suspension at the close, or the books did not come back (outcome lost: censored)",
        "last_clear_ms": "last evaluation with usable books and no opportunity before the opening (the onset lies"
                         " between it and opened_ms; kept across outages; empty: none in that process)",
        "delay_ladders": "JSON {delay ms: ladder list as in obs_ladders} at the 100 / 1000 / 10000 ms re-evaluations"
                         " that still found a plan (the delays column says when each was evaluated)",
        "status": _STATUS_DOC}),
    "obs_window_suspensions": ("every suspension of a window (its basket's books unusable), schema 9", {
        "id": "suspension id", "window_id": "window", "session_id": "session",
        "start_ms": "the window's last usable sighting before the books became unusable",
        "detected_ms": "the evaluation that found them unusable", "reason": "stale | feed_down | lag",
        "end_ms": "books usable again (empty: they did not come back before the close)",
        "outcome": "resumed (books back, same basket in time: the window goes on) | gone (books back, no plan: the"
                   " window ended unseen inside the suspension) | replaced (books back with a plan this window could not"
                   " go on with - another basket, or past the resume limit: it closed, a new one opened at end_ms) |"
                   " lost (books not seen back within observe.window_resume_s, or"
                   " sleep / shed / stop / restart / excluded market meanwhile: censored) | open (still suspended)"}),
    "obs_rel_truth": ("ground truth: what the resolutions of its markets say about each relationship ever observed", {
        "state": "consistent_so_far | held | violated | ambiguous",
        "outcomes": "JSON {condition id: {alias, yes, no, learned_ms, closed_ms (Gamma closedTime), uma_end_ms"
                    " (Gamma umaEndDate, schema 9)}}",
        "exchange_ms": "latest Gamma closedTime among the resolved members",
        "resolution_ms": "latest Gamma umaEndDate among the resolved members (empty: not given) - schema 9",
        "first_seen_ms": "first universe load",
        "first_covered_ms": "first start of a coverage interval (every member book usable), over all sessions;"
                            " empty: never covered, or before schema 9"}),
    "obs_rel_daily": ("one row per tracked relationship and UTC day: traits at that moment", {
        "markets": "JSON per member: condition_id, volume / volume_24h / liquidity (the market's own, Gamma at the"
                   " last catalog sync; empty: unknown, always before schema 9), event_liquidity, event_volume,"
                   " bid / ask / spread (YES top of book), end_ms, yes_book / no_book {bid, ask, bid_size_2c,"
                   " ask_size_2c (shares within 2 cents of the best price), bid_usd_2c, ask_usd_2c, usable}"}),
    "obs_samples": ("the probe-budget plan of a window when it changes (at most one per second) and at close", {
        "window_id": "window", "ts_ms": "time", "cost": "cost", "payout": "guaranteed payout", "profit": "profit",
        "roi": "profit / cost", "book_age_ms": "oldest book silence among the bought legs"}),
    "obs_ladders": ("size ladders: the plan at every observe.ladder_usd budget (a window's ladder at time t is its "
                    "last row at or before t)", {
        "window_id": "window", "ts_ms": "time",
        "ladder": "JSON list [{budget, cost, payout, profit, roi, legs}]; null values: no plan at that budget"}),
    "obs_vpositions": ("virtual positions: the basket of a new window bought with no money, valued at the bids "
                       "until it resolves", {
        "id": "position id", "session_id": "session that opened it", "relationship_id": "relationship",
        "basket_sig": "bought token ids", "opened_ms": "opening", "window_id": "window that opened it",
        "holdings": "JSON {token_id: shares}", "entry_cost": "plan cost", "entry_cost_at_limits": "cost at limit prices",
        "guaranteed_payout": "worst-case payout", "deadline_ms": "resolution deadline",
        "max_exit_value": "best exit value (selling everything at the bids, after fees)",
        "max_exit_ms": "time of the best exit value",
        "ms_to_breakeven": "ms from opening to exit value >= entry cost",
        "ms_to_25": "ms to entry + 25% of the guaranteed gain", "ms_to_50": "ms to entry + 50%",
        "ms_to_75": "ms to entry + 75%", "ms_to_90": "ms to entry + 90%", "ms_to_full": "ms to the guaranteed payout",
        "closed_ms": "close time", "close_reason": "resolved | unloaded | max_age",
        "final_payout": "payout at resolution", "resolved_ms": "when the runtime learned the resolution",
        "legs": "JSON per token: market, outcome, fee schedule, end date", "status": _STATUS_DOC}),
    "obs_vp_marks": ("exit values of the virtual positions over time", {
        "vp_id": "position", "ts_ms": "valuation time", "exit_value": "proceeds of selling everything now",
        "sellable_fraction": "share of the shares the bids could absorb"}),
    "obs_landscape": ("hourly per-relationship statistics (two rows can exist for one relationship-hour after a "
                      "restart within the hour: merge them)", {
        "id": "row id", "relationship_id": "relationship", "hour_ms": "UTC hour start", "evaluations": "evaluations",
        "book_updates": "book updates of its markets", "opportunity_ms": "time with an open window in the hour",
        "best_profit": "best probe profit in the hour",
        "min_gap_yes": "min of sum(YES ask + fee) - 1 (exactly-one partitions; < 0 = profitable top of book)",
        "med_gap_yes": "median of it", "min_gap_no": "min of the NO basket cost - its guaranteed payout per set",
        "med_gap_no": "median of it", "n_gap_yes": "values behind the YES min/median",
        "n_gap_no": "values behind the NO min/median", "status": _STATUS_DOC}),
    "obs_gaps": ("times the observation was degraded", {
        "id": "gap id", "session_id": "session",
        "kind": "feed_down | stale | lag | sleep | overload | startup | archive_* (startup: from the session start until"
                " the books are in; its slow minutes are not overloads)",
        "start_ms": "start", "end_ms": "end (empty: open when the run stopped)",
        "detail": "JSON (connections / assets down, lag values, wall_s and monotonic_s of a sleep ...)",
        "worker": "the worker process the gap concerns (observe.workers >= 2: only its relationships; their coverage"
                  " says how); empty: one process, or the whole observation (coordinator: sleep, startup)"}),
    "obs_assignment": ("which worker process followed which relationship when (observe.workers >= 2)", {
        "id": "row id", "session_id": "session", "relationship_id": "relationship", "worker": "worker 0 .. K-1",
        "component": "its connected component of the token graph (smallest token)",
        "stratum": "its stratum in the coordinator's universe", "load": "load estimate of the component",
        "since_ms": "from", "until_ms": "to (empty: in force)", "reason": "start | new | moved",
        "end_reason": "left (out of the universe) | moved (components joined) | session_end"}),
    "obs_eval_timing": ("the time resolution of the observation, per minute: a window shorter than the interval"
                        " between two evaluations of its relationship (plus the 50 ms debounce) can be missed", {
        "session_id": "session", "minute_ms": "UTC minute", "evaluations": "evaluations in the minute",
        "first_evaluations": "of relationships not evaluated before in the session (no interval)",
        "deferred": "evaluations postponed by observe.eval_min_interval_ms (run when the interval passed)",
        "skips": "evaluations skipped because their result was known: only changes below the top of the"
                 " book since the last one (observe.eval_on_top_change_only; not in evaluations; NULL: before"
                 " schema 10)",
        "marks": "book changes of the relationships' tokens folded into them (since the last evaluation or skip)",
        "merged_p50": "book changes per evaluation, median (1: every change evaluated on its own)",
        "merged_p95": "95th percentile", "merged_max": "maximum",
        "interval_p50_ms": "time since the previous evaluation (or skip) of the same relationship, median",
        "interval_p95_ms": "95th percentile", "interval_max_ms": "maximum",
        "eval_min_interval_ms": "the setting in force (0: coalescing per evaluation pass only)"}),
    "market_info": ("cached CLOB market records (fees, tick size, ...)", {
        "condition_id": "market", "fetched_ms": "fetch time",
        "payload": "JSON of the parsed record (empty: the CLOB has none)", "error": "fetch error"}),
}


def export_tables(source: str | Path | sqlite3.Connection, out_dir: str | Path, *,
                  catalog_path: str | Path | None = None) -> list[dict[str, Any]]:
    """Write one CSV per table of the observation database (header = column names; empty
    cell = NULL; JSON columns as text) and a README.txt describing the columns, into
    ``out_dir`` (created; files of the same name are replaced). Returns [{table, rows, file,
    columns}].

    Every row is exported (nothing is filtered). The window, virtual-position and landscape
    tables get one extra last column, ``status``: the relationship's current status in the
    catalog database ``catalog_path`` (read-only), ``unknown`` when the catalog does not have it,
    ``unchecked`` when no catalog could be read. Filter on it to reproduce the study's counts
    (``verified`` and ``active``). The replay does not read these files."""
    out = Path(out_dir).expanduser()
    out.mkdir(parents=True, exist_ok=True)
    written: list[dict[str, Any]] = []
    with _reading(source) as r:
        tables = [t for t in TABLES if t in r.tables]
        tables += sorted(t for t in r.tables if t not in TABLES and not t.startswith("sqlite_"))
        sel = _selection(r, catalog_path, False)
        for table in tables:
            cols = r.columns(table)
            with_status = table in STATUS_TABLES and "relationship_id" in cols and "status" not in cols
            rid_at = cols.index("relationship_id") if with_status else -1
            path = out / f"{table}.csv"
            n = 0
            with path.open("w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow([*cols, "status"] if with_status else cols)
                cur = r.conn.execute(f'SELECT * FROM "{table}"')
                while batch := cur.fetchmany(5000):
                    if with_status:
                        writer.writerows((*row, sel.status(str(row[rid_at]))) for row in batch)
                    else:
                        writer.writerows(tuple(row) for row in batch)
                    n += len(batch)
            if with_status:
                cols = [*cols, "status"]
            info = {str(c[1]): str(c[2] or "") for c in r.conn.execute(f'PRAGMA table_info("{table}")')}
            if with_status:
                info["status"] = "TEXT"
            written.append({"table": table, "rows": n, "file": str(path), "columns": cols, "types": info})
        source_name = r.path or "observe.db"
        catalog_note = (f"relationship statuses read from {sel.catalog}" if sel.statuses is not None
                        else f"no relationship statuses: {sel.note}")
        rolled = _rolled_off_note(r)
    (out / "README.txt").write_text(_readme(source_name, written, catalog_note, rolled), encoding="utf-8")
    for w in written:
        w.pop("types", None)
    return written


def _rolled_off_note(r: _Reader) -> list[str]:
    """For the export's README: which UTC days' rows are in detail files, not in this database."""
    if "obs_detail_days" not in r.tables:
        return []
    from apab.observe.detail import span  # noqa: PLC0415

    sp = span(r.conn)
    parts = [(sp["rolled_off_days"], "the detail tables (" + ", ".join(sp["tables"]) + ")"),
             (sp["intervals"]["days"], "the closed coverage intervals (obs_coverage; their daily summary is "
                                       "obs_coverage_days.csv)"),
             (sp["intervals"]["universe_days"], "the superseded universe rows (obs_universe)")]
    lines = [f"  {what}: {len(days)} UTC day(s), {days[0]} .. {days[-1]}" for days, what in parts if days]
    if not lines:
        return []
    return ["NOT IN THESE FILES - rolled off to detail files (obs_detail_days.csv lists them; `apab observe detail",
            "import --from <share> --into <copy>` puts them back into a copy, then export the copy):", *lines, ""]


def _readme(source: str, written: Sequence[Mapping[str, Any]], catalog_note: str = "",
            rolled: Sequence[str] = ()) -> str:
    lines = [
        "APAB observation study - CSV export of observe.db",
        f"source: {source}",
        f"exported: {utc_text(datetime.now(UTC).timestamp() * 1000, seconds=True)} UTC",
        "",
        "One CSV per table, first line = column names. All times are epoch milliseconds (UTC); an empty cell is",
        "NULL; JSON columns are JSON text. Money is USDC. Generated by `apab study export`.",
        "",
        "Every row of this database is exported. The `status` column (obs_windows, obs_vpositions, obs_landscape) is",
        "the relationship's current status in the catalog; `apab study report` counts verified and active only"
        + (f" ({catalog_note})." if catalog_note else "."),
        "",
        *rolled,
    ]
    for w in written:
        about, docs = _TABLE_DOCS.get(w["table"], ("", {}))
        lines.append(f"{w['table']}.csv - {w['rows']} rows" + (f": {about}" if about else ""))
        width = max((len(c) for c in w["columns"]), default=0)
        for c in w["columns"]:
            kind = w["types"].get(c, "")
            lines.append(f"  {c.ljust(width)}  {kind.ljust(7)}  {docs.get(c, '')}".rstrip())
        lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------------------- replay


@dataclass(frozen=True)
class ReplayParams:
    """``apab study replay`` options: capital and per-trade cap in USDC, reaction delay in ms,
    and ``exit_at`` (share of the locked profit at which a position is sold early; None = hold
    to resolution). ``exit_at`` must be a recorded milestone: 0 (break-even), 0.25, 0.5, 0.75,
    0.9 or 1."""

    capital: float = 100.0
    per_trade: float = 25.0
    delay_ms: int = 500
    exit_at: float | None = None

    def check(self) -> None:
        if not (self.capital > 0 and math.isfinite(self.capital)):
            raise ValueError("--capital must be > 0")
        if not (self.per_trade > 0 and math.isfinite(self.per_trade)):
            raise ValueError("--per-trade must be > 0")
        if self.delay_ms < 0:
            raise ValueError("--delay-ms must be >= 0")
        if self.exit_at is not None and self.exit_at not in EXIT_COLUMNS:
            raise ValueError("--exit-at must be one of " + ", ".join(f"{x:g}" for x in sorted(EXIT_COLUMNS))
                             + " (the recorded milestones: break-even, 25/50/75/90 % of the profit, full)")


@dataclass
class _RWin:
    id: int
    rid: str
    group: tuple[str, str]  # (stratum, k bucket)
    opened_ms: int
    close_ms: float  # inf: still open at the end of the data
    deadline_ms: int | None
    vp_id: int | None
    ladder_ts: list[int] = field(default_factory=list)
    ladders: list[tuple[tuple[float, float, float], ...]] = field(default_factory=list)

    def plans_at(self, t: int) -> tuple[tuple[float, float, float], ...]:
        """(budget, cost, payout) of every budget with a plan in the last ladder recorded at or
        before ``t`` (budget ascending)."""
        n = bisect_right(self.ladder_ts, t) - 1
        return self.ladders[n] if n >= 0 else ()


@dataclass
class _RVP:
    id: int
    opened_ms: int
    window_id: int | None
    payout: float | None
    ms_to: dict[str, int | None]
    resolved_ms: int | None
    final_payout: float | None
    closed_ms: int | None
    group: tuple[str, str]


class _ReplayData:
    """The windows of the range with their ladders, and every virtual position opened before its
    end (the positions' history feeds "fastest"), as recorded before the end ``hi``: a later
    close, milestone or resolution has not happened yet."""

    def __init__(self, r: _Reader, lo: int, hi: int, sel: Selection | None = None):
        self.r = r
        self.sel = sel if sel is not None else Selection(None)
        self.windows: list[_RWin] = []
        self.vps: dict[int, _RVP] = {}
        if "obs_windows" not in r.tables:
            return
        cols = ("id", "relationship_id", "stratum", "k", "opened_ms", "closed_ms", "deadline_ms", "vp_id")
        by_id: dict[int, _RWin] = {}
        for row in r.rows(f"SELECT {r.select('obs_windows', cols)} FROM obs_windows WHERE opened_ms >= ? AND "
                          "opened_ms < ? ORDER BY opened_ms, id", (lo, hi)):
            self.sel.tally("windows", str(row["relationship_id"]))
            if not self.sel.keep(str(row["relationship_id"])):
                continue
            closed = _i(row["closed_ms"])
            if closed is not None and closed >= hi:
                closed = None
            w = _RWin(id=int(row["id"]), rid=str(row["relationship_id"]),
                      group=(str(row["stratum"] or UNKNOWN), k_bucket(row["k"])), opened_ms=int(row["opened_ms"]),
                      close_ms=float(closed) if closed is not None else math.inf, deadline_ms=_i(row["deadline_ms"]),
                      vp_id=_i(row["vp_id"]))
            self.windows.append(w)
            by_id[w.id] = w
        if "obs_ladders" in r.tables:
            cur = r.conn.execute(
                "SELECT l.window_id, l.ts_ms, l.ladder FROM obs_ladders l JOIN obs_windows w ON w.id = l.window_id "
                "WHERE w.opened_ms >= ? AND w.opened_ms < ? AND l.ts_ms < ? ORDER BY l.window_id, l.ts_ms",
                (lo, hi, hi))
            for wid, ts, text in cur:
                w = by_id.get(int(wid))
                if w is None:
                    continue
                plans = tuple((b, c, p) for b, c, p, _g, _roi in _ladder_entries(text)
                              if c is not None and p is not None)
                w.ladder_ts.append(int(ts))
                w.ladders.append(plans)
        if "obs_vpositions" in r.tables:
            ms_cols = [c for c, _ in VP_MILESTONES]
            vcols = r.select("obs_vpositions", ("id", "relationship_id", "opened_ms", "window_id",
                                                 "guaranteed_payout", *ms_cols, "resolved_ms", "final_payout",
                                                 "closed_ms"), "v")
            for row in r.rows(f"SELECT {vcols}, w.stratum AS w_stratum, w.k AS w_k FROM obs_vpositions v "
                              "LEFT JOIN obs_windows w ON w.id = v.window_id WHERE v.opened_ms < ? "
                              "ORDER BY v.opened_ms, v.id", (hi,)):
                if not self.sel.keep(str(row["relationship_id"])):
                    continue
                opened = int(row["opened_ms"])
                ms_to = {c: ms if (ms := _i(row[c])) is not None and opened + ms < hi else None for c in ms_cols}
                resolved, closed = _i(row["resolved_ms"]), _i(row["closed_ms"])
                if resolved is not None and resolved >= hi:
                    resolved = None
                vp = _RVP(id=int(row["id"]), opened_ms=opened, window_id=_i(row["window_id"]),
                          payout=_f(row["guaranteed_payout"]), ms_to=ms_to, resolved_ms=resolved,
                          final_payout=_f(row["final_payout"]) if resolved is not None else None,
                          closed_ms=closed if closed is not None and closed < hi else None,
                          group=(str(row["w_stratum"] or UNKNOWN), k_bucket(row["w_k"])))
                self.vps[vp.id] = vp
        self.history: dict[tuple[str, str] | None, tuple[list[int], list[_RVP]]] = {}
        groups: dict[tuple[str, str] | None, list[_RVP]] = defaultdict(list)
        for vp in sorted(self.vps.values(), key=lambda v: (v.opened_ms, v.id)):
            groups[vp.group].append(vp)
            groups[None].append(vp)
        for key, vps in groups.items():
            self.history[key] = ([v.opened_ms for v in vps], vps)
        self._marks: dict[tuple[int, int, int, float], int | None] = {}

    def first_mark(self, vp_id: int, start: int, stop: int, value: float) -> int | None:
        """The first exit-value mark of a position at or after ``start``, before ``stop``, worth
        at least ``value``."""
        key = (vp_id, start, stop, round(value, 9))
        if key not in self._marks:
            row = None
            if "obs_vp_marks" in self.r.tables:
                row = self.r.conn.execute(
                    "SELECT MIN(ts_ms) FROM obs_vp_marks WHERE vp_id = ? AND ts_ms >= ? AND ts_ms < ? AND exit_value >= ?",
                    (vp_id, start, stop, value - _EPS)).fetchone()
            self._marks[key] = _i(row[0]) if row is not None else None
        return self._marks[key]


def _km_median(samples: list[tuple[int, int]]) -> int | None:
    """Kaplan-Meier median of (time, censored) samples (censored = 1): the first time the
    estimated survival falls to 0.5 or below; None if it never does."""
    samples.sort()
    at_risk = len(samples)
    survival = 1.0
    n = 0
    while n < len(samples):
        t = samples[n][0]
        events = censored = 0
        while n < len(samples) and samples[n][0] == t:
            if samples[n][1]:
                censored += 1
            else:
                events += 1
            n += 1
        if events:
            survival *= 1.0 - events / at_risk
            if survival <= 0.5 + _EPS:
                return t
        at_risk -= events + censored
    return None


class _Sim:
    """One rule's portfolio simulation (see :func:`replay`)."""

    def __init__(self, data: _ReplayData, params: ReplayParams, rule: str, lo: int, hi: int, keep_log: bool):
        self.d, self.p, self.rule, self.lo, self.hi = data, params, rule, lo, hi
        self.free = float(params.capital)
        self.deployed = 0.0
        self.busy: set[str] = set()
        self.heap: list[tuple[int, int, int, str, Any]] = []
        self.seq = 0
        self.area = 0.0
        self.last_t = lo
        self.n: Counter[str] = Counter()
        self.realized = 0.0
        self.trades: list[dict[str, Any]] = []
        self.log: list[dict[str, Any]] | None = [] if keep_log else None
        self._km: dict[tuple[Any, int], int | None] = {}
        self._slots: dict[int, list[_RWin]] = defaultdict(list)
        self._decided: set[int] = set()

    # -------------------------------------------------------------- events
    def _push(self, t: int, prio: int, kind: str, data: Any) -> None:
        heapq.heappush(self.heap, (t, prio, self.seq, kind, data))
        self.seq += 1

    def _advance(self, t: int) -> None:
        t = min(t, self.hi)
        if t > self.last_t:
            self.area += self.deployed * (t - self.last_t)
            self.last_t = t

    def _note(self, t: int, w: _RWin, action: str, **extra: Any) -> None:
        self.n[action] += 1
        if self.log is not None:
            self.log.append({"t": t, "window_id": w.id, "relationship_id": w.rid, "action": action, **extra})

    def run(self) -> dict[str, Any]:
        for w in self.d.windows:  # opening order
            self._slots[w.opened_ms // SLOT_MS].append(w)
            self._push(w.opened_ms + self.p.delay_ms, 2, "decide", w)
        while self.heap:  # at one time: capital returns, then fills, then decisions
            t, _prio, _seq, kind, data = heapq.heappop(self.heap)
            self._advance(t)
            if kind == "return":
                self._return(t, data)
            elif kind == "fill":
                self._fill(t, data)
            elif data.id not in self._decided:
                batch = [w for w in self._slots[data.opened_ms // SLOT_MS]
                         if w.id not in self._decided and w.opened_ms <= t]
                self._decided.update(w.id for w in batch)
                self._rank(t, batch)
        self._advance(self.hi)
        return self._summary()

    # -------------------------------------------------------------- decisions
    @staticmethod
    def _choose(plans: Sequence[tuple[float, float, float]], cap: float) -> tuple[float, float, float] | None:
        best = None
        for plan in plans:
            if plan[0] <= cap + _EPS:
                best = plan
        return best

    def _key(self, w: _RWin, plan: tuple[float, float, float] | None, t: int) -> float:
        if self.rule == "first":
            return 0.0
        if self.rule == "fastest":
            return self._expected_return_ms(w, t)
        if plan is None:
            return math.inf
        _budget, cost, payout = plan
        profit = payout - cost
        if self.rule == "profit":
            return -profit
        roi = profit / cost if cost > 0 else 0.0
        if self.rule == "roi":
            return -roi
        if w.deadline_ms is None:  # annualized: unknown deadline last
            return math.inf
        return -(roi * 365.0 / max((w.deadline_ms - t) / DAY_MS, 1.0))

    def _expected_return_ms(self, w: _RWin, t: int) -> float:
        own = float(w.deadline_ms - t) if w.deadline_ms is not None else math.inf
        if self.p.exit_at is None:
            return own
        med = self._km_at(w.group, t)
        if med is None:
            med = self._km_at(None, t)
        return min(float(med), own) if med is not None else own

    def _km_at(self, group: tuple[str, str] | None, t: int) -> int | None:
        """Median time from opening until the capital came back (milestone ``exit_at`` or
        resolution) of the positions of ``group`` (None: all) opened before ``t``, from what was
        recorded up to ``t`` (positions still waiting are censored at ``t``)."""
        key = (group, t)
        if key in self._km:
            return self._km[key]
        opened, vps = self.d.history.get(group, ([], []))
        column = EXIT_COLUMNS[self.p.exit_at] if self.p.exit_at is not None else ""
        samples: list[tuple[int, int]] = []
        for vp in vps[:bisect_left(opened, t)]:
            event: int | None = None
            ms = vp.ms_to.get(column)
            if ms is not None and vp.opened_ms + ms <= t:
                event = ms
            if vp.resolved_ms is not None and vp.resolved_ms <= t:
                resolved = vp.resolved_ms - vp.opened_ms
                event = resolved if event is None else min(event, resolved)
            if event is not None:
                samples.append((max(0, event), 0))
            else:
                stop = vp.closed_ms if vp.closed_ms is not None and vp.closed_ms <= t else t
                samples.append((max(0, stop - vp.opened_ms), 1))
        self._km[key] = result = _km_median(samples)
        return result

    def _rank(self, t: int, ws: list[_RWin]) -> None:
        """Decide, at ``t``, the windows of one opening second that are known by then (the rule
        orders them); each ordered one fills at its own opened + delay (>= t)."""
        if t >= self.hi:  # the data ends before the decision
            for w in ws:
                self._note(t, w, "beyond_end")
            return
        cap = min(self.p.per_trade, self.free)
        order = []
        for w in ws:
            plans = w.plans_at(t)
            key = 0.0
            if len(ws) > 1:  # a lone window needs no ranking (and "fastest" no history)
                key = self._key(w, self._choose(plans, cap) or (plans[0] if plans else None), t)
            order.append((key, w.opened_ms, w.id, w, plans))
        order.sort(key=lambda x: (x[0], x[1], x[2]))
        for _key, _opened, _id, w, plans in order:
            fill_at = max(w.opened_ms + self.p.delay_ms, t)
            if fill_at >= self.hi:
                self._note(t, w, "beyond_end")
                continue
            if w.rid in self.busy:
                self._note(t, w, "missed_busy")
                continue
            if not plans:
                self._note(t, w, "no_plan")
                continue
            smallest = plans[0][0]
            if self.p.per_trade + _EPS < smallest:
                self._note(t, w, "missed_size", min_budget=smallest)
                continue
            if self.free + _EPS < smallest:
                self._note(t, w, "missed_capital", min_budget=smallest, free=round(self.free, 6))
                continue
            plan = self._choose(plans, min(self.p.per_trade, self.free))
            assert plan is not None  # smallest <= min(per_trade, free)
            budget, cost, payout = plan
            self.free -= cost
            self.deployed += cost
            self.busy.add(w.rid)
            self._note(t, w, "ordered", budget=budget, cost=cost, payout=payout, fill_ms=fill_at)
            self._push(fill_at, 1, "fill", (w, budget, cost, payout, t))

    def _fill(self, t: int, data: tuple[_RWin, float, float, float, int]) -> None:
        w, budget, cost, payout, decided = data
        if not (w.opened_ms <= t < w.close_ms):  # the window closed before the order could fill
            self.free += cost
            self.deployed -= cost
            self.busy.discard(w.rid)
            self._note(t, w, "missed_delay")
            return
        trade: dict[str, Any] = {"window_id": w.id, "relationship_id": w.rid, "decided_ms": decided, "filled_ms": t,
                                 "budget": budget, "cost": cost, "payout": payout, "profit": payout - cost,
                                 "vp_id": w.vp_id, "how": "locked", "returned_ms": None, "realized": None}
        self.trades.append(trade)
        self._note(t, w, "filled", budget=budget, cost=cost)
        vp = self.d.vps.get(w.vp_id) if w.vp_id is not None else None
        exit_at = self.p.exit_at
        if vp is not None and exit_at is not None:
            when = self._milestone(w, vp, t, cost, payout, exit_at)
            if when is not None:
                realized = exit_at * (payout - cost)
                trade.update(how="exit", returned_ms=when, realized=realized)
                self._push(when, 0, "return", (trade, cost + realized))
                return
        if vp is not None and vp.resolved_ms is not None and vp.resolved_ms < self.hi:
            ratio = vp.final_payout / vp.payout if vp.final_payout is not None and vp.payout else 1.0
            value = payout * ratio
            when = max(vp.resolved_ms, t)
            trade.update(how="resolved", returned_ms=when, realized=value - cost)
            self._push(when, 0, "return", (trade, value))
            return
        trade["no_vp"] = vp is None

    def _milestone(self, w: _RWin, vp: _RVP, start: int, cost: float, payout: float, share: float) -> int | None:
        """When the trade's value first reaches cost + share * (payout - cost), before the end of
        the data and before the resolution: the position's own milestone if this window opened
        it (and it came at or after the fill), else the first mark of the position scaled to the
        trade."""
        stop = self.hi if vp.resolved_ms is None else min(self.hi, vp.resolved_ms)
        if vp.window_id == w.id:
            ms = vp.ms_to.get(EXIT_COLUMNS[share])
            if ms is None:
                return None
            when = vp.opened_ms + ms
            if when >= stop:
                return None
            if when >= start:
                return when
        if not vp.payout or payout <= 0:
            return None
        target = (cost + share * (payout - cost)) * vp.payout / payout
        return self.d.first_mark(vp.id, start, stop, target)

    def _return(self, t: int, data: tuple[dict[str, Any], float]) -> None:
        trade, value = data
        self.free += value
        self.deployed -= trade["cost"]
        self.busy.discard(trade["relationship_id"])
        self.realized += trade["realized"]
        self.n["exits_early" if trade["how"] == "exit" else "resolved"] += 1
        if self.log is not None:
            self.log.append({"t": t, "window_id": trade["window_id"], "relationship_id": trade["relationship_id"],
                             "action": trade["how"], "value": value})

    def _summary(self) -> dict[str, Any]:
        locked = [x for x in self.trades if x["how"] == "locked"]
        held = [(x["returned_ms"] - x["filled_ms"]) / HOUR_MS for x in self.trades if x["returned_ms"] is not None]
        span = self.hi - self.lo
        cap = float(self.p.capital)
        out = {
            "rule": self.rule,
            "windows": len(self.d.windows),
            "trades": len(self.trades),
            "exits_early": self.n["exits_early"],
            "resolved": self.n["resolved"],
            "still_locked": len(locked),
            "still_locked_no_vp": sum(1 for x in locked if x.get("no_vp")),
            "realized_pnl": self.realized,
            "locked_pnl": sum(x["profit"] for x in locked),
            "locked_capital": sum(x["cost"] for x in locked),
            "end_capital": cap + self.realized,
            "return_on_capital": self.realized / cap,
            "capital_utilization": self.area / (cap * span) if span > 0 else None,
            "mean_hold_h": sum(held) / len(held) if held else None,
            "missed_capital": self.n["missed_capital"],
            "missed_size": self.n["missed_size"],
            "missed_delay": self.n["missed_delay"],
            "missed_busy": self.n["missed_busy"],
            "no_plan": self.n["no_plan"],
            "beyond_end": self.n["beyond_end"],
            "trade_list": self.trades,
        }
        if self.log is not None:
            out["log"] = self.log
        return out


def replay(source: str | Path | sqlite3.Connection, params: ReplayParams, *, rules: Sequence[str] = RULES,
           since_ms: int | None = None, until_ms: int | None = None, keep_log: bool = False,
           catalog_path: str | Path | None = None, include_unverified: bool = False) -> dict[str, Any]:
    """Portfolio simulation over the recorded windows, in time order, once per rule.

    Which windows: the same rule as :func:`build_report` - only windows (and virtual positions,
    which feed "fastest") of relationships verified or active NOW in the catalog database
    ``catalog_path``; ``include_unverified`` adds proposed ones; without a usable catalog nothing
    is excluded and ``selection["mode"]`` is ``"unchecked"``. The result's ``selection`` block
    counts what was left out, by status (a replay of windows nobody verified would say nothing
    about what the bot could trade).

    No look-ahead: every decision uses only rows recorded up to its time.

    * Decision: a window is decided at D = opened + delay, together with the other undecided
      windows that opened in the same second and are known by then (opened at or before D; with
      a delay of at least 1 s that is the whole second). The rule orders them, and each in turn
      is ordered if its relationship has no simulated position (or order) yet, the last ladder
      recorded at or before D has a plan, the smallest budget with a plan is <= ``per_trade`` and
      <= the free capital; it takes the plan of the largest budget <= min(per_trade, free
      capital) (its recorded cost / payout / profit) and reserves its cost.
    * Fill: at its own opened + delay the window must still be open (not closed at or before
      then); else the capital comes back at once ("missed for delay").
    * Capital comes back with ``exit_at`` X: when the trade first reaches cost + X * profit - the
      milestone of the virtual position this window opened (if at or after F), else the first
      exit-value mark of the window's position after F, scaled to the trade - with the profit
      X * locked profit; otherwise (or if X is never reached) at the position's resolution
      (resolved_ms), the payout scaled by its final / guaranteed payout; otherwise never: still
      locked at the end (reported separately with its locked profit and capital).
    * Rules order the windows decided together: first (arrival), profit, roi (of the plan the
      window would take), annualized (roi * 365 / max(days to its deadline, 1); unknown deadline
      last), fastest (shortest expected time until its capital comes back: with ``exit_at``, the
      Kaplan-Meier median time to that milestone or to resolution of the positions of the same
      stratum and k bucket opened before D (all positions when that group has none), at most the
      window's own time to its deadline; without ``exit_at``, the time to its deadline).

    Returns ``{"params", "start_ms", "end_ms", "windows", "rules": {rule: summary}}``; a summary
    has trades, exits_early, resolved, still_locked, realized_pnl, locked_pnl, locked_capital,
    end_capital, return_on_capital, capital_utilization (time-weighted share of the capital
    reserved or invested), mean_hold_h, missed_capital, missed_size (per_trade below the
    smallest budget with a plan), missed_delay, missed_busy (relationship already held),
    no_plan, beyond_end (decided or filled after the end of the data) and trade_list (+ log
    with ``keep_log``). Raises ValueError for bad parameters, :class:`StudyError`."""
    params.check()
    unknown = [r for r in rules if r not in RULES]
    if unknown or not rules:
        raise ValueError(f"unknown rule(s) {', '.join(unknown) or '(none)'}: choose from {', '.join(RULES)} or all")
    with _reading(source) as r:
        sessions = _sessions(r)
        data_end = _data_end(sessions)
        if data_end is None and "obs_windows" in r.tables:
            row = r.rows("SELECT MAX(MAX(last_seen_ms, COALESCE(closed_ms, last_seen_ms))) FROM obs_windows")
            data_end = _i(row[0][0]) if row else None
        lo = since_ms if since_ms is not None else (sessions[0]["started_ms"] if sessions else 0)
        hi = data_end if data_end is not None else lo
        if until_ms is not None:
            hi = min(hi, until_ms) if data_end is not None else until_ms
        hi = max(hi, lo)
        sel = _selection(r, catalog_path, include_unverified)
        data = _ReplayData(r, lo, hi, sel)
        results = {rule: _Sim(data, params, rule, lo, hi, keep_log).run() for rule in rules}
    return {
        "params": {"capital": params.capital, "per_trade": params.per_trade, "delay_ms": params.delay_ms,
                   "exit_at": params.exit_at, "slot_ms": SLOT_MS},
        "start_ms": lo, "end_ms": hi, "windows": len(data.windows),
        "selection": {k: v for k, v in sel.summary().items() if k not in ("virtual_positions", "landscape")},
        "rules": results,
    }


_REPLAY_ROWS: tuple[tuple[str, str, str], ...] = (
    ("trades", "trades", "int"), ("exits_early", "sold early (--exit-at)", "int"), ("resolved", "resolved", "int"),
    ("still_locked", "still locked at the end", "int"), ("realized_pnl", "realized P&L", "usd"),
    ("locked_pnl", "locked P&L (still locked)", "usd"), ("locked_capital", "capital still locked", "usd"),
    ("end_capital", "capital + realized P&L", "usd"), ("return_on_capital", "realized return on capital", "pct"),
    ("capital_utilization", "capital utilization", "pct"), ("mean_hold_h", "mean hold (h, returned trades)", "num"),
    ("missed_capital", "missed for capital", "int"), ("missed_delay", "missed for delay (closed before fill)", "int"),
    ("missed_size", "missed: per-trade < minimum capital", "int"),
    ("missed_busy", "skipped: relationship already held", "int"), ("no_plan", "no ladder plan", "int"),
    ("beyond_end", "after the end of the data", "int"),
)


def render_replay(res: Mapping[str, Any], out: Console) -> None:
    p = res["params"]
    exit_text = "hold to resolution" if p["exit_at"] is None else f"sell at {p['exit_at']:g} of the locked profit"
    out.print(f"[bold]replay[/bold]: capital {p['capital']:g}, per trade {p['per_trade']:g}, delay {p['delay_ms']} ms, "
              f"{exit_text}; {res['windows']} windows, {utc_text(res['start_ms'])} .. {utc_text(res['end_ms'])} UTC")
    sel = res.get("selection")
    if sel and sel["mode"] == "unchecked":
        _print_selection(sel, out)
    elif sel:
        where = f" (status read from {escape(str(sel['catalog']))})" if sel.get("catalog") else ""
        out.print(f"{escape(sel['rule'])}{where}; windows {_excluded_text(sel['windows'])}")
    rules = list(res["rules"])
    t = Table(title="replay by rule", title_justify="left")
    t.add_column("")
    for rule in rules:
        t.add_column(rule, justify="right")
    for key, label, kind in _REPLAY_ROWS:
        cells = []
        for rule in rules:
            v = res["rules"][rule].get(key)
            if kind == "int":
                cells.append("-" if v is None else str(int(v)))
            elif kind == "usd":
                cells.append("-" if v is None else f"{v:+.4f}" if key.endswith("pnl") else f"{v:.4f}")
            elif kind == "pct":
                cells.append(_pct(v, 2))
            else:
                cells.append(_num(v, 2))
        t.add_row(label, *cells)
    out.print(t)
    out.print("(each window is decided at opened + delay with only the data recorded by then, ranked by the rule "
              "against the other windows of its opening second known by then, and fills then if it is still open; "
              "realized P&L counts early exits at the --exit-at share of the locked profit and resolutions at the "
              "recorded final payout; still locked = no exit or resolution inside the range)", markup=False)
