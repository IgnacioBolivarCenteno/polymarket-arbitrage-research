"""``apab study economics``: what the recorded windows are worth to a trader (read-only).

The question for a period (``--since`` / ``--until``): how many windows opened, how many
on relationships judged valid, what their profit, gap and return were, how fast the money can be
pocketed (sold when the gap narrows, or held to the resolution date), what a capital K earns per
month under caps per relationship and per event, which band of returns holds the valid money, and
how the judge's verdicts compare with how the markets resolved. Eight parts (docs/study_economics.md
has every rule in plain words):

1. counts (windows, relationships, opportunities) by verdict class and UTC day;
2. the sums of ``study judge``'s four profit measures by class, and two figures that do not count a
   standing gap many times: each relationship once at its best, each opportunity once;
3. distributions (quantiles and a fixed histogram) per window and per relationship, the ladder
   budgets, and the capacity: the largest ladder budget whose return stays at or above a floor;
4. time: window durations (Kaplan-Meier), time to pocket from the virtual positions, days to the
   resolution date, the two side by side as return per day of capital locked, and the settle delay
   (resolution seen minus deadline);
5. bands of the opening return, and the in-band valid windows by time to their deadline;
6. the judge against ``obs_rel_truth`` and the realised result of the recorded baskets;
7. a capital model (exit rules ``hold`` and ``narrow:x``, a held trade's capital back when its payout
   arrives; caps per relationship and per event; judge-error sensitivity under two loss models; the
   relationships each headline rests on);
8. parts 1, 2 and 7's saturation profit by provenance group;
9. the plain valid class by kind and shape of the relationship (``kind|shape``: same event, across
   events, negRisk partition x ladder, pair, other): counts, sums, durations, in-band windows and
   the saturation profit, and the judge's rejects by the same groups.

``only`` (``--only GROUP[,GROUP...]``) restricts parts 3, 4, 5, 7 and 8 to the relationships of
those groups; parts 1, 2, 6 and 9 stay whole.

Verdict classes are those of ``study judge`` (:mod:`apab.observe.judge_study`: catalog verdicts,
``--verdicts-from`` files, ``--doubtful-roi``). Every database is opened ``mode=ro`` and read in
short statements; the windows are streamed in opening order, only compact per-window numbers
(float32 arrays) and per-relationship aggregates are kept, and the per-window records kept whole
are the capital model's candidates and the windows of resolved relationships. Nothing is written.
"""

from __future__ import annotations

import heapq
import json
import math
import random
import sqlite3
import sys
from array import array
from bisect import bisect_left, bisect_right
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import zstandard

from apab.observe import judge_study as js
from apab.observe.judge_study import (
    ALL_CLASSES,
    CASE_CLASSES,
    CLASSES,
    DAY_MS,
    DOUBTFUL_ROI,
    Verdict,
    apply_file_verdicts,
    day_text,
    read_file_verdicts,
    read_largest,
    read_verdicts,
    with_doubt,
)
from apab.observe.verify_requests import UID_KEY
from apab.observe.verify_study import _readonly, provenance_of_stratum

CHUNK = 2000  # windows per statement (each statement is its own short read transaction)
_IN = 500  # ids per IN (...) list
QUANTILES: tuple[float, ...] = (0.01, 0.05, 0.10, 0.25, 0.5, 0.75, 0.90, 0.95, 0.99, 1.0)
Q_NAMES = ("p1", "p5", "p10", "p25", "p50", "p75", "p90", "p95", "p99", "max")
# opening-return bands (part 5) and the histogram of every return / gap
BAND_EDGES: tuple[float, ...] = (0.0025, 0.005, 0.01, 0.02, 0.05, 0.10, 0.20, 0.50)
BAND_NAMES = ("<0.25%", "0.25-0.5%", "0.5-1%", "1-2%", "2-5%", "5-10%", "10-20%", "20-50%", ">50%")
USD_EDGES: tuple[float, ...] = (0.0, 0.1, 1.0, 10.0, 100.0, 1000.0)
USD_NAMES = ("<0", "0-0.1", "0.1-1", "1-10", "10-100", "100-1000", ">=1000")
DAYS_EDGES: tuple[float, ...] = (1.0, 7.0, 30.0, 90.0, 365.0)
DAYS_NAMES = ("<1 d", "1-7 d", "7-30 d", "30-90 d", "90-365 d", ">=365 d")
SEC_EDGES: tuple[float, ...] = (1.0, 10.0, 60.0, 600.0, 3600.0, 86400.0, 7 * 86400.0)
SEC_NAMES = ("<1 s", "1-10 s", "10-60 s", "1-10 min", "10-60 min", "1-24 h", "1-7 d", ">=7 d")

DEFAULT_ROI_FLOORS: tuple[float, ...] = (0.0025, 0.005, 0.01, 0.02)
DEFAULT_POCKET_SHARES: tuple[float, ...] = (0.0, 0.25, 0.5, 0.75, 1.0)
DEFAULT_BAND = (0.005, 0.10)
DEFAULT_CAPITALS: tuple[float, ...] = (1000.0, 5000.0, 20000.0, 100000.0, math.inf)
DEFAULT_CAPS: tuple[float, ...] = (0.005, 0.01, 0.02, 0.05, 0.10)
DEFAULT_CAP_PER_REL = 0.02
DEFAULT_ERROR_RATES: tuple[float, ...] = (0.0, 0.0025, 0.005, 0.01, 0.02)
DEFAULT_EXITS: tuple[str, ...] = ("hold", "narrow:0.5")
DEFAULT_MAX_DAYS_SWEEP: tuple[float | None, ...] = (1.0, 3.0, 7.0, 30.0, 90.0, None)
DEFAULT_ENTRY_DELAY_S = 5.0
DEFAULT_FIRST_DELAY_S = 300.0
HOUR_MS = 3_600_000
# the settle delay D (a held trade's payout arrives at the resolution seen, else at max(deadline, entry)
# + D): measured from the data by default; this when nothing can be measured and no option is given
DEFAULT_SETTLE_MS = 2 * HOUR_MS
MIN_SETTLE_MS = 60_000  # a measured or given D is never below this: a held trade never releases at its entry
# time from a window's opening (part 5b) or a relationship's first window (part 4e) to the deadline
TTD_NAMES = ("past the deadline", "under 1 h", "1-24 h", "1-7 d", "7-30 d", "over 30 d", "no date")
_TTD_EDGES = (0, HOUR_MS, 24 * HOUR_MS, 7 * DAY_MS, 30 * DAY_MS)
RELEASE_KINDS = ("resolution_seen", "deadline_plus_settle", "past_deadline_unresolved", "no_resolution_date")
MONTH_DAYS = 30.0
TOP_RELS = 10
# part 9 and --only: a relationship's group is kind|shape (kind from obs_windows.kind, other kinds
# are "unknown"; shape from the panel stratum as study judge, "partition" for a negRisk partition)
KINDS = ("cross_event", "intra_event", "negrisk_partition", "unknown")
SHAPES = ("ladder", "pair", "other", "partition", "unknown")
OPEN_AT_S = (5, 60, 600)  # part 9: share of windows still open this many seconds after opening
FEW = 5  # fewer values: a distribution says "too few" beside its numbers
# virtual.MILESTONES: (column, share of the guaranteed gain), repeated (that module pulls in the arb code)
MILESTONES: dict[float, str] = {0.0: "ms_to_breakeven", 0.25: "ms_to_25", 0.5: "ms_to_50", 0.75: "ms_to_75",
                                0.9: "ms_to_90", 1.0: "ms_to_full"}
EVENT_CLOSES = frozenset({"gone"})  # estimate.EVENT_CLOSES: the opportunity went away, seen
_EPS = 1e-9
_W_COLS = ("id", "relationship_id", "kind", "opened_ms", "last_seen_ms", "closed_ms", "close_reason", "end_unseen",
           "basket_sig", "deadline_ms", "open_cost", "open_payout", "open_profit", "open_roi", "open_edge",
           "peak_profit", "peak_roi", "tw_profit", "profit_usd_s", "vp_id", "delay_ladders", "delays")
_VP_COLS = ("id", "relationship_id", "opened_ms", "window_id", "entry_cost", "guaranteed_payout", "deadline_ms",
            *MILESTONES.values(), "closed_ms", "close_reason", "final_payout", "resolved_ms", "awaiting_ms")
LIMITS = (
    "depth is known by the ladder budgets only (10 to 5000 USDC): a capacity lies between the budget named and "
    "the next one; per-level sizes are not recorded",
    "the bid side (time to pocket, narrow:x exits) comes from the virtual positions at their own budget "
    "(observe.vp_budget_usd), scaled to the trade's size; a window without a virtual position is held until its "
    "payout",
    "a held trade's payout arrives at the resolution seen by the recorder (up to its check interval late), else "
    "at the deadline + D, a measured median: a single market can take much longer; the deadline is the latest "
    "member end date, the --max-days filter and part 4c still use it",
    "no competition: every recorded basket is assumed to fill at the recorded ladder price, nobody else takes "
    "the same liquidity, and the bid side is still there when sold",
    "the period read is scaled linearly to 30 days (one week does not show the month's variation)",
    "fees as modelled by the recorder (taker fees per leg); no gas, no redemption or transfer costs",
    "per month at a finite K is the ACCRUED profit (a hold gain spread evenly from entry to its payout, "
    "only the part inside the period), at K = inf the BOOKED one (each gain whole at entry); a held position is "
    "assumed to pay its guaranteed payout (the judge-error rows show what wrong verdicts would cost)",
)


# ------------------------------------------------------------------------------- parsing
def parse_floats(text: str | None, default: Sequence[float], name: str, *, allow_inf: bool = False,
                 lo: float = 0.0) -> list[float]:
    """``"0.1,0.2"`` -> sorted unique numbers >= ``lo`` (``inf`` only with ``allow_inf``)."""
    if text is None or not str(text).strip():
        return list(default)
    out: set[float] = set()
    for part in str(text).split(","):
        if not part.strip():
            continue
        v = float(part)
        if math.isnan(v) or v < lo or (math.isinf(v) and not allow_inf):
            raise ValueError(f"{name}: {part.strip()!r} is not a number >= {lo:g}")
        out.add(v)
    if not out:
        raise ValueError(f"{name}: no value given")
    return sorted(out)


def parse_band(text: str | None) -> tuple[float, float]:
    """``--band LO:HI`` (opening returns, ``LO <= open_roi < HI``)."""
    if text is None or not str(text).strip():
        return DEFAULT_BAND
    parts = str(text).split(":")
    if len(parts) != 2:
        raise ValueError(f"--band must be LO:HI, not {text!r}")
    lo, hi = float(parts[0] or 0.0), float(parts[1]) if parts[1].strip() else math.inf
    if math.isnan(lo) or math.isnan(hi) or lo < 0 or hi <= lo:
        raise ValueError(f"--band must be 0 <= LO < HI, not {text!r}")
    return lo, hi


def parse_exits(text: str | None) -> list[tuple[str, float | None]]:
    """``hold,narrow:0.5`` -> [("hold", None), ("narrow", 0.5)]."""
    if text is None or not str(text).strip():
        text = ",".join(DEFAULT_EXITS)
    out: list[tuple[str, float | None]] = []
    for part in str(text).split(","):
        p = part.strip().lower()
        if not p:
            continue
        if p == "hold":
            rule: tuple[str, float | None] = ("hold", None)
        elif p.startswith("narrow:"):
            x = float(p.split(":", 1)[1])
            if not (0.0 <= x <= 1.0):
                raise ValueError(f"narrow:x needs 0 <= x <= 1, not {part.strip()!r}")
            rule = ("narrow", x)
        else:
            raise ValueError(f"an exit rule is hold or narrow:x, not {part.strip()!r}")
        if rule not in out:
            out.append(rule)
    if not out:
        raise ValueError("no exit rule given")
    return out


class UnknownGroup(ValueError):
    """An ``--only`` name that is not a group (or kind) of the period."""


def parse_only(text: str | None) -> tuple[str, ...] | None:
    """``--only cross_event,intra_event:pair`` -> ("cross_event", "intra_event|pair"); None: no
    restriction. A name is a kind or kind|shape (kind:shape for the shell)."""
    if text is None or not str(text).strip():
        return None
    out: list[str] = []
    for part in str(text).split(","):
        p = part.strip().lower().replace(":", "|")
        if not p:
            continue
        bits = p.split("|")
        if len(bits) > 2 or bits[0] not in KINDS or (len(bits) == 2 and bits[1] not in SHAPES):
            raise UnknownGroup(f"--only: {part.strip()!r} is not a group; a group is KIND or KIND:SHAPE, kinds "
                               f"{', '.join(KINDS)}, shapes {', '.join(SHAPES)}")
        if p not in out:
            out.append(p)
    if not out:
        raise UnknownGroup("--only: no group given")
    return tuple(out)


def group_key(g: str) -> tuple[int, int]:
    """Sort order of kind|shape groups (the order of KINDS, then SHAPES)."""
    k, _, sh = g.partition("|")
    return (KINDS.index(k) if k in KINDS else len(KINDS), SHAPES.index(sh) if sh in SHAPES else len(SHAPES))


def exit_name(rule: tuple[str, float | None]) -> str:
    return "hold" if rule[0] == "hold" else f"narrow:{rule[1]:g}"


# ------------------------------------------------------------------------------- small statistics
def quantiles(values: Sequence[float]) -> dict[str, float | None]:
    """Nearest-rank quantiles (the smallest value with at least q of the values at or below it)."""
    if not values:
        return dict.fromkeys(Q_NAMES)
    v = sorted(values)
    n = len(v)
    return {name: round(float(v[min(n - 1, max(0, int(math.ceil(q * n - 1e-9)) - 1))]), 6)
            for name, q in zip(Q_NAMES, QUANTILES, strict=True)}


def bucket_of(x: float, edges: Sequence[float]) -> int:
    """Index of the bucket ``[edges[i-1], edges[i])`` holding x (0: below the first edge)."""
    return bisect_right(edges, x)


def histogram(values: Iterable[float], edges: Sequence[float], names: Sequence[str]) -> dict[str, int]:
    out = dict.fromkeys(names, 0)
    for x in values:  # at float32's 7 significant digits: 0.02 stored is 0.0199999995, still in "2-5%"
        out[names[bucket_of(float(f"{x:.7g}"), edges)]] += 1
    return out


def km_quantiles(samples: Sequence[tuple[float, bool]], qs: Sequence[float] = (0.25, 0.5, 0.75, 0.9)
                 ) -> dict[str, float | None]:
    """Kaplan-Meier quantiles of (time, censored) samples: the first time the estimated share
    still going falls to 1 - q or below; None when it never does (too many censored)."""
    s = sorted(samples)
    out: dict[str, float | None] = {f"p{round(q * 100)}": None for q in qs}
    at_risk, surv, i = len(s), 1.0, 0
    while i < len(s):
        t = s[i][0]
        ev = cens = 0
        while i < len(s) and s[i][0] == t:
            if s[i][1]:
                cens += 1
            else:
                ev += 1
            i += 1
        if ev:
            surv *= 1.0 - ev / at_risk
            for q in qs:
                key = f"p{round(q * 100)}"
                if out[key] is None and surv <= 1.0 - q + 1e-12:
                    out[key] = round(float(t), 3)
        at_risk -= ev + cens
    return out


def km_split(events: Sequence[float], censored: Sequence[float], qs: Sequence[float] = (0.25, 0.5, 0.75, 0.9)
             ) -> dict[str, float | None]:
    """:func:`km_quantiles` from the sorted event times and the sorted censoring times (no tuple
    per window: memory is short on the observation machine)."""
    out: dict[str, float | None] = {f"p{round(q * 100)}": None for q in qs}
    at_risk, surv, i, j = len(events) + len(censored), 1.0, 0, 0
    while i < len(events):
        t = events[i]
        while j < len(censored) and censored[j] < t:
            j += 1
            at_risk -= 1
        ev = 0
        while i < len(events) and events[i] == t:
            ev += 1
            i += 1
        surv *= 1.0 - ev / at_risk
        for q in qs:
            key = f"p{round(q * 100)}"
            if out[key] is None and surv <= 1.0 - q + 1e-12:
                out[key] = round(float(t), 3)
        at_risk -= ev
    return out


def _wmedian_arrays(values: Sequence[float], weights: Sequence[float]) -> float | None:
    """:func:`_wmedian` over two parallel arrays (one list of indices, no pairs)."""
    order = sorted((i for i in range(len(values)) if weights[i] > 0), key=values.__getitem__)
    total = sum(weights[i] for i in order)
    if total <= 0:
        return None
    acc = 0.0
    for i in order:
        acc += weights[i]
        if acc >= total / 2 - 1e-12:
            return round(float(values[i]), 3)
    return round(float(values[order[-1]]), 3)


def _binom_cdf(k: int, n: int, p: float) -> float:
    if p <= 0.0:
        return 1.0
    if p >= 1.0:
        return 1.0 if k >= n else 0.0
    lp, lq = math.log(p), math.log1p(-p)
    total = 0.0
    for i in range(k + 1):
        total += math.exp(math.lgamma(n + 1) - math.lgamma(i + 1) - math.lgamma(n - i + 1) + i * lp + (n - i) * lq)
    return min(1.0, total)


def binomial_upper(k: int, n: int, conf: float = 0.95) -> float | None:
    """One-sided Clopper-Pearson upper bound: the largest rate p with P(X <= k | n, p) >= 1 - conf
    (k = 0: 1 - (1 - conf) ** (1 / n))."""
    if n <= 0:
        return None
    if k >= n:
        return 1.0
    lo, hi = k / n, 1.0
    for _ in range(80):
        mid = (lo + hi) / 2
        if _binom_cdf(k, n, mid) > 1.0 - conf:
            lo = mid
        else:
            hi = mid
    return round(hi, 6)


def _r(x: float | None, d: int = 4) -> float | None:
    return None if x is None or not math.isfinite(x) else round(x, d)


def _share(part: float, whole: float) -> float | None:
    return round(part / whole, 4) if whole > 0 else None


# ------------------------------------------------------------------------------- ladders
Plan = tuple[float, float, float]  # (budget, cost, payout)


def ladder_plans(text: Any) -> tuple[Plan, ...]:
    """The plans of one ``obs_ladders.ladder`` (budget ascending; budgets without a plan left out)."""
    try:
        entries = json.loads(text) if isinstance(text, str | bytes) else text
    except ValueError:
        return ()
    out = []
    for e in entries or ():
        if not isinstance(e, dict):
            continue
        b, c, p = js._f(e.get("budget")), js._f(e.get("cost")), js._f(e.get("payout"))
        if b is not None and c is not None and p is not None and c > 0:
            out.append((b, c, p))
    return tuple(sorted(out))


def delay_points(opened: int, delay_ladders: Any, delays: Any) -> list[tuple[int, tuple[Plan, ...]]]:
    """(time, plans) of the window's delay re-evaluations (``delay_ladders``, kept for the whole
    run): the time of each is ``delays[d][0]`` after the opening when recorded, else d."""
    try:
        dl = json.loads(delay_ladders) if isinstance(delay_ladders, str) else delay_ladders
        dd = json.loads(delays) if isinstance(delays, str) else delays
    except ValueError:
        return []
    if not isinstance(dl, dict):
        return []
    dd = dd if isinstance(dd, dict) else {}
    out = []
    for d, entries in dl.items():
        try:
            after = int(float(d))
        except ValueError:
            continue
        at = dd.get(str(d))
        if isinstance(at, list) and at and isinstance(at[0], int | float):
            after = int(at[0])
        plans = ladder_plans(entries)
        if plans:
            out.append((opened + after, plans))
    return sorted(out)


def pack(plans: Sequence[Plan]) -> array:
    """Plans as a flat float array (budget, cost, payout, ...): a candidate keeps ~200 bytes, not ~1 kB."""
    return array("d", [x for pl in plans for x in pl])


def unpack(a: Sequence[float]) -> list[Plan]:
    return [(a[i], a[i + 1], a[i + 2]) for i in range(0, len(a), 3)]


def _last_at(points: Sequence[tuple[int, Any]], t: int) -> tuple[int, Any] | None:
    best = None
    for p in points:
        if p[0] <= t:
            best = p
    return best


def capacity(plans: Sequence[Plan], floor: float, budgets: Sequence[float]) -> tuple[float, float, float | None]:
    """(budget, cost, next budget) of the largest ladder budget whose plan returns at least
    ``floor`` after fees; (0, 0, smallest budget) when none does; next is None above the top
    budget (open-ended)."""
    best: Plan | None = None
    for b, c, p in plans:
        if (p - c) / c >= floor - _EPS:
            best = (b, c, p)
    if best is None:
        return 0.0, 0.0, (budgets[0] if budgets else None)
    nxt = next((x for x in budgets if x > best[0] + _EPS), None)
    return best[0], best[1], nxt


# ------------------------------------------------------------------------------- reading
def _settings(conn: sqlite3.Connection) -> dict[str, Any]:
    row = conn.execute("SELECT settings FROM obs_sessions ORDER BY id DESC LIMIT 1").fetchone() \
        if js._columns(conn, "obs_sessions") else None
    try:
        s = json.loads(row[0]) if row and row[0] else {}
    except ValueError:
        s = {}
    obs = s.get("observe") if isinstance(s, dict) else None
    obs = obs if isinstance(obs, dict) else {}
    ladder = obs.get("ladder_usd")
    budgets = sorted({float(b) for b in ladder}) if isinstance(ladder, list) and ladder else \
        [10.0, 25.0, 50.0, 100.0, 250.0, 1000.0, 5000.0]
    return {"probe_budget_usd": js._f(obs.get("probe_budget_usd")) or 1000.0,
            "vp_budget_usd": js._f(obs.get("vp_budget_usd")) or 100.0, "ladder_usd": budgets,
            "from_session": bool(obs)}


def _windows(conn: sqlite3.Connection, since_ms: int | None, until_ms: int | None) -> Iterator[sqlite3.Row]:
    """The windows opened in the period, in (opened_ms, id) order, :data:`CHUNK` per statement
    (keyset on the opened_ms index; no long read transaction)."""
    have = js._columns(conn, "obs_windows")
    if not have:
        return
    sel = ", ".join(f'"{c}"' if c in have else f"NULL AS {c}" for c in _W_COLS)
    cond, params = "", []
    if since_ms is not None:
        cond += " AND opened_ms >= ?"
        params.append(int(since_ms))
    if until_ms is not None:
        cond += " AND opened_ms < ?"
        params.append(int(until_ms))
    last = (-(1 << 62), -(1 << 62))
    while True:
        rows = conn.execute(f"SELECT {sel} FROM obs_windows WHERE (opened_ms, id) > (?, ?){cond} "  # noqa: S608
                            f"ORDER BY opened_ms, id LIMIT {CHUNK}", (*last, *params)).fetchall()
        if not rows:
            return
        yield rows  # type: ignore[misc]
        last = (rows[-1]["opened_ms"], rows[-1]["id"])


def _first_ladders(conn: sqlite3.Connection, wids: Sequence[int]) -> dict[int, tuple[Plan, ...]]:
    """Each window's FIRST ``obs_ladders`` row (its opening ladder), where observe.db still has it."""
    out: dict[int, tuple[Plan, ...]] = {}
    if not js._columns(conn, "obs_ladders"):
        return out
    for i in range(0, len(wids), _IN):
        part = list(wids[i:i + _IN])
        marks = ",".join("?" * len(part))
        for r in conn.execute(f"SELECT window_id, MIN(ts_ms), ladder FROM obs_ladders WHERE window_id IN ({marks}) "  # noqa: S608
                              "GROUP BY window_id", part):
            out[int(r[0])] = ladder_plans(r[2])
    return out


def _gone_days(ledger: Sequence[Mapping[str, Any]]) -> dict[str, set[str]]:
    """UTC day -> detail file names whose rows left observe.db (delete began, not imported)."""
    gone: dict[str, set[str]] = {}
    for e in ledger:
        if e.get("deleted_rows") is not None and e.get("imported_ms") is None:
            gone.setdefault(day_text(int(e["day_ms"])), set()).add(Path(str(e["file"])).name)
    return gone


@dataclass
class FileDetail:
    """What the detail files gave: per window its last ladder at or before a wanted time, per
    virtual position its marks (time and exit value, ts ascending)."""
    ladders: dict[int, tuple[int, tuple[Plan, ...]]] = field(default_factory=dict)
    marks: dict[int, tuple[array, array]] = field(default_factory=dict)
    days: dict[str, str] = field(default_factory=dict)  # day -> file | partial | missing
    files_read: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def read_detail_files(dirs: Sequence[str | Path], days: Mapping[str, set[str]], want_ladder: Mapping[int, int],
                      want_marks: set[int]) -> FileDetail:
    """Stream the detail files of the rolled-off ``days`` (from ``dirs``): ``obs_ladders`` rows of
    the windows in ``want_ladder`` (window id -> time: the last row at or before it is kept) and the
    ``obs_vp_marks`` of the positions in ``want_marks``. A day without a file is reported."""
    fd = FileDetail()
    if not days or (not want_ladder and not want_marks):
        return fd
    tables = {"obs_ladders", "obs_vp_marks"}
    found: dict[str, set[str]] = {}
    raw_marks: dict[int, list[tuple[int, float]]] = {}
    for path in js.find_detail_files(dirs):
        day = js._file_day(path)
        if day not in days or path.name in found.get(day, set()):
            continue
        try:
            table: str | None = None
            cols: dict[str, int] = {}
            done: set[str] = set()
            for raw in js._detail_lines(path):
                if raw[:1] == b"[":
                    if table not in tables:
                        continue
                    row = json.loads(raw)
                    if table == "obs_ladders":
                        wid = row[cols["window_id"]]
                        t = want_ladder.get(wid)
                        ts = row[cols["ts_ms"]]
                        if t is not None and ts is not None and ts <= t:
                            old = fd.ladders.get(wid)
                            if old is None or ts >= old[0]:
                                fd.ladders[int(wid)] = (int(ts), ladder_plans(row[cols["ladder"]]))
                    else:
                        vid = row[cols["vp_id"]]
                        v = js._f(row[cols["exit_value"]])
                        if vid in want_marks and v is not None and row[cols["ts_ms"]] is not None:
                            raw_marks.setdefault(int(vid), []).append((int(row[cols["ts_ms"]]), v))
                    continue
                obj = json.loads(raw)
                if "table" in obj:
                    table = str(obj["table"])
                    cols = {c: i for i, c in enumerate(obj["columns"])}
                elif "table_end" in obj:
                    done.add(str(obj["table_end"]))
                    table = None
                    if tables <= done:
                        break
        except (OSError, ValueError, KeyError, IndexError, zstandard.ZstdError) as exc:
            fd.errors.append(f"{path}: {type(exc).__name__}: {exc}")
            continue
        found.setdefault(str(day), set()).add(path.name)
        fd.files_read.append(str(path))
    for vid, pts in raw_marks.items():
        pts.sort()
        fd.marks[vid] = (array("q", [t for t, _ in pts]), array("d", [v for _, v in pts]))
    for d, names in days.items():
        got = found.get(d, set())
        fd.days[d] = "file" if names <= got else "partial" if got else "missing"
    return fd


# ------------------------------------------------------------------------------- accumulators
class Dist:
    """Values of one measure (float32: a quantile needs no more) and how many rows lacked it."""

    __slots__ = ("missing", "total", "values")

    def __init__(self) -> None:
        self.values = array("f")
        self.missing = 0
        self.total = 0.0

    def add(self, v: float | None) -> None:
        if v is None or not math.isfinite(v):
            self.missing += 1
            return
        self.values.append(v)
        self.total += v

    def out(self, edges: Sequence[float] | None = None, names: Sequence[str] | None = None) -> dict[str, Any]:
        o: dict[str, Any] = {"n": len(self.values), "missing": self.missing, "sum": _r(self.total),
                             "quantiles": quantiles(self.values), "too_few": len(self.values) < FEW}
        if edges is not None and names is not None:
            o["histogram"] = histogram(self.values, edges, names)
        return o


@dataclass(slots=True)
class Rel:
    """Per relationship with a window in the period."""
    cls: str
    prov: str
    windows: int = 0
    sums: list[float] = field(default_factory=lambda: [0.0, 0.0, 0.0, 0.0])  # the four measures
    best_peak: float = -math.inf  # its window with the largest peak_profit:
    best: tuple[float | None, ...] = ()  # (open_profit, peak_profit, open_edge, open_roi, peak_roi, days, duration_s)
    best_open: float = -math.inf
    best_ladder: tuple[Plan, ...] = ()
    best_capacity: tuple[float, ...] = ()
    first_opened: int = 0
    kind: str = "unknown"
    deadline: int | None = None  # of its latest window in the period
    group: str = "unknown|unknown"  # kind|shape (part 9, --only)
    classes: list[str] = field(default_factory=list)  # (--cases-from) every class it has a window in


def classes_of(r: Rel) -> list[str]:
    """The classes a relationship has a window in (one, unless --cases-from classed its windows apart)."""
    return r.classes or [r.cls]


TRADE_CLASSES = ("valid", *CASE_CLASSES)


def parse_trade_classes(text: str | None) -> tuple[str, ...]:
    """``--trade-classes valid[,valid_basket][,valid_remote]``: the classes part 7 trades (valid
    always among them), in the order of :data:`TRADE_CLASSES`."""
    if not text:
        return ("valid",)
    got = {x.strip() for x in text.split(",") if x.strip()}
    bad = sorted(got - set(TRADE_CLASSES))
    if bad or "valid" not in got:
        raise ValueError(f"--trade-classes: valid[,valid_basket][,valid_remote] (got {text!r})")
    return tuple(c for c in TRADE_CLASSES if c in got)


@dataclass(slots=True)
class Cand:
    """A capital-model candidate: a plain-valid window inside the band."""
    id: int
    rid: str
    opened: int
    end: int
    deadline: int | None
    vp_id: int | None
    tokens: tuple[str, ...]
    points: list[tuple[int, array, str]]  # (time, packed plans, source): ladder rows + delay ladders
    event: str
    prov: str
    entry: int = 0
    plans: Sequence[float] = ()  # packed (budget, cost, payout) * n at entry
    plans_from: str = "none"
    roi: float = 0.0  # open_roi, open_profit, peak_profit of the window
    op: float = 0.0
    pk: float = 0.0
    seen: int | None = None  # the resolution seen by the recorder after the entry (None: not seen)
    seen_from: str = "none"  # own_position | relationship_positions | truth


@dataclass(slots=True)
class VP:
    id: int
    rid: str
    opened: int
    window_id: int | None
    cost: float | None
    payout: float | None
    deadline: int | None
    ms_to: dict[float, int | None]
    stop: int | None  # when it stopped being marked (resolved / closed / awaiting), None: still marked
    resolved: int | None
    final_payout: float | None


class _UF:
    """Union-find over window sequence numbers (arrays: flat memory)."""

    def __init__(self) -> None:
        self.parent = array("l")

    def add(self) -> int:
        self.parent.append(len(self.parent))
        return len(self.parent) - 1

    def find(self, x: int) -> int:
        p = self.parent
        root = x
        while p[root] != root:
            root = p[root]
        while p[x] != root:
            p[x], x = root, p[x]
        return root

    def union(self, a: int, b: int) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.parent[max(ra, rb)] = min(ra, rb)


# ------------------------------------------------------------------------------- the capital model
@dataclass(frozen=True)
class SimParams:
    capital: float
    cap_rel: float  # share of capital per relationship
    cap_event: float  # share of capital per event
    exit: tuple[str, float | None]
    lo: int
    hi: int
    min_roi: float = 0.0  # a plan is taken only if its own return reaches this (the band's lower bound)
    max_days: float | None = None  # only trades whose resolution date is at most this many days after entry
    settle_ms: int = DEFAULT_SETTLE_MS  # D: from the deadline (or the entry, if later) to the payout, when not seen


def parse_max_days(text: str | float | None) -> float | None:
    """``--max-days``: a number of days > 0, or none / empty (no limit)."""
    if text is None or str(text).strip().lower() in ("", "none", "off", "inf"):
        return None
    v = float(text)
    if not (v > 0 and math.isfinite(v)):
        raise ValueError(f"--max-days must be a number of days > 0 or none, not {text!r}")
    return v


def parse_max_days_sweep(text: str | None) -> list[float | None]:
    """``--max-days-sweep 1,3,7,30,90,none``."""
    if text is None or not str(text).strip():
        return list(DEFAULT_MAX_DAYS_SWEEP)
    out: list[float | None] = []
    for part in str(text).split(","):
        if part.strip():
            v = parse_max_days(part)
            if v not in out:
                out.append(v)
    if not out:
        raise ValueError("--max-days-sweep: no value given")
    return out


def max_days_name(d: float | None) -> str:
    return "none" if d is None else f"{d:g}"


class Marks:
    """First exit-value mark of a position at or after ``start``, before ``stop``, worth at least
    ``value``: observe.db (one indexed statement, cached), and the detail files' marks."""

    def __init__(self, observe_db: str | Path | None, files: Mapping[int, tuple[array, array]]):
        self.path = observe_db
        self.files = files
        self.cache: dict[tuple[int, int, int, float], int | None] = {}
        self.conn: sqlite3.Connection | None = None
        self.queries = 0

    def first(self, vp_id: int, start: int, stop: int, value: float) -> int | None:
        key = (vp_id, start, stop, round(value, 9))
        if key in self.cache:
            return self.cache[key]
        best: int | None = None
        if self.path is not None:
            if self.conn is None:
                self.conn = _readonly(self.path)
                self.has = bool(js._columns(self.conn, "obs_vp_marks"))
            if self.has:
                self.queries += 1
                row = self.conn.execute("SELECT MIN(ts_ms) FROM obs_vp_marks WHERE vp_id = ? AND ts_ms >= ? AND "
                                        "ts_ms < ? AND exit_value >= ?", (vp_id, start, stop, value - _EPS)).fetchone()
                best = int(row[0]) if row and row[0] is not None else None
        fm = self.files.get(vp_id)
        if fm is not None:
            ts, vals = fm
            for i in range(bisect_left(ts, start), len(ts)):
                if ts[i] >= stop or (best is not None and ts[i] >= best):
                    break
                if vals[i] >= value - _EPS:
                    best = int(ts[i])
                    break
        self.cache[key] = best
        return best

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None


def hold_release(c: Cand, p: SimParams) -> tuple[float, str]:
    """When a held trade's payout arrives, and why: the resolution seen by the recorder after the
    entry (``c.seen``: the trade's own position, else its relationship's positions, else its truth
    row); else max(deadline, entry) + D; a deadline + D already past at the end of the data with
    nothing seen means the money had not come by then: released at the end + D (locked at the end);
    no date and nothing seen: never (inf). Never at or before the entry."""
    if c.seen is not None and c.seen > c.entry:
        return float(c.seen), "resolution_seen"
    if c.deadline is None:
        return math.inf, "no_resolution_date"
    when = max(c.deadline, c.entry) + p.settle_ms
    if when < p.hi:
        return float(p.hi + p.settle_ms), "past_deadline_unresolved"
    return float(when), "deadline_plus_settle"


def narrow_time(c: Cand, vp: VP | None, start: int, cost: float, payout: float, x: float, hi: int,
                marks: Marks, until: float | None = None) -> int | None:
    """When the trade's bid-side value first reaches cost + x * (payout - cost), at or after
    ``start``, before the end of the data, the position's resolution and ``until`` (the trade's
    hold release: a sale never frees the capital later than holding would): the position's own
    milestone when this window opened it and it came at or after ``start``, else its first mark
    scaled to the trade (``study replay``'s rule). None: never in the recorded time."""
    if vp is None or not vp.payout or payout <= 0:
        return None
    stop = hi if vp.resolved is None else min(hi, vp.resolved)
    if until is not None and until < stop:
        stop = int(math.ceil(until))
    col = MILESTONES.get(x)
    if vp.window_id == c.id and col is not None:
        ms = vp.ms_to.get(x)
        if ms is None:
            return None
        when = vp.opened + ms
        if when >= stop:
            return None
        if when >= start:
            return when
    target = (cost + x * (payout - cost)) * vp.payout / payout
    return marks.first(vp.id, start, stop, target)


def simulate(cands: Sequence[Cand], vps: Mapping[int, VP], p: SimParams, marks: Marks) -> dict[str, Any]:
    """One run of the capital model (rules in docs/study_economics.md, part 7). ``cands`` sorted
    by (entry, opened, id)."""
    k = p.capital
    free = k
    in_use = 0.0
    peak = 0.0
    area = 0.0
    last_t = p.lo
    ev_use: Counter[str] = Counter()
    busy_rid: set[str] = set()
    busy_tok: Counter[str] = Counter()
    heap: list[tuple[float, int, dict[str, Any]]] = []
    seq = 0
    n: Counter[str] = Counter()
    trades: list[dict[str, Any]] = []
    cap_rel = p.cap_rel * k if math.isfinite(k) else math.inf
    cap_ev = p.cap_event * k if math.isfinite(k) else math.inf

    def advance(t: float) -> None:
        nonlocal area, last_t
        t2 = min(t, p.hi)
        if t2 > last_t:
            area += in_use * (t2 - last_t)
            last_t = int(t2)

    def release(upto: float) -> None:
        nonlocal free, in_use
        while heap and heap[0][0] <= upto:
            t, _s, tr = heapq.heappop(heap)
            advance(t)
            free += tr["cost"]
            in_use -= tr["cost"]
            ev_use[tr["event"]] -= tr["cost"]
            busy_rid.discard(tr["rid"])
            for tok in tr["tokens"]:
                busy_tok[tok] -= 1

    for c in cands:
        release(c.entry)
        advance(c.entry)
        if c.entry >= p.hi:
            n["after_end"] += 1
            continue
        if c.end < c.entry:
            n["closed_before_entry"] += 1
            continue
        if p.max_days is not None and (c.deadline is None or (c.deadline - c.entry) / DAY_MS > p.max_days + 1e-12):
            n["beyond_max_days"] += 1
            continue
        if c.rid in busy_rid or any(busy_tok[t] > 0 for t in c.tokens):
            n["busy"] += 1
            continue
        plans = [pl for pl in unpack(c.plans) if pl[2] > pl[1]]
        if not plans:
            n["no_plan_at_entry"] += 1
            continue
        limit = min(cap_rel, cap_ev - ev_use[c.event], free)
        within = [pl for pl in plans if pl[1] <= limit + _EPS]
        if not within:
            n["missed_capital" if free + _EPS < min(pl[1] for pl in plans) else "missed_cap"] += 1
            continue
        # the largest plan within the limit whose OWN return reaches the band's lower bound: a bigger
        # plan that adds a cent for ten times the capital is not taken
        good = [pl for pl in within if (pl[2] - pl[1]) / pl[1] >= p.min_roi - _EPS]
        if not good:
            n["below_band_at_entry"] += 1
            continue
        chosen = max(good, key=lambda pl: pl[1])
        _b, cost, payout = chosen
        gain = payout - cost
        rule, x = p.exit
        held_until, release_by = hold_release(c, p)
        when: float | None = None
        how = "hold"
        if rule == "narrow" and x is not None:
            t = narrow_time(c, vps.get(c.vp_id) if c.vp_id is not None else None, c.entry, cost, payout, x, p.hi, marks,
                            held_until)
            if t is not None:
                when, how, profit, release_by = float(t), "narrowed", x * gain, "sold"
        if when is None:
            profit = gain
            when = held_until
            if c.vp_id is None or c.vp_id not in vps:
                n["no_virtual_position"] += 1
            if release_by == "no_resolution_date":
                n["no_resolution_date"] += 1
        n[how] += 1
        if how == "narrowed":
            accrued = profit  # sold inside the recorded time: counted whole at its exit
        elif not math.isfinite(when):
            accrued = 0.0  # no resolution date: nothing accrues
        elif when <= c.entry:
            accrued = profit
        else:  # accrues linearly from entry to release; only the part inside the period counts
            accrued = profit * max(0.0, min(when, p.hi) - c.entry) / (when - c.entry)
        tr = {"window_id": c.id, "rid": c.rid, "event": c.event, "prov": c.prov, "tokens": c.tokens,
              "entry": c.entry, "cost": cost, "payout": payout, "profit": profit, "accrued": accrued,
              "release": when, "how": how, "release_by": release_by, "seen_from": c.seen_from,
              "deadline": c.deadline, "roi": c.roi}
        trades.append(tr)
        free -= cost
        in_use += cost
        peak = max(peak, in_use)
        ev_use[c.event] += cost
        busy_rid.add(c.rid)
        for tok in c.tokens:
            busy_tok[tok] += 1
        if math.isfinite(when):
            heapq.heappush(heap, (when, seq, tr))
            seq += 1
    release(p.hi)
    advance(p.hi)
    # sums of float costs can leave -0.00 or 1e-13 behind when every position came back
    return summarize(trades, n, p, area=area, peak=peak, locked_end=in_use if abs(in_use) > 1e-6 else 0.0)


def summarize(trades: Sequence[dict[str, Any]], n: Mapping[str, int], p: SimParams, *, area: float, peak: float,
              locked_end: float) -> dict[str, Any]:
    """The figures of one run. Headline (``profit``, ``profit_30d``): ACCRUED when K is finite (the
    capital is the limit: a hold trade's gain counts as it accrues inside the period, not the future
    gain of capital that stays locked), BOOKED when K is inf (no capital limit: the flow of
    opportunities, each gain counted when entered)."""
    k = p.capital
    span = p.hi - p.lo
    days = span / DAY_MS if span > 0 else None
    booked = sum(t["profit"] for t in trades)
    accrued = sum(t["accrued"] for t in trades)
    basis = "accrued" if math.isfinite(k) else "booked"
    key = "accrued" if basis == "accrued" else "profit"
    head = accrued if basis == "accrued" else booked
    scale = MONTH_DAYS / days if days else None
    month = head * scale if scale is not None else None
    by_rid: Counter[str] = Counter()
    for t in trades:
        by_rid[t["rid"]] += t[key]
    top = sum(v for _r, v in by_rid.most_common(TOP_RELS))
    avg = area / span if span > 0 else None
    largest = max((t["cost"] for t in trades), default=0.0)
    per_day = head / days if days else None
    fin = [t for t in trades if math.isfinite(t["release"])]
    wcost = sum(t["cost"] for t in fin)
    lock = sum(t["cost"] * max(0.0, t["release"] - t["entry"]) / DAY_MS for t in fin) / wcost if wcost > 0 else None
    held = [t for t in trades if t["how"] == "hold"]
    rel_by = Counter(t["release_by"] for t in held)
    release = {"held_trades": len(held), **{k: rel_by[k] for k in RELEASE_KINDS},
               "seen_from": dict(sorted(Counter(t["seen_from"] for t in held
                                                if t["release_by"] == "resolution_seen").items())),
               "locked_at_end": sum(1 for t in held if t["release"] > p.hi),
               "settle_h": _r(p.settle_ms / HOUR_MS, 3)}
    return {
        "capital": k if math.isfinite(k) else "inf", "cap_per_rel": p.cap_rel, "cap_per_event": p.cap_event,
        "exit": exit_name(p.exit), "max_days": max_days_name(p.max_days), "min_roi": p.min_roi,
        "days_of_data": _r(days, 3), "basis": basis, "trades": len(trades),
        "profit": _r(head), "profit_30d": _r(month),
        "return_on_capital_30d": _r(month / k, 6) if month is not None and math.isfinite(k) else None,
        "profit_booked": _r(booked), "profit_booked_30d": _r(booked * scale) if scale is not None else None,
        "profit_accrued": _r(accrued), "profit_accrued_30d": _r(accrued * scale) if scale is not None else None,
        "capital_locked_at_end": _r(locked_end, 2),
        "capital_locked_at_end_share": _r(locked_end / k, 4) if math.isfinite(k) else None,
        "mean_lock_days": _r(lock, 3), "trades_without_release": len(trades) - len(fin),
        "capital_in_use_avg": _r(avg, 2), "capital_in_use_peak": _r(peak, 2),
        "capital_idle_avg": _r(k - avg, 2) if avg is not None and math.isfinite(k) else None,
        "top10_share": _share(top, head) if head > 0 else None,
        "largest_loss_usd": _r(largest, 2),
        "largest_loss_days_of_profit": _r(largest / per_day, 2) if per_day and per_day > 0 else None,
        "counts": dict(sorted(n.items())), "release": release, "_trades": trades, "_key": key,
    }


def error_rows(trades: Sequence[Mapping[str, Any]], rates: Sequence[float], seed: int, days: float | None,
               key: str = "profit") -> list[dict[str, Any]]:
    """Judge-error sensitivity of one run's trades (no re-simulation): a share e of the trades,
    ``round(e * n)`` of them drawn with ``seed``, is wrong (and, seed-free, the expectation when each
    trade is wrong with probability e). "worst case": a wrong trade loses its
    whole cost; "fair bet": it earns nothing and loses its cost with probability equal to its gap
    (expected loss cost * gap, gap = (payout - cost) / payout). ``key``: the trade's headline value
    (``accrued`` at a finite K, ``profit`` = booked at K = inf); a wrong trade loses it, and the loss
    counts whole."""
    out = []
    base = sum(t[key] for t in trades)
    for e in rates:
        m = int(round(e * len(trades)))
        wrong = set(random.Random(seed).sample(range(len(trades)), m)) if m else set()
        worst = base
        fair = base
        for i in wrong:
            t = trades[i]
            gap = (t["payout"] - t["cost"]) / t["payout"] if t["payout"] > 0 else 0.0
            worst -= t[key] + t["cost"]
            fair -= t[key] + t["cost"] * gap
        scale = MONTH_DAYS / days if days else None
        exp_worst = base - e * sum(t[key] + t["cost"] for t in trades)
        exp_fair = base - e * sum(t[key] + t["cost"] * ((t["payout"] - t["cost"]) / t["payout"] if t["payout"] > 0
                                                              else 0.0) for t in trades)
        out.append({"error_rate": e, "wrong_trades": m, "trades": len(trades),
                    "expected_worst_case_30d": _r(exp_worst * scale) if scale else None,
                    "expected_fair_bet_30d": _r(exp_fair * scale) if scale else None,
                    "worst_case_profit": _r(worst), "fair_bet_profit": _r(fair),
                    "worst_case_30d": _r(worst * scale) if scale else None,
                    "fair_bet_30d": _r(fair * scale) if scale else None})
    return out


def saturation_point(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Growth before saturation (the smallest K's return per month), the profit per month at the
    largest K, and the first K step where an extra dollar earns less than half the first one."""
    fin = [r for r in rows if r["capital"] != "inf" and r["profit_30d"] is not None]
    inf = next((r for r in rows if r["capital"] == "inf"), None)
    out: dict[str, Any] = {"growth_per_month_small_k": fin[0]["return_on_capital_30d"] if fin else None,
                           "small_k": fin[0]["capital"] if fin else None,
                           "profit_30d_at_saturation": inf["profit_30d"] if inf else (fin[-1]["profit_30d"] if fin else None),
                           "half_marginal_between": None,
                           "capital_in_use_at_end_k_inf": inf["capital_locked_at_end"] if inf else None,
                           "days_of_data": (inf or (fin[-1] if fin else {})).get("days_of_data")}
    if fin and fin[0]["capital"] > 0:
        first = fin[0]["profit_30d"] / fin[0]["capital"]
        pairs = list(zip(fin, [*fin[1:], *([inf] if inf else [])], strict=False))
        for a, b in pairs:
            if b is None or b["profit_30d"] is None:
                continue
            if b["capital"] == "inf":
                if b["profit_30d"] - a["profit_30d"] <= _EPS and first > 0:
                    out["half_marginal_between"] = [a["capital"], "inf"]
                    break
                continue
            marg = (b["profit_30d"] - a["profit_30d"]) / (b["capital"] - a["capital"])
            if first > 0 and marg < first / 2:
                out["half_marginal_between"] = [a["capital"], b["capital"]]
                break
    return out


def ttd_bucket(deadline: int | None, t: int) -> int:
    """Index in :data:`TTD_NAMES` of the time from ``t`` to the deadline."""
    if deadline is None:
        return len(TTD_NAMES) - 1
    d = deadline - t
    return 0 if d <= 0 else 1 + bisect_right(_TTD_EDGES[1:], d)


def settle_table(rels: Mapping[str, Rel], seen: Mapping[str, tuple[int, str]], hi: int | None) -> dict[str, Any]:
    """Part 4e: per relationship with a window in the period, its resolution seen by the recorder
    minus its deadline (the latest window's), in hours. Resolved before the deadline: counted
    apart (negative). Past the deadline at the end of the data and not seen: how long they have
    waited so far. Also by the time from the relationship's first window to its deadline."""
    delays: list[float] = []
    neg = 0
    waiting: list[float] = []
    no_date = 0
    by_b = [{"resolved": [], "negative": 0, "unresolved_past_deadline": 0} for _ in TTD_NAMES]
    for rid, r in rels.items():
        got = seen.get(rid)
        b = by_b[ttd_bucket(r.deadline, r.first_opened)]
        if r.deadline is None:
            no_date += got is not None
            continue
        if got is not None:
            d = (got[0] - r.deadline) / HOUR_MS
            if d < 0:
                neg += 1
                b["negative"] += 1
            else:
                delays.append(d)
                b["resolved"].append(d)
        elif hi is not None and r.deadline < hi:
            waiting.append((hi - r.deadline) / HOUR_MS)
            b["unresolved_past_deadline"] += 1
    q = quantiles(delays)
    wq = quantiles(waiting)
    return {
        "unit": "relationships with a window in the period; hours from the deadline (deadline_ms, the latest member "
                "end date) to the resolution seen by the recorder (its positions' resolved_ms, else the truth row's "
                "learned_ms)",
        "n": len(delays), "quantiles_h": {k: q[k] for k in ("p10", "p25", "p50", "p75", "p90", "max")},
        "median_h": js._median(delays), "negative": neg, "resolved_without_deadline": no_date,
        "unresolved_past_deadline": {"n": len(waiting), "waited_h_p50": wq["p50"], "waited_h_max": wq["max"]},
        "by_days_to_deadline": {name: {"n": len(x["resolved"]), "p50_h": js._median(x["resolved"]),
                                       "negative": x["negative"],
                                       "unresolved_past_deadline": x["unresolved_past_deadline"]}
                                for name, x in zip(TTD_NAMES, by_b, strict=True)
                                if x["resolved"] or x["negative"] or x["unresolved_past_deadline"]},
    }


def settle_delay(table: Mapping[str, Any], settle_h: float | None) -> tuple[int, str]:
    """D in ms and its basis: ``--settle-h``; else the measured median (non-negative delays);
    else :data:`DEFAULT_SETTLE_MS`, assumed. Never below :data:`MIN_SETTLE_MS`."""
    if settle_h is not None:
        ms, basis = int(round(settle_h * HOUR_MS)), "option --settle-h"
    elif table["n"]:
        ms, basis = int(round(table["median_h"] * HOUR_MS)), f"measured median of {table['n']}"
    else:
        ms, basis = DEFAULT_SETTLE_MS, "assumed (nothing measured)"
    if ms < MIN_SETTLE_MS:
        ms, basis = MIN_SETTLE_MS, basis + f", raised to the minimum {MIN_SETTLE_MS // 1000} s"
    return ms, basis


def top_relationships(trades: Sequence[Mapping[str, Any]], key: str, n: int = TOP_RELS) -> list[dict[str, Any]]:
    """The ``n`` relationships with the most profit of one run (``key``: its basis), with what a
    reader needs to check them by hand."""
    total = sum(t[key] for t in trades)
    per: dict[str, list[Mapping[str, Any]]] = {}
    for t in trades:
        per.setdefault(t["rid"], []).append(t)
    ranked = sorted(per.items(), key=lambda kv: (-sum(t[key] for t in kv[1]), kv[0]))[:n]
    out = []
    for rid, ts in ranked:
        prof = sum(t[key] for t in ts)
        fin = [t for t in ts if math.isfinite(t["release"])]
        wc = sum(t["cost"] for t in fin)
        out.append({
            "rid": rid, "provenance": ts[0]["prov"], "trades": len(ts), "profit": _r(prof),
            "share": _share(prof, total) if total > 0 else None, "cost": _r(sum(t["cost"] for t in ts), 2),
            "mean_lock_days": _r(sum(t["cost"] * (t["release"] - t["entry"]) / DAY_MS for t in fin) / wc, 4)
            if wc > 0 else None,
            "hours_to_deadline_median": js._median([(t["deadline"] - t["entry"]) / HOUR_MS for t in ts
                                                    if t["deadline"] is not None]),
            "open_roi_median": js._median([t["roi"] for t in ts]),
            "released_by": dict(Counter(t["release_by"] for t in ts))})
    return out


def _questions(catalog: str | Path | None, rids: Sequence[str]) -> dict[str, list[str]]:
    """Each relationship's legs' questions (first 70 characters), in position order, from the
    catalog's ``relationship_markets`` and ``markets``; {} without them."""
    out: dict[str, list[str]] = {}
    if catalog is None or not rids or not Path(catalog).expanduser().is_file():
        return out
    conn = _readonly(catalog)
    try:
        if not js._columns(conn, "relationship_markets") or not js._columns(conn, "markets"):
            return out
        for i in range(0, len(rids), _IN):
            part = list(rids[i:i + _IN])
            marks = ",".join("?" * len(part))
            for r in conn.execute("SELECT rm.relationship_id, rm.condition_id, m.data FROM relationship_markets rm "  # noqa: S608
                                  "LEFT JOIN markets m ON m.condition_id = rm.condition_id "
                                  f"WHERE rm.relationship_id IN ({marks}) ORDER BY rm.relationship_id, rm.position",
                                  part):
                try:
                    q = json.loads(r[2]).get("question") if r[2] else None
                except (ValueError, AttributeError):
                    q = None
                out.setdefault(str(r[0]), []).append(str(q)[:70] if q else f"({r[1]}: not in the catalog)")
    finally:
        conn.close()
    return out


def _resolved_by_rel(observe_db: str | Path, rids: set[str]) -> dict[str, int]:
    """Per relationship the latest ``resolved_ms`` of its virtual positions over the whole run (one
    grouped statement)."""
    out: dict[str, int] = {}
    conn = _readonly(observe_db)
    try:
        if "resolved_ms" not in js._columns(conn, "obs_vpositions"):
            return out
        for r in conn.execute("SELECT relationship_id, MAX(resolved_ms) FROM obs_vpositions "
                              "WHERE resolved_ms IS NOT NULL GROUP BY relationship_id"):
            if str(r[0]) in rids:
                out[str(r[0])] = int(r[1])
    finally:
        conn.close()
    return out


# ------------------------------------------------------------------------------- the study
def economics_study(observe_db: str | Path, catalog: str | Path | None, *, since_ms: int | None = None,
                    until_ms: int | None = None, detail_dirs: Sequence[str | Path] = (),
                    max_windows: int | None = None, doubtful_roi: float | None = DOUBTFUL_ROI,
                    verdicts_from: Sequence[str | Path] = (), roi_floors: Sequence[float] = DEFAULT_ROI_FLOORS,
                    pocket_shares: Sequence[float] = DEFAULT_POCKET_SHARES, band: tuple[float, float] = DEFAULT_BAND,
                    entry_delay_s: float = DEFAULT_ENTRY_DELAY_S, first_delay_s: float = DEFAULT_FIRST_DELAY_S,
                    cap_per_rel: float = DEFAULT_CAP_PER_REL, caps: Sequence[float] = DEFAULT_CAPS,
                    cap_per_event: float | None = None, capitals: Sequence[float] = DEFAULT_CAPITALS,
                    exits: Sequence[tuple[str, float | None]] = (("hold", None), ("narrow", 0.5)),
                    error_rates: Sequence[float] = DEFAULT_ERROR_RATES, seed: int = 1, max_days: float | None = None,
                    max_days_sweep: Sequence[float | None] = DEFAULT_MAX_DAYS_SWEEP,
                    settle_h: float | None = None, only: Sequence[str] | None = None,
                    cases_from: Sequence[str | Path] = (), trade_classes: Sequence[str] = ("valid",)) -> dict[str, Any]:
    """The study as one JSON-ready dict (see the module docstring). Never writes.
    ``cap_per_event`` None: twice the relationship cap of each run. ``max_days``: only trades whose
    resolution date is at most that many days after entry (None: any); ``max_days_sweep``: the
    strategy table's values. ``settle_h``: the settle delay D in hours (None: measured, part 4e).
    ``only``: groups (:func:`parse_only`) for parts 3, 4, 5, 7 and 8 (None: all); a name that matches no
    relationship of the period raises :class:`UnknownGroup`. ``cases_from`` (files of ``discover
    judge --out`` with ``cases``): the windows of a relationship rejected there with a case checked
    ``breaks`` take the class of their own basket (``valid_basket`` / ``valid_remote`` / ``invalid``),
    shown apart in every table; ``trade_classes`` (:func:`parse_trade_classes`): the classes part 7
    trades and part 9's first table covers (default plain valid)."""
    only_set = set(parse_only(",".join(only)) or ()) if only else None
    # ---- verdicts (as study judge)
    conn = _readonly(observe_db)
    try:
        meta = conn.execute("SELECT value FROM obs_meta WHERE key = ?", (UID_KEY,)).fetchone() \
            if js._columns(conn, "obs_meta") else None
        uid = str(meta[0]) if meta else None
    finally:
        conn.close()
    verdicts: dict[str, Verdict] = {}
    if catalog is not None and Path(catalog).expanduser().is_file():
        verdicts, samples, _judged = read_verdicts(catalog, uid)
    else:
        samples = []
    file_info: dict[str, Any] | None = None
    if verdicts_from:
        files, file_info = read_file_verdicts(verdicts_from)
        before = apply_file_verdicts(verdicts, samples, files)
        file_info = {k: v for k, v in file_info.items()}
        file_info["relationships"] = len(files)
        file_info["had_no_catalog_verdict"] = sum(1 for r in files if before.get(r) is None)
        file_info["_before"] = before
    cases = js.read_cases(cases_from, catalog, observe_db, since_ms, until_ms) if cases_from else None
    cl = ALL_CLASSES if cases is not None else CLASSES  # the classes listed (the new ones only with the option)
    trade = tuple(c for c in TRADE_CLASSES if c in set(trade_classes)) or ("valid",)
    slices: dict[tuple[str, str], Rel] = {}  # --cases-from: per relationship and class, its windows of that class

    # ---- what stays in observe.db: settings, strata, universe, truth, ledger, largest windows
    conn = _readonly(observe_db)
    absent: list[str] = []
    try:
        settings = _settings(conn)
        wcols = js._columns(conn, "obs_windows")
        absent += [f"obs_windows.{c}" for c in _W_COLS if c not in wcols]
        for t in ("obs_ladders", "obs_vpositions", "obs_vp_marks", "obs_rel_truth"):
            if not js._columns(conn, t):
                absent.append(t)
        strata = {str(r["relationship_id"]): str(r["stratum"])
                  for r in js._chunks(conn, "obs_panel", ("relationship_id", "stratum"))}
        uni_prov: dict[str, str] = {}
        uni_event: dict[str, str] = {}
        for r in js._chunks(conn, "obs_universe", ("relationship_id", "provenance", "event_id")):
            rid = str(r["relationship_id"])
            if r["provenance"]:
                uni_prov[rid] = str(r["provenance"])
            if r["event_id"]:
                uni_event[rid] = str(r["event_id"])
        truth: dict[str, str] = {}
        truth_seen: dict[str, int] = {}  # resolved relationships: when the recorder learned the latest outcome
        outcomes: dict[str, dict[str, tuple[float | None, float | None]]] = {}
        for r in js._chunks(conn, "obs_rel_truth", ("rid", "state", "outcomes", "learned_ms")):
            rid, st = str(r["rid"]), str(r["state"])
            truth[rid] = st
            if st in ("held", "violated", "ambiguous") and r["learned_ms"] is not None:
                truth_seen[rid] = int(r["learned_ms"])
            if st in ("held", "violated", "ambiguous") and r["outcomes"]:
                try:
                    o = json.loads(r["outcomes"])
                except ValueError:
                    o = {}
                outcomes[rid] = {str(v.get("alias")): (js._f(v.get("yes")), js._f(v.get("no")))
                                 for v in (o.values() if isinstance(o, dict) else ()) if isinstance(v, dict)}
        ledger = [dict(r) for r in conn.execute("SELECT * FROM obs_detail_days")] \
            if js._columns(conn, "obs_detail_days") else []
        if doubtful_roi is not None and "peak_roi" not in wcols:
            absent.append("obs_windows.peak_roi (no doubtful class)")
        largest = read_largest(conn) if doubtful_roi is not None else {}
    finally:
        conn.close()
    gone = _gone_days(ledger)
    budgets = settings["ladder_usd"]

    def class_of(rid: str, kind: str) -> str:
        v = verdicts.get(rid)
        if v is None:
            st = strata.get(rid)
            shape = st.split("|")[0] if st and len(st.split("|")) == 3 else \
                ("partition" if kind == "negrisk_partition" else "unknown")
            return "partition" if shape == "partition" else "not_judged"
        x = largest.get(rid)
        return with_doubt(v.verdict, x[1] if x else None, doubtful_roi)

    def prov_of(rid: str) -> str:
        st = strata.get(rid)
        return provenance_of_stratum(st, uni_prov.get(rid)) if st else uni_prov.get(rid, "unknown")

    def group_of(rid: str, kind: str) -> str:
        st = strata.get(rid)
        shape = st.split("|")[0] if st and len(st.split("|")) == 3 else \
            ("partition" if kind == "negrisk_partition" else "unknown")
        return f"{kind if kind in KINDS else 'unknown'}|{shape if shape in SHAPES else 'other'}"

    keep_of: dict[str, bool] = {}  # group -> inside --only

    def keeps(g: str) -> bool:
        k = keep_of.get(g)
        if k is None:
            k = keep_of[g] = only_set is None or g in only_set or g.split("|")[0] in only_set
        return k

    # ---- the streamed pass
    floors = list(roi_floors)
    n_cls: Counter[str] = Counter()
    by_day: dict[str, Counter[str]] = {}
    rels_day: dict[str, dict[str, set[str]]] = {}
    sums = {c: [0.0, 0.0, 0.0, 0.0] for c in cl}
    main = ("open_profit", "peak_profit", "open_edge", "open_roi", "peak_roi")
    dists: dict[str, dict[str, Dist]] = {c: {m: Dist() for m in (*main, "days_to_resolution", "annualized_return")}
                                         for c in cl}
    lad_dist: dict[str, Dist] = {}  # plain valid: profit@b, roi@b, capacity@floor
    cap_sum: dict[str, dict[float, list[float]]] = {c: {f: [0.0, 0.0, 0.0] for f in floors} for c in cl}
    no_ladder: Counter[str] = Counter()
    ladder_from: Counter[str] = Counter()
    dur: dict[str, list[array]] = {c: [array("f"), array("b"), array("f")] for c in cl}  # s, censored, weight
    rels: dict[str, Rel] = {}
    bands = [{"windows": 0, "rids": set(), "open": 0.0, "peak": 0.0, "cls_w": Counter(), "cls_peak": Counter(),
              "dur": array("f"), "days": array("f"), "cap": dict.fromkeys(floors, 0.0)} for _ in BAND_NAMES]
    no_band = 0
    uf = _UF()
    opp_peak, opp_open, opp_cls, opp_day = array("d"), array("d"), array("b"), array("l")
    tok_state: dict[str, tuple[int, int]] = {}  # token -> (reach end, representative seq)
    cls_code = {c: i for i, c in enumerate(cl)}
    cands: list[Cand] = []
    n_cls_k: Counter[str] = Counter()  # part 1's counts inside --only (parts 3-5)
    # part 9 (plain valid, whole): per group open, peak, then per window return, seconds, censored, open_profit
    p9: dict[str, list[Any]] = {}
    opp_grp = array("B")  # per window its group's code in grp_names
    grp_names: list[str] = []
    grp_code: dict[str, int] = {}
    resolved_wins: list[tuple[int, str, str, float | None]] = []  # (window id, rid, class, open_cost)
    n_windows = 0
    truncated = False
    held_max = 0
    lo_seen: int | None = None
    hi_seen: int | None = None
    conn = _readonly(observe_db)
    try:
        for rows in _windows(conn, since_ms, until_ms):
            held_max = max(held_max, len(rows))
            if max_windows is not None and n_windows + len(rows) > max_windows:
                rows = rows[:max(0, max_windows - n_windows)]
                truncated = True
            first = _first_ladders(conn, [int(r["id"]) for r in rows])
            for r in rows:
                n_windows += 1
                wid, rid = int(r["id"]), sys.intern(str(r["relationship_id"]))  # one string per relationship
                kind = str(r["kind"] or "unknown")
                cls = class_of(rid, kind)
                if cases is not None:
                    cls = cases.window_class(rid, wid, cls)
                opened = int(r["opened_ms"])
                last_seen = int(r["last_seen_ms"] or opened)
                closed = r["closed_ms"]
                end = int(closed) if closed is not None and int(closed) > last_seen else last_seen
                lo_seen = opened if lo_seen is None else min(lo_seen, opened)
                hi_seen = end if hi_seen is None else max(hi_seen, end)
                op = js._f(r["open_profit"]) or 0.0
                pk = js._f(r["peak_profit"])
                pk = op if pk is None else pk
                cost = js._f(r["open_cost"])
                roi = js._f(r["open_roi"])
                if roi is None and cost:
                    roi = op / cost
                edge = js._f(r["open_edge"])
                if edge is None and js._f(r["open_payout"]):
                    edge = op / float(r["open_payout"])
                proi = js._f(r["peak_roi"])
                deadline = int(r["deadline_ms"]) if r["deadline_ms"] is not None else None
                days = (deadline - opened) / DAY_MS if deadline is not None else None
                ann = roi * 365.0 / max(days, 1.0) if roi is not None and days is not None else None
                day = day_text(opened)
                rel = rels.get(rid)
                if rel is None:
                    rel = rels[rid] = Rel(cls, prov_of(rid), first_opened=opened, kind=kind,
                                          group=sys.intern(group_of(rid, kind)))
                if cases is None:
                    sl = rel
                else:
                    sl = slices.get((rid, cls))
                    if sl is None:
                        sl = slices[(rid, cls)] = Rel(cls, rel.prov, first_opened=opened, kind=kind, group=rel.group)
                    if cls not in rel.classes:
                        rel.classes.append(cls)
                keep = keeps(rel.group)
                # part 1
                n_cls[cls] += 1
                by_day.setdefault(day, Counter())[cls] += 1
                rels_day.setdefault(day, {}).setdefault(cls, set()).add(rid)
                # part 2
                s = sums[cls]
                s[0] += op
                s[1] += pk
                s[2] += js._f(r["tw_profit"]) or 0.0
                s[3] += js._f(r["profit_usd_s"]) or 0.0
                # part 9 (whole)
                if cls in trade:
                    acc = p9.get(rel.group)
                    if acc is None:
                        acc = p9[rel.group] = [0.0, 0.0, array("f"), array("f"), array("b"), array("f")]
                    acc[0] += op
                    acc[1] += pk
                    if roi is not None:
                        acc[2].append(roi)
                # part 3
                pts = delay_points(opened, r["delay_ladders"], r["delays"])
                plans = first.get(wid)
                if not plans:
                    plans = pts[0][1] if pts else ()
                caps_w = tuple(capacity(plans, f, budgets)[1] for f in floors) if plans else ()
                if keep:
                    n_cls_k[cls] += 1
                    d = dists[cls]
                    for m, v in zip(main, (op, pk, edge, roi, proi), strict=True):
                        d[m].add(v)
                    d["days_to_resolution"].add(days)
                    d["annualized_return"].add(ann)
                    if first.get(wid):
                        ladder_from["observe.db (opening)"] += 1
                    elif pts:
                        ladder_from["delay re-evaluation (first)"] += 1
                    else:
                        no_ladder[cls] += 1
                        ladder_from["none"] += 1
                if plans and keep:
                    for f in floors:
                        b, c_, nxt = capacity(plans, f, budgets)
                        cs = cap_sum[cls][f]
                        cs[0] += c_
                        if nxt is None:
                            cs[2] += 1
                        else:
                            cs[1] += nxt
                if cls == "valid" and keep:
                    by_b = {pl[0]: pl for pl in plans}
                    for b in budgets:
                        pl = by_b.get(b)
                        lad_dist.setdefault(f"profit@{b:g}", Dist()).add(pl[2] - pl[1] if pl else None)
                        lad_dist.setdefault(f"roi@{b:g}", Dist()).add((pl[2] - pl[1]) / pl[1] if pl else None)
                    for f, cv in zip(floors, caps_w or (None,) * len(floors), strict=True):
                        lad_dist.setdefault(f"capacity@{f:g}", Dist()).add(cv)
                # part 4a
                censored = not (r["close_reason"] in EVENT_CLOSES or r["end_unseen"] == 1) or closed is None
                if keep:
                    dd = dur[cls]
                    dd[0].append((last_seen - opened) / 1000.0)
                    dd[1].append(1 if censored else 0)
                    dd[2].append(op)
                if cls in trade:
                    acc[3].append((last_seen - opened) / 1000.0)
                    acc[4].append(1 if censored else 0)
                    acc[5].append(op)
                # per relationship (and per relationship and class: the same object without --cases-from)
                for x_ in (rel,) if sl is rel else (rel, sl):
                    x_.windows += 1
                    x_.deadline = deadline
                    for i, v in enumerate((op, pk, js._f(r["tw_profit"]) or 0.0, js._f(r["profit_usd_s"]) or 0.0)):
                        x_.sums[i] += v
                    x_.best_open = max(x_.best_open, op)
                    if pk > x_.best_peak:
                        x_.best_peak = pk
                        x_.best = (op, pk, edge, roi, proi, days, (last_seen - opened) / 1000.0)
                        x_.best_ladder = plans
                        x_.best_capacity = caps_w
                # part 5
                if not keep:
                    pass
                elif roi is None:
                    no_band += 1
                else:
                    bd = bands[bucket_of(roi, BAND_EDGES)]
                    bd["windows"] += 1
                    bd["rids"].add(rid)
                    bd["open"] += op
                    bd["peak"] += pk
                    bd["cls_w"][cls] += 1
                    bd["cls_peak"][cls] += pk
                    bd["dur"].append((last_seen - opened) / 1000.0)
                    if days is not None:
                        bd["days"].append(days)
                    for f, cv in zip(floors, caps_w, strict=False):
                        bd["cap"][f] += cv
                # opportunities: windows whose baskets share a token and whose times intersect
                seq = uf.add()
                opp_peak.append(pk)
                opp_open.append(op)
                opp_cls.append(cls_code[cls])
                opp_day.append(opened // DAY_MS)
                gc = grp_code.get(rel.group)
                if gc is None:
                    gc = grp_code[rel.group] = len(grp_names)
                    grp_names.append(rel.group)
                opp_grp.append(gc)
                toks = tuple(sys.intern(t) for t in str(r["basket_sig"] or "").split(",") if t) or (f"rel:{rid}",)
                for t in toks:
                    st = tok_state.get(t)
                    if st is not None and opened <= st[0]:
                        uf.union(st[1], seq)
                        tok_state[t] = (max(st[0], end), st[1])
                    else:
                        tok_state[t] = (end, seq)
                # part 6: the windows whose basket result can be computed later
                if truth.get(rid) in ("held", "violated", "ambiguous"):
                    resolved_wins.append((wid, rid, cls, cost))
                # part 7: candidates
                if cls in trade and roi is not None and band[0] - _EPS <= roi < band[1]:
                    # of the delay ladders only the last at or before either possible entry time
                    keep = {_last_at(pts, opened + int(round(x * 1000))) for x in (entry_delay_s, first_delay_s)}
                    cands.append(Cand(wid, rid, opened, last_seen, deadline,
                                      int(r["vp_id"]) if r["vp_id"] is not None else None,
                                      toks if not toks[0].startswith("rel:") else (),
                                      [(p_[0], pack(p_[1]), "delay re-evaluation") for p_ in keep if p_ is not None],
                                      uni_event.get(rid, f"rel:{rid}"), prov_of(rid), roi=roi, op=op, pk=pk))
            if truncated:
                break
    finally:
        conn.close()

    period_lo = since_ms if since_ms is not None else lo_seen
    period_hi = until_ms if until_ms is not None else hi_seen
    if period_lo is not None and period_hi is not None and since_ms is None and until_ms is not None:
        period_hi = min(period_hi, until_ms)
    span_days = (period_hi - period_lo) / DAY_MS if period_lo is not None and period_hi is not None \
        and period_hi > period_lo else None

    # ---- opportunities
    best_of: dict[int, int] = {}
    for i in range(len(uf.parent)):
        root = uf.find(i)
        j = best_of.get(root)
        if j is None or opp_peak[i] > opp_peak[j]:
            best_of[root] = i
    opp = {c: [0, 0.0, 0.0] for c in cl}
    opp_by_day: dict[str, Counter[str]] = {}
    opp_p9: Counter[str] = Counter()  # plain valid opportunities by the group of their best window
    for i in best_of.values():
        c = cl[opp_cls[i]]
        if c in trade:
            opp_p9[grp_names[opp_grp[i]]] += 1
        o = opp[c]
        o[0] += 1
        o[1] += opp_open[i]
        o[2] += opp_peak[i]
        opp_by_day.setdefault(day_text(opp_day[i] * DAY_MS), Counter())[c] += 1
    del uf, opp_peak, opp_open, opp_cls, opp_day, tok_state, opp_grp

    # ---- --only: every name must match a relationship of the period; the relationships kept
    if only_set is not None:
        present = Counter(r.group for r in rels.values())
        kinds = {g.split("|")[0] for g in present}
        bad = sorted(n for n in only_set if n not in present and n not in kinds)
        if bad:
            raise UnknownGroup(f"--only: {', '.join(bad)} not in the period; groups present (relationships): "
                               + ", ".join(f"{g} {present[g]}" for g in sorted(present, key=group_key)))
        rels_k = {rid: r for rid, r in rels.items() if keeps(r.group)}
    else:
        rels_k = rels
    # per relationship and class (one per relationship without --cases-from: the relationship itself)
    slices_all = list(slices.values()) if cases is not None else list(rels.values())
    slices_k = slices_all if only_set is None else [x for x in slices_all if keeps(x.group)]

    def vp_class(v: VP) -> str | None:
        r = rels.get(v.rid)
        if r is None:
            return None
        return cases.window_class(v.rid, v.window_id if v.window_id is not None else -1, r.cls) \
            if cases is not None else r.cls

    # ---- part 1
    rels_cls = Counter(r.cls for r in slices_all)
    part1 = {
        "unit": "windows; relationships (with a window in the period); opportunities (windows whose baskets share a "
                "token and whose times [opened, end] intersect, chained: one trade, as the estimators' section 6.3)"
                + ("; a relationship whose windows were classed by their own basket (--cases-from) counts in each "
                   "class it has a window in" if cases is not None else ""),
        "windows": n_windows, "relationships": len(rels), "opportunities": len(best_of),
        "by_class": {c: {"windows": n_cls[c], "relationships": rels_cls[c], "opportunities": opp[c][0]}
                     for c in cl if n_cls[c] or rels_cls[c]},
        "by_day": {d: {c: {"windows": by_day[d][c], "relationships": len(rels_day[d].get(c, ())),
                           "opportunities": opp_by_day.get(d, Counter())[c]}
                       for c in cl if by_day[d][c]} for d in sorted(by_day)},
    }

    # ---- part 2
    best_sum = {c: [0.0, 0.0] for c in cl}
    for r in slices_all:
        best_sum[r.cls][0] += r.best_open
        best_sum[r.cls][1] += r.best_peak
    part2 = {
        "unit": "USDC at the probe budget, after the modelled taker fees",
        "every_window": {c: dict(zip(js.MEASURES, (_r(x) for x in sums[c]), strict=True))
                         for c in cl if n_cls[c]},
        "each_relationship_once_at_its_best": {c: {"open_profit": _r(best_sum[c][0]), "peak_profit": _r(best_sum[c][1])}
                                               for c in cl if rels_cls[c]},
        "each_opportunity_once": {c: {"open_profit": _r(opp[c][1]), "peak_profit": _r(opp[c][2])}
                                  for c in cl if opp[c][0]},
        "rules": {"every_window": "the sum over every window (a standing gap re-opening counts each time)",
                  "each_relationship_once_at_its_best": "per relationship its largest open_profit / peak_profit "
                                                        "over its windows in the period",
                  "each_opportunity_once": "per opportunity (one trade) the window with the largest peak_profit"},
    }

    # ---- part 3
    def per_rel_dist(cls: str) -> dict[str, Any]:
        names = ("open_profit", "peak_profit", "open_edge", "open_roi", "peak_roi")
        ds = {m: Dist() for m in names}
        for r in slices_k:
            if r.cls == cls:
                for m, v in zip(names, r.best[:5], strict=True):
                    ds[m].add(v)
        return {m: ds[m].out(*(_edges(m))) for m in names}

    part3: dict[str, Any] = {
        "unit": "per window: each window; per relationship: its window with the largest peak_profit. Profit in USDC "
                "at the probe budget; open_edge = profit / payout (the gap); returns = profit / cost after fees",
        "probe_budget_usd": settings["probe_budget_usd"],
        "valid": {"per_window": {m: dists["valid"][m].out(*_edges(m)) for m in main},
                  "per_relationship": per_rel_dist("valid"),
                  "ladders_per_window": {k: v.out(*_edges(k)) for k, v in lad_dist.items()},
                  "ladders_per_relationship": _rel_ladders(slices_k, budgets, floors)},
        "other_classes": {c: {"per_window": {m: _compact(dists[c][m]) for m in main},
                              "per_relationship": {m: _compact_vals(
                                  [r.best[i] for r in slices_k if r.cls == c]) for i, m in enumerate(main)}}
                          for c in cl if c != "valid" and n_cls_k[c]},
        "capacity": {"unit": "USDC of cost; per window the cost of the plan at the largest ladder budget whose return "
                             "is at or above the floor (a lower bound: the true capacity lies below the next budget)",
                     "floors": floors, "budgets": budgets,
                     "with_ladder": {c: n_cls_k[c] - no_ladder[c] for c in cl if n_cls_k[c]},
                     "by_class": {c: {f"{f:g}": {"sum_cost": _r(cap_sum[c][f][0], 2),
                                                 "sum_next_budget": _r(cap_sum[c][f][1], 2),
                                                 "windows_at_top_budget": int(cap_sum[c][f][2])} for f in floors}
                                  for c in cl if n_cls_k[c]},
                     "windows_without_ladder": dict(no_ladder), "ladder_from": dict(ladder_from)},
    }

    # ---- part 4: durations, virtual positions, days to resolution
    part4a = {}
    for c in cl:
        if not n_cls_k[c]:
            continue
        secs, cens, w = dur[c]
        part4a[c] = {"windows": len(secs), "censored": int(sum(cens)),
                     "km_s": km_split(sorted(secs[i] for i in range(len(secs)) if not cens[i]),
                                      sorted(secs[i] for i in range(len(secs)) if cens[i])),
                     "profit_weighted_median_s": _wmedian_arrays(secs, w)}
        dur[c] = []
    vps = _read_vps(observe_db, since_ms, until_ms, {c.vp_id for c in cands if c.vp_id is not None})
    hi_data = period_hi if period_hi is not None else 0
    need_marks = {v.id for v in vps.values() if v.rid in rels_k and any(x not in MILESTONES for x in pocket_shares)}
    # capital model entries (needs the first window ever of each candidate relationship)
    firsts = _first_ever(observe_db, {c.rid for c in cands})
    for c in cands:
        c.entry = c.opened + int(round((first_delay_s if firsts.get(c.rid) == c.id else entry_delay_s) * 1000))
    # ---- when the payout of a held trade arrives (part 4e, part 7): the resolution seen by the recorder
    rel_pos = _resolved_by_rel(observe_db, set(rels))
    rel_seen: dict[str, tuple[int, str]] = {rid: (t, "relationship_positions") for rid, t in rel_pos.items()}
    for rid, t in truth_seen.items():
        if rid in rels and rid not in rel_seen:
            rel_seen[rid] = (t, "truth")
    settle = settle_table(rels_k, rel_seen, period_hi)
    settle_ms, settle_basis = settle_delay(settle, settle_h)
    # part 9 stays whole: its runs take D over every relationship (the same D without --only)
    settle_ms_all = settle_ms if only_set is None else settle_delay(settle_table(rels, rel_seen, period_hi),
                                                                    settle_h)[0]
    settle["settle_h_used"] = _r(settle_ms / HOUR_MS, 4)
    settle["settle_basis"] = settle_basis
    for c in cands:  # the best source after the entry: its own position, its relationship's, its truth row
        v = vps.get(c.vp_id) if c.vp_id is not None else None
        for t, src in ((v.resolved if v is not None else None, "own_position"),
                       (rel_pos.get(c.rid), "relationship_positions"), (truth_seen.get(c.rid), "truth")):
            if t is not None and t > c.entry:
                c.seen, c.seen_from = t, src
                break
    _ladders_at_entry(observe_db, cands)
    want_ladder = {c.id: c.entry for c in cands if day_text(c.entry) in gone or day_text(c.opened) in gone}
    want_marks = need_marks | ({c.vp_id for c in cands if c.vp_id is not None}
                               if any(r[0] == "narrow" for r in exits) else set())
    mark_days = {d: names for d, names in gone.items()}
    fd = read_detail_files(detail_dirs, mark_days, want_ladder, want_marks) if gone else FileDetail()
    for c in cands:
        _final_plans(c, fd)
    marks = Marks(observe_db, fd.marks)
    try:
        part4b = _pocket(vps, rels_k, pocket_shares, hi_data, marks, vp_class)
        part4 = {"durations": {"unit": "windows; seconds from opening to the last sighting; censored = not closed "
                                       "'gone' (still open, loss of tracking, market end): Kaplan-Meier",
                               "by_class": part4a},
                 "time_to_pocket": part4b,
                 "days_to_resolution": {"unit": "windows; days from opening to the resolution date (deadline_ms); "
                                                "annualized = open_roi * 365 / max(days, 1)",
                                        "valid": {m: dists["valid"][m].out(*_edges(m))
                                                  for m in ("days_to_resolution", "annualized_return")},
                                        "other_classes": {c: {m: _compact(dists[c][m]) for m in
                                                              ("days_to_resolution", "annualized_return")}
                                                          for c in cl if c != "valid" and n_cls_k[c]}},
                 "side_by_side": _side_by_side(vps, rels_k, pocket_shares, hi_data, marks, vp_class),
                 "settle_delay": settle}

        # ---- part 5
        part5 = {"unit": "windows by their open_roi band; relationships by each window (a relationship can be in "
                         "several bands); truth per relationship of the band",
                 "windows_without_return": no_band, "floors": floors, "bands": []}
        for name, bd in zip(BAND_NAMES, bands, strict=True):
            tr = Counter(truth.get(r, "no_truth_row") for r in bd["rids"])
            part5["bands"].append({
                "band": name, "windows": bd["windows"], "relationships": len(bd["rids"]),
                "open_profit": _r(bd["open"]), "peak_profit": _r(bd["peak"]),
                "class_share_windows": {c: _share(bd["cls_w"][c], bd["windows"]) for c in cl if bd["cls_w"][c]},
                "class_share_peak": {c: _share(bd["cls_peak"][c], bd["peak"]) for c in cl if bd["cls_w"][c]},
                "truth": dict(tr), "duration_s_median": js._median(bd["dur"]),
                "days_to_resolution_median": js._median(bd["days"]),
                "capacity_sum": {f"{f:g}": _r(v, 2) for f, v in bd["cap"].items()}})
        del bands
        near = [{"windows": 0, "rids": set(), "open": 0.0, "peak": 0.0, "dur": [], "roi": [], "open_at_entry": 0}
                for _ in TTD_NAMES]
        # parts 5b and 7 take the candidates inside --only; part 9 all of them
        cands_k = cands if only_set is None else [c for c in cands if keeps(rels[c.rid].group)]
        for c in cands_k:  # the capital model's candidates: exactly the plain valid windows inside the band
            x = near[ttd_bucket(c.deadline, c.opened)]
            x["windows"] += 1
            x["rids"].add(c.rid)
            x["open"] += c.op
            x["peak"] += c.pk
            x["dur"].append((c.end - c.opened) / 1000.0)
            x["roi"].append(c.roi)
            x["open_at_entry"] += c.end >= c.entry
        part5["in_band_by_time_to_deadline"] = {
            "unit": f"{_traded(trade)} windows with {band[0]:g} <= open_roi < {band[1]:g} (part 7's candidates), by the "
                    "time from their opening to the deadline (deadline_ms); still open at entry = last seen at or "
                    "after the model's entry time (the complement of closed_before_entry)",
            "rows": [{"bucket": name, "windows": x["windows"], "relationships": len(x["rids"]),
                      "open_profit": _r(x["open"]), "peak_profit": _r(x["peak"]),
                      "duration_s_median": js._median(x["dur"]), "open_roi_median": js._median(x["roi"]),
                      "open_at_entry": x["open_at_entry"]} for name, x in zip(TTD_NAMES, near, strict=True)]}
        del near

        # ---- part 6
        part6 = _truth_part(observe_db, catalog, verdicts, rels, truth, outcomes, resolved_wins, vps, class_of,
                            largest, vp_class)

        # ---- part 7
        cands.sort(key=lambda c: (c.entry, c.opened, c.id))
        if cands_k is not cands:
            cands_k.sort(key=lambda c: (c.entry, c.opened, c.id))
        lo7 = period_lo if period_lo is not None else 0
        hi7 = period_hi if period_hi is not None else lo7

        def run(k: float, cap: float, rule: tuple[str, float | None], md: float | None) -> dict[str, Any]:
            ce = cap_per_event if cap_per_event is not None else 2 * cap
            return simulate(cands_k, vps, SimParams(k, cap, ce, rule, lo7, hi7, band[0], md, settle_ms), marks)

        k_table: dict[str, list[dict[str, Any]]] = {}
        cap_table: dict[str, list[dict[str, Any]]] = {}
        errors: dict[str, list[dict[str, Any]]] = {}
        sat_trades: list[dict[str, Any]] = []
        p9_trades: dict[str, list[dict[str, Any]]] = {}  # part 9: per exit rule the K = inf run over every candidate
        finite = [k for k in capitals if math.isfinite(k)]
        top_at = {min(finite)} if finite else set()
        top_at |= {k for k in capitals if not math.isfinite(k)}
        for rule in exits:
            name = exit_name(rule)
            k_table[name] = []
            for k in capitals:
                res = run(k, cap_per_rel, rule, max_days)
                if rule == exits[0] and math.isinf(k):
                    sat_trades = res["_trades"]
                if math.isinf(k) and only_set is None:
                    p9_trades[name] = res["_trades"]
                errors.setdefault(name, []).append({"capital": res["capital"], "basis": res["basis"],
                                                    "rows": error_rows(res["_trades"], error_rates, seed, span_days,
                                                                       res["_key"])})
                row = _public(res)
                if k in top_at:  # what the headline rests on: the smallest finite K and K = inf
                    row["top_relationships"] = top_relationships(res["_trades"], res["_key"])
                k_table[name].append(row)
        # the strategy table: at each finite K, the max-days sweep for every exit rule; the text shows
        # the best exit rule's rows, "best" names the row with the highest return on K per month
        sweep: dict[str, dict[str, list[dict[str, Any]]]] = {}
        for k in finite:
            sweep[_k(k)] = {exit_name(rule): [_public(run(k, cap_per_rel, rule, md)) for md in max_days_sweep]
                            for rule in exits}
        # the caps table: at each finite K, at the max days of that K's best line of the exit rule (a
        # cap compared where long holds starve everything else looks worse for the wrong reason);
        # --max-days given: that
        cap_md: dict[str, dict[str, str]] = {}
        for rule in exits:
            name = exit_name(rule)
            mds: list[float | None] = []
            for k in capitals:
                md = max_days
                if max_days is None and math.isfinite(k):
                    best = _best_row({name: sweep[_k(k)][name]})
                    md = parse_max_days(best["max_days"]) if best else None
                mds.append(md)
            cap_md[name] = {_k(k): max_days_name(md) for k, md in zip(capitals, mds, strict=True)}
            cap_table[name] = [_public(run(k, cap, rule, md)) for cap in caps
                               for k, md in zip(capitals, mds, strict=True)]
        tops = [t for rows in k_table.values() for row in rows for t in row.get("top_relationships", ())]
        qs = _questions(catalog, sorted({t["rid"] for t in tops}))
        for t in tops:
            st = strata.get(t["rid"])
            rel = rels.get(t["rid"])
            t["shape"] = st.split("|")[0] if st and len(st.split("|")) == 3 else \
                ("partition" if rel is not None and rel.kind == "negrisk_partition" else "unknown")
            t["questions"] = qs.get(t["rid"], [])
        n_trade_marks = marks.queries
        for rule in exits:  # part 9's K = inf runs when part 7 has none over every candidate
            if exit_name(rule) not in p9_trades:
                ce = cap_per_event if cap_per_event is not None else 2 * cap_per_rel
                p9_trades[exit_name(rule)] = simulate(cands, vps, SimParams(
                    math.inf, cap_per_rel, ce, rule, lo7, hi7, band[0], max_days, settle_ms_all), marks)["_trades"]
    finally:
        marks.close()
    lad_src = Counter(c.plans_from for c in cands_k)
    part7 = {
        "rule": f"{_traded(trade)} windows with {band[0]:g} <= open_roi < {band[1]:g}; entered {entry_delay_s:g} s after "
                f"opening ({first_delay_s:g} s for a relationship's first window ever); one position per relationship "
                f"and per basket token at a time; the plan taken returns at least {band[0]:g}"
                + (f"; resolution date at most {max_days:g} days after entry" if max_days is not None else ""),
        "basis": BASIS_TEXT,
        "band": list(band), "entry_delay_s": entry_delay_s, "first_delay_s": first_delay_s,
        "cap_per_rel": cap_per_rel, "cap_per_event": cap_per_event if cap_per_event is not None else "2 x cap",
        "max_days": max_days_name(max_days), "max_days_sweep": [max_days_name(d) for d in max_days_sweep],
        "period_days": _r(span_days, 3), "candidates": len(cands_k), "ladder_at_entry_from": dict(lad_src),
        "by_capital": k_table, "saturation": {n: saturation_point(rows) for n, rows in k_table.items()},
        "strategy": {k: {"rows": rows, "best_exit": _best_exit(rows), "best": _best_row(rows)}
                     for k, rows in sweep.items()},
        "by_cap": cap_table, "by_cap_max_days": cap_md,
        "by_cap_rule": "at each finite K the max days of that K's best strategy line of the exit rule"
                       if max_days is None else f"at --max-days {max_days:g}",
        "settle_h": _r(settle_ms / HOUR_MS, 4), "settle_basis": settle_basis,
        "release_rule": RELEASE_TEXT,
        "judge_error": errors, "error_seed": seed,
        "mark_queries": n_trade_marks, "limits": list(LIMITS),
        **({"trade_classes": list(trade)} if trade != ("valid",) else {}),
    }

    # ---- part 8
    part8: dict[str, Any] = {"unit": "per provenance group (study judge's groups): windows, relationships, sums in "
                                     "USDC; saturation profit per 30 days of the first exit rule at K = the largest "
                                     "capital, cap per relationship as part 7", "groups": {}}
    groups: dict[str, dict[str, Any]] = {}
    for r in rels_k.values():
        g = groups.setdefault(r.prov, {"relationships": 0, "windows": 0, "valid_relationships": 0, "peak_profit": 0.0,
                                       "valid_peak_profit": 0.0, "valid_best_peak": 0.0, "saturation_profit_30d": 0.0})
        g["relationships"] += 1
        g["windows"] += r.windows
        g["peak_profit"] += r.sums[1]
    for r in slices_k:
        if r.cls == "valid":
            g = groups[r.prov]
            g["valid_relationships"] += 1
            g["valid_peak_profit"] += r.sums[1]
            g["valid_best_peak"] += r.best_peak
    scale = MONTH_DAYS / span_days if span_days else 0.0
    for t in sat_trades:
        g = groups.get(t["prov"])
        if g is not None:
            g["saturation_profit_30d"] += t["profit"] * scale
    part8["groups"] = {k: {kk: _r(vv) if isinstance(vv, float) else vv for kk, vv in v.items()}
                       for k, v in sorted(groups.items())}

    part9 = by_kind_and_shape(p9, opp_p9, rels, cands, p9_trades, span_days, slices_all, trade, cl)
    only_meta = None
    if only_set is not None:
        only_meta = {"groups": sorted(only_set, key=lambda g: (group_key(g), g)),
                     "parts": "3, 4, 5, 7, 8 (parts 1, 2, 6, 9 whole)",
                     "valid_relationships": sum(1 for r in slices_k if r.cls == "valid"),
                     "valid_relationships_all": rels_cls["valid"],
                     "valid_windows": n_cls_k["valid"], "valid_windows_all": n_cls["valid"],
                     "relationships": len(rels_k), "windows": sum(n_cls_k.values())}

    files_meta = None
    if file_info is not None:
        before = file_info.pop("_before")
        changed = Counter()
        for rid, old in before.items():
            new = verdicts.get(rid)
            if old is None or new is None or old.verdict != new.verdict:
                changed[f"{old.verdict if old else 'none'} -> {new.verdict if new else 'none'}"] += 1
        files_meta = {**file_info, "changed": dict(changed)}
    return {
        "observe_uid": uid, "catalog": str(catalog) if catalog is not None else None, "only": only_meta,
        "relationships_judged": len(verdicts), "doubtful_roi": doubtful_roi, "verdicts_from_files": files_meta,
        "period": {"since_ms": since_ms, "until_ms": until_ms, "from_ms": period_lo, "to_ms": period_hi,
                   "days": _r(span_days, 3), "windows_read": n_windows, "truncated": truncated,
                   "max_windows": max_windows},
        "settings": settings, "absent": absent,
        "memory": {"window_rows_held_max": held_max, "candidates_kept": len(cands),
                   "resolved_windows_kept": len(resolved_wins), "relationships_kept": len(rels)},
        "detail": {"rolled_off_days": sorted(gone), "days": fd.days, "files_read": len(fd.files_read),
                   "errors": fd.errors},
        "part1": part1, "part2": part2, "part3": part3, "part4": part4, "part5": part5, "part6": part6,
        "part7": part7, "part8": part8, "part9": part9,
        **({"cases_from": _cases_meta(cases, n_cls)} if cases is not None else {}),
    }


def _p9_row(rels_n: int, opps: int, acc: Sequence[Any], best: Sequence[float], inband: Sequence[float],
            sat: Mapping[str, Sequence[float]], scale: float | None) -> dict[str, Any]:
    """One line of part 9: ``acc`` = (open sum, peak sum, returns, seconds, censored, open_profit)."""
    op, pk, rois, secs, cens, w = acc
    q = quantiles(rois)
    km = km_split(sorted(secs[i] for i in range(len(secs)) if not cens[i]),
                  sorted(secs[i] for i in range(len(secs)) if cens[i]))
    still = {}
    for t in OPEN_AT_S:
        known = sum(1 for i in range(len(secs)) if not cens[i] or secs[i] >= t)
        n_open = sum(1 for x in secs if x >= t)
        still[f"{t}s"] = {"open": n_open, "known": known, "share": _share(n_open, known)}
    return {"relationships": rels_n, "windows": len(secs), "opportunities": opps,
            "open_profit": _r(op), "peak_profit": _r(pk),
            "best_open_profit": _r(best[0]), "best_peak_profit": _r(best[1]),
            "open_roi_p50": q["p50"], "open_roi_p90": q["p90"],
            "duration_km_s": {k: km[k] for k in ("p50", "p75", "p90")}, "censored": int(sum(cens)),
            "profit_weighted_median_s": _wmedian_arrays(secs, w), "still_open": still,
            "in_band": {"windows": int(inband[0]), "open_profit": _r(inband[1]), "open_at_entry": int(inband[2])},
            "saturation_30d": {name: {"profit_30d": _r(v[0] * scale) if scale is not None else None, "trades": int(v[1])}
                               for name, v in sat.items()}}


def by_kind_and_shape(p9: Mapping[str, Sequence[Any]], opps: Mapping[str, int], rels: Mapping[str, Rel],
                      cands: Sequence[Cand], trades: Mapping[str, Sequence[Mapping[str, Any]]],
                      span_days: float | None, slices: Iterable[Rel] | None = None,
                      traded: Sequence[str] = ("valid",), classes: Sequence[str] = CLASSES) -> dict[str, Any]:
    """Part 9: the plain valid class (``traded``: the classes part 7 trades) by the kind|shape group
    of its relationships (always over every relationship, whatever ``--only``), and the judge's
    rejects by the same groups. ``slices``: per relationship and class (--cases-from), else ``rels``."""
    slices = list(rels.values()) if slices is None else list(slices)
    groups = sorted(p9, key=group_key)
    n_rel: Counter[str] = Counter()
    best = {g: [0.0, 0.0] for g in groups}
    for r in slices:
        if r.cls in traded and r.group in best:
            n_rel[r.group] += 1
            best[r.group][0] += r.best_open
            best[r.group][1] += r.best_peak
    inband = {g: [0, 0.0, 0] for g in groups}
    for c in cands:
        x = inband.get(rels[c.rid].group)
        if x is not None:
            x[0] += 1
            x[1] += c.op
            x[2] += c.end >= c.entry
    sat = {g: {name: [0.0, 0] for name in trades} for g in groups}
    for name, ts in trades.items():
        for t in ts:
            x = sat.get(rels[t["rid"]].group)
            if x is not None:
                x[name][0] += t["profit"]
                x[name][1] += 1
    scale = MONTH_DAYS / span_days if span_days else None
    rows = {g: _p9_row(n_rel[g], opps.get(g, 0), p9[g], best[g], inband[g], sat[g], scale) for g in groups}
    tot_acc = [sum(p9[g][0] for g in groups), sum(p9[g][1] for g in groups),
               *(sum((p9[g][i] for g in groups), array(p9[groups[0]][i].typecode)) if groups else array("f")
                 for i in range(2, 6))]
    total = _p9_row(sum(n_rel.values()), sum(opps.get(g, 0) for g in groups), tot_acc,
                    [sum(b[0] for b in best.values()), sum(b[1] for b in best.values())],
                    [sum(x[i] for x in inband.values()) for i in range(3)],
                    {name: [sum(sat[g][name][i] for g in groups) for i in range(2)] for name in trades}, scale)
    rejects: dict[str, dict[str, dict[str, Any]]] = {}
    for cls in (*(c for c in CASE_CLASSES if c in classes and c not in traded), "invalid", "valid_doubtful"):
        per: dict[str, list[float]] = {}
        for r in slices:
            if r.cls == cls:
                x = per.setdefault(r.group, [0, 0, 0.0])
                x[0] += 1
                x[1] += r.windows
                x[2] += r.sums[1]
        if per:
            rows_c = {g: per[g] for g in sorted(per, key=group_key)}
            rows_c["total"] = [sum(x[i] for x in per.values()) for i in range(3)]
            rejects[cls] = {g: {"relationships": int(x[0]), "windows": int(x[1]), "peak_profit": _r(x[2])}
                            for g, x in rows_c.items()}
    return {
        "unit": ("" if tuple(traded) == ("valid",) else f"traded classes ({', '.join(traded)}): ")
                + "plain valid relationships with a window in the period by group kind|shape (kind from "
                "obs_windows.kind: cross_event, intra_event, negrisk_partition, else unknown; shape from the panel "
                "stratum as study judge: ladder, pair, other; partition for a negRisk partition; else unknown); "
                "USDC at the probe budget; always every relationship (not restricted by --only)",
        "rules": {"opportunities": "part 1's opportunities of the plain valid class, by the group of their window "
                                   "with the largest peak_profit",
                  "duration": "as part 4a: Kaplan-Meier over the windows, censored = not closed 'gone'",
                  "still_open": "windows whose last sighting is at least t after their opening, over the windows "
                                "whose fate at t is known: a censored window seen for less than t is left out",
                  "in_band": "part 7's candidates (the band, plain valid); open at entry = last seen at or after "
                             "the model's entry time",
                  "saturation_30d": "per exit rule the capital model at K = inf over every candidate (booked, as "
                                    "part 8's sat./30d), the trades on the group's relationships, x 30 / days"},
        "days_of_data": _r(span_days, 3), "exits": list(trades), "groups": rows, "total": total,
        "rejects": rejects,
    }


def _traded(trade: Sequence[str]) -> str:
    """How part 7 names the windows it trades (unchanged for plain valid only)."""
    return "plain valid" if tuple(trade) == ("valid",) else "plain valid, " + ", ".join(c for c in trade if c != "valid")


def _cases_meta(cases: js.CaseRead, n_cls: Mapping[str, int]) -> dict[str, Any]:
    """What --cases-from read and re-classed (the study judge's table has the relationships)."""
    return {**{k: v for k, v in cases.info.items() if k != "files"}, "files": cases.info["files"],
            "windows_by_class": {c: int(n_cls[c]) for c in ALL_CLASSES if n_cls.get(c)},
            "relationships_reclassed": sorted(cases.reclassed)[:200]}


RELEASE_TEXT = ("a held trade's capital comes back when its payout arrives: the resolution seen by the recorder "
                "after the entry (the trade's own virtual position's resolved_ms, else the latest resolved_ms of its "
                "relationship's positions, else its truth row's learned_ms); not seen: max(deadline, entry) + D; a "
                "deadline + D already past at the end of the data with nothing seen: the end of the data + D (still "
                "locked at the end); no deadline and nothing seen: locked for good")
BASIS_TEXT = ("per-month figures: at a finite K the ACCRUED profit (a hold trade's gain accrues evenly from entry to "
              "its payout (the release below) and only the part inside the period counts; a sold trade counts whole), because "
              "capital locked past the end of the data cannot earn again; at K = inf the BOOKED profit (each trade's "
              "whole gain when entered), because without a capital limit it measures the flow of opportunities")


def _public(res: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in res.items() if not k.startswith("_")}


def _best_exit(rows: Mapping[str, Sequence[Mapping[str, Any]]]) -> str | None:
    """The exit rule whose best sweep row returns most on K per month."""
    best = _best_row(rows)
    return best["exit"] if best else None


def _best_row(rows: Mapping[str, Sequence[Mapping[str, Any]]]) -> dict[str, Any] | None:
    cand = [r for rs in rows.values() for r in rs if r["return_on_capital_30d"] is not None]
    b = max(cand, key=lambda r: r["return_on_capital_30d"], default=None)
    return None if b is None else {k: b[k] for k in ("exit", "max_days", "cap_per_rel", "capital", "trades",
                                                     "profit_30d", "return_on_capital_30d", "mean_lock_days",
                                                     "capital_locked_at_end", "days_of_data")}


def _edges(m: str) -> tuple[Sequence[float], Sequence[str]]:
    if m.startswith(("open_profit", "peak_profit", "profit@", "capacity@")):
        return USD_EDGES, USD_NAMES
    if m.startswith("days"):
        return DAYS_EDGES, DAYS_NAMES
    return BAND_EDGES, BAND_NAMES


def _compact(d: Dist) -> dict[str, Any]:
    q = quantiles(d.values)
    return {"n": len(d.values), "missing": d.missing, "sum": _r(d.total), "p50": q["p50"], "p90": q["p90"],
            "max": q["max"]}


def _compact_vals(vals: Iterable[float | None]) -> dict[str, Any]:
    d = Dist()
    for v in vals:
        d.add(v)
    return _compact(d)


def _rel_ladders(rels: Iterable[Rel], budgets: Sequence[float], floors: Sequence[float]) -> dict[str, Any]:
    ds: dict[str, Dist] = {}
    for r in rels:
        if r.cls != "valid":
            continue
        by_b = {pl[0]: pl for pl in r.best_ladder}
        for b in budgets:
            pl = by_b.get(b)
            ds.setdefault(f"profit@{b:g}", Dist()).add(pl[2] - pl[1] if pl else None)
            ds.setdefault(f"roi@{b:g}", Dist()).add((pl[2] - pl[1]) / pl[1] if pl else None)
        for f, cv in zip(floors, r.best_capacity or (None,) * len(floors), strict=True):
            ds.setdefault(f"capacity@{f:g}", Dist()).add(cv)
    return {k: v.out(*_edges(k)) for k, v in ds.items()}


def _read_vps(observe_db: str | Path, since_ms: int | None, until_ms: int | None, extra: set[int]) -> dict[int, VP]:
    """The virtual positions opened in the period, and those named in ``extra`` (the capital model's
    windows may link to a position opened earlier)."""
    out: dict[int, VP] = {}
    conn = _readonly(observe_db)
    try:
        if not js._columns(conn, "obs_vpositions"):
            return out
        cond, params = [], []
        if since_ms is not None:
            cond.append("opened_ms >= ?")
            params.append(int(since_ms))
        if until_ms is not None:
            cond.append("opened_ms < ?")
            params.append(int(until_ms))
        rows: Iterable[sqlite3.Row] = js._chunks(conn, "obs_vpositions", _VP_COLS, " AND ".join(cond), params, key="id")
        for r in rows:
            out[int(r["id"])] = _vp(r)
        missing = sorted(extra - set(out))
        for i in range(0, len(missing), _IN):
            part = missing[i:i + _IN]
            marks = ",".join("?" * len(part))
            for r in js._chunks(conn, "obs_vpositions", _VP_COLS, f"id IN ({marks})", part, key="id"):
                out[int(r["id"])] = _vp(r)
    finally:
        conn.close()
    return out


def _vp(r: Mapping[str, Any]) -> VP:
    stops = [int(r[c]) for c in ("resolved_ms", "closed_ms", "awaiting_ms") if r[c] is not None]
    return VP(int(r["id"]), str(r["relationship_id"]), int(r["opened_ms"]),
              int(r["window_id"]) if r["window_id"] is not None else None, js._f(r["entry_cost"]),
              js._f(r["guaranteed_payout"]), int(r["deadline_ms"]) if r["deadline_ms"] is not None else None,
              {x: (int(r[c]) if r[c] is not None else None) for x, c in MILESTONES.items()},
              min(stops) if stops else None, int(r["resolved_ms"]) if r["resolved_ms"] is not None else None,
              js._f(r["final_payout"]))


def _first_ever(observe_db: str | Path, rids: set[str]) -> dict[str, int]:
    """Each relationship's first window ever recorded (its id), over the whole run."""
    out: dict[str, int] = {}
    if not rids:
        return out
    conn = _readonly(observe_db)
    try:
        ids = sorted(rids)
        for i in range(0, len(ids), _IN):
            part = ids[i:i + _IN]
            marks = ",".join("?" * len(part))
            for r in conn.execute(f"SELECT relationship_id, id, MIN(opened_ms) FROM obs_windows "  # noqa: S608
                                  f"WHERE relationship_id IN ({marks}) GROUP BY relationship_id", part):
                out[str(r[0])] = int(r[1])
    finally:
        conn.close()
    return out


def _ladders_at_entry(observe_db: str | Path, cands: Sequence[Cand]) -> None:
    """The last ``obs_ladders`` row at or before each candidate's entry, where observe.db has it
    (one indexed statement per candidate), into the candidate's points."""
    if not cands:
        return
    conn = _readonly(observe_db)
    try:
        if not js._columns(conn, "obs_ladders"):
            return
        for c in cands:
            row = conn.execute("SELECT ts_ms, ladder FROM obs_ladders WHERE window_id = ? AND ts_ms <= ? "
                               "ORDER BY ts_ms DESC LIMIT 1", (c.id, c.entry)).fetchone()
            if row is not None:
                c.points.append((int(row[0]), pack(ladder_plans(row[1])), "observe.db ladder"))
    finally:
        conn.close()


def _final_plans(c: Cand, fd: FileDetail) -> None:
    """The plans at entry: the last recorded point at or before it, among observe.db's ladder rows,
    the detail files' and the delay re-evaluations (a step function)."""
    got = fd.ladders.get(c.id)
    pts = list(c.points)
    if got is not None:
        pts.append((got[0], pack(got[1]), "detail file ladder"))
    best = None
    for t, pl, src in sorted(pts, key=lambda x: x[0]):
        if t <= c.entry and pl:
            best = (pl, src)
    if best is None:
        c.plans, c.plans_from = array("d"), "none"
    else:
        c.plans, c.plans_from = best[0], best[1]
    c.points = []  # no longer needed


def _pocket(vps: Mapping[int, VP], rels: Mapping[str, Rel], shares: Sequence[float], hi: int,
            marks: Marks, cls_of: Any = None) -> dict[str, Any]:
    """Part 4b: per position opened in the period on a relationship with a window, the time from
    its opening until its bid-side value reached cost + x * (payout - cost)."""
    out: dict[str, Any] = {"unit": "virtual positions opened in the period (each at observe.vp_budget_usd); "
                                   "seconds from the position's opening",
                           "positions": 0, "positions_by_class": {}, "budget_cost": {}, "by_class": {}}
    per: dict[str, dict[float, tuple[list[float], list[tuple[float, bool]], Counter[str]]]] = {}
    costs: list[float] = []
    for v in vps.values():
        rel = rels.get(v.rid)
        if rel is None or v.cost is None or v.payout is None:
            continue
        cls = cls_of(v) if cls_of is not None else rel.cls  # --cases-from: the class of the position's window
        out["positions"] += 1
        out["positions_by_class"][cls] = out["positions_by_class"].get(cls, 0) + 1
        costs.append(v.cost)
        seen_to = v.stop if v.stop is not None else hi
        for x in shares:
            got, km, why = per.setdefault(cls, {}).setdefault(x, ([], [], Counter()))
            if x in MILESTONES:
                ms = v.ms_to.get(x)
            else:
                t = marks.first(v.id, v.opened, seen_to + 1, v.cost + x * (v.payout - v.cost))
                ms = t - v.opened if t is not None else None
            if ms is not None:
                got.append(ms / 1000.0)
                km.append((ms / 1000.0, False))
            else:
                why["resolved first" if v.resolved is not None else "stopped being marked" if v.stop is not None
                    else "still open at the end"] += 1
                km.append((max(0.0, (seen_to - v.opened) / 1000.0), True))
    q = quantiles(costs)
    out["budget_cost"] = {"p50": q["p50"], "max": q["max"]}
    for cls, by_x in per.items():
        out["by_class"][cls] = {f"{x:g}": {"reached": len(g), "never": sum(w.values()), "never_why": dict(w),
                                           "share_never": _share(sum(w.values()), len(g) + sum(w.values())),
                                           "quantiles_s": quantiles(g) if cls == "valid" else
                                           {k: quantiles(g)[k] for k in ("p50", "p90", "max")},
                                           "histogram": histogram(g, SEC_EDGES, SEC_NAMES) if cls == "valid" else None,
                                           "km_s": km_quantiles(km, (0.5, 0.9))}
                                for x, (g, km, w) in sorted(by_x.items())}
    out["source"] = "milestones of obs_vpositions (kept for the whole run) for x in 0, 0.25, 0.5, 0.75, 0.9, 1; " \
                    "other x from obs_vp_marks (observe.db, then the detail files of rolled-off days)"
    return out


def _side_by_side(vps: Mapping[int, VP], rels: Mapping[str, Rel], shares: Sequence[float], hi: int,
                  marks: Marks, cls_of: Any = None) -> dict[str, Any]:
    """Part 4d: per class, the return per day of capital locked: "hold" (gain / cost over the days
    to the resolution date) against "sell when it narrows" (x * gain / cost over the time to x, the
    position held to the resolution date when it never got there), over the same positions."""
    out: dict[str, Any] = {"unit": "virtual positions with a known resolution date; aggregate = sum of profit / sum "
                                   "of cost x days locked; median of each position's own return per day",
                           "by_class": {}}
    for cls in ALL_CLASSES:
        rows = [v for v in vps.values() if (r := rels.get(v.rid)) is not None
                and (cls_of(v) if cls_of is not None else r.cls) == cls
                and v.cost and v.payout is not None and v.deadline is not None and v.deadline > v.opened]
        if not rows:
            continue
        res: dict[str, Any] = {"positions": len(rows)}
        num = sum(v.payout - v.cost for v in rows)
        den = sum(v.cost * (v.deadline - v.opened) / DAY_MS for v in rows)
        res["hold"] = {"aggregate_per_day": _r(num / den, 6) if den > 0 else None,
                       "median_per_day": js._median([((v.payout - v.cost) / v.cost) / ((v.deadline - v.opened) / DAY_MS)
                                                     for v in rows])}
        for x in shares:
            n2 = d2 = 0.0
            each = []
            reached = 0
            for v in rows:
                gain = v.payout - v.cost
                if x in MILESTONES:
                    ms = v.ms_to.get(x)
                else:
                    seen_to = v.stop if v.stop is not None else hi
                    t = marks.first(v.id, v.opened, seen_to + 1, v.cost + x * gain)
                    ms = t - v.opened if t is not None else None
                if ms is not None and v.opened + ms < v.deadline:
                    g, days = x * gain, max(ms, 1000) / DAY_MS
                    reached += 1
                else:
                    g, days = gain, (v.deadline - v.opened) / DAY_MS
                n2 += g
                d2 += v.cost * days
                each.append((g / v.cost) / days)
            res[f"narrow:{x:g}"] = {"aggregate_per_day": _r(n2 / d2, 6) if d2 > 0 else None,
                                    "median_per_day": js._median(each), "sold": reached,
                                    "held_to_resolution": len(rows) - reached}
        out["by_class"][cls] = res
    out["rule"] = "a sale takes at least 1 s; profit x * gain when sold, the whole gain when held"
    return out


def _confidence(catalog: str | Path | None, uid: str | None, rids: Sequence[str]) -> dict[str, str | None]:
    out: dict[str, str | None] = {}
    if catalog is None or not rids or not Path(catalog).expanduser().is_file():
        return out
    conn = _readonly(catalog)
    try:
        if "confidence" not in js._columns(conn, "verification_results"):
            return out
        for i in range(0, len(rids), _IN):
            part = list(rids[i:i + _IN])
            marks = ",".join("?" * len(part))
            for r in conn.execute(f"SELECT rid, confidence FROM verification_results WHERE rid IN ({marks}) "  # noqa: S608
                                  "AND verdict IS NOT NULL ORDER BY done_ms", part):
                out[str(r[0])] = r[1]
    finally:
        conn.close()
    return out


def _window_traits(observe_db: str | Path, wids: Sequence[int]) -> Iterator[tuple[int, Any]]:
    conn = _readonly(observe_db)
    try:
        for i in range(0, len(wids), _IN):
            part = list(wids[i:i + _IN])
            marks = ",".join("?" * len(part))
            for r in conn.execute(f"SELECT id, traits FROM obs_windows WHERE id IN ({marks})", part):  # noqa: S608
                try:
                    yield int(r[0]), json.loads(r[1]) if r[1] else None
                except ValueError:
                    yield int(r[0]), None
    finally:
        conn.close()


def basket_payout(traits: Any, outcomes: Mapping[str, tuple[float | None, float | None]]) -> float | None:
    """What the window's basket (``traits.legs``: alias, outcome, shares) paid at the resolved
    outcomes (alias -> (yes, no) final prices); None when a leg's market or price is unknown."""
    legs = traits.get("legs") if isinstance(traits, dict) else None
    if not isinstance(legs, dict) or not legs.get("alias"):
        return None
    total = 0.0
    for alias, outcome, shares in zip(legs.get("alias") or (), legs.get("outcome") or (), legs.get("shares") or (),
                                      strict=False):
        sh = js._f(shares)
        o = outcomes.get(str(alias))
        if sh is None or o is None:
            return None
        side = str(outcome).strip().upper()
        price = o[0] if side == "YES" else o[1] if side == "NO" else None
        if price is None:
            return None
        total += sh * price
    return total


def _truth_part(observe_db: str | Path, catalog: str | Path | None, verdicts: Mapping[str, Verdict],
                rels: Mapping[str, Rel], truth: Mapping[str, str],
                outcomes: Mapping[str, Mapping[str, tuple[float | None, float | None]]],
                resolved_wins: Sequence[tuple[int, str, str, float | None]], vps: Mapping[int, VP],
                class_of: Any, largest: Mapping[str, tuple[float, float | None]],
                vp_class: Any = None) -> dict[str, Any]:
    states = ("held", "violated", "ambiguous", "consistent_so_far", "no_truth_row")
    with_win: dict[str, Counter[str]] = {}
    for rid, r in rels.items():
        for c in classes_of(r):  # --cases-from: in each class it has a window in
            with_win.setdefault(c, Counter())[truth.get(rid, "no_truth_row")] += 1
    judged: dict[str, Counter[str]] = {}
    for rid in verdicts:
        for c in classes_of(rels[rid]) if rid in rels else [class_of(rid, "unknown")]:
            judged.setdefault(c, Counter())[truth.get(rid, "no_truth_row")] += 1
    errs = sorted(rid for rid, st in truth.items() if st == "violated" and rid in verdicts
                  and set(classes_of(rels[rid]) if rid in rels else [class_of(rid, "unknown")])
                  & {"valid", "valid_doubtful"})
    conf = _confidence(catalog, None, errs)
    err_rows = []
    for rid in errs:
        r = rels.get(rid)
        err_rows.append({"rid": rid, "class": r.cls if r else class_of(rid, "unknown"),
                         "failure_category": verdicts[rid].failure_category, "confidence": conf.get(rid),
                         "kind": r.kind if r else None,
                         "best_open_edge": _r(r.best[2]) if r and r.best else None,
                         "peak_profit_in_period": _r(r.sums[1]) if r else None,
                         "largest_peak_profit_run": _r(largest[rid][0]) if rid in largest else None})
    # realised: virtual positions
    vp_res: dict[str, dict[str, Any]] = {}
    for v in vps.values():
        cls = (vp_class(v) if vp_class is not None else rels[v.rid].cls) if v.rid in rels else None
        if cls is None or truth.get(v.rid) not in ("held", "violated", "ambiguous"):
            continue
        x = vp_res.setdefault(cls, {"positions": 0, "with_final_payout": 0, "cost": 0.0, "paid": 0.0,
                                    "promised_profit": 0.0, "losing": 0})
        x["positions"] += 1
        if v.final_payout is None or v.cost is None:
            continue
        x["with_final_payout"] += 1
        x["cost"] += v.cost
        x["paid"] += v.final_payout
        x["promised_profit"] += (v.payout or 0.0) - v.cost
        x["losing"] += v.final_payout < v.cost - _EPS
    for x in vp_res.values():
        x["realised_profit"] = _r(x["paid"] - x["cost"])
        for k in ("cost", "paid", "promised_profit"):
            x[k] = _r(x[k])
    # realised: windows (their probe basket from traits, the truth's outcomes)
    win_res: dict[str, dict[str, Any]] = {}
    info = {r[0]: r for r in resolved_wins}
    for wid, tr in _window_traits(observe_db, sorted(info)):
        _w, rid, cls, cost = info[wid]
        x = win_res.setdefault(cls, {"windows": 0, "computed": 0, "could_not": 0, "cost": 0.0, "paid": 0.0,
                                     "losing": 0, "by_state": Counter()})
        x["windows"] += 1
        paid = basket_payout(tr, outcomes.get(rid, {}))
        if paid is None or cost is None:
            x["could_not"] += 1
            continue
        x["computed"] += 1
        x["cost"] += cost
        x["paid"] += paid
        x["losing"] += paid < cost - _EPS
        x["by_state"][truth[rid]] += 1
    for x in win_res.values():
        x["realised_profit"] = _r(x["paid"] - x["cost"])
        x["cost"], x["paid"], x["by_state"] = _r(x["cost"]), _r(x["paid"]), dict(x["by_state"])
    v = judged.get("valid", Counter())
    n, k = v["held"] + v["violated"], v["violated"]
    return {
        "unit": "relationships (truth states of obs_rel_truth); realised results in USDC",
        "with_window": {c: {s: with_win[c][s] for s in states} for c in ALL_CLASSES if c in with_win},
        "every_judged": {c: {s: judged[c][s] for s in states} for c in ALL_CLASSES if c in judged},
        "valid_but_violated": err_rows,
        "realised_virtual_positions": vp_res,
        "realised_windows": win_res,
        "error_bound": {"valid_resolved": n, "violated": k, "upper95": binomial_upper(k, n),
                        "rule": "one-sided Clopper-Pearson 95 % upper bound on the share of plain-valid verdicts whose "
                                "relationship resolves violated, from violated / (held + violated)"},
        "note": "one-sided: a wrong 'valid' usually still resolves as claimed (the arbitrage fails only in the "
                "worlds that did not happen), so a clean record bounds the detectable error rate from above and the "
                "true error rate only from below",
    }


# ------------------------------------------------------------------------------- text
def _usd(v: Any) -> str:
    if v is None:
        return "-"
    v = float(v)
    return f"{v:,.0f}" if abs(v) >= 1000 else f"{v:,.2f}"


def _pc(v: Any, d: int = 1) -> str:
    return "-" if v is None else f"{float(v) * 100:.{d}f}%"


def _num(v: Any) -> str:
    if v is None:
        return "-"
    v = float(v)
    return f"{v:.4g}"


def _q_line(label: str, d: Mapping[str, Any], fmt: Any = _num) -> str:
    q = d["quantiles"]
    few = " (too few)" if d.get("too_few") else ""
    return (f"  {label:<18} n {d['n']:>7} missing {d['missing']:>5}  " + " ".join(f"{k} {fmt(q[k])}" for k in Q_NAMES)
            + few)


def _k(k: Any) -> str:
    return "-" if k is None else str(k) if isinstance(k, str) else f"{float(k):,.0f}"


def format_economics(s: Mapping[str, Any]) -> str:
    out: list[str] = []
    p = s["period"]
    out.append(f"study economics: {p['windows_read']} windows, {_num(p['days'])} days "
               f"({day_text(p['from_ms']) if p['from_ms'] is not None else '-'} .. "
               f"{day_text(p['to_ms'] - 1) if p['to_ms'] else '-'} UTC)"
               + (f", TRUNCATED at {p['max_windows']}" if p["truncated"] else ""))
    if s.get("only"):
        o = s["only"]
        out.append(f"only: {', '.join(o['groups'])} in parts {o['parts']}: plain valid relationships "
                   f"{o['valid_relationships']} of {o['valid_relationships_all']}, windows {o['valid_windows']} of "
                   f"{o['valid_windows_all']}")
    out.append(f"verdicts: {s['relationships_judged']} relationships judged; doubtful above peak_roi "
               f"{_num(s['doubtful_roi']) if s['doubtful_roi'] is not None else 'off'}")
    if s.get("verdicts_from_files"):
        f = s["verdicts_from_files"]
        out.append(f"--verdicts-from: {f['relationships']} relationships from {len(f['files'])} file(s); changed "
                   + (", ".join(f"{k} {v}" for k, v in f["changed"].items()) or "none"))
    cf = s.get("cases_from")
    if cf is not None:
        out.append(f"--cases-from: {cf['relationships']} relationships from {len(cf['files'])} file(s); "
                   f"{cf['reclassed']} rejected with a case checked 'breaks' re-classed window by window "
                   f"(valid_basket / valid_remote / invalid by each window's own basket; {cf['windows_no_legs']} "
                   f"windows without legs keep the row's verdict, {cf['windows_cautious']} cautious); windows by class: "
                   + (", ".join(f"{c} {n}" for c, n in cf["windows_by_class"].items()) or "none")
                   + "; the new classes are never added into valid")
    if s["absent"]:
        out.append("absent: " + ", ".join(s["absent"]))
    det = s["detail"]
    if det["rolled_off_days"]:
        out.append(f"detail rolled off for {len(det['rolled_off_days'])} day(s); files read {det['files_read']}; "
                   + ", ".join(f"{d} {x}" for d, x in sorted(det["days"].items())))
    out.append("")
    p1 = s["part1"]
    out.append(f"1. COUNTS ({p1['unit']})")
    out.append(f"  all: windows {p1['windows']}, relationships {p1['relationships']}, opportunities {p1['opportunities']}")
    for c, x in p1["by_class"].items():
        out.append(f"  {c:<15} windows {x['windows']:>8} relationships {x['relationships']:>6} "
                   f"opportunities {x['opportunities']:>7}")
    out.append("  by UTC day (windows / relationships / opportunities per class):")
    for d, x in p1["by_day"].items():
        out.append(f"    {d} " + "; ".join(f"{c} {v['windows']}/{v['relationships']}/{v['opportunities']}"
                                            for c, v in x.items()))
    out.append("")
    p2 = s["part2"]
    out.append(f"2. SUMS BY CLASS ({p2['unit']})")
    out.append(f"  {'class':<15} {'open':>10} {'peak':>10} {'tw':>10} {'USDC-s':>12} | best/rel open {'peak':>9} "
               f"| per opportunity open {'peak':>9}")
    for c, x in p2["every_window"].items():
        b = p2["each_relationship_once_at_its_best"].get(c, {})
        o = p2["each_opportunity_once"].get(c, {})
        out.append(f"  {c:<15} {_usd(x['open_profit']):>10} {_usd(x['peak_profit']):>10} {_usd(x['tw_profit']):>10} "
                   f"{_usd(x['profit_usd_s']):>12} | {_usd(b.get('open_profit')):>13} {_usd(b.get('peak_profit')):>9} "
                   f"| {_usd(o.get('open_profit')):>20} {_usd(o.get('peak_profit')):>9}")
    for k, v in p2["rules"].items():
        out.append(f"  ({k}: {v})")
    out.append("")
    p3 = s["part3"]
    out.append(f"3. DISTRIBUTIONS, plain valid ({p3['unit']})")
    out.append(" per window:")
    for m, d in p3["valid"]["per_window"].items():
        out.append(_q_line(m, d))
    out.append(" per relationship:")
    for m, d in p3["valid"]["per_relationship"].items():
        out.append(_q_line(m, d))
    out.append(" ladder budgets, per window (USDC profit, return; missing = no plan at that budget or no ladder):")
    for m, d in p3["valid"]["ladders_per_window"].items():
        out.append(_q_line(m, d))
    hist = p3["valid"]["per_window"]["open_roi"].get("histogram")
    if hist:
        out.append("  open_roi histogram: " + ", ".join(f"{k} {v}" for k, v in hist.items()))
    out.append(" other classes (per window: n, p50, p90, max of open_profit / open_roi):")
    for c, x in p3["other_classes"].items():
        a, b = x["per_window"]["open_profit"], x["per_window"]["open_roi"]
        out.append(f"  {c:<15} n {a['n']:>7} profit p50 {_num(a['p50'])} p90 {_num(a['p90'])} max {_num(a['max'])}; "
                   f"return p50 {_pc(b['p50'], 2)} p90 {_pc(b['p90'], 2)} max {_pc(b['max'], 1)}")
    cap = p3["capacity"]
    out.append(f" capacity ({cap['unit']}). Per floor: the sum of those costs; in brackets the sum of the next "
               "budgets of the windows below the top budget, and how many reached the top budget (open-ended)")
    for c, x in cap["by_class"].items():
        out.append(f"  {c:<15} ({cap['with_ladder'].get(c, 0)} windows with a ladder) " + "; ".join(
            f"@{f} {_usd(v['sum_cost'])} (next {_usd(v['sum_next_budget'])}, top {v['windows_at_top_budget']})"
            for f, v in x.items()))
    out.append(f"  ladder from: {cap['ladder_from']}; windows without a ladder: {cap['windows_without_ladder'] or 0}")
    out.append("")
    p4 = s["part4"]
    out.append(f"4a. DURATION ({p4['durations']['unit']})")
    for c, x in p4["durations"]["by_class"].items():
        km = x["km_s"]
        out.append(f"  {c:<15} windows {x['windows']:>7} censored {x['censored']:>6}  KM p25 {_num(km['p25'])} "
                   f"p50 {_num(km['p50'])} p75 {_num(km['p75'])} p90 {_num(km['p90'])} s; profit-weighted median "
                   f"{_num(x['profit_weighted_median_s'])} s")
    tp = p4["time_to_pocket"]
    out.append(f"4b. TIME TO POCKET ({tp['unit']}): {tp['positions']} positions "
               f"{tp['positions_by_class']}, cost p50 {_usd(tp['budget_cost']['p50'])} USDC")
    if not tp["positions"]:
        out.append("  no virtual position in the period: nothing to say")
    for c, by_x in tp["by_class"].items():
        for x, v in by_x.items():
            q = v["quantiles_s"]
            out.append(f"  {c:<15} x {x:<5} reached {v['reached']:>6} never {v['never']:>5} "
                       f"({_pc(v['share_never'])}) p50 {_num(q.get('p50'))} p90 {_num(q.get('p90'))} max "
                       f"{_num(q.get('max'))} s; KM p50 {_num(v['km_s']['p50'])} s")
    dr = p4["days_to_resolution"]
    out.append(f"4c. DAYS TO RESOLUTION ({dr['unit']})")
    for m, d in dr["valid"].items():
        out.append(_q_line(m, d))
    sb = p4["side_by_side"]
    out.append(f"4d. RETURN PER DAY OF CAPITAL LOCKED ({sb['unit']})")
    for c, x in sb["by_class"].items():
        out.append(f"  {c:<15} positions {x['positions']}: hold {_pc(x['hold']['aggregate_per_day'], 3)}/day; "
                   + "; ".join(f"{k} {_pc(v['aggregate_per_day'], 3)}/day (sold {v['sold']})"
                               for k, v in x.items() if k.startswith("narrow:")))
    st = p4["settle_delay"]
    q = st["quantiles_h"]
    out.append(f"4e. SETTLE DELAY ({st['unit']})")
    out.append(f"  resolved at or after the deadline n {st['n']}: p10 {_num(q['p10'])} p25 {_num(q['p25'])} p50 "
               f"{_num(q['p50'])} p75 {_num(q['p75'])} p90 {_num(q['p90'])} max {_num(q['max'])} h; resolved before "
               f"the deadline {st['negative']}; resolved without a deadline {st['resolved_without_deadline']}")
    u = st["unresolved_past_deadline"]
    out.append(f"  past the deadline at the end of the data and not resolved: {u['n']} (waited so far p50 "
               f"{_num(u['waited_h_p50'])} h, max {_num(u['waited_h_max'])} h)")
    if st["by_days_to_deadline"]:
        out.append("  by the time from the relationship's first window to its deadline: " + "; ".join(
            f"{b} n {x['n']} p50 {_num(x['p50_h'])} h (before {x['negative']}, unresolved {x['unresolved_past_deadline']})"
            for b, x in st["by_days_to_deadline"].items()))
    out.append(f"  D (settle delay used by part 7) = {_num(st['settle_h_used'])} h: {st['settle_basis']}")
    out.append("")
    p5 = s["part5"]
    out.append(f"5. BANDS OF THE OPENING RETURN ({p5['unit']}); windows without a return: {p5['windows_without_return']}")
    out.append(f"  {'band':<10} {'windows':>8} {'rels':>6} {'peak USDC':>10} {'valid%':>7} "
               + (f"{'basket%':>7} {'remote%':>7} " if cf is not None else "") + f"{'doubt%':>7} "
               f"{'invalid%':>8} {'held':>5} {'viol':>5} {'dur s':>7} {'days':>6}  capacity by floor")
    for b in p5["bands"]:
        if not b["windows"]:
            continue
        sh = b["class_share_windows"]
        out.append(f"  {b['band']:<10} {b['windows']:>8} {b['relationships']:>6} {_usd(b['peak_profit']):>10} "
                   f"{_pc(sh.get('valid', 0)):>7} "
                   + (f"{_pc(sh.get('valid_basket', 0)):>7} {_pc(sh.get('valid_remote', 0)):>7} " if cf is not None else "")
                   + f"{_pc(sh.get('valid_doubtful', 0)):>7} {_pc(sh.get('invalid', 0)):>8} "
                   f"{b['truth'].get('held', 0):>5} {b['truth'].get('violated', 0):>5} "
                   f"{_num(b['duration_s_median']):>7} {_num(b['days_to_resolution_median']):>6}  "
                   + " ".join(f"@{f} {_usd(v)}" for f, v in b["capacity_sum"].items()))
    nb = p5["in_band_by_time_to_deadline"]
    out.append(f" 5b. {nb['unit']}")
    out.append(f"  {'to deadline':<18} {'windows':>8} {'rels':>6} {'open USDC':>10} {'peak USDC':>10} {'dur s':>7} "
               f"{'roi p50':>8} {'open at entry':>13}")
    for r in nb["rows"]:
        if r["windows"]:
            out.append(f"  {r['bucket']:<18} {r['windows']:>8} {r['relationships']:>6} {_usd(r['open_profit']):>10} "
                       f"{_usd(r['peak_profit']):>10} {_num(r['duration_s_median']):>7} "
                       f"{_pc(r['open_roi_median'], 2):>8} {r['open_at_entry']:>13}")
    out.append("")
    p6 = s["part6"]
    out.append(f"6. THE JUDGE AGAINST HOW IT RESOLVED ({p6['unit']})")
    out.append("  every judged relationship: held / violated / ambiguous / consistent so far / no truth row")
    for c, x in p6["every_judged"].items():
        out.append(f"  {c:<15} " + " / ".join(str(v) for v in x.values()))
    if not p6["every_judged"]:
        out.append("  no verdict: nothing to compare")
    eb = p6["error_bound"]
    out.append(f"  plain valid resolved {eb['valid_resolved']}, violated {eb['violated']}: upper 95 % bound on the "
               f"violated share {_pc(eb['upper95'], 2)}")
    out.append(f"  note: {p6['note']}")
    for e in p6["valid_but_violated"]:
        out.append(f"  JUDGE ERROR {e['rid']} ({e['class']}, {e['failure_category']}, confidence {e['confidence']}): "
                   f"gap {_num(e['best_open_edge'])}, peak profit in period {_usd(e['peak_profit_in_period'])}")
    for c, x in p6["realised_virtual_positions"].items():
        out.append(f"  realised, virtual positions, {c}: {x['with_final_payout']}/{x['positions']} with a final payout, "
                   f"cost {_usd(x['cost'])}, paid {_usd(x['paid'])}, realised {_usd(x['realised_profit'])} vs promised "
                   f"{_usd(x['promised_profit'])}, losing {x['losing']}")
    for c, x in p6["realised_windows"].items():
        out.append(f"  realised, window baskets, {c}: {x['computed']}/{x['windows']} computable ({x['could_not']} could "
                   f"not), cost {_usd(x['cost'])}, paid {_usd(x['paid'])}, realised {_usd(x['realised_profit'])}, "
                   f"losing {x['losing']}")
    if not p6["realised_virtual_positions"] and not p6["realised_windows"]:
        out.append("  no resolved relationship with a recorded basket: no realised result")
    out.append("")
    p7 = s["part7"]
    dd = _num(p7["period_days"])
    out.append(f"7. CAPITAL MODEL: {p7['rule']}; cap per relationship {p7['cap_per_rel']:g}, per event "
               f"{p7['cap_per_event']}; {p7['candidates']} candidate windows over {dd} days; "
               f"ladder at entry from {p7['ladder_at_entry_from']}")
    out.append(f"  ({p7['basis']}; every per-month figure is scaled from {dd} days of data)")
    out.append(f"  release of a held trade: {p7['release_rule']}; D = {_num(p7['settle_h'])} h ({p7['settle_basis']})")
    for name, rows in p7["by_capital"].items():
        out.append(f"  exit {name} (max days {p7['max_days']}):")
        out.append(f"    {'K':>8} {'basis':>7} {'trades':>7} {'/30d':>9} {'ret/mo':>8} {'booked/30d':>10} "
                   f"{'accrued/30d':>11} {'lock d':>7} {'locked end':>10} {'avg use':>9} {'top10':>6}  counts")
        for r in rows:
            out.append(f"    {_k(r['capital']):>8} {r['basis']:>7} {r['trades']:>7} {_usd(r['profit_30d']):>9} "
                       f"{_pc(r['return_on_capital_30d'], 2):>8} {_usd(r['profit_booked_30d']):>10} "
                       f"{_usd(r['profit_accrued_30d']):>11} {_num(r['mean_lock_days']):>7} "
                       f"{_usd(r['capital_locked_at_end']):>10} {_usd(r['capital_in_use_avg']):>9} "
                       f"{_pc(r['top10_share'], 0):>6}  " + ", ".join(f"{k} {v}" for k, v in r["counts"].items()))
        out.append("    held trades released (K: by a resolution seen [own position / relationship's positions / "
                   "truth], by deadline + D, past the deadline unresolved at the end (released at end + D), no date; "
                   "still locked at the end):")
        for r in rows:
            rl = r["release"]
            out.append(f"     K {_k(r['capital'])}: seen {rl['resolution_seen']} {rl['seen_from'] or ''}, deadline + D "
                       f"{rl['deadline_plus_settle']}, past deadline unresolved {rl['past_deadline_unresolved']}, no date "
                       f"{rl['no_resolution_date']}; locked at the end {rl['locked_at_end']} of {rl['held_trades']}")
        for r in rows:
            if "top_relationships" not in r:
                continue
            out.append(f"    what K {_k(r['capital'])} rests on ({r['basis']}): the {len(r['top_relationships'])} "
                       "relationships with the most profit (hours to deadline: median from entry, negative = entered "
                       "after the end date)")
            for i, t in enumerate(r["top_relationships"], 1):
                out.append(f"     {i:>2}. {t['rid']} [{t['provenance']}, {t['shape']}]: trades {t['trades']}, profit "
                           f"{_usd(t['profit'])} ({_pc(t['share'], 0)}), cost {_usd(t['cost'])}, lock "
                           f"{_num(t['mean_lock_days'])} d, to deadline {_num(t['hours_to_deadline_median'])} h, "
                           f"roi p50 {_pc(t['open_roi_median'], 2)}, released {t['released_by']}")
                for q_ in t["questions"]:
                    out.append(f"         - {q_}")
        sat = p7["saturation"][name]
        out.append(f"    growth per month at K={_k(sat['small_k'])}: {_pc(sat['growth_per_month_small_k'], 2)} "
                   f"(from {_num(sat['days_of_data'])} d); profit per 30 d at saturation "
                   f"{_usd(sat['profit_30d_at_saturation'])} (booked, from {_num(sat['days_of_data'])} d), needing "
                   f"{_usd(sat['capital_in_use_at_end_k_inf'])} USDC in positions at the end of the data (so far: "
                   "still growing while positions outlive the data); an extra dollar earns less than half the first "
                   f"between K = {sat['half_marginal_between'] or 'not reached'}")
    out.append(f"  STRATEGY by max days to resolution (cap {p7['cap_per_rel']:g}; the best exit rule's rows; "
               f"per month from {dd} d):")
    for k, x in p7["strategy"].items():
        best = x["best"]
        rows = x["rows"].get(x["best_exit"], []) if x["best_exit"] else []
        out.append(f"   K {k}, exit {x['best_exit'] or '-'}:")
        for r in rows:
            out.append(f"    max days {r['max_days']:>5}: trades {r['trades']:>6}, accrued/30d {_usd(r['profit_30d']):>9}, "
                       f"ret/mo {_pc(r['return_on_capital_30d'], 2):>7}, lock {_num(r['mean_lock_days'])} d, locked at "
                       f"end {_usd(r['capital_locked_at_end'])}")
        if best:
            out.append(f"    BEST at K {k}: exit {best['exit']}, max days {best['max_days']}, cap {best['cap_per_rel']:g}: "
                       f"{_pc(best['return_on_capital_30d'], 2)} a month ({_usd(best['profit_30d'])} per 30 d, "
                       f"from {_num(best['days_of_data'])} d)")
    out.append(f"  caps (per relationship; per event as given; {p7['by_cap_rule']}): profit/30d (from {dd} d), idle "
               "capital, largest single loss (USDC, days of profit)")
    for name, rows in p7["by_cap"].items():
        out.append(f"  exit {name} (max days by K: " + ", ".join(
            f"{k} {v}" for k, v in p7["by_cap_max_days"].get(name, {}).items() if k != "inf") + "):")
        for r in rows:
            if r["capital"] == "inf":
                continue
            out.append(f"    cap {r['cap_per_rel']:<6g} ev {r['cap_per_event']:<6g} K {_k(r['capital']):>7}: "
                       f"/30d {_usd(r['profit_30d']):>8}, idle {_usd(r['capital_idle_avg']):>8}, loss "
                       f"{_usd(r['largest_loss_usd'])} = {_num(r['largest_loss_days_of_profit'])} days")
    out.append(f"  judge error (seed {p7['error_seed']}; profit per 30 d from {dd} d, on each run's basis: "
               "worst case / fair bet):")
    for name, ks in p7["judge_error"].items():
        for k in ks:
            out.append(f"    {name} K {_k(k['capital'])} ({k['basis']}): " + "; ".join(
                f"e {e['error_rate']:g}: drawn {e['wrong_trades']} {_usd(e['worst_case_30d'])} / {_usd(e['fair_bet_30d'])},"
                f" expected {_usd(e['expected_worst_case_30d'])} / {_usd(e['expected_fair_bet_30d'])}"
                for e in k["rows"]))
    out.append("  LIMITS OF THE MODEL:")
    for lim in p7["limits"]:
        out.append(f"   - {lim}")
    out.append("")
    p8 = s["part8"]
    out.append(f"8. BY FINDER ({p8['unit']})")
    out.append(f"  {'group':<14} {'rels':>6} {'windows':>8} {'valid':>6} {'peak USDC':>10} {'valid peak':>10} "
               f"{'valid best':>10} {'sat./30d':>9}")
    for g, x in p8["groups"].items():
        out.append(f"  {g:<14} {x['relationships']:>6} {x['windows']:>8} {x['valid_relationships']:>6} "
                   f"{_usd(x['peak_profit']):>10} {_usd(x['valid_peak_profit']):>10} {_usd(x['valid_best_peak']):>10} "
                   f"{_usd(x['saturation_profit_30d']):>9}")
    if "part9" in s:
        out.append("")
        out.extend(_format_part9(s["part9"]))
    return "\n".join(out)


def _format_part9(p9: Mapping[str, Any]) -> list[str]:
    out = [f"9. BY KIND AND SHAPE ({p9['unit']})"]
    rows = [*p9["groups"].items(), ("total", p9["total"])]
    out.append(f"  {'group':<28} {'rels':>5} {'windows':>8} {'opps':>6} {'open USDC':>10} {'peak USDC':>10} | "
               f"best/rel open {'peak':>9} | roi p50 {'p90':>7}")
    for g, x in rows:
        out.append(f"  {g:<28} {x['relationships']:>5} {x['windows']:>8} {x['opportunities']:>6} "
                   f"{_usd(x['open_profit']):>10} {_usd(x['peak_profit']):>10} | {_usd(x['best_open_profit']):>13} "
                   f"{_usd(x['best_peak_profit']):>9} | {_pc(x['open_roi_p50'], 2):>7} {_pc(x['open_roi_p90'], 2):>7}")
    out.append(f"  duration (s; {p9['rules']['duration']}) and still open ({p9['rules']['still_open']}):")
    out.append(f"  {'group':<28} {'KM p50':>7} {'p75':>7} {'p90':>7} {'pw med':>7} {'cens':>6} | "
               + " ".join(f"{'open at ' + str(t) + ' s':>18}" for t in OPEN_AT_S))
    for g, x in rows:
        km = x["duration_km_s"]
        out.append(f"  {g:<28} {_num(km['p50']):>7} {_num(km['p75']):>7} {_num(km['p90']):>7} "
                   f"{_num(x['profit_weighted_median_s']):>7} {x['censored']:>6} | " + " ".join(
                       f"{_pc(v['share']):>7} of {v['known']:>7}" for v in x["still_open"].values()))
    exits = p9["exits"]
    out.append(f"  in band ({p9['rules']['in_band']}) and saturation ({p9['rules']['saturation_30d']}, from "
               f"{_num(p9['days_of_data'])} d):")
    out.append(f"  {'group':<28} {'in band':>8} {'open USDC':>10} {'open at entry':>13} | "
               + " | ".join(f"{name + ' /30d':>16} {'trades':>6}" for name in exits))
    for g, x in rows:
        ib = x["in_band"]
        out.append(f"  {g:<28} {ib['windows']:>8} {_usd(ib['open_profit']):>10} {ib['open_at_entry']:>13} | "
                   + " | ".join(f"{_usd(x['saturation_30d'][n]['profit_30d']):>16} {x['saturation_30d'][n]['trades']:>6}"
                                for n in exits))
    for cls, per in p9["rejects"].items():
        out.append(f"  {cls} (relationships / windows / peak USDC): " + "; ".join(
            f"{g} {v['relationships']} / {v['windows']} / {_usd(v['peak_profit'])}" for g, v in per.items()))
    if not p9["groups"]:
        out.append("  no plain valid window in the period")
    return out
