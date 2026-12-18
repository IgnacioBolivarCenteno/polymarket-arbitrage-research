"""``apab study judge``: the judge's verdicts against the recorded windows (read-only).

The question: is judging a relationship after its window opens early enough, or must it
be judged beforehand? Three parts, from observe.db and the catalog's ``verification_results``:

1. How much of the recorded profit is real: windows and the recorder's profit measures
   (``open_profit``, ``peak_profit``, ``tw_profit``, ``profit_usd_s``; ``observed_ms``,
   ``strategy_ok``, ``gate_failures``) split by the relationship's verdict (valid / invalid /
   uncertain / not judged; negRisk partitions apart: they are never judged), by provenance group,
   shape, kind, failure category and panel membership, with the share of each measure that sits on
   relationships judged invalid; the coverage of the judge (judged / all with a window, by count
   and by profit); the ``sample`` requests' validity per provenance group (Wilson 95 %), the
   unbiased figure.
2. What a judge that starts when the first window opens would leave, for the relationships judged
   valid: for a delay d the verdict is there at t = first opening + d. A window opened at or after
   t counts whole; the window open at t counts from t on (the profit at t, the peak after t, the
   USDC-seconds after t, its time after t), read from its recorded profile; earlier windows are
   lost. Lines: d = 0 (judged beforehand: everything), each d, "as measured" (each relationship's
   own judge time, ``done_ms - picked_ms``), "only later windows" (none of the first window) and
   "next night" (t = the verdict's ``done_ms``: the present practice).
3. What judging beforehand would cost: counts of candidates, tracked relationships and
   relationships with a first window per UTC day, and the cost per judge call (``llm_calls``).
4. The recorded verdict's time ``T_v`` (:func:`read_verdict_times`): "judged in time"
   (``T_v <= first window opened + in_time_s``) by source (``open_day`` = the day judge, ``open``
   = the night, other) and by UTC day of the first window; and what the verdict at ``T_v`` leaves
   (part 2's rule with t = T_v) for the plainly valid ones, and avoided for the invalid ones.

What is recorded for whom (``recorder.py``, ``universe.py``, ``detail.py``): windows, samples and
ladders for EVERY tracked relationship (the panel members always, the others as capacity allows;
an untracked relationship has no windows). The window row (with its delay columns ``p_100ms``,
``p_1s``, ``p_10s``, ``delays``, ``delay_ladders``) stays in observe.db for the whole run;
``obs_samples`` and ``obs_ladders`` roll off to the nightly detail files (``<archive>/detail/...``)
and can be dropped by the size guard. A sample is written when the probe (cost, profit) changes, at
most once per ``observe.sample_interval_s``: the profit at t is the LAST point at or before t (a
step function; the recorder reads ladders the same way).

Doubtful valid (V1e): a relationship judged valid whose largest window (by ``peak_profit``, over
the whole run) had a ``peak_roi`` above ``doubtful_roi`` is its own class ``valid_doubtful`` in
every table (real arbitrage of this kind returns a few percent; the first run's judged-valid ones
above 50 % were reversed ladders). Part 2's timing table is computed for the plain valid ones, a
second one for the doubtful ones. Second verdicts from files (``apab discover judge --out``)
replace the catalog's verdict of their relationships everywhere.

Every database is opened ``mode=ro`` and read in short statements (no long read transaction: the
nightly roll-off deletes detail rows meanwhile); nothing is ever written.
"""

from __future__ import annotations

import json
import math
import re
import sqlite3
import time
from array import array
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import zstandard

from apab.logic.dsl import DSLError
from apab.observe import basket_cases as bc
from apab.observe.verify_requests import SAMPLE, UID_KEY
from apab.observe.verify_study import VERDICTS, _readonly, provenance_of_stratum, wilson

DEFAULT_DELAYS_S: tuple[float, ...] = (0, 15, 20, 60, 300)
MEASURES = ("open_profit", "peak_profit", "tw_profit", "profit_usd_s")
CLASSES = ("valid", "valid_doubtful", "invalid", "uncertain", "not_judged", "partition")
JUDGED = ("valid", "valid_doubtful", "invalid", "uncertain")  # the classes of a judged relationship
# --cases-from: a window of a relationship the judge rejected with cases takes the class of its
# own basket (observe/basket_cases.py); the two new classes sit after "valid", never inside it
CASE_CLASSES = ("valid_basket", "valid_remote")
ALL_CLASSES = ("valid", *CASE_CLASSES, *CLASSES[1:])
ALL_JUDGED = ("valid", *CASE_CLASSES, *JUDGED[1:])
CASES_TOP = 30  # the re-classed relationships in the text (the JSON lists all)
WHY_CHARS = 100
# The same definition as observe/dashboard.py (DOUBTFUL_ROI, with_doubt), repeated here: that
# module pulls in the HTTP server. Keep the two alike.
DOUBTFUL_ROI = 0.5
PANEL_FEW = 30  # fewer panel relationships with a window: the weighted shares say nothing
DIMS = ("provenance", "shape", "kind", "failure_category", "panel")
DAY_MS = 86_400_000
CHUNK = 2000  # rows per statement (each statement is its own short read transaction)
_IN_CHUNK = 500  # ids per IN (...) list
_DELAY_COLS = ((100, "p_100ms"), (1000, "p_1s"), (10_000, "p_10s"))
_WINDOW_COLS = ("id", "relationship_id", "kind", "opened_ms", "last_seen_ms", "closed_ms", "open_profit",
                "peak_profit", "peak_ms", "tw_profit", "profit_usd_s", "observed_ms", "strategy_ok",
                "gate_failures", "p_100ms", "p_1s", "p_10s", "delays")
_DETAIL_FORMAT = "apab-observe-detail"
_DETAIL_SUFFIX = ".detail.jsonl.zst"
NO_VERDICTS = "no verdicts yet"
DEFAULT_IN_TIME_S = 300.0
# discovery/verify.py RECHECK and its header (``recheck_conflicts``), repeated here: that module
# pulls in the whole discovery pipeline. Keep the two alike.
RECHECK = "recheck after a conflict"
_RECHECK_AT = re.compile(rf"^{RECHECK} \(.*?\) at (\d{{4}}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?)(Z|[+-]\d\d:\d\d)?: ")
SOURCE_GROUPS = ("open_day", "open", "other")  # the day judge, the night's open requests, the rest


def day_text(ms: float) -> str:
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%d")


def parse_doubtful_roi(text: str | float | None) -> float | None:
    """``--doubtful-roi``: a return (profit / cost) above which a valid verdict is doubtful;
    ``0`` / ``none`` / ``off`` switch the class off (None). Raises ValueError."""
    if text is None or not str(text).strip():
        return DOUBTFUL_ROI
    t = str(text).strip().lower()
    if t in ("none", "off"):
        return None
    v = float(t)
    if not math.isfinite(v) or v < 0:
        raise ValueError(f"--doubtful-roi must be a number >= 0 or none, not {text!r}")
    return v if v > 0 else None


def with_doubt(cls: str, roi: float | None, threshold: float | None) -> str:
    """``valid_doubtful`` for a valid one whose return is above ``threshold`` (None: off). As
    ``observe/dashboard.py`` ``with_doubt``."""
    if threshold is None or cls != "valid" or roi is None:
        return cls
    return "valid_doubtful" if roi > threshold else cls


def parse_delays(text: str | None) -> list[float]:
    """``"0,15,20,60,300"`` -> seconds (sorted, unique). Raises ValueError."""
    if text is None or not str(text).strip():
        return list(DEFAULT_DELAYS_S)
    out: set[float] = set()
    for part in str(text).split(","):
        if not part.strip():
            continue
        v = float(part)
        if not math.isfinite(v) or v < 0:
            raise ValueError(f"a delay must be a number of seconds >= 0, not {part.strip()!r}")
        out.add(v)
    if not out:
        raise ValueError("no delay given")
    return sorted(out)


def parse_in_time(text: str | float | None) -> float:
    """``--in-time-s``: seconds after the first window's opening within which a verdict is "in
    time" (default 300). Raises ValueError."""
    if text is None or not str(text).strip():
        return DEFAULT_IN_TIME_S
    v = float(text)
    if not math.isfinite(v) or v < 0:
        raise ValueError(f"--in-time-s must be a number of seconds >= 0, not {text!r}")
    return v


# ------------------------------------------------------------------------------- reading
def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')}


def _chunks(conn: sqlite3.Connection, table: str, cols: Sequence[str], where: str = "",
            params: Sequence[Any] = (), key: str = "rowid") -> Iterator[sqlite3.Row]:
    """Every row of ``table`` in pieces of :data:`CHUNK`, each piece its own statement (no long
    read transaction). ``cols`` that the table lacks are read as NULL."""
    have = _columns(conn, table)
    if not have:
        return
    sel = ", ".join(f'"{c}"' if c in have else f"NULL AS {c}" for c in cols)
    last = -(1 << 62)
    cond = f" AND ({where})" if where else ""
    while True:
        rows = conn.execute(f'SELECT {key} AS _k, {sel} FROM "{table}" WHERE {key} > ?{cond} '  # noqa: S608
                            f"ORDER BY {key} LIMIT {CHUNK}", (last, *params)).fetchall()
        if not rows:
            return
        yield from rows
        last = rows[-1]["_k"]


@dataclass(slots=True)
class Verdict:
    rid: str
    verdict: str
    failure_category: str | None
    done_ms: int | None  # the verdict's time
    first_done_ms: int | None  # the earliest verdict of the relationship (the "next night" line)
    judge_ms: int | None  # done - picked of the judgement that made a call (None: reused only)
    rows: int = 1
    conflicting: bool = False
    judge_source: str = "catalog"  # where judge_ms comes from: catalog | file
    confidence: str | None = None  # of the latest verdict (the confidence table, the second opinion)


def read_verdicts(catalog: str | Path, uid: str | None) -> tuple[dict[str, Verdict], list[dict[str, Any]], dict[str, Any]]:
    """Per relationship its verdict (the latest by ``done_ms``), the ``sample`` answers, and the
    judge's calls (rows with ``calls > 0`` and not reused: their [picked, done] intervals)."""
    conn = _readonly(catalog)
    try:
        if not _columns(conn, "verification_results") or uid is None:
            return {}, [], {"rows": 0, "intervals": []}
        rows = [dict(r) for r in conn.execute(
            "SELECT req_id, rid, trigger, picked_ms, done_ms, verdict, failure_category, reused, calls, confidence "
            "FROM verification_results WHERE obs_uid = ? ORDER BY done_ms", (uid,))]
    finally:
        conn.close()
    out: dict[str, Verdict] = {}
    samples: list[dict[str, Any]] = []
    intervals: list[tuple[int, int]] = []
    for r in rows:
        if r.get("calls") and not r.get("reused") and r.get("picked_ms") is not None and r.get("done_ms") is not None:
            intervals.append((int(r["picked_ms"]), int(r["done_ms"])))
        if r.get("verdict") not in VERDICTS:
            continue
        rid = str(r["rid"])
        done = int(r["done_ms"]) if r.get("done_ms") is not None else None
        judge = (int(r["done_ms"]) - int(r["picked_ms"])
                 if r.get("calls") and not r.get("reused") and r.get("picked_ms") is not None and done is not None
                 else None)
        if r["trigger"] == SAMPLE:
            samples.append(r)
        v = out.get(rid)
        if v is None:
            out[rid] = Verdict(rid, str(r["verdict"]), r.get("failure_category"), done, done, judge,
                               confidence=r.get("confidence"))
            continue
        v.rows += 1
        v.conflicting = v.conflicting or v.verdict != r["verdict"]
        v.verdict, v.failure_category, v.done_ms = str(r["verdict"]), r.get("failure_category"), done
        v.confidence = r.get("confidence")
        if judge is not None:
            v.judge_ms = judge
        if done is not None and (v.first_done_ms is None or done < v.first_done_ms):
            v.first_done_ms = done
    return out, samples, {"rows": len(rows), "intervals": intervals}


def read_judge_cost(catalog: str | Path, intervals: Sequence[tuple[int, int]]) -> dict[str, Any]:
    """The judge's ``llm_calls``: purpose "verify" with a time inside a judgement's [picked, done]
    (the night step runs alone after the discovery step; ``discover verify`` calls are outside).
    ``cost_usd`` is what was billed (0 on a subscription), ``api_cost_usd`` the API-equivalent
    price of the tokens the backend reported."""
    out: dict[str, Any] = {"calls": 0, "cost_usd": None, "api_cost_usd_mean": None, "api_cost_usd_priced": 0,
                           "input_tokens_mean": None, "output_tokens_mean": None, "judgements_with_calls": len(intervals)}
    if not intervals:
        return out
    conn = _readonly(catalog)
    try:
        have = _columns(conn, "llm_calls")
        if not have:
            return out
        api = "api_cost_usd" if "api_cost_usd" in have else "NULL AS api_cost_usd"
        lo = datetime.fromtimestamp(min(a for a, _ in intervals) / 1000 - 1, UTC).strftime("%Y-%m-%dT%H:%M:%S")
        rows = conn.execute(f"SELECT ts, cost_usd, {api}, input_tokens, output_tokens FROM llm_calls "  # noqa: S608
                            "WHERE purpose = 'verify' AND ts >= ?", (lo,)).fetchall()
    finally:
        conn.close()
    spans = sorted(intervals)
    n, cost, api_sum, api_n, tin, tout = 0, 0.0, 0.0, 0, 0, 0
    for r in rows:
        try:
            ts = datetime.fromisoformat(str(r["ts"]).replace("Z", "+00:00"))
        except ValueError:
            continue
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=UTC)
        ms = ts.timestamp() * 1000
        if not any(a - 1000 <= ms <= b + 1000 for a, b in spans):
            continue
        n += 1
        cost += float(r["cost_usd"] or 0.0)
        tin += int(r["input_tokens"] or 0)
        tout += int(r["output_tokens"] or 0)
        if r["api_cost_usd"] is not None:
            api_sum += float(r["api_cost_usd"])
            api_n += 1
    out.update(calls=n, cost_usd=round(cost, 4) if n else None,
               api_cost_usd_mean=round(api_sum / api_n, 4) if api_n else None, api_cost_usd_priced=api_n,
               input_tokens_mean=round(tin / n) if n else None, output_tokens_mean=round(tout / n) if n else None)
    return out


def _issues_list(issues: Any) -> list[str]:
    if isinstance(issues, str):
        try:
            issues = json.loads(issues)
        except ValueError:
            return [issues]
    return [str(i) for i in issues] if isinstance(issues, list) else []


def recheck_header(issues: Any) -> tuple[bool, int | None]:
    """(the verdict was replaced by a recheck after a conflict, the header's time in ms). A header
    written before the time was added (or one whose time cannot be read) gives (True, None)."""
    items = _issues_list(issues)
    if not items or not items[0].startswith(RECHECK):
        return False, None
    m = _RECHECK_AT.match(items[0])
    if m is None:
        return True, None
    try:
        at = datetime.fromisoformat(m.group(1) + ("+00:00" if m.group(2) in (None, "Z") else m.group(2)))
    except ValueError:
        return True, None
    return True, round(at.timestamp() * 1000)


def recheck_time_ms(issues: Any) -> int | None:
    """The time of the recheck header in ``issues`` (None: not a recheck, or an old header)."""
    return recheck_header(issues)[1]


def source_group(source: str | None) -> str:
    """``open_day`` (the day judge), ``open`` (the night's open requests) or ``other``."""
    return source if source in ("open_day", "open") else "other"


@dataclass(slots=True)
class VerdictTime:
    """``T_v``: when the verdict a trader would act on was known, and what made it."""
    rid: str
    t_ms: int | None
    source: str  # open_day | open | sample | near | template | catalog | recheck | recheck_no_time | file | ...
    how: str  # which time t_ms is (see TIME_FROM)

    @property
    def group(self) -> str:
        return "other" if self.source in ("recheck", "recheck_no_time", "file") else source_group(self.source)


TIME_FROM = {
    "call": "done_ms of its first verdict row with calls",
    "reused_source": "a reused answer: done_ms of the row with calls it was taken from",
    "reused_answer": "a reused answer of a verdict with no call row (template / catalog): the answer's done_ms",
    "recheck": "the recheck header's time (the second verdict)",
    "recheck_no_time": "an old recheck header without a time: TIME UNKNOWN, left out (the first verdict's time "
                       "would credit the judge with what the later second verdict did)",
    "file": "--verdicts-from: the catalog verdict's time (the file re-judges the same request)",
    "none": "no time: a verdict from a file only, not counted",
}
_VT_COLS = ("obs_uid", "rid", "trigger", "def_hash", "done_ms", "verdict", "reused", "calls", "issues",
            "source_trigger")


def _row_source(r: Mapping[str, Any]) -> str:
    """What produced a row's verdict: ``source_trigger``; older rows without it: the trigger of
    a row that made the call (as ``RequestVerifier`` reads them)."""
    if r.get("source_trigger"):
        return str(r["source_trigger"])
    return "reused" if r.get("reused") else str(r.get("trigger") or "unknown")


def read_verdict_times(catalog: str | Path, uid: str | None, rids: Iterable[str]) -> dict[str, VerdictTime]:
    """``T_v`` of each relationship in ``rids`` for its current definition (the ``def_hash`` of
    its latest verdict row of this observe.db): the recheck header's time when its verdict was
    replaced by a recheck; else ``done_ms`` of its first row with calls (not reused) of this
    observe.db; a relationship answered by reuse only takes the time of the earliest row with
    calls for the same definition in ANY observe.db (where the verdict was made), and when there
    is none (a template or a verdict stored on the relationship) its own answer's ``done_ms``. A
    recheck header without a time (written by an older version): no time (None), source ``recheck_no_time``."""
    want = set(rids)
    out: dict[str, VerdictTime] = {}
    if uid is None or not want:
        return out
    conn = _readonly(catalog)
    try:
        if not _columns(conn, "verification_results"):
            return out
        rows = [dict(r) for r in _chunks(conn, "verification_results", _VT_COLS, "verdict IS NOT NULL")
                if str(r["rid"]) in want]
    finally:
        conn.close()
    rows.sort(key=lambda r: (r["done_ms"] is not None, r["done_ms"] or 0))  # as read_verdicts: ORDER BY done_ms
    mine: dict[str, list[dict[str, Any]]] = {}
    made: dict[tuple[str, Any], dict[str, Any]] = {}  # (rid, def_hash) -> its earliest row with calls, any uid
    for r in rows:
        rid = str(r["rid"])
        if r["obs_uid"] == uid:
            mine.setdefault(rid, []).append(r)
        if r.get("calls") and not r.get("reused") and r["done_ms"] is not None:
            made.setdefault((rid, r["def_hash"]), r)
    for rid, rs in mine.items():
        cur = [r for r in rs if r["def_hash"] == rs[-1]["def_hash"]]
        calls = [r for r in cur if r.get("calls") and not r.get("reused") and r["done_ms"] is not None]
        if calls:
            first: dict[str, Any] | None = calls[0]
            how = "call"
        else:
            first = made.get((rid, cur[-1]["def_hash"]))
            how = "reused_source"
        if first is None:
            first = next((r for r in cur if r["done_ms"] is not None), None)
            how = "reused_answer"
        t = int(first["done_ms"]) if first is not None else None
        source = _row_source(first) if first is not None else "unknown"
        for r in reversed(cur):
            rechecked, at = recheck_header(r.get("issues"))
            if rechecked:
                if at is not None:
                    t, source, how = at, "recheck", "recheck"
                else:  # the second verdict's time is unknown: never the first's (days earlier)
                    t, source, how = None, "recheck_no_time", "recheck_no_time"
                break
        out[rid] = VerdictTime(rid, t, source, how)
    return out


def apply_file_times(times: dict[str, VerdictTime], files: Mapping[str, FileVerdict]) -> None:
    """A relationship whose verdict comes from ``--verdicts-from`` keeps the catalog verdict's
    time (the file re-judges the same request) under source ``file``; one with no catalog
    verdict has no time."""
    for rid in files:
        vt = times.get(rid)
        if vt is None or vt.t_ms is None:
            times[rid] = VerdictTime(rid, None, "file", "none")
        else:
            times[rid] = VerdictTime(rid, vt.t_ms, "file", "file")


@dataclass(slots=True)
class FileVerdict:
    """One row of ``apab discover judge --out``: a second verdict of a relationship."""
    rid: str
    verdict: str
    failure_category: str | None
    confidence: str | None
    judge_ms: int | None  # the row's own judge time (``judge_s``)
    arrow_tests: bool  # the row carries ``arrow_tests`` (judged under the arrow_test note)
    file: str
    # (None in older files): the model asked and served,
    # the calls, tokens, billed and API-equivalent cost of the row
    judge_model: str | None = None
    model: str | None = None
    calls: int | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    cost_usd: float | None = None
    api_cost_usd: float | None = None
    # the judge's ``cases`` under the cases note (None: the row has none); read by --cases-from only
    cases: list[dict[str, Any]] | None = None


def verdict_files(paths: Iterable[str | Path]) -> list[Path]:
    """The files of ``--verdicts-from``: each file as given, each directory's ``*.json`` (sorted)."""
    out: list[Path] = []
    for p in paths:
        q = Path(p).expanduser()
        out += sorted(q.glob("*.json")) if q.is_dir() else [q]
    return list(dict.fromkeys(out))


def read_file_verdicts(paths: Iterable[str | Path]) -> tuple[dict[str, FileVerdict], dict[str, Any]]:
    """The rows ``apab discover judge --out`` writes (a JSON list of {id, verdict,
    failure_category, confidence, judge_s, arrow_tests, error, ...}). A row with an ``error`` or
    without a verdict is ignored and counted; for a relationship in several rows the last one
    read wins (files in the order given, a directory's sorted by name). A file that is not such a
    list is reported, never fatal."""
    got: dict[str, FileVerdict] = {}
    info: dict[str, Any] = {"files": [], "rows": 0, "ignored_error": 0, "ignored_no_verdict": 0,
                            "duplicates": 0, "with_arrow_tests": 0, "errors": []}
    for path in verdict_files(paths):
        try:
            rows = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            info["errors"].append(f"{path}: {type(exc).__name__}: {exc}")
            continue
        if isinstance(rows, dict):
            rows = [rows]
        if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
            info["errors"].append(f"{path}: not a list of judge rows")
            continue
        info["files"].append(str(path))
        for r in rows:
            info["rows"] += 1
            rid = r.get("id") or r.get("rid")
            if r.get("error"):
                info["ignored_error"] += 1
                continue
            if rid is None or r.get("verdict") not in VERDICTS:
                info["ignored_no_verdict"] += 1
                continue
            js = _f(r.get("judge_s"))
            fv = FileVerdict(str(rid), str(r["verdict"]), r.get("failure_category"), r.get("confidence"),
                             round(js * 1000) if js is not None and js >= 0 else None, "arrow_tests" in r, str(path),
                             judge_model=r.get("judge_model"), model=r.get("model"), calls=_i(r.get("calls")),
                             input_tokens=_i(r.get("input_tokens")), output_tokens=_i(r.get("output_tokens")),
                             cost_usd=_f(r.get("cost_usd")), api_cost_usd=_f(r.get("api_cost_usd")),
                             cases=[c for c in r["cases"] if isinstance(c, dict)]
                             if isinstance(r.get("cases"), list) else None)
            if fv.rid in got:
                info["duplicates"] += 1
            got[fv.rid] = fv
    info["with_arrow_tests"] = sum(1 for v in got.values() if v.arrow_tests)
    return got, info


def apply_file_verdicts(verdicts: dict[str, Verdict], samples: Sequence[dict[str, Any]],
                        files: Mapping[str, FileVerdict]) -> dict[str, Verdict | None]:
    """Replace the catalog's verdict (and the ``sample`` answers) of each relationship in
    ``files``; the judge time becomes the file row's own when it has one. The ``next night``
    time (``first_done_ms``) stays the catalog's. Returns the catalog's verdicts replaced (None:
    the relationship had none)."""
    before: dict[str, Verdict | None] = {}
    for rid, fv in files.items():
        v = verdicts.get(rid)
        before[rid] = None if v is None else replace(v)
        if v is None:
            v = verdicts[rid] = Verdict(rid, fv.verdict, fv.failure_category, None, None, None, 0)
        v.verdict, v.failure_category = fv.verdict, fv.failure_category
        if fv.judge_ms is not None:
            v.judge_ms, v.judge_source = fv.judge_ms, "file"
    for r in samples:
        fv = files.get(str(r["rid"]))
        if fv is not None:
            r["verdict"] = fv.verdict
    return before


# ------------------------------------------------------------------------------- --cases-from
@dataclass
class CaseRead:
    """What ``--cases-from`` changes: per window of a relationship the files reject with a case
    checked ``breaks``, the class of its own basket; per relationship rejected without a usable
    case (or whose windows have no legs), the row's verdict."""
    info: dict[str, Any]
    rows: dict[str, FileVerdict]  # every row read (the last one per relationship)
    by_window: dict[int, str]  # window id -> valid_basket / valid_remote / invalid
    rel_class: dict[str, str]  # rid -> the row's verdict (invalid / uncertain): its windows without a basket class
    reclassed: dict[str, dict[str, Any]]  # rid -> verdict, category, no_legs, cautious, remote_why

    def window_class(self, rid: str, wid: int, cls: str) -> str:
        got = self.by_window.get(wid)
        return got if got is not None else self.rel_class.get(rid, cls)


def read_catalog_relationships(catalog: str | Path | None, rids: Iterable[str]) -> dict[str, tuple[list[str], list[str]]]:
    """rid -> (aliases in position order, constraint lines) from the catalog; {} without it."""
    rids = sorted(set(rids))
    out: dict[str, tuple[list[str], list[str]]] = {}
    if catalog is None or not rids or not Path(catalog).expanduser().is_file():
        return out
    conn = _readonly(catalog)
    try:
        if not _columns(conn, "relationships") or not _columns(conn, "relationship_markets"):
            return out
        cons: dict[str, list[str]] = {}
        for i in range(0, len(rids), _IN_CHUNK):
            part = rids[i:i + _IN_CHUNK]
            marks = ",".join("?" * len(part))
            for r in conn.execute(f"SELECT id, constraints FROM relationships WHERE id IN ({marks})", part):  # noqa: S608
                try:
                    c = json.loads(r[1])
                except (TypeError, ValueError):
                    continue
                if isinstance(c, list):
                    cons[str(r[0])] = [str(x) for x in c]
            for r in conn.execute("SELECT relationship_id, alias FROM relationship_markets "  # noqa: S608
                                  f"WHERE relationship_id IN ({marks}) ORDER BY relationship_id, position", part):
                rid = str(r[0])
                if rid in cons:
                    out.setdefault(rid, ([], cons[rid]))[0].append(str(r[1]))
    finally:
        conn.close()
    return out


def read_cases(paths: Iterable[str | Path], catalog: str | Path | None, observe_db: str | Path,
               since_ms: int | None = None, until_ms: int | None = None) -> CaseRead:
    """The ``--cases-from`` files (rows of ``discover judge --out``, read by
    :func:`read_file_verdicts`) and, for each relationship whose row is not valid and has a case
    checked ``breaks``, the class of every window's own basket in the period (``traits.legs``;
    the guaranteed payout under the catalog's constraints). A row that says valid changes
    nothing; a row not valid without a usable case (or without the relationship in the catalog,
    or with constraints that do not parse) gives its verdict to all its windows."""
    t0 = time.monotonic()
    rows, finfo = read_file_verdicts(paths)
    checked: Counter[str] = Counter()
    for fv in rows.values():
        for c in fv.cases or ():
            checked[str(c.get("checked"))] += 1
    usable = {rid: fv for rid, fv in rows.items() if fv.verdict != "valid"
              and any(c.get("checked") == bc.BREAKS for c in fv.cases or ())}
    rel_class = {rid: fv.verdict for rid, fv in rows.items() if fv.verdict != "valid"}
    defs = read_catalog_relationships(catalog, usable)
    spaces: dict[str, bc.RelationshipCases] = {}
    unparsable: list[str] = []
    for rid, fv in usable.items():
        d = defs.get(rid)
        if d is None:
            continue
        try:
            spaces[rid] = bc.RelationshipCases(d, fv.cases)
        except (DSLError, ValueError):
            unparsable.append(rid)
    reclassed: dict[str, dict[str, Any]] = {
        rid: {"verdict": rows[rid].verdict, "failure_category": rows[rid].failure_category, "windows": 0,
              "no_legs": 0, "cautious": 0, "remote_why": None, "file": rows[rid].file}
        for rid in spaces}
    by_window: dict[int, str] = {}
    n_cautious = 0
    rids = sorted(spaces)
    conn = _readonly(observe_db)
    try:
        for i in range(0, len(rids), _IN_CHUNK):
            part = rids[i:i + _IN_CHUNK]
            where = [f"relationship_id IN ({','.join('?' * len(part))})"]
            params: list[Any] = list(part)
            if since_ms is not None:
                where.append("opened_ms >= ?")
                params.append(int(since_ms))
            if until_ms is not None:
                where.append("opened_ms < ?")
                params.append(int(until_ms))
            for r in _chunks(conn, "obs_windows", ("id", "relationship_id", "traits"), " AND ".join(where), params,
                             key="id"):
                rid = str(r["relationship_id"])
                x = reclassed[rid]
                x["windows"] += 1
                try:
                    legs = bc.legs_of(json.loads(r["traits"])) if r["traits"] else None
                except ValueError:
                    legs = None
                if legs is None:
                    x["no_legs"] += 1
                    continue
                rc = spaces[rid]
                v = rc.verdict(legs)
                by_window[int(r["id"])] = v.cls
                if v.cautious:
                    x["cautious"] += 1
                    n_cautious += 1
                if v.cls == "valid_remote" and x["remote_why"] is None:
                    x["remote_why"] = str(rc.cases[v.hurting[0]].get("why") or "")[:WHY_CHARS]
    finally:
        conn.close()
    info = {**{k: finfo[k] for k in ("files", "rows", "ignored_error", "ignored_no_verdict", "duplicates", "errors")},
            "relationships": len(rows), "valid_rows": sum(1 for fv in rows.values() if fv.verdict == "valid"),
            "not_valid_rows": len(rel_class), "with_cases": sum(1 for fv in rows.values() if fv.cases),
            "cases_checked": dict(sorted(checked.items())),
            "with_usable_case": len(usable), "reclassed": len(spaces),
            "usable_cases": sum(1 for fv in usable.values() for c in fv.cases or () if c.get("checked") == bc.BREAKS),
            "usable_cases_unproven": sum(1 for fv in usable.values() for c in fv.cases or ()
                                         if c.get("checked") == bc.BREAKS and c.get("unproven")),
            "not_in_catalog": sorted(r for r in usable if r not in defs)[:50],
            "not_in_catalog_count": sum(1 for r in usable if r not in defs),
            "unparsable": sorted(unparsable)[:50], "windows_classed": len(by_window),
            "windows_no_legs": sum(x["no_legs"] for x in reclassed.values()),
            "windows_cautious": n_cautious, "classify_s": round(time.monotonic() - t0, 3),
            "method": "least payout per case: the case's outcomes fixed, constraints it contradicts (or that name a "
                      "HALF market) dropped, the rest kept; markets not fixed split into independent components, "
                      f"each enumerated (at most {bc.CASE_MAX_STATES} worlds), else taken as free (cautious)"}
    return CaseRead(info, rows, by_window, rel_class, reclassed)


def read_largest(conn: sqlite3.Connection) -> dict[str, tuple[float, float | None]]:
    """Per relationship over the whole run: its largest ``peak_profit`` and that window's
    ``peak_roi`` (the return the doubtful class is decided by, as the dashboard's recorded table)."""
    out: dict[str, tuple[float, float | None]] = {}
    for r in _chunks(conn, "obs_windows", ("relationship_id", "peak_profit", "open_profit", "peak_roi"), key="id"):
        p = _f(r["peak_profit"])
        p = p if p is not None else (_f(r["open_profit"]) or 0.0)
        rid = str(r["relationship_id"])
        old = out.get(rid)
        if old is None or p > old[0]:
            out[rid] = (p, _f(r["peak_roi"]))
    return out


@dataclass(slots=True)
class Win:
    id: int
    rid: str
    opened: int
    last_seen: int
    closed: int | None
    open_profit: float
    peak_profit: float
    peak_ms: int
    tw_profit: float | None
    usd_s: float | None
    observed_ms: int | None
    delay_points: tuple[tuple[int, float], ...]  # (ms, probe profit) of the delay columns

    @property
    def end(self) -> int:
        return self.closed if self.closed is not None and self.closed > self.last_seen else self.last_seen


def _f(v: Any) -> float | None:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def _i(v: Any) -> int | None:
    x = _f(v)
    return int(x) if x is not None else None


def _win(r: Mapping[str, Any]) -> Win:
    opened = int(r["opened_ms"])
    points: list[tuple[int, float]] = []
    try:
        delays = json.loads(r["delays"]) if r["delays"] else {}
    except (TypeError, ValueError):
        delays = {}
    for d, col in _DELAY_COLS:
        v = _f(r[col])
        at = delays.get(str(d)) if isinstance(delays, dict) else None
        if v is not None and isinstance(at, list) and at and isinstance(at[0], int | float):
            points.append((opened + int(at[0]), v))
    open_profit = _f(r["open_profit"]) or 0.0
    return Win(int(r["id"]), str(r["relationship_id"]), opened, int(r["last_seen_ms"] or opened),
               int(r["closed_ms"]) if r["closed_ms"] is not None else None, open_profit,
               _f(r["peak_profit"]) if r["peak_profit"] is not None else open_profit,
               int(r["peak_ms"]) if r["peak_ms"] is not None else opened, _f(r["tw_profit"]), _f(r["profit_usd_s"]),
               int(r["observed_ms"]) if r["observed_ms"] is not None else None, tuple(sorted(points)))


def _measures(w: Win) -> dict[str, float | None]:
    return {"open_profit": w.open_profit, "peak_profit": w.peak_profit, "tw_profit": w.tw_profit,
            "profit_usd_s": w.usd_s}


# ------------------------------------------------------------------------------- part 1 cells
@dataclass
class Cell:
    rids: set[str] = field(default_factory=set)
    windows: int = 0
    window_ms: int = 0
    observed_ms: int = 0
    strategy_ok: int = 0
    gates_clear: int = 0
    sums: dict[str, float] = field(default_factory=lambda: dict.fromkeys(MEASURES, 0.0))
    # float32: a median needs no more, and memory is short on the observation machine
    values: dict[str, array] = field(default_factory=lambda: {m: array("f") for m in MEASURES})

    def add(self, w: Win, strategy_ok: Any, gates: Any) -> None:
        self.rids.add(w.rid)
        self.windows += 1
        self.window_ms += max(0, w.last_seen - w.opened)
        self.observed_ms += int(w.observed_ms or 0)
        self.strategy_ok += strategy_ok == 1
        self.gates_clear += gates == []
        for m, v in _measures(w).items():
            if v is not None:
                self.sums[m] += v
                self.values[m].append(v)

    def out(self) -> dict[str, Any]:
        return {"relationships": len(self.rids), "windows": self.windows, "window_s": round(self.window_ms / 1000, 1),
                "observed_s": round(self.observed_ms / 1000, 1), "strategy_ok_windows": self.strategy_ok,
                "gates_clear_windows": self.gates_clear,
                "sum": {m: round(v, 4) for m, v in self.sums.items()},
                "median": {m: _median(self.values[m]) for m in MEASURES}}


def _median(values: Sequence[float]) -> float | None:
    if not values:
        return None
    v = sorted(values)
    mid = len(v) // 2
    return round(v[mid] if len(v) % 2 else (v[mid - 1] + v[mid]) / 2.0, 6)


def _share(part: float, whole: float) -> float | None:
    return round(part / whole, 4) if whole > 0 else None


# ------------------------------------------------------------------------------- detail
@dataclass
class Detail:
    """Samples and probe-budget ladder points of the windows asked for, and where each UTC day's
    rows were found."""
    points: dict[int, list[tuple[int, float]]] = field(default_factory=dict)
    days: dict[str, str] = field(default_factory=dict)  # day -> observe.db | file | partial | missing
    files_read: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def add(self, wid: int, ts: Any, profit: Any) -> None:
        v = _f(profit)
        if ts is None or v is None:
            return
        self.points.setdefault(wid, []).append((int(ts), v))


def _ladder_profit(text: Any, budget: float) -> float | None:
    try:
        entries = json.loads(text) if isinstance(text, str) else text
    except ValueError:
        return None
    for e in entries or ():
        if isinstance(e, dict) and _f(e.get("budget")) is not None and abs(float(e["budget"]) - budget) < 1e-9:
            return _f(e.get("profit"))
    return None


def _read_detail_db(conn: sqlite3.Connection, wids: Sequence[int], budget: float, det: Detail) -> None:
    has_l = bool(_columns(conn, "obs_ladders"))
    has_s = bool(_columns(conn, "obs_samples"))
    for i in range(0, len(wids), _IN_CHUNK):
        part = list(wids[i:i + _IN_CHUNK])
        marks = ",".join("?" * len(part))
        if has_s:
            for r in conn.execute(f"SELECT window_id, ts_ms, profit FROM obs_samples WHERE window_id IN ({marks})",  # noqa: S608
                                  part):
                det.add(int(r[0]), r[1], r[2])
        if has_l:
            for r in conn.execute(f"SELECT window_id, ts_ms, ladder FROM obs_ladders WHERE window_id IN ({marks})",  # noqa: S608
                                  part):
                det.add(int(r[0]), r[1], _ladder_profit(r[2], budget))


def _detail_lines(path: Path) -> Iterator[bytes]:
    with open(path, "rb") as fh, zstandard.ZstdDecompressor().stream_reader(fh) as zr:
        buf = b""
        for chunk in iter(lambda: zr.read(1 << 20), b""):
            buf += chunk
            *lines, buf = buf.split(b"\n")
            yield from lines
        if buf:
            yield buf


def _file_day(path: Path) -> str | None:
    """The UTC day a detail file holds (its header), None when it is not one."""
    try:
        for raw in _detail_lines(path):
            obj = json.loads(raw)
            return str(obj["day"]) if isinstance(obj, dict) and obj.get("format") == _DETAIL_FORMAT else None
    except (OSError, ValueError, KeyError, zstandard.ZstdError):
        return None
    return None


def _read_detail_file(path: Path, wids: set[int], budget: float, det: Detail) -> None:
    """The rows of ``wids`` in ``obs_samples`` / ``obs_ladders`` of one detail file, streamed:
    the rows of other tables are skipped unparsed, and reading stops after both tables."""
    want = {"obs_samples", "obs_ladders"}
    table: str | None = None
    cols: dict[str, int] = {}
    done: set[str] = set()
    for raw in _detail_lines(path):
        if raw[:1] == b"[":
            if table not in want:
                continue
            row = json.loads(raw)
            wid = row[cols["window_id"]]
            if wid in wids:
                if table == "obs_samples":
                    det.add(int(wid), row[cols["ts_ms"]], row[cols["profit"]])
                else:
                    det.add(int(wid), row[cols["ts_ms"]], _ladder_profit(row[cols["ladder"]], budget))
            continue
        obj = json.loads(raw)
        if "table" in obj:
            table = str(obj["table"])
            cols = {c: i for i, c in enumerate(obj["columns"])}
        elif "table_end" in obj:
            done.add(str(obj["table_end"]))
            table = None
            if want <= done:
                return


def find_detail_files(dirs: Iterable[str | Path]) -> list[Path]:
    out: set[Path] = set()
    for d in dirs:
        p = Path(d).expanduser()
        if p.is_dir():
            out.update(f.resolve() for f in p.rglob(f"*{_DETAIL_SUFFIX}"))
    return sorted(out)


def read_detail(observe_db: str | Path, windows: Sequence[Win], ledger: Sequence[Mapping[str, Any]],
                dirs: Sequence[str | Path], budget: float) -> Detail:
    """The detail points of ``windows``: from observe.db, and for the UTC days whose rows were
    rolled off (a ledger row whose delete began and that was not imported), from the files found
    under ``dirs``. A day without a file is reported, never fatal."""
    det = Detail()
    if not windows:
        return det
    conn = _readonly(observe_db)
    try:
        _read_detail_db(conn, sorted({w.id for w in windows}), budget, det)
    finally:
        conn.close()
    gone: dict[str, set[str]] = {}
    for e in ledger:
        if e.get("deleted_rows") is not None and e.get("imported_ms") is None:
            gone.setdefault(day_text(int(e["day_ms"])), set()).add(Path(str(e["file"])).name)
    by_day: dict[str, list[Win]] = {}
    for w in windows:
        for day_ms in range(w.opened - w.opened % DAY_MS, w.end + 1, DAY_MS):
            by_day.setdefault(day_text(day_ms), []).append(w)
    need = {d for d in by_day if d in gone}
    for d in by_day:
        det.days[d] = "observe.db"
    if not need:
        return det
    found: dict[str, set[str]] = {}
    for path in find_detail_files(dirs):
        day = _file_day(path)
        if day not in need or path.name in found.get(day, set()):
            continue
        try:
            _read_detail_file(path, {w.id for w in by_day[day]}, budget, det)
        except (OSError, ValueError, KeyError, IndexError, zstandard.ZstdError) as exc:
            det.errors.append(f"{path}: {type(exc).__name__}: {exc}")
            continue
        found.setdefault(day, set()).add(path.name)
        det.files_read.append(str(path))
    for d in need:
        got = found.get(d, set())
        det.days[d] = "file" if gone[d] <= got else "partial" if got else "missing"
    for wid, pts in det.points.items():
        det.points[wid] = sorted(set(pts))
    return det


# ------------------------------------------------------------------------------- part 2
@dataclass(slots=True)
class Kept:
    """What a verdict at t leaves of one window."""
    sums: dict[str, float]
    time_ms: int
    partial: bool = False
    detail: bool = True
    age_ms: int | None = None


def window_after(w: Win, t: int, points: Sequence[tuple[int, float]]) -> Kept:
    """What of ``w`` a verdict known at ``t`` makes usable. Opened at or after t: all of it.
    Seen open at t (``last_seen >= t``): the profit at t (the last recorded point at or before t:
    the opening, a delay column, a sample or a probe-budget ladder), the peak after t, the
    USDC-seconds after t (``profit_usd_s`` minus the step function's integral up to t), their
    time-weighted mean and the time after t. Else nothing."""
    full = _measures(w)
    if w.opened >= t:
        return Kept({m: v or 0.0 for m, v in full.items()}, max(0, w.last_seen - w.opened))
    if w.last_seen < t:
        return Kept(dict.fromkeys(MEASURES, 0.0), 0)
    pts = sorted({(w.opened, w.open_profit), *w.delay_points, *points})
    at_ts, at = pts[0]
    area = 0.0  # USDC * ms from the opening to t
    for i, (ts, v) in enumerate(pts):
        if ts > t:
            break
        at_ts, at = ts, v
        nxt = pts[i + 1][0] if i + 1 < len(pts) else t
        area += v * max(0, min(nxt, t) - ts)
    later = [v for ts, v in pts if ts > t]
    peak = w.peak_profit if w.peak_ms >= t else max([at, *later])
    usd_s = full["profit_usd_s"]
    rem = max(0.0, usd_s - area / 1000.0) if usd_s is not None else 0.0
    rem_obs = (w.observed_ms - (t - w.opened)) if w.observed_ms is not None else (w.last_seen - t)
    tw = rem * 1000.0 / rem_obs if rem_obs > 0 else at
    return Kept({"open_profit": at, "peak_profit": peak, "tw_profit": tw, "profit_usd_s": rem},
                w.last_seen - t, partial=True, detail=bool(points), age_ms=t - at_ts)


def _line(name: str, rels: Mapping[str, list[Win]], when: Mapping[str, int | None], det: Detail,
          totals: Mapping[str, float], total_ms: int) -> dict[str, Any]:
    sums = dict.fromkeys(MEASURES, 0.0)
    time_ms = 0
    counted = first_open = partial = no_detail = 0
    ages: list[float] = []
    rest: list[float] = []
    for rid, ws in rels.items():
        t = when.get(rid)
        if t is None:
            continue
        counted += 1
        if ws[0].opened < t <= ws[0].last_seen:
            first_open += 1
            rest.append(ws[0].last_seen - t)
        for w in ws:
            k = window_after(w, t, det.points.get(w.id, ()))
            for m in MEASURES:
                sums[m] += k.sums[m]
            time_ms += k.time_ms
            if k.partial:
                partial += 1
                no_detail += not k.detail
                if k.age_ms is not None:
                    ages.append(k.age_ms)
    return {"line": name, "relationships": counted, "first_window_open_at_t": first_open,
            "first_window_left_s_median": _sec(_median(rest)), "partial_windows": partial,
            "partial_windows_without_detail": no_detail, "value_age_s_median": _sec(_median(ages)),
            "value_age_s_max": _sec(max(ages) if ages else None),
            "kept": {m: round(v, 4) for m, v in sums.items()}, "kept_window_s": round(time_ms / 1000, 1),
            "share": {**{m: _share(sums[m], totals[m]) for m in MEASURES}, "window_s": _share(time_ms, total_ms)}}


def _sec(ms: float | None) -> float | None:
    return None if ms is None else round(ms / 1000.0, 3)


def line_times(rels: Mapping[str, list[Win]], verdicts: Mapping[str, Verdict],
               delays_s: Sequence[float]) -> list[tuple[str, dict[str, int | None]]]:
    """Part 2's lines: their name and, per valid relationship, the moment t its verdict is known."""
    out: list[tuple[str, dict[str, int | None]]] = []
    for d in delays_s:
        name = "beforehand (d = 0)" if d == 0 else f"d = {d:g} s"
        out.append((name, {r: ws[0].opened + int(d * 1000) for r, ws in rels.items()}))
    out.append(("as measured (own judge time)",
                {r: (ws[0].opened + verdicts[r].judge_ms if verdicts[r].judge_ms is not None else None)
                 for r, ws in rels.items()}))
    out.append(("only later windows", {r: ws[0].end + 1 for r, ws in rels.items()}))
    out.append(("next night (verdict done_ms)", {r: verdicts[r].first_done_ms for r in rels}))
    return out


def windows_open_at(rels: Mapping[str, list[Win]], times: Sequence[tuple[str, Mapping[str, int | None]]]) -> list[Win]:
    """The windows seen open at some line's t: the only ones whose detail is needed."""
    out: dict[int, Win] = {}
    for _name, when in times:
        for rid, t in when.items():
            if t is None:
                continue
            for w in rels.get(rid, ()):
                if w.opened < t <= w.last_seen:
                    out[w.id] = w
    return sorted(out.values(), key=lambda w: w.id)


def delay_table(rels: Mapping[str, list[Win]], verdicts: Mapping[str, Verdict], delays_s: Sequence[float],
                det: Detail) -> dict[str, Any]:
    """Part 2 over the valid relationships' windows (``rels``: rid -> windows by opening)."""
    totals = dict.fromkeys(MEASURES, 0.0)
    total_ms = 0
    for ws in rels.values():
        for w in ws:
            for m, v in _measures(w).items():
                totals[m] += v or 0.0
            total_ms += max(0, w.last_seen - w.opened)
    lines = [_line(name, rels, when, det, totals, total_ms) for name, when in line_times(rels, verdicts, delays_s)]
    timed = [v for r, v in verdicts.items() if r in rels and v.judge_ms is not None]
    judge = [v.judge_ms for v in timed]
    return {"relationships": len(rels), "windows": sum(len(ws) for ws in rels.values()),
            "total": {m: round(v, 4) for m, v in totals.items()}, "total_window_s": round(total_ms / 1000, 1),
            "judge_s_median": _sec(_median(judge)), "judge_s_p90": _sec(_pct(judge, 0.9)),
            "judge_time_unknown": len(rels) - len(judge),
            "judge_time_from": {src: sum(1 for v in timed if v.judge_source == src) for src in ("catalog", "file")},
            "lines": lines}


def _pct(values: Sequence[float], q: float) -> float | None:
    if not values:
        return None
    v = sorted(values)
    return float(v[min(len(v) - 1, int(math.ceil(q * len(v))) - 1)])


# ------------------------------------------------------------------------------- part 4: T_v
def _group_line(name: str, rels: Mapping[str, list[Win]], when: Mapping[str, int | None],
                det: Detail) -> dict[str, Any]:
    """A delay line at each relationship's own t, its shares of the recorded total of the
    relationships it counts (those with a t), that total given in absolute terms."""
    timed = {r: ws for r, ws in rels.items() if when.get(r) is not None}
    totals = dict.fromkeys(MEASURES, 0.0)
    total_ms = 0
    for ws in timed.values():
        for w in ws:
            for m, v in _measures(w).items():
                totals[m] += v or 0.0
            total_ms += max(0, w.last_seen - w.opened)
    out = _line(name, timed, when, det, totals, total_ms)
    out["total"] = {m: round(v, 4) for m, v in totals.items()}
    out["total_window_s"] = round(total_ms / 1000, 1)
    return out


def after_verdict_table(rels: Mapping[str, list[Win]], times: Mapping[str, VerdictTime], det: Detail) -> dict[str, Any]:
    """What a verdict at ``T_v`` leaves of ``rels``' windows (the delay lines' rule): all of them,
    then by source group (``open_day``, ``open``, ``other``)."""
    when = {r: (times[r].t_ms if r in times else None) for r in rels}
    lines = [_group_line("all", rels, when, det)]
    for g in SOURCE_GROUPS:
        sub = {r: ws for r, ws in rels.items() if r in times and times[r].group == g}
        lines.append(_group_line(g, sub, when, det))
    untimed = [r for r in rels if when[r] is None]
    return {"relationships": len(rels), "without_time": len(untimed),
            "without_time_peak": round(sum(w.peak_profit for r in untimed for w in rels[r]), 4), "lines": lines}


def windows_open_at_tv(rels: Mapping[str, list[Win]], times: Mapping[str, VerdictTime]) -> list[Win]:
    return windows_open_at(rels, [("T_v", {r: (times[r].t_ms if r in times else None) for r in rels})])


def in_time_table(first_open: Mapping[str, int], classes: Mapping[str, str], times: Mapping[str, VerdictTime],
                  in_time_s: float) -> dict[str, Any]:
    """"Judged in time" = ``T_v <= first window opened + in_time_s``, over the judged relationships
    with a window in the period (their first window in the period read): count and share by
    source group and by the UTC day of the first window; the lag ``T_v - first opened``."""
    limit = int(round(in_time_s * 1000))
    groups: dict[str, dict[str, Any]] = {g: {"relationships": 0, "in_time": 0, "lag": []} for g in SOURCE_GROUPS}
    detail: dict[str, dict[str, int]] = {}
    days: dict[str, dict[str, Any]] = {}
    no_time = 0
    for rid, first in first_open.items():
        if classes.get(rid) not in JUDGED:
            continue
        vt = times.get(rid)
        if vt is None or vt.t_ms is None:
            no_time += 1
            continue
        lag = vt.t_ms - first
        ok = lag <= limit
        g = groups[vt.group]
        g["relationships"] += 1
        g["in_time"] += ok
        g["lag"].append(lag)
        d = detail.setdefault(vt.source, {"relationships": 0, "in_time": 0})
        d["relationships"] += 1
        d["in_time"] += ok
        day = days.setdefault(day_text(first), {"relationships": 0, "in_time": 0,
                                                "by_source": {s: [0, 0] for s in SOURCE_GROUPS}})
        day["relationships"] += 1
        day["in_time"] += ok
        day["by_source"][vt.group][0] += ok
        day["by_source"][vt.group][1] += 1
    every = [x for g in groups.values() for x in g["lag"]]

    def stats(n: int, k: int, lag: Sequence[float]) -> dict[str, Any]:
        return {"relationships": n, "in_time": k, "share": _share(k, n), "lag_s_median": _sec(_median(lag)),
                "lag_s_p90": _sec(_pct(lag, 0.9))}

    return {"in_time_s": in_time_s, "rule": "T_v <= first window opened + in_time_s",
            **stats(sum(g["relationships"] for g in groups.values()), sum(g["in_time"] for g in groups.values()), every),
            "without_time": no_time,
            "by_source": {name: stats(g["relationships"], g["in_time"], g["lag"]) for name, g in groups.items()},
            "by_source_detail": {k: {**v, "share": _share(v["in_time"], v["relationships"])}
                                 for k, v in sorted(detail.items())},
            "by_day": {d: {**x, "share": _share(x["in_time"], x["relationships"]),
                           "by_source": {g: {"in_time": a, "relationships": n} for g, (a, n) in x["by_source"].items()}}
                       for d, x in sorted(days.items())}}


# ------------------------------------------------------------------------------- doubt, files
_SHARE_CLASSES = (("invalid", "invalid"), ("doubtful", "valid_doubtful"), ("valid", "valid"))
DOUBTFUL_LIST = 20


def _shares(part: Cell | None, whole: Cell | None) -> dict[str, float | None]:
    return {m: _share(part.sums[m] if part else 0.0, whole.sums[m] if whole else 0.0) for m in MEASURES}


def doubtful_summary(verdicts: Mapping[str, Verdict], largest: Mapping[str, tuple[float, float | None]],
                     threshold: float | None) -> dict[str, Any]:
    """The relationships judged valid whose largest window's ``peak_roi`` is above ``threshold``
    (over the whole run, whatever the period read), the largest first."""
    out: dict[str, Any] = {"threshold": threshold, "return": "peak_roi of the window with the largest peak_profit",
                           "relationships": 0, "largest": []}
    if threshold is None:
        return out
    rows = [(rid, *largest[rid]) for rid, v in verdicts.items()
            if rid in largest and with_doubt(v.verdict, largest[rid][1], threshold) == "valid_doubtful"]
    rows.sort(key=lambda x: -x[1])
    out["relationships"] = len(rows)
    out["largest"] = [{"rid": rid, "peak_profit": round(p, 4), "peak_roi": round(roi, 4) if roi is not None else None}
                      for rid, p, roi in rows[:DOUBTFUL_LIST]]
    return out


def change_table(info: Mapping[str, Any] | None, files: Mapping[str, FileVerdict],
                 before: Mapping[str, Verdict | None], class_of: Any, shapes: Mapping[str, str],
                 moved_peak: Mapping[str, float]) -> dict[str, Any] | None:
    """How many relationships took a verdict from the files and how many changed class (catalog
    class -> file class), with the file's failure categories of the changed ones and the
    ``peak_profit`` (summed over their windows in the period read) that moved with them."""
    if info is None:
        return None
    changes: dict[str, dict[str, Any]] = {}
    unchanged = 0
    for rid, fv in files.items():
        shape = shapes.get(rid, "unknown")
        old = class_of(before.get(rid), shape, rid)
        new = class_of(Verdict(rid, fv.verdict, fv.failure_category, None, None, None), shape, rid)
        if old == new:
            unchanged += 1
            continue
        c = changes.setdefault(f"{old} -> {new}", {"relationships": 0, "peak_profit": 0.0, "failure_categories": {},
                                                    "rids": []})
        c["relationships"] += 1
        c["peak_profit"] += moved_peak.get(rid, 0.0)
        cat = fv.failure_category or "none"
        c["failure_categories"][cat] = c["failure_categories"].get(cat, 0) + 1
        c["rids"].append(rid)
    for c in changes.values():
        c["peak_profit"] = round(c["peak_profit"], 4)
        c["rids"] = sorted(c["rids"])[:50]
    judge_from_file = sum(1 for fv in files.values() if fv.judge_ms is not None)
    return {**info, "relationships": len(files), "changed": sum(c["relationships"] for c in changes.values()),
            "unchanged": unchanged, "had_no_catalog_verdict": sum(1 for r in files if before.get(r) is None),
            "judge_time_from_file": judge_from_file,
            "changes": dict(sorted(changes.items(), key=lambda kv: -kv[1]["peak_profit"]))}


def cases_table(cases: CaseRead, cells: Mapping[str, Mapping[str, Sequence[float]]],
                catalog_verdicts: Mapping[str, Verdict | None]) -> dict[str, Any]:
    """What ``--cases-from`` re-classed: per relationship its catalog verdict and category, the
    file's verdict, its windows of the period and their ``peak_profit`` by new class, and for
    ``valid_remote`` the case's ``why``; the largest total ``peak_profit`` first."""
    rows: list[dict[str, Any]] = []
    totals: dict[str, list[float]] = {}
    for rid, x in cases.reclassed.items():
        got = cells.get(rid, {})
        v = catalog_verdicts.get(rid)
        for c, (n, pk) in got.items():
            t = totals.setdefault(c, [0, 0, 0.0])
            t[0] += 1
            t[1] += n
            t[2] += pk
        rows.append({"rid": rid, "catalog_verdict": v.verdict if v is not None else None,
                     "catalog_category": v.failure_category if v is not None else None,
                     "file_verdict": x["verdict"], "file_category": x["failure_category"],
                     "windows": {c: int(got[c][0]) for c in ALL_CLASSES if c in got},
                     "peak_profit": {c: round(got[c][1], 4) for c in ALL_CLASSES if c in got},
                     "peak_profit_total": round(sum(g[1] for g in got.values()), 4),
                     "no_legs": x["no_legs"], "cautious": x["cautious"],
                     "remote_why": x["remote_why"] if "valid_remote" in got else None})
    rows.sort(key=lambda r: (-r["peak_profit_total"], r["rid"]))
    return {**cases.info,
            "unit": "relationships re-classed (row not valid, a case checked 'breaks'): their windows of the period "
                    "by the class of each window's own basket; peak_profit in USDC; 'no legs' = windows without a "
                    "recorded basket (they keep the row's verdict); 'cautious' = windows where some markets were "
                    "taken as free",
            "by_class": {c: {"relationships": int(totals[c][0]), "windows": int(totals[c][1]),
                             "peak_profit": round(totals[c][2], 4)} for c in ALL_CLASSES if c in totals},
            "relationships_table": rows}


# ------------------------------------------------------------------------------- the study
def _settings_of(conn: sqlite3.Connection) -> dict[str, Any]:
    row = conn.execute("SELECT settings FROM obs_sessions ORDER BY id DESC LIMIT 1").fetchone() \
        if _columns(conn, "obs_sessions") else None
    try:
        s = json.loads(row[0]) if row and row[0] else {}
    except ValueError:
        s = {}
    obs = s.get("observe") if isinstance(s, dict) else None
    obs = obs if isinstance(obs, dict) else {}
    return {"sample_interval_s": _f(obs.get("sample_interval_s")) or 1.0,
            "ladder_interval_s": _f(obs.get("ladder_interval_s")) or 30.0,
            "probe_budget_usd": _f(obs.get("probe_budget_usd")) or 1000.0,
            "from_session": bool(obs)}


def judge_study(observe_db: str | Path, catalog: str | Path | None, *, delays_s: Sequence[float] = DEFAULT_DELAYS_S,
                since_ms: int | None = None, until_ms: int | None = None, detail_dirs: Sequence[str | Path] = (),
                max_windows: int | None = None, doubtful_roi: float | None = DOUBTFUL_ROI,
                verdicts_from: Sequence[str | Path] = (), in_time_s: float = DEFAULT_IN_TIME_S,
                sample: str | Path | None = None, benchmark: str | Path | None = None,
                cases_from: Sequence[str | Path] = ()) -> dict[str, Any]:
    """The study as one JSON-ready dict (see the module docstring). Never writes.
    ``doubtful_roi`` None: no doubtful class. ``verdicts_from``: files / directories of
    ``discover judge --out`` rows whose verdicts replace the catalog's. ``in_time_s``: part 4's
    "judged in time" limit after the first window's opening. ``sample`` (a file of ``study
    judge-sample``) splits the second-opinion table (``verdicts_from_files``) by reason;
    ``benchmark`` (``study judge-sample --benchmark``) scores the files' verdicts and the nightly
    judge's against it (key ``benchmark``); the confidence table is ``part4["judge_confidence"]``
    (part 5 of the text). ``cases_from`` (files of ``discover judge --out`` with ``cases``):
    the windows of a relationship whose row there is not valid and has a case checked ``breaks``
    take the class of their own basket (``valid_basket`` / ``valid_remote`` / ``invalid``); key
    ``cases_from`` (absent without the option)."""
    conn = _readonly(observe_db)
    try:
        meta = conn.execute("SELECT value FROM obs_meta WHERE key = ?", (UID_KEY,)).fetchone() \
            if _columns(conn, "obs_meta") else None
        uid = str(meta[0]) if meta else None
    finally:
        conn.close()
    verdicts, samples, judged = read_verdicts(catalog, uid) if catalog is not None else ({}, [], {"rows": 0,
                                                                                                    "intervals": []})
    file_info: dict[str, Any] | None = None
    replaced: dict[str, Verdict | None] = {}
    file_verdicts: dict[str, FileVerdict] = {}
    times = read_verdict_times(catalog, uid, verdicts) if catalog is not None and verdicts else {}
    if verdicts_from:
        file_verdicts, file_info = read_file_verdicts(verdicts_from)
        replaced = apply_file_verdicts(verdicts, samples, file_verdicts)
        apply_file_times(times, file_verdicts)
    base: dict[str, Any] = {"observe_uid": uid, "catalog": str(catalog) if catalog is not None else None,
                            "verdict_rows": judged["rows"], "relationships_judged": len(verdicts)}
    if not verdicts:
        return {**base, "message": NO_VERDICTS}
    cases = read_cases(cases_from, catalog, observe_db, since_ms, until_ms) if cases_from else None
    cl = ALL_CLASSES if cases is not None else CLASSES  # the classes listed (the new ones only with the option)
    jg = ALL_JUDGED if cases is not None else JUDGED
    share_classes = (*_SHARE_CLASSES, ("basket", "valid_basket"), ("remote", "valid_remote")) \
        if cases is not None else _SHARE_CLASSES
    case_cells: dict[str, dict[str, list[float]]] = {}  # re-classed rid -> class -> [windows, peak_profit]

    conn = _readonly(observe_db)
    absent: list[str] = []
    try:
        settings = _settings_of(conn)
        wcols = _columns(conn, "obs_windows")
        absent += [f"obs_windows.{c}" for c in _WINDOW_COLS if c not in wcols]
        rates = {str(r[0]): float(r[1]) for r in conn.execute("SELECT stratum, pi FROM obs_panel_rates")} \
            if _columns(conn, "obs_panel_rates") else {}
        strata: dict[str, str] = {}
        candidates: dict[str, int] = {}
        new_per_day: dict[str, int] = {}
        for r in _chunks(conn, "obs_panel", ("relationship_id", "stratum", "u", "first_ms")):
            st = str(r["stratum"])
            strata[str(r["relationship_id"])] = st
            prov = provenance_of_stratum(st)
            candidates[prov] = candidates.get(prov, 0) + 1
            if r["first_ms"] is not None:
                d = day_text(int(r["first_ms"]))
                new_per_day[d] = new_per_day.get(d, 0) + 1
        members: set[str] = set()  # panel members: u < pi of their stratum
        for r in _chunks(conn, "obs_panel", ("relationship_id", "stratum", "u")):
            pi = rates.get(str(r["stratum"]))
            if pi is not None and r["u"] is not None and float(r["u"]) < pi:
                members.add(str(r["relationship_id"]))
        uni_prov: dict[str, str] = {}
        tracked: set[str] = set()
        for r in _chunks(conn, "obs_universe", ("relationship_id", "provenance", "tracked")):
            rid = str(r["relationship_id"])
            if r["provenance"]:
                uni_prov[rid] = str(r["provenance"])
            if r["tracked"] is None or int(r["tracked"]):
                tracked.add(rid)
        req_prov = {int(r["req_id"]): provenance_of_stratum(r["stratum"], r["provenance"])
                    for r in _chunks(conn, "obs_verify_requests", ("req_id", "stratum", "provenance"))}
        ledger = [dict(r) for r in conn.execute("SELECT * FROM obs_detail_days")] \
            if _columns(conn, "obs_detail_days") else []
        if doubtful_roi is not None and "peak_roi" not in wcols:
            absent.append("obs_windows.peak_roi (no doubtful class)")
        largest = read_largest(conn) if doubtful_roi is not None else {}
        truth = read_truth(conn)
        traits = read_traits(conn)
    finally:
        conn.close()

    def roi_of(rid: str) -> float | None:
        x = largest.get(rid)
        return x[1] if x is not None else None

    def class_of(v: Verdict | None, shape: str, rid: str) -> str:
        if v is None:
            return "partition" if shape == "partition" else "not_judged"
        return with_doubt(v.verdict, roi_of(rid), doubtful_roi)

    def prov_of(rid: str) -> str:
        st = strata.get(rid)
        return provenance_of_stratum(st, uni_prov.get(rid)) if st else uni_prov.get(rid, "unknown")

    def shape_of(rid: str, kind: str) -> str:
        st = strata.get(rid)
        if st and len(st.split("|")) == 3:
            return st.split("|")[0]
        return "partition" if kind == "negrisk_partition" else "unknown"

    cells: dict[tuple[str, str, str], Cell] = {}
    weighted = {c: dict.fromkeys(MEASURES, 0.0) for c in cl}
    valid_wins: dict[str, list[Win]] = {}
    doubtful_wins: dict[str, list[Win]] = {}
    invalid_wins: dict[str, list[Win]] = {}  # part 4: what a verdict "invalid" avoided
    classes: dict[str, str] = {}
    moved_peak: dict[str, float] = {}  # the relationships with a verdict from a file: their peak_profit sum
    panel_rids: set[str] = set()  # panel members with a window in the period
    shape_seen: dict[str, str] = {}
    first_open: dict[str, int] = {}
    windows_per_day: dict[str, int] = {}
    peaks: dict[str, float] = {}  # every relationship's peak_profit summed over its windows of the period
    n_windows = 0
    truncated = False
    where, params = [], []
    if since_ms is not None:
        where.append("opened_ms >= ?")
        params.append(int(since_ms))
    if until_ms is not None:
        where.append("opened_ms < ?")
        params.append(int(until_ms))
    conn = _readonly(observe_db)
    try:
        for r in _chunks(conn, "obs_windows", _WINDOW_COLS, " AND ".join(where), params, key="id"):
            if max_windows is not None and n_windows >= max_windows:
                truncated = True
                break
            n_windows += 1
            w = _win(r)
            kind = str(r["kind"] or "unknown")
            shape = shape_of(w.rid, kind)
            v = verdicts.get(w.rid)
            cls = class_of(v, shape, w.rid)
            if cases is not None:
                cls = cases.window_class(w.rid, w.id, cls)
                if w.rid in cases.reclassed:
                    cc = case_cells.setdefault(w.rid, {}).setdefault(cls, [0, 0.0])
                    cc[0] += 1
                    cc[1] += w.peak_profit
            shape_seen.setdefault(w.rid, shape)
            if w.rid in file_verdicts:
                moved_peak[w.rid] = moved_peak.get(w.rid, 0.0) + w.peak_profit
            peaks[w.rid] = peaks.get(w.rid, 0.0) + w.peak_profit
            try:
                gates = json.loads(r["gate_failures"]) if r["gate_failures"] is not None else None
            except ValueError:
                gates = None
            keys = {"all": "all", "provenance": prov_of(w.rid), "shape": shape, "kind": kind,
                    "failure_category": (v.failure_category or "none") if v is not None else "-",
                    "panel": "panel" if w.rid in members else "not panel"}
            for dim, val in keys.items():
                for c in (cls, "*"):
                    cell = cells.get((dim, val, c))
                    if cell is None:
                        cell = cells[(dim, val, c)] = Cell()
                    cell.add(w, r["strategy_ok"], gates)
            if w.rid in members:
                panel_rids.add(w.rid)
                pi = rates.get(strata.get(w.rid, ""))
                if pi:
                    for m, x in _measures(w).items():
                        weighted[cls][m] += (x or 0.0) / pi
            if cls == "valid":
                valid_wins.setdefault(w.rid, []).append(w)
            elif cls == "valid_doubtful":
                doubtful_wins.setdefault(w.rid, []).append(w)
            elif cls == "invalid":
                invalid_wins.setdefault(w.rid, []).append(w)
            classes.setdefault(w.rid, cls)
            if w.rid not in first_open or w.opened < first_open[w.rid]:
                first_open[w.rid] = w.opened
            d = day_text(w.opened)
            windows_per_day[d] = windows_per_day.get(d, 0) + 1
    finally:
        conn.close()
    for ws in (*valid_wins.values(), *doubtful_wins.values(), *invalid_wins.values()):
        ws.sort(key=lambda w: (w.opened, w.id))

    # part 1
    part1: dict[str, Any] = {"by_verdict": {c: cells[("all", "all", c)].out() for c in (*cl, "*")
                                            if ("all", "all", c) in cells}, "by": {}}
    for dim in DIMS:
        vals = sorted({k[1] for k in cells if k[0] == dim})
        table: dict[str, Any] = {}
        for val in vals:
            every = cells[(dim, val, "*")]
            judged_c = [cells[(dim, val, c)] for c in jg if (dim, val, c) in cells]
            table[val] = {
                "all": every.out(),
                **{c: cells[(dim, val, c)].out() for c in cl if (dim, val, c) in cells},
                **{f"{key}_share": _shares(cells.get((dim, val, c)), every) for key, c in share_classes},
                "judged_share": {"relationships": _share(sum(len(c.rids) for c in judged_c), len(every.rids)),
                                 **{m: _share(sum(c.sums[m] for c in judged_c), every.sums[m]) for m in MEASURES}},
            }
        part1["by"][dim] = table
    allc = cells.get(("all", "all", "*"))
    judged_all = [cells[("all", "all", c)] for c in jg if ("all", "all", c) in cells]
    wsum = {m: sum(weighted[c][m] for c in cl) for m in MEASURES}
    for key, c in share_classes:
        part1[f"{key}_share"] = _shares(cells.get(("all", "all", c)), allc)
    if cases is not None:
        part1["unit"] = ("relationships: a relationship whose windows were classed by their own basket "
                         "(--cases-from) counts in each class it has a window in; 'all' counts it once")
    part1["panel_weighted"] = {"sum": {c: {m: round(x, 4) for m, x in weighted[c].items()} for c in cl},
                               "relationships_with_window": len(panel_rids), "too_few": len(panel_rids) < PANEL_FEW,
                               **{f"{key}_share": {m: _share(weighted[c][m], wsum[m]) for m in MEASURES}
                                  for key, c in share_classes}}
    dc = cells.get(("all", "all", "valid_doubtful"))
    coverage = {
        "relationships_with_window": len(allc.rids) if allc else 0,
        "judged_with_window": sum(len(c.rids) for c in judged_all),
        "share_by_count": _share(sum(len(c.rids) for c in judged_all), len(allc.rids) if allc else 0),
        "share_by_measure": {m: _share(sum(c.sums[m] for c in judged_all), allc.sums[m] if allc else 0.0)
                             for m in MEASURES},
        "judged_without_window_in_period": sum(1 for r in verdicts if r not in first_open),
        "doubtful_with_window": len(dc.rids) if dc else 0,
        "doubtful_share_by_measure": _shares(dc, allc),
    }
    # the unbiased figure: the sample requests' validity per provenance group
    groups: dict[str, list[int]] = {}
    seen: set[tuple[str, str]] = set()
    for s in samples:
        g = req_prov.get(int(s["req_id"])) or prov_of(str(s["rid"]))
        if (g, str(s["rid"])) in seen:
            continue
        seen.add((g, str(s["rid"])))
        k = groups.setdefault(g, [0, 0, 0, 0])
        k[0] += 1
        k[1] += s["verdict"] == "valid"
        k[2] += s["verdict"] == "invalid"
        k[3] += s["verdict"] == "uncertain"
    tot = [sum(k[i] for k in groups.values()) for i in range(4)]
    sample_validity = {g: {"answered": k[0], "valid": k[1], "invalid": k[2], "uncertain": k[3],
                           "rate": _share(k[1], k[0]), "ci95": wilson(k[1], k[0])}
                       for g, k in sorted({**groups, "all": tot}.items())} if samples else {}

    # part 2
    probe = settings["probe_budget_usd"]
    both = {**valid_wins, **doubtful_wins}
    partial_needed = windows_open_at(both, line_times(both, verdicts, delays_s))
    det = read_detail(observe_db, partial_needed, ledger, detail_dirs, probe)
    part2 = delay_table(valid_wins, verdicts, delays_s, det)
    part2_doubtful = delay_table(doubtful_wins, verdicts, delays_s, det) if doubtful_roi is not None else None

    # part 4: the recorded verdict's time T_v. Its windows open at T_v not asked above are read
    # apart, so part 2's "detail" figures stay those of part 2.
    every = {**valid_wins, **doubtful_wins, **invalid_wins}
    asked = {w.id for w in partial_needed}
    extra = [w for w in windows_open_at_tv(every, times) if w.id not in asked]
    det4 = read_detail(observe_db, extra, ledger, detail_dirs, probe) if extra else Detail()
    det_all = Detail(points={**det.points, **det4.points})
    mine = [times[r] for r in verdicts if r in times]
    off4 = {d: x for d, x in det4.days.items() if x != "observe.db"}
    part4 = {
        "time_from": {k: sum(1 for t in mine if t.how == k) for k in TIME_FROM},
        "time_from_text": TIME_FROM,
        "source_detail": dict(sorted(Counter(t.source for t in mine).items())),
        "after_verdict": {"valid": after_verdict_table(valid_wins, times, det_all),
                          "valid_doubtful": after_verdict_table(doubtful_wins, times, det_all)
                          if doubtful_roi is not None else None,
                          "invalid_avoided": after_verdict_table(invalid_wins, times, det_all)},
        "in_time": in_time_table(first_open, classes, times, in_time_s),
        "detail": {"windows_asked": len(extra), "windows_with_detail": sum(1 for w in extra if det4.points.get(w.id)),
                   "days_rolled_off": off4, "files_read": len(det4.files_read), "errors": det4.errors},
    }

    # part 3
    first_per_day: dict[str, int] = {}
    for ms in first_open.values():
        d = day_text(ms)
        first_per_day[d] = first_per_day.get(d, 0) + 1
    calls_per_day: dict[str, int] = {}
    for _a, b in judged["intervals"]:
        d = day_text(b)
        calls_per_day[d] = calls_per_day.get(d, 0) + 1
    by_prov: dict[str, dict[str, int]] = {}
    for g, n in candidates.items():
        by_prov.setdefault(g, {})["candidates"] = n
    for rid in tracked:
        p = by_prov.setdefault(prov_of(rid), {})
        p["tracked"] = p.get("tracked", 0) + 1
    for rid in first_open:
        p = by_prov.setdefault(prov_of(rid), {})
        p["with_window"] = p.get("with_window", 0) + 1
    for rid in verdicts:
        p = by_prov.setdefault(prov_of(rid), {})
        p["judged"] = p.get("judged", 0) + 1
    days = sorted(set(first_per_day) | set(new_per_day) | set(calls_per_day) | set(windows_per_day))
    if since_ms is not None:
        days = [d for d in days if d >= day_text(since_ms)]
    if until_ms is not None:
        days = [d for d in days if d <= day_text(until_ms - 1)]
    partitions = sum(1 for st in strata.values() if st.startswith("partition|"))
    part3 = {
        "by_provenance": {g: {k: p.get(k, 0) for k in ("candidates", "tracked", "with_window", "judged")}
                          for g, p in sorted(by_prov.items())},
        "candidates": len(strata), "candidates_partitions": partitions,
        "judge_all_beforehand_once": len(strata) - partitions, "tracked": len(tracked),
        "per_day": {d: {"new_candidates": new_per_day.get(d, 0), "first_windows": first_per_day.get(d, 0),
                        "windows": windows_per_day.get(d, 0), "judge_calls": calls_per_day.get(d, 0)} for d in days},
        "cost": read_judge_cost(catalog, judged["intervals"]) if catalog is not None else {},
    }
    # the nightly judge's own verdicts (before any file replaced them), the disputes, the
    # second-opinion table, the confidence table and the benchmark score
    nightly = {rid: replaced.get(rid, v) for rid, v in verdicts.items()}  # None: no catalog verdict
    disputes = read_disputes(catalog)
    sample_map = read_sample(sample) if sample is not None else None
    fw = [x["first_windows"] for x in part3["per_day"].values()]
    valid_ww = sum(1 for rid in first_open if (v := nightly.get(rid)) is not None and v.verdict == "valid")
    second = second_opinion(file_verdicts, replaced, peaks, traits, sample_map, valid_with_window=valid_ww,
                            first_windows_per_day=round(sum(fw) / len(fw), 2) if fw else None) \
        if file_info is not None else None
    first_valid: dict[str, str | None] = {}
    flags: dict[str, set[str]] = {}
    for rid in first_open:
        v = nightly.get(rid)
        rc = disputes.rechecked.get(rid)
        fst = rc["first"] if rc is not None and rc.get("first") else None
        if fst is not None:
            if fst.get("verdict") != "valid":
                continue
            conf = fst.get("confidence")
        elif v is not None and v.verdict == "valid":
            conf = v.confidence
        else:
            continue
        first_valid[rid] = conf if conf not in (None, "None") else "unknown"
        f: set[str] = set()
        if rc is not None and rc.get("now") != "valid":
            f.add("overturned")
        if rid in disputes.in_conflict:
            f.add("in_conflict")
        if rid in file_verdicts and file_verdicts[rid].verdict == "invalid":
            f.add("contradicted")
        if truth.get(rid) == "violated":
            f.add("violated")
        if doubtful_roi is not None and with_doubt("valid", roi_of(rid), doubtful_roi) == "valid_doubtful":
            f.add("doubtful")
        flags[rid] = f
    trait_vals = {"shape": {r: shape_seen.get(r, "unknown") for r in first_valid},
                  "implications": {r: implication_band(disputes.implications.get(r)) for r in first_valid},
                  "open_roi": {r: roi_band(traits.get(r, {}).get("open_roi")) for r in first_valid}}
    part4["judge_confidence"] = confidence_table(
        first_valid, flags, peaks, trait_vals,
        {"overturned": disputes.error is None, "in_conflict": disputes.error is None,
         "contradicted": file_info is not None, "violated": bool(truth), "doubtful": doubtful_roi is not None})
    part4["judge_confidence"]["disputes_error"] = disputes.error
    change = change_table(file_info, file_verdicts, replaced, class_of, shape_seen, moved_peak)
    if change is not None and second is not None:
        change["second_opinion"] = second
    extra: dict[str, Any] = {}
    if benchmark is not None:
        extra["benchmark"] = benchmark_score(benchmark, file_verdicts if file_info is not None else {}, nightly)
    return {
        **base, **extra, "period": {"since_ms": since_ms, "until_ms": until_ms, "windows_read": n_windows,
                           "truncated": truncated, "max_windows": max_windows},
        "settings": settings, "absent_columns": absent,
        "verdicts": {c: sum(1 for v in verdicts.values() if v.verdict == c) for c in VERDICTS},
        "verdicts_conflicting": sum(1 for v in verdicts.values() if v.conflicting),
        "doubtful": doubtful_summary(verdicts, largest, doubtful_roi),
        "verdicts_from_files": change,
        **({"cases_from": cases_table(cases, case_cells, nightly)} if cases is not None else {}),
        "part1": part1, "coverage": coverage, "sample_validity": sample_validity, "part2": part2,
        "part2_doubtful": part2_doubtful, "part3": part3, "part4": part4,
        "detail": {"days": dict(sorted(det.days.items())), "files_read": len(det.files_read), "errors": det.errors,
                   "windows_with_detail": sum(1 for w in partial_needed if det.points.get(w.id)),
                   "windows_asked": len(partial_needed)},
    }


# ------------------------------------------------------------------------------- text
def _usd(v: float | None) -> str:
    return "-" if v is None else f"{v:,.0f}" if abs(v) >= 100 else f"{v:,.2f}"


def _pc(v: float | None) -> str:
    return "-" if v is None else f"{v:.1%}"


def _shares_line(label: str, sh: Mapping[str, float | None]) -> str:
    return f"{label} " + ", ".join(f"{m} {_pc(sh[m])}" for m in MEASURES)


def _delay_rows(p2: Mapping[str, Any]) -> list[str]:
    t = p2["total"]
    lines = [f"  {'line (share of the total)':<30}{'rels':>6}{'1st open':>9}{'left s':>9}{'open':>8}{'peak':>8}{'tw':>8}{'usd_s':>8}"
             f"{'time':>8}{'peak USDC':>12}{'no det.':>8}{'age s':>7}",
             f"  recorded total (= 100%): open_profit {_usd(t['open_profit'])}, peak_profit {_usd(t['peak_profit'])}, "
             f"tw_profit {_usd(t['tw_profit'])} USDC; profit_usd_s {_usd(t['profit_usd_s'])} USDC-s; window time "
             f"{p2['total_window_s'] / 3600:.1f} h"]
    for ln in p2["lines"]:
        sh = ln["share"]
        lines.append(f"  {ln['line'][:30]:<30}{ln['relationships']:>6}{ln['first_window_open_at_t']:>9}"
                     f"{'-' if ln['first_window_left_s_median'] is None else ln['first_window_left_s_median']:>9}"
                     f"{_pc(sh['open_profit']):>8}{_pc(sh['peak_profit']):>8}{_pc(sh['tw_profit']):>8}"
                     f"{_pc(sh['profit_usd_s']):>8}{_pc(sh['window_s']):>8}{_usd(ln['kept']['peak_profit']):>12}"
                     f"{ln['partial_windows_without_detail']:>8}"
                     f"{'-' if ln['value_age_s_median'] is None else ln['value_age_s_median']:>7}")
    return lines


def _judge_time(p2: Mapping[str, Any]) -> str:
    src = p2.get("judge_time_from") or {}
    return (f"measured judge time median {p2['judge_s_median']} s, p90 {p2['judge_s_p90']} s"
            + (f" ({src.get('file', 0)} from the files' rows, {src.get('catalog', 0)} from the catalog)"
               if src.get("file") else ""))


def format_judge_study(s: Mapping[str, Any]) -> str:
    """Plain text of :func:`judge_study`: short tables with their caveats under each."""
    if s.get("message"):
        return f"judge study (observe.db {s.get('observe_uid') or '-'}): {s['message']}"
    per = s["period"]
    v = s["verdicts"]
    dz = s.get("doubtful") or {}
    on = dz.get("threshold") is not None
    lines = [f"judge study (observe.db {s['observe_uid']}): {s['relationships_judged']} relationships judged "
             f"({v['valid']} valid" + (f", of which {dz['relationships']} doubtful" if on else "")
             + f", {v['invalid']} invalid, {v['uncertain']} uncertain), "
             f"{per['windows_read']} windows read" + (" (TRUNCATED by --max-windows)" if per["truncated"] else "")]
    if s["absent_columns"]:
        lines.append(f"  absent in this observe.db (figures from them are empty): {', '.join(s['absent_columns'])}")
    if on:
        lines.append(f"  valid_doubtful = judged valid, and the peak_roi of its window with the largest peak_profit "
                     f"(whole run) is above {dz['threshold']:.0%}: probably a judge error; kept apart from 'valid' "
                     f"(--doubtful-roi 0 switches this off)")
        for x in dz["largest"][:10]:
            lines.append(f"    {x['rid']:<28} peak_profit {_usd(x['peak_profit']):>10}  peak_roi {_pc(x['peak_roi'])}")
        if dz["relationships"] > 10:
            lines.append(f"    ... {dz['relationships'] - 10} more (--json lists {len(dz['largest'])})")
    fv = s.get("verdicts_from_files")
    if fv is not None:
        lines += ["", f"second verdicts from files: {fv['relationships']} relationships took their verdict from "
                      f"{len(fv['files'])} file(s) ({fv['rows']} rows; ignored: {fv['ignored_error']} with an error, "
                      f"{fv['ignored_no_verdict']} without a verdict; {fv['duplicates']} repeated, the last read wins; "
                      f"{fv['with_arrow_tests']} with arrow_tests; {fv['had_no_catalog_verdict']} had no catalog verdict)",
                  f"  {fv['changed']} changed class, {fv['unchanged']} did not; the files' verdicts replace the "
                  "catalog's in every table below"]
        if fv["changes"]:
            lines.append(f"  {'catalog -> file':<34}{'rels':>6}{'peak moved':>13}  failure categories (file)")
            for k, c in fv["changes"].items():
                cats = ", ".join(f"{a} {n}" for a, n in sorted(c["failure_categories"].items(), key=lambda x: -x[1]))
                lines.append(f"  {k:<34}{c['relationships']:>6}{_usd(c['peak_profit']):>13}  {cats}")
        lines.append("  'peak moved' = the peak_profit summed over their windows in the period read.")
        for f in fv["files"]:
            lines.append(f"  read: {f}")
        for e in fv["errors"]:
            lines.append(f"  unreadable: {e}")
        if fv.get("second_opinion") is not None:
            lines += _second_lines(fv["second_opinion"])
    cf = s.get("cases_from")
    if cf is not None:
        lines += _cases_lines(cf)
    wv = 13 if cf is not None else 11
    lines += ["", "1. recorded profit by verdict (all windows of the period; sums in USDC, profit_usd_s in USDC-s)",
              f"  {'verdict':<{wv}}{'rels':>7}{'windows':>9}{'hours':>8}{'open':>11}{'peak':>13}{'tw':>11}"
              f"{'usd_s':>14}{'strat_ok':>9}"]
    for c, x in s["part1"]["by_verdict"].items():
        name = "all" if c == "*" else "doubtful" if c == "valid_doubtful" else c
        lines.append(f"  {name:<{wv}}{x['relationships']:>7}{x['windows']:>9}{x['window_s'] / 3600:>8.1f}"
                     f"{_usd(x['sum']['open_profit']):>11}{_usd(x['sum']['peak_profit']):>13}"
                     f"{_usd(x['sum']['tw_profit']):>11}{_usd(x['sum']['profit_usd_s']):>14}{x['strategy_ok_windows']:>9}")
    p1 = s["part1"]
    lines.append(_shares_line("  share on invalid:", p1["invalid_share"]))
    if on:
        lines.append(_shares_line("  share on valid_doubtful:", p1["doubtful_share"]))
        lines.append(_shares_line("  share on plain valid:", p1["valid_share"]))
    if cf is not None:
        lines.append(_shares_line("  share on valid_basket:", p1["basket_share"]))
        lines.append(_shares_line("  share on valid_remote:", p1["remote_share"]))
        lines.append(f"  ({p1['unit']})")
    pw = p1["panel_weighted"]
    if pw.get("too_few"):
        lines.append(f"  panel members only, weighted 1/pi: {pw['relationships_with_window']} panel relationships "
                     f"with a window: too few to say (under {PANEL_FEW})")
    else:
        lines.append(_shares_line("  panel members only, weighted 1/pi: share on invalid", pw["invalid_share"]))
        if on:
            lines.append(_shares_line("    on valid_doubtful", pw["doubtful_share"]))
    cov = s["coverage"]
    lines += [f"  coverage: {cov['judged_with_window']} of {cov['relationships_with_window']} relationships with a "
              f"window judged ({_pc(cov['share_by_count'])}); by peak_profit {_pc(cov['share_by_measure']['peak_profit'])},"
              f" by profit_usd_s {_pc(cov['share_by_measure']['profit_usd_s'])}"]
    if on:
        lines.append(f"  of them valid_doubtful: {cov['doubtful_with_window']} relationships, by peak_profit "
                     f"{_pc(cov['doubtful_share_by_measure']['peak_profit'])}, by profit_usd_s "
                     f"{_pc(cov['doubtful_share_by_measure']['profit_usd_s'])}")
    lines += ["  The judge takes the largest peak_profit first: the judged set is NOT a random sample. The invalid",
              "  share above is that of the judged top; it says nothing about the unjudged rest. Sums are over the",
              "  windows recorded (tracked relationships only), not estimates of the whole catalog; peak and open",
              "  profit of a window are at the probe budget, what the books showed (no execution model)."]
    for dim in DIMS:
        lines += ["", f"  by {dim}: {'value':<22}{'rels':>6}{'windows':>8}{'peak':>13}{'inv. peak':>10}{'inv. usd_s':>11}"
                      + (f"{'doubt peak':>11}" if on else "")
                      + (f"{'basket peak':>12}{'remote peak':>12}" if cf is not None else "")
                      + f"{'judged rels':>12}{'judged peak':>12}"]
        for val, row in s["part1"]["by"][dim].items():
            a = row["all"]
            lines.append(f"    {val[:30]:<30}{a['relationships']:>6}{a['windows']:>8}{_usd(a['sum']['peak_profit']):>13}"
                         f"{_pc(row['invalid_share']['peak_profit']):>10}{_pc(row['invalid_share']['profit_usd_s']):>11}"
                         + (f"{_pc(row['doubtful_share']['peak_profit']):>11}" if on else "")
                         + (f"{_pc(row['basket_share']['peak_profit']):>12}{_pc(row['remote_share']['peak_profit']):>12}"
                            if cf is not None else "")
                         + f"{_pc(row['judged_share']['relationships']):>12}{_pc(row['judged_share']['peak_profit']):>12}")
    lines += ["", "  sample requests (random per provenance group; the unbiased validity, Wilson 95%):"]
    for g, x in s["sample_validity"].items():
        ci = x["ci95"]
        lines.append(f"    {g:<16}{x['valid']}/{x['answered']} valid ({_pc(x['rate'])})"
                     + (f"  95% CI {ci[0]:.1%}-{ci[1]:.1%}" if ci else ""))
    if not s["sample_validity"]:
        lines.append("    (no answered sample request)")
    p2 = s["part2"]
    lines += ["", f"2. a judge started when the first window opens ({p2['relationships']} relationships judged "
                  + ("plainly valid (valid_doubtful apart, below)" if on else "valid")
                  + f", {p2['windows']} windows; {_judge_time(p2)})"]
    lines += _delay_rows(p2)
    st = s["settings"]
    lines += ["  Shares of the valid relationships' recorded total (d = 0: the 'recorded total' line, in USDC);",
              "  'peak USDC' = the peak_profit kept. A window opened at or after t counts whole;",
              "  the one open at t from t on: 'open' = the probe profit at t, 'peak' = the peak after t, 'usd_s' = the",
              "  USDC-seconds after t. The value at t is the last recorded point at or before t (opening, delay column,",
              f"  sample, probe-budget ladder): samples are written on a change, at most every {st['sample_interval_s']:g} s,",
              f"  ladders every {st['ladder_interval_s']:g} s; 'age s' is the median time since that point; 'no det.' counts",
              "  windows open at t with no sample or ladder found (rolled off and no file, or dropped): their value",
              "  at t is the opening's or a delay column's. '1st open' = first windows still seen open at t, 'left s'",
              "  their median time left. 'next night' is the present practice; a relationship's 'first' window is",
              "  its first in the period read."]
    pd = s.get("part2_doubtful")
    if on and pd is not None and not pd["relationships"]:
        lines += ["", "  the same for the valid_doubtful ones: none with a window in the period"]
    elif on and pd is not None:
        lines += ["", f"  the same for the valid_doubtful ones ({pd['relationships']} relationships, {pd['windows']} "
                      f"windows; {_judge_time(pd)}): probably not real profit, shown so it is not mistaken for the above"]
        lines += _delay_rows(pd)
    days = s["detail"]["days"]
    off = {d: x for d, x in days.items() if x != "observe.db"}
    lines.append(f"  detail: {len(days)} UTC days needed, {len(days) - len(off)} in observe.db"
                 + ("; rolled off: " + ", ".join(f"{d} {x}" for d, x in off.items()) if off else ""))
    for e in s["detail"]["errors"]:
        lines.append(f"  unreadable: {e}")
    p3 = s["part3"]
    lines += ["", f"3. what judging beforehand would cost: {p3['candidates']} candidates seen "
                  f"({p3['candidates_partitions']} negRisk partitions, never judged): judge all beforehand = "
                  f"{p3['judge_all_beforehand_once']} calls once + the new ones per day; tracked {p3['tracked']}",
              f"  {'provenance':<16}{'candidates':>11}{'tracked':>9}{'w/ window':>10}{'judged':>8}"]
    for g, x in p3["by_provenance"].items():
        lines.append(f"  {g[:16]:<16}{x['candidates']:>11}{x['tracked']:>9}{x['with_window']:>10}{x['judged']:>8}")
    lines.append(f"  {'UTC day':<12}{'new cand.':>10}{'1st windows':>12}{'windows':>9}{'judge calls':>12}")
    for d, x in p3["per_day"].items():
        lines.append(f"  {d:<12}{x['new_candidates']:>10}{x['first_windows']:>12}{x['windows']:>9}{x['judge_calls']:>12}")
    c = p3["cost"]
    if c:
        lines.append(f"  judge calls matched in llm_calls: {c['calls']} (of {c['judgements_with_calls']} judgements); "
                     f"billed {c['cost_usd']}; API-equivalent per call {c['api_cost_usd_mean']} USD "
                     f"({c['api_cost_usd_priced']} priced); tokens in/out per call {c['input_tokens_mean']}/"
                     f"{c['output_tokens_mean']}")
    lines.append("  'judge on first window' = the 1st-windows column per day (first in the period read); 'new cand.'")
    lines.append("  = relationships first seen that day (obs_panel.first_ms). The API-equivalent cost is a price of the")
    lines.append("  tokens reported, not what was billed.")
    if s.get("part4") is not None:
        lines += _part4_lines(s["part4"], on)
        if s["part4"].get("judge_confidence") is not None:
            lines += _confidence_lines(s["part4"]["judge_confidence"], on)
    if s.get("benchmark") is not None:
        lines += _benchmark_lines(s["benchmark"])
    return "\n".join(lines)


def _cases_lines(cf: Mapping[str, Any]) -> list[str]:
    """The ``--cases-from`` section of the text: what was read and the re-classed table."""
    lines = ["", f"cases from files (--cases-from): {cf['relationships']} relationships in {len(cf['files'])} file(s) "
                 f"({cf['rows']} rows; ignored: {cf['ignored_error']} with an error, {cf['ignored_no_verdict']} without "
                 f"a verdict); {cf['valid_rows']} valid (unchanged: the file makes nothing valid), "
                 f"{cf['not_valid_rows']} not valid, of them {cf['with_usable_case']} with a case checked 'breaks' "
                 f"(cases by check: {cf['cases_checked'] or 'none'})",
             f"  re-classed window by window: {cf['reclassed']} relationships; not in the catalog "
             f"{cf['not_in_catalog_count']}, constraints unparsable {len(cf['unparsable'])} (these and the rows "
             f"without a usable case keep the row's verdict); windows classed {cf['windows_classed']}, without legs "
             f"{cf['windows_no_legs']}, cautious {cf['windows_cautious']}; {cf['classify_s']} s",
             "  valid_basket = no case the judge found pays this window's basket less than its guaranteed payout;",
             "  valid_remote = some case does, and every such case is remote; invalid = one of them is plausible.",
             "  Both new classes are shown apart from 'valid', never added into it."]
    for c, x in cf["by_class"].items():
        lines.append(f"  {c:<13} relationships {x['relationships']:>5} windows {x['windows']:>8} "
                     f"peak_profit {_usd(x['peak_profit']):>12}")
    rows = cf["relationships_table"]
    if rows:
        lines.append(f"  {'relationship':<28} {'catalog verdict/category':<34}{'file':<10}{'basket w/peak':>20}{'remote w/peak':>20}"
                     f"{'invalid w/peak':>20}{'no legs':>8}  why (valid_remote)")
    for r in rows[:CASES_TOP]:
        cat = f"{r['catalog_verdict'] or 'none'}/{r['catalog_category'] or '-'}"
        cells = "".join(f"{(str(r['windows'].get(c, 0)) + ' / ' + _usd(r['peak_profit'].get(c, 0.0))):>20}"
                        for c in ("valid_basket", "valid_remote", "invalid"))
        lines.append(f"  {r['rid'][:28]:<28} {cat[:33]:<34}{r['file_verdict']:<10}{cells}{r['no_legs']:>8}  "
                     f"{r['remote_why'] or ''}")
    if len(rows) > CASES_TOP:
        lines.append(f"  ... {len(rows) - CASES_TOP} more (--json lists all)")
    for f in cf["files"]:
        lines.append(f"  read: {f}")
    for e in cf["errors"]:
        lines.append(f"  unreadable: {e}")
    return lines


_HOW = (("call", "its first row with calls {n}"), ("reused_source", "reused: the source row's {n}"),
        ("reused_answer", "reused, no call row (template/catalog): the answer's {n}"),
        ("recheck", "the recheck header's {n}"),
        ("recheck_no_time", "recheck header WITHOUT time: {n}, time unknown, left out"),
        ("file", "from --verdicts-from: the catalog verdict's {n}"), ("none", "file only: {n}, no time, left out"))


def _frac(k: int, n: int) -> str:
    return f"{k}/{n}"


def _after_rows(label: str, t: Mapping[str, Any] | None) -> list[str]:
    if t is None:
        return []
    if not t["relationships"]:
        return [f"    {label}: none with a window in the period"]
    out: list[str] = []
    for ln in t["lines"]:
        if ln["line"] != "all" and not ln["relationships"]:
            continue
        sh = ln["share"]
        out.append(f"    {(label + ': ' + ln['line'])[:28]:<28}{ln['relationships']:>6}{ln['first_window_open_at_t']:>9}"
                   f"{_pc(sh['open_profit']):>8}{_pc(sh['peak_profit']):>8}{_pc(sh['tw_profit']):>8}"
                   f"{_pc(sh['profit_usd_s']):>8}{_pc(sh['window_s']):>8}{_usd(ln['kept']['peak_profit']):>11}"
                   f"{_usd(ln['total']['peak_profit']):>11}{_usd(ln['kept']['profit_usd_s']):>11}"
                   f"{_usd(ln['total']['profit_usd_s']):>11}")
    if t.get("without_time"):
        out.append(f"      {label}: {t['without_time']} relationship(s) left out for lack of a time, recorded "
                   f"peak_profit {_usd(t['without_time_peak'])} USDC outside this table")
    return out


def _part4_lines(p4: Mapping[str, Any], on: bool) -> list[str]:
    tf = p4["time_from"]
    it = p4["in_time"]
    lines = ["", "4. the recorded verdict's time T_v (from when a trader could act on it) and what it leaves",
             "  T_v from: " + "; ".join(text.format(n=tf[k]) for k, text in _HOW if tf.get(k)),
             "  verdict sources: " + ", ".join(f"{k} {n}" for k, n in p4["source_detail"].items())
             + "  (groups: open_day = the day judge, open = the night's open requests, other = the rest)",
             f"  judged in time (T_v <= first window opened + {it['in_time_s']:g} s): {it['in_time']} of "
             f"{it['relationships']} judged relationships with a window ({_pc(it['share'])}); lag T_v - first opened "
             f"median {it['lag_s_median']} s, p90 {it['lag_s_p90']} s"
             + (f"; {it['without_time']} without a time, left out" if it["without_time"] else ""),
             f"    {'source':<12}{'rels':>6}{'in time':>9}{'share':>8}{'lag med s':>11}{'lag p90 s':>11}"]
    for g, x in it["by_source"].items():
        lines.append(f"    {g:<12}{x['relationships']:>6}{x['in_time']:>9}{_pc(x['share']):>8}"
                     f"{'-' if x['lag_s_median'] is None else x['lag_s_median']:>11}"
                     f"{'-' if x['lag_s_p90'] is None else x['lag_s_p90']:>11}")
    if it["by_source_detail"]:
        lines.append("    in time / rels by source: " + ", ".join(
            f"{k} {_frac(x['in_time'], x['relationships'])}" for k, x in it["by_source_detail"].items()))
    lines.append(f"    {'UTC day (1st window)':<22}{'rels':>6}{'in time':>9}{'share':>8}"
                 + "".join(f"{g:>10}" for g in SOURCE_GROUPS))
    for d, x in it["by_day"].items():
        lines.append(f"    {d:<22}{x['relationships']:>6}{x['in_time']:>9}{_pc(x['share']):>8}"
                     + "".join(f"{_frac(x['by_source'][g]['in_time'], x['by_source'][g]['relationships']):>10}"
                               for g in SOURCE_GROUPS))
    av = p4["after_verdict"]
    lines += ["  after the recorded verdict: windows opened at or after T_v whole, the one open at T_v from T_v on",
              "  (part 2's rule); shares of each line's own recorded total; 'avoided' = the same for verdicts invalid",
              f"    {'line':<28}{'rels':>6}{'1st open':>9}{'open':>8}{'peak':>8}{'tw':>8}{'usd_s':>8}{'time':>8}"
              f"{'peak kept':>11}{'peak total':>11}{'usd_s kept':>11}{'usd_s tot.':>11}"]
    lines += _after_rows("valid" if not on else "plain valid", av["valid"])
    if on:
        lines += _after_rows("doubtful", av["valid_doubtful"])
    lines += _after_rows("invalid avoided", av["invalid_avoided"])
    lines += ["  T_v is the time of the recorded verdict (a recheck's: the second verdict's); a relationship's first",
              "  window is its first in the period read; 'in time' counts every judged class (valid, "
              + ("valid_doubtful, " if on else "") + "invalid,",
              "  uncertain). A recheck header without a time (written before the time was added) gives no T_v:",
              "  those relationships are left out of every figure of this part and counted as left out."]
    d4 = p4["detail"]
    if d4["windows_asked"]:
        lines.append(f"  detail for the windows open at T_v (beyond part 2's): {d4['windows_with_detail']} of "
                     f"{d4['windows_asked']} with samples or ladders"
                     + ("; rolled off: " + ", ".join(f"{d} {x}" for d, x in d4["days_rolled_off"].items())
                        if d4["days_rolled_off"] else ""))
    for e in d4["errors"]:
        lines.append(f"  unreadable: {e}")
    return lines


# ------------------------------------------------------------------------------- a second opinion
# What a second model's verdicts (``discover judge --model M --out FILE``) say against the nightly
# judge's, whether the nightly judge's confidence tells the hard cases, the sample writer
# (``study judge-sample``) and a fixed test set whose answers come from evidence other than one
# model's word (``--benchmark``). All read-only.

SAMPLE_REASONS = ("top", "random", "disputed")
CONFIDENCE_ORDER = ("low", "medium", "high")
EVIDENCE = ("overturned", "in_conflict", "contradicted", "violated", "doubtful")
KNOWN_BAD = ("overturned", "contradicted", "violated")  # evidence that the "valid" was wrong
EVIDENCE_TEXT = {
    "overturned": "its verdict was replaced by a recheck after a conflict and is no longer valid",
    "in_conflict": "part of a conflict among the stored verdicts (one side of it is wrong)",
    "contradicted": "a --verdicts-from file says invalid",
    "violated": "violated at resolution (obs_rel_truth)",
    "doubtful": "valid_doubtful (its largest window's peak_roi above --doubtful-roi)",
}
ROI_BANDS = ((0.01, "< 1%"), (0.05, "1-5%"), (0.20, "5-20%"), (0.50, "20-50%"), (math.inf, ">= 50%"))
_FIRST_VERDICT = re.compile(r": first verdict (\S+) / (\S+) / confidence (\S+) / model ")
BENCH_FORMAT = "apab-judge-benchmark"
BENCH_REASONS = {
    "answers": "given by hand (--answers)",
    "violated": "violated at resolution: invalid",
    "overturned": "overturned by a recheck after a conflict, and another verdict found the same arrow wrong",
    "held": "held at resolution and in no conflict: valid as far as known",
}
TOO_FEW = "too few to say"


def roi_band(roi: float | None) -> str:
    if roi is None:
        return "unknown"
    for top, name in ROI_BANDS:
        if roi < top:
            return name
    return ROI_BANDS[-1][1]


def implication_band(n: int | None) -> str:
    if n is None:
        return "unknown"
    return "0" if n == 0 else "1" if n == 1 else "2-3" if n <= 3 else "4-9" if n <= 9 else "10+"


def first_verdict(issues: Any) -> dict[str, Any] | None:
    """The first verdict named by a recheck header (``RECHECK (...) at ...: first verdict V / C /
    confidence X / model M; ...``): verdict, failure category, confidence; None without one."""
    items = _issues_list(issues)
    if not items or not items[0].startswith(RECHECK):
        return None
    m = _FIRST_VERDICT.search(items[0])
    if m is None:
        return {"verdict": "valid", "failure_category": None, "confidence": None}  # only "valid" sides are rechecked
    return {"verdict": m.group(1), "failure_category": m.group(2), "confidence": m.group(3)}


@dataclass(slots=True)
class Disputes:
    """What the catalog's stored verdicts (``verify.stored_verdicts``: every observe.db, the current
    definition) say about disagreement: the rechecked ones (rid -> first verdict, the verdict now,
    whether a ``same_arrow`` conflict was behind it), the relationships in a conflict, and each
    judged relationship's number of implications between two markets."""
    rechecked: dict[str, dict[str, Any]] = field(default_factory=dict)
    in_conflict: set[str] = field(default_factory=set)
    conflicts: int = 0
    implications: dict[str, int] = field(default_factory=dict)
    error: str | None = None


def read_disputes(catalog: str | Path | None) -> Disputes:
    out = Disputes()
    if catalog is None:
        out.error = "no catalog"
        return out
    try:
        from apab.discovery.verify import find_conflicts, relationship_arrows, stored_verdicts
        from apab.storage.db import Database

        db = Database.reader(catalog)
        try:
            verdicts, rels = stored_verdicts(db)
        finally:
            db.close()
    except (OSError, sqlite3.Error) as exc:
        out.error = f"{type(exc).__name__}: {exc}"
        return out
    conflicts = find_conflicts(verdicts, rels)
    out.conflicts = len(conflicts)
    out.in_conflict = {rid for c in conflicts for rid in c.arrows}
    for rid, v in verdicts.items():
        if v.get("rechecked"):
            head = str(v["issues"][0])
            out.rechecked[rid] = {"first": first_verdict(v["issues"]), "now": v.get("verdict"),
                                  "confidence_now": v.get("confidence"),
                                  "same_arrow": "same_arrow:" in head.split(")", 1)[0]}
    out.implications = {rid: len(relationship_arrows(rel)) for rid, rel in rels.items()}
    return out


def read_truth(conn: sqlite3.Connection) -> dict[str, str]:
    """rid -> ``obs_rel_truth.state`` (empty without the table)."""
    return {str(r["rid"]): str(r["state"]) for r in _chunks(conn, "obs_rel_truth", ("rid", "state"))}


def read_traits(conn: sqlite3.Connection) -> dict[str, dict[str, float | None]]:
    """Per relationship over the whole run: ``open_roi`` and ``open_gap`` of its window with the
    largest ``peak_profit`` (the one :func:`read_largest` takes)."""
    out: dict[str, tuple[float, dict[str, float | None]]] = {}
    for r in _chunks(conn, "obs_windows", ("relationship_id", "peak_profit", "open_profit", "open_roi", "open_gap"),
                     key="id"):
        p = _f(r["peak_profit"])
        p = p if p is not None else (_f(r["open_profit"]) or 0.0)
        rid = str(r["relationship_id"])
        if rid not in out or p > out[rid][0]:
            out[rid] = (p, {"open_roi": _f(r["open_roi"]), "open_gap": _f(r["open_gap"])})
    return {rid: x for rid, (_, x) in out.items()}


def read_sample(path: str | Path) -> dict[str, str]:
    """A file of ``study judge-sample``: rid -> its reason (``top`` / ``random`` / ``disputed``;
    "" when a line has none). ``#`` starts a comment."""
    out: dict[str, str] = {}
    for line in Path(path).expanduser().read_text(encoding="utf-8").splitlines():
        text = line.split("#", 1)[0]
        parts = [p.strip() for p in text.split("\t")]
        if parts and parts[0]:
            out.setdefault(parts[0], parts[1] if len(parts) > 1 else "")
    return out


def _uid_of(observe_db: str | Path) -> str | None:
    conn = _readonly(observe_db)
    try:
        meta = conn.execute("SELECT value FROM obs_meta WHERE key = ?", (UID_KEY,)).fetchone() \
            if _columns(conn, "obs_meta") else None
        return str(meta[0]) if meta else None
    finally:
        conn.close()


def _period_peaks(conn: sqlite3.Connection, since_ms: int | None, until_ms: int | None) -> dict[str, float]:
    """rid -> its windows' ``peak_profit`` summed over the windows opened in the period."""
    where, params = [], []
    if since_ms is not None:
        where.append("opened_ms >= ?")
        params.append(int(since_ms))
    if until_ms is not None:
        where.append("opened_ms < ?")
        params.append(int(until_ms))
    out: dict[str, float] = {}
    for r in _chunks(conn, "obs_windows", ("relationship_id", "peak_profit", "open_profit"), " AND ".join(where),
                     params, key="id"):
        p = _f(r["peak_profit"])
        p = p if p is not None else (_f(r["open_profit"]) or 0.0)
        out[str(r["relationship_id"])] = out.get(str(r["relationship_id"]), 0.0) + p
    return out


def judge_sample(observe_db: str | Path, catalog: str | Path | None, *, since_ms: int | None = None,
                 until_ms: int | None = None, verdict_class: str = "valid", top: int = 0, random_n: int = 0,
                 seed: int = 0, disputed: bool = False, doubtful_roi: float | None = DOUBTFUL_ROI) -> dict[str, Any]:
    """``apab study judge-sample``: from the relationships with a window opened in the period whose
    stored verdict (this observe.db's latest) is ``verdict_class`` ("valid" includes the doubtful
    ones): the ``top`` with the largest recorded ``peak_profit`` (summed over their windows of the
    period), then ``random_n`` drawn with ``seed`` from the REST of that class (so the random part
    is a plain random sample of the class minus the top: its rate is unbiased for it), then with
    ``disputed`` every relationship with a window in the period, whatever its verdict now, whose
    stored verdict was replaced by a recheck after a conflict, is part of a conflict, or is
    valid_doubtful, and is not in the two groups before. One reason per id (the first group that
    took it); ``disputed_also`` counts the top / random ones that are disputed too. Read-only."""
    import random as _random

    uid = _uid_of(observe_db)
    verdicts = read_verdicts(catalog, uid)[0] if catalog is not None else {}
    conn = _readonly(observe_db)
    try:
        peaks = _period_peaks(conn, since_ms, until_ms)
        largest = read_largest(conn) if doubtful_roi is not None else {}
    finally:
        conn.close()
    dis = read_disputes(catalog) if disputed else Disputes()

    def is_disputed(rid: str) -> bool:
        v = verdicts.get(rid)
        roi = largest.get(rid, (0.0, None))[1]
        return (rid in dis.rechecked or rid in dis.in_conflict
                or (v is not None and with_doubt(v.verdict, roi, doubtful_roi) == "valid_doubtful"))

    pool = sorted((rid for rid, v in verdicts.items() if v.verdict == verdict_class and rid in peaks),
                  key=lambda r: (-peaks[r], r))
    chosen: dict[str, str] = {rid: "top" for rid in pool[:max(0, top)]}
    rest = sorted(pool[max(0, top):])
    for rid in _random.Random(seed).sample(rest, min(max(0, random_n), len(rest))):
        chosen[rid] = "random"
    if disputed:
        for rid in sorted((r for r in peaks if r in verdicts and is_disputed(r)), key=lambda r: (-peaks[r], r)):
            chosen.setdefault(rid, "disputed")
    groups = {g: {"relationships": 0, "peak_profit": 0.0, "disputed_also": 0} for g in SAMPLE_REASONS}
    for rid, g in chosen.items():
        groups[g]["relationships"] += 1
        groups[g]["peak_profit"] += peaks[rid]
        groups[g]["disputed_also"] += g != "disputed" and disputed and is_disputed(rid)
    for x in groups.values():
        x["peak_profit"] = round(x["peak_profit"], 4)
    return {"observe_uid": uid, "class": verdict_class, "since_ms": since_ms, "until_ms": until_ms, "seed": seed,
            "pool": len(pool), "pool_peak_profit": round(sum(peaks[r] for r in pool), 4),
            "with_window": len(peaks), "groups": groups, "disputes_error": dis.error if disputed else None,
            "conflicts": dis.conflicts, "items": [{"id": rid, "reason": g, "peak_profit": round(peaks[rid], 4)}
                                                 for rid, g in chosen.items()]}


def sample_text(sample: Mapping[str, Any]) -> str:
    """The ids file: one ``id<TAB>reason`` per line after a ``#`` header (``discover judge
    --from-file`` reads the id; ``study judge --sample`` the reason)."""
    head = (f"# study judge-sample: class {sample['class']}, seed {sample['seed']}, observe.db "
            f"{sample['observe_uid']}; id<TAB>reason (top / random / disputed)")
    return "\n".join([head, *(f"{x['id']}\t{x['reason']}" for x in sample["items"])]) + "\n"


def format_sample(sample: Mapping[str, Any]) -> str:
    g = sample["groups"]
    lines = [f"judge sample of class {sample['class']}: {sample['pool']} relationships of that class with a window "
             f"in the period (peak_profit {_usd(sample['pool_peak_profit'])} USDC), {len(sample['items'])} chosen",
             f"  {'group':<10}{'rels':>6}{'peak_profit':>14}{'also disputed':>15}"]
    for name in SAMPLE_REASONS:
        x = g[name]
        lines.append(f"  {name:<10}{x['relationships']:>6}{_usd(x['peak_profit']):>14}"
                     f"{x['disputed_also'] if name != 'disputed' else '-':>15}")
    lines.append("  peak_profit = summed over each relationship's windows opened in the period. 'random' is drawn from")
    lines.append("  the class minus the top (its rate is unbiased for that); 'disputed' adds the rest of the rechecked,")
    lines.append("  conflicting and valid_doubtful ones, whatever their verdict now.")
    if sample.get("disputes_error"):
        lines.append(f"  disputes not read: {sample['disputes_error']}")
    return "\n".join(lines)


# --------------------------------------------------------------------- the fixed test set
def read_answers(path: str | Path) -> dict[str, tuple[str, str]]:
    """``--answers FILE``: lines ``id<TAB>valid|invalid<TAB>why`` (``#`` comments). Raises
    ValueError on a line with another answer."""
    out: dict[str, tuple[str, str]] = {}
    for n, line in enumerate(Path(path).expanduser().read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        parts = [p.strip() for p in line.split("\t")]
        if len(parts) < 2 or parts[1] not in ("valid", "invalid"):
            raise ValueError(f"--answers line {n}: want id<TAB>valid|invalid<TAB>why, got {line!r}")
        out[parts[0]] = (parts[1], parts[2] if len(parts) > 2 else "")
    return out


def judge_benchmark(observe_db: str | Path, catalog: str | Path | None, *,
                    answers: Mapping[str, tuple[str, str]] | None = None, held_max: int | None = None,
                    seed: int = 0) -> dict[str, Any]:
    """``study judge-sample --benchmark``: the relationships whose right answer is known from
    evidence other than one model's word, each with its expected verdict and why: given by hand
    (``answers``, first), violated at resolution (invalid), overturned by a recheck after a
    conflict AND another verdict found the same arrow wrong (invalid; a ``same_arrow`` conflict:
    two judgements agree), held at resolution in no conflict (valid as far as known: a held
    outcome does not prove every world feasible). ``held_max``: at most that many held ones,
    drawn with ``seed`` (they are the many easy ones). Read-only."""
    import random as _random

    conn = _readonly(observe_db)
    try:
        truth = read_truth(conn)
    finally:
        conn.close()
    dis = read_disputes(catalog)
    items: dict[str, dict[str, str]] = {}
    for rid, (exp, why) in sorted((answers or {}).items()):
        items[rid] = {"id": rid, "expected": exp, "reason": "answers", "why": why or BENCH_REASONS["answers"]}
    for rid in sorted(r for r, st in truth.items() if st == "violated"):
        items.setdefault(rid, {"id": rid, "expected": "invalid", "reason": "violated", "why": BENCH_REASONS["violated"]})
    for rid in sorted(dis.rechecked):
        x = dis.rechecked[rid]
        if x["now"] == "invalid" and x["same_arrow"]:
            items.setdefault(rid, {"id": rid, "expected": "invalid", "reason": "overturned",
                                   "why": BENCH_REASONS["overturned"]})
    held = sorted(r for r, st in truth.items() if st == "held" and r not in dis.in_conflict and r not in items)
    total_held = len(held)
    if held_max is not None and len(held) > held_max:
        held = sorted(_random.Random(seed).sample(held, max(0, held_max)))
    for rid in held:
        items[rid] = {"id": rid, "expected": "valid", "reason": "held", "why": BENCH_REASONS["held"]}
    rows = list(items.values())
    return {"format": BENCH_FORMAT, "observe_uid": _uid_of(observe_db), "seed": seed, "held_max": held_max,
            "held_available": total_held, "disputes_error": dis.error,
            "counts": {k: sum(1 for x in rows if x["reason"] == k) for k in BENCH_REASONS},
            "expected": {k: sum(1 for x in rows if x["expected"] == k) for k in ("valid", "invalid")},
            "reasons": BENCH_REASONS, "items": rows}


def read_benchmark(path: str | Path) -> dict[str, dict[str, str]]:
    """rid -> item of a file :func:`judge_benchmark` wrote. Raises ValueError on another file."""
    data = json.loads(Path(path).expanduser().read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.get("format") != BENCH_FORMAT or not isinstance(data.get("items"), list):
        raise ValueError(f"{path}: not a benchmark file written by 'study judge-sample --benchmark'")
    return {str(x["id"]): x for x in data["items"] if isinstance(x, dict) and x.get("expected") in ("valid", "invalid")}


def _score(bench: Mapping[str, Mapping[str, str]], got: Mapping[str, tuple[str, float | None]]) -> dict[str, Any]:
    """``got``: rid -> (verdict, API-equivalent cost or None)."""
    out: dict[str, Any] = {"judged": 0, "not_judged": 0, "invalid_caught": 0, "invalid_caught_as_uncertain": 0,
                           "invalid_missed": 0, "valid_kept": 0, "valid_rejected": 0,
                           "valid_rejected_as_uncertain": 0, "api_cost_usd": 0.0, "priced": 0,
                           "missed_ids": [], "rejected_ids": []}
    for rid, item in bench.items():
        if rid not in got:
            out["not_judged"] += 1
            continue
        verdict, cost = got[rid]
        out["judged"] += 1
        if cost is not None:
            out["api_cost_usd"] += cost
            out["priced"] += 1
        if item["expected"] == "invalid":
            if verdict == "valid":
                out["invalid_missed"] += 1
                out["missed_ids"].append(rid)
            else:
                out["invalid_caught"] += 1
                out["invalid_caught_as_uncertain"] += verdict == "uncertain"
        elif verdict == "valid":
            out["valid_kept"] += 1
        else:
            out["valid_rejected"] += 1
            out["valid_rejected_as_uncertain"] += verdict == "uncertain"
            out["rejected_ids"].append(rid)
    inv = out["invalid_caught"] + out["invalid_missed"]
    out["catch_rate"] = _share(out["invalid_caught"], inv)
    out["catch_ci95"] = wilson(out["invalid_caught"], inv)
    out["reject_rate"] = _share(out["valid_rejected"], out["valid_kept"] + out["valid_rejected"])
    out["api_cost_usd"] = round(out["api_cost_usd"], 4) if out["priced"] else None
    out["missed_ids"] = sorted(out["missed_ids"])[:50]
    out["rejected_ids"] = sorted(out["rejected_ids"])[:50]
    return out


def benchmark_score(path: str | Path, files: Mapping[str, FileVerdict],
                    nightly: Mapping[str, Verdict | None]) -> dict[str, Any]:
    """``study judge --benchmark FILE``: the run of ``--verdicts-from`` scored against the test set
    (caught / missed invalid ones, valid ones wrongly rejected, cost), and the nightly judge's
    stored verdicts on the same items for comparison."""
    bench = read_benchmark(path)
    second = {rid: (fv.verdict, fv.api_cost_usd) for rid, fv in files.items()}
    first = {rid: (v.verdict, None) for rid, v in nightly.items() if v is not None}
    return {"file": str(path), "items": len(bench),
            "expected": {k: sum(1 for x in bench.values() if x["expected"] == k) for k in ("valid", "invalid")},
            "by_reason": dict(sorted(Counter(x.get("reason", "") for x in bench.values()).items())),
            "second": _score(bench, second) if files else None, "nightly": _score(bench, first)}


# --------------------------------------------------------------------- the second-opinion table
def _rate(k: int, n: int) -> dict[str, Any]:
    ci = wilson(k, n)
    p = _share(k, n)
    few = ci is None or p is None or (ci[1] - ci[0]) > p
    return {"n": n, "k": k, "rate": p, "ci95": ci, "too_few": few}


def second_opinion(files: Mapping[str, FileVerdict], before: Mapping[str, Verdict | None],
                   peaks: Mapping[str, float], traits: Mapping[str, Mapping[str, float | None]],
                   sample: Mapping[str, str] | None, *, valid_with_window: int,
                   first_windows_per_day: float | None) -> dict[str, Any]:
    """First verdict (the catalog's stored one) x second (the file's) for every relationship of the
    files; the "valid -> not valid" ones with both failure categories, both confidences, the
    largest window's ``open_gap`` and the period's ``peak_profit``; by the sample's reason (the
    random part's disagreement rate with its Wilson 95 % interval, "too few to say" when the
    interval is wider than the estimate; the top part's money-weighted rate); the second model's
    cost per relationship and what judging every valid relationship with a window, and every first
    window per day, would cost at that price."""
    pairs: Counter[str] = Counter()
    flips: list[dict[str, Any]] = []
    by: dict[str, dict[str, Any]] = {}
    for rid, fv in files.items():
        first = before.get(rid)
        a = first.verdict if first is not None else "none"
        pairs[f"{a} -> {fv.verdict}"] += 1
        reason = (sample.get(rid) or "unlisted") if sample is not None else "all"
        g = by.setdefault(reason, {"judged": 0, "first_valid": 0, "not_valid": 0, "peak_first_valid": 0.0,
                                   "peak_not_valid": 0.0})
        g["judged"] += 1
        if a != "valid":
            continue
        g["first_valid"] += 1
        g["peak_first_valid"] += peaks.get(rid, 0.0)
        if fv.verdict == "valid":
            continue
        g["not_valid"] += 1
        g["peak_not_valid"] += peaks.get(rid, 0.0)
        flips.append({"id": rid, "second": fv.verdict, "reason": reason if sample is not None else None,
                      "failure_first": first.failure_category if first is not None else None,
                      "failure_second": fv.failure_category,
                      "confidence_first": first.confidence if first is not None else None,
                      "confidence_second": fv.confidence,
                      "open_gap": traits.get(rid, {}).get("open_gap"), "peak_profit": round(peaks.get(rid, 0.0), 4)})
    flips.sort(key=lambda x: (-x["peak_profit"], x["id"]))
    for name, g in by.items():
        g.update(_rate(g["not_valid"], g["first_valid"]))
        g["money_rate"] = _share(g["peak_not_valid"], g["peak_first_valid"])
        g["peak_first_valid"], g["peak_not_valid"] = round(g["peak_first_valid"], 4), round(g["peak_not_valid"], 4)
        if sample is not None:
            g["in_sample"] = sum(1 for r in sample.values() if (r or "unlisted") == name)
    if sample is not None:
        for reason in set(sample.values()):
            name = reason or "unlisted"
            if name not in by:
                by[name] = {"judged": 0, "first_valid": 0, "not_valid": 0, **_rate(0, 0), "money_rate": None,
                            "peak_first_valid": 0.0, "peak_not_valid": 0.0,
                            "in_sample": sum(1 for r in sample.values() if (r or "unlisted") == name)}
    rows = list(files.values())
    priced = [fv.api_cost_usd for fv in rows if fv.api_cost_usd is not None]
    per = sum(priced) / len(priced) if priced else None

    def mean(xs: list[float]) -> float | None:
        return round(sum(xs) / len(xs), 3) if xs else None

    cost = {"models": sorted({fv.judge_model or fv.model or "?" for fv in rows}), "rows_priced": len(priced),
            "api_cost_usd_per_relationship": round(per, 4) if per is not None else None,
            "api_cost_usd_total": round(sum(priced), 4) if priced else None,
            "billed_usd_total": round(sum(fv.cost_usd or 0.0 for fv in rows), 4),
            "calls_per_relationship": mean([float(fv.calls) for fv in rows if fv.calls is not None]),
            "input_tokens_per_relationship": mean([float(fv.input_tokens) for fv in rows if fv.input_tokens is not None]),
            "output_tokens_per_relationship": mean([float(fv.output_tokens) for fv in rows
                                                    if fv.output_tokens is not None]),
            "judge_s_per_relationship": mean([fv.judge_ms / 1000 for fv in rows if fv.judge_ms is not None]),
            "valid_with_window": valid_with_window, "first_windows_per_day": first_windows_per_day,
            "all_valid_with_window_usd": round(per * valid_with_window, 2) if per is not None else None,
            "first_windows_per_day_usd": round(per * first_windows_per_day, 2)
            if per is not None and first_windows_per_day is not None else None}
    order = [r for r in SAMPLE_REASONS if r in by] + sorted(r for r in by if r not in SAMPLE_REASONS)
    return {"pairs": dict(sorted(pairs.items(), key=lambda kv: (-kv[1], kv[0]))),
            "valid_to_not_valid": flips[:100], "valid_to_not_valid_count": len(flips),
            "by_reason": {r: by[r] for r in order}, "sample_given": sample is not None, "cost": cost}


# --------------------------------------------------------------------- does the judge know when it is unsure
def _conf_rank(c: str | None) -> int:
    return CONFIDENCE_ORDER.index(c) if c in CONFIDENCE_ORDER else -1


def confidence_table(first_valid: Mapping[str, str | None], flags: Mapping[str, set[str]],
                     peaks: Mapping[str, float], traits: Mapping[str, Mapping[str, str]],
                     sources: Mapping[str, bool]) -> dict[str, Any]:
    """The nightly judge's confidence for its "valid" verdicts (``first_valid``: rid -> confidence
    of its FIRST verdict, the recheck header's when rechecked) against later evidence (``flags``:
    rid -> the EVIDENCE names that hold). Per confidence bucket: count, share with any evidence,
    share known bad (KNOWN_BAD), per evidence, the period's peak_profit. Then, for each level c
    present, sending every "valid" at or below c to a second model: share of the known bad ones
    caught, of the flagged ones caught, of all valid ones sent (count and peak_profit). And the
    same split by traits free to compute (``traits``: name -> rid -> value). ``sources``: which
    evidence could be read at all (absent evidence is not "none found")."""
    def bucket_of(rids: Iterable[str]) -> dict[str, Any]:
        rs = list(rids)
        any_ = [r for r in rs if flags.get(r)]
        bad = [r for r in rs if flags.get(r, set()) & set(KNOWN_BAD)]
        return {"relationships": len(rs), "flagged": len(any_), "known_bad": len(bad),
                "flagged_share": _share(len(any_), len(rs)), "known_bad_share": _share(len(bad), len(rs)),
                "by_evidence": {e: sum(1 for r in rs if e in flags.get(r, set())) for e in EVIDENCE},
                "peak_profit": round(sum(peaks.get(r, 0.0) for r in rs), 4),
                "peak_flagged": round(sum(peaks.get(r, 0.0) for r in any_), 4)}

    names = [c for c in CONFIDENCE_ORDER if any(v == c for v in first_valid.values())]
    other = sorted({str(v) for v in first_valid.values() if v not in CONFIDENCE_ORDER})
    buckets = {c: bucket_of(r for r, v in first_valid.items() if v == c) for c in names}
    for o in other:
        buckets[o] = bucket_of(r for r, v in first_valid.items() if str(v) == o)
    all_rids = list(first_valid)
    bad_all = [r for r in all_rids if flags.get(r, set()) & set(KNOWN_BAD)]
    flag_all = [r for r in all_rids if flags.get(r)]
    peak_all = sum(peaks.get(r, 0.0) for r in all_rids)
    send: list[dict[str, Any]] = []
    for c in names:
        sent = [r for r in all_rids if _conf_rank(first_valid[r]) <= _conf_rank(c)]
        s = set(sent)
        send.append({"at_or_below": c, "sent": len(sent), "sent_share": _share(len(sent), len(all_rids)),
                     "sent_peak_share": _share(sum(peaks.get(r, 0.0) for r in sent), peak_all),
                     "known_bad_caught": sum(1 for r in bad_all if r in s), "known_bad": len(bad_all),
                     "known_bad_caught_share": _share(sum(1 for r in bad_all if r in s), len(bad_all)),
                     "flagged_caught": sum(1 for r in flag_all if r in s), "flagged": len(flag_all),
                     "flagged_caught_share": _share(sum(1 for r in flag_all if r in s), len(flag_all))})
    by_trait = {name: {val: bucket_of(r for r in all_rids if vals.get(r, "unknown") == val)
                       for val in sorted({vals.get(r, "unknown") for r in all_rids})}
                for name, vals in traits.items()}
    return {"relationships": len(all_rids), "evidence": EVIDENCE_TEXT, "known_bad_is": list(KNOWN_BAD),
            "evidence_read": dict(sources), "all": bucket_of(all_rids), "by_confidence": buckets,
            "send_below": send, "by_trait": by_trait,
            "unknown_confidence_sent_always": bool(other)}


def _ci(ci: Any) -> str:
    return f"{ci[0]:.1%}-{ci[1]:.1%}" if ci else "-"


def _second_lines(so: Mapping[str, Any]) -> list[str]:
    """The second-opinion table under "second verdicts from files"."""
    lines = ["", "  second opinion: the catalog's stored verdict (first) x the file's (second), every relationship of "
                 "the files",
             "    " + "; ".join(f"{k} {n}" for k, n in so["pairs"].items())]
    flips = so["valid_to_not_valid"]
    lines.append(f"  first valid -> second not valid: {so['valid_to_not_valid_count']} (the largest peak_profit first)")
    if flips:
        lines.append(f"    {'id':<28}{'second':>10}{'reason':>10}  {'failure first / second':<38}{'conf. 1st/2nd':>15}"
                     f"{'open_gap':>10}{'peak':>11}")
    for x in flips[:20]:
        gap = "-" if x["open_gap"] is None else f"{x['open_gap']:.4f}"
        lines.append(f"    {x['id'][:28]:<28}{x['second']:>10}{(x['reason'] or '-'):>10}  "
                     f"{(str(x['failure_first']) + ' / ' + str(x['failure_second']))[:38]:<38}"
                     f"{(str(x['confidence_first']) + '/' + str(x['confidence_second'])):>15}{gap:>10}"
                     f"{_usd(x['peak_profit']):>11}")
    if len(flips) > 20:
        lines.append(f"    ... {len(flips) - 20} more (--json lists up to 100)")
    lines.append(f"    {'group':<12}{'judged':>8}{'1st valid':>10}{'2nd not':>9}{'rate':>8}{'95% CI':>15}"
                 f"{'money rate':>12}{'peak 1st valid':>16}")
    for name, g in so["by_reason"].items():
        lines.append(f"    {name:<12}{g['judged']:>8}{g['first_valid']:>10}{g['not_valid']:>9}{_pc(g['rate']):>8}"
                     f"{_ci(g['ci95']):>15}{_pc(g['money_rate']):>12}{_usd(g['peak_first_valid']):>16}"
                     + (f"  ({TOO_FEW})" if g["too_few"] else ""))
    r = so["by_reason"].get("random")
    if r is not None:
        lines.append("  random part (an unbiased rate of the class minus the top): "
                     + (f"{TOO_FEW} ({r['not_valid']} of {r['first_valid']}, 95% CI {_ci(r['ci95'])})" if r["too_few"]
                        else f"{_pc(r['rate'])} of the valid verdicts disagreed (95% CI {_ci(r['ci95'])})"))
    elif not so["sample_given"]:
        lines.append("  without --sample the rate above is of whatever the files hold: not a random sample.")
    c = so["cost"]
    lines.append(f"  second model ({', '.join(c['models'])}): API-equivalent {c['api_cost_usd_per_relationship']} USD per "
                 f"relationship ({c['rows_priced']} priced, total {c['api_cost_usd_total']}; billed "
                 f"{c['billed_usd_total']}), {c['calls_per_relationship']} call(s), tokens in/out "
                 f"{c['input_tokens_per_relationship']}/{c['output_tokens_per_relationship']}, "
                 f"{c['judge_s_per_relationship']} s")
    lines.append(f"    at that price: every valid relationship with a window ({c['valid_with_window']}) "
                 f"{c['all_valid_with_window_usd']} USD once; every first window per day "
                 f"({c['first_windows_per_day']} a day) {c['first_windows_per_day_usd']} USD a day")
    lines.append("  'money rate' = the peak_profit of the 'not valid' ones / that of the first-valid ones (the top part:")
    lines.append("  the money-weighted rate). The API-equivalent cost prices the reported tokens; rows with an error")
    lines.append("  are not counted.")
    return lines


def _confidence_lines(t: Mapping[str, Any], on: bool) -> list[str]:
    """Part 5: does the judge know when it is unsure. With the doubtful class off the word
    never appears (the evidence is not read then)."""
    ev = [e for e in EVIDENCE if on or e != "doubtful"]
    short = {"overturned": "overt.", "in_conflict": "confl.", "contradicted": "2nd inv", "violated": "violat.",
             "doubtful": "doubt"}
    lines = ["", f"5. does the judge know when it is unsure: its \"valid\" verdicts ({t['relationships']} with a window "
                 "in the period, the first verdict's confidence) against later evidence",
             f"  {'confidence':<12}{'rels':>6}{'any':>6}{'share':>8}{'known bad':>10}"
             + "".join(f"{short[e]:>8}" for e in ev) + f"{'peak':>12}{'peak flagged':>14}"]

    def row(name: str, b: Mapping[str, Any]) -> str:
        return (f"  {name[:12]:<12}{b['relationships']:>6}{b['flagged']:>6}{_pc(b['flagged_share']):>8}"
                f"{b['known_bad']:>10}" + "".join(f"{b['by_evidence'][e]:>8}" for e in ev)
                + f"{_usd(b['peak_profit']):>12}{_usd(b['peak_flagged']):>14}")
    for name, b in t["by_confidence"].items():
        lines.append(row(name, b))
    lines.append(row("all", t["all"]))
    for x in t["send_below"]:
        lines.append(f"  every valid at or below '{x['at_or_below']}' to a second model: {x['sent']} sent "
                     f"({_pc(x['sent_share'])} of the valid ones, {_pc(x['sent_peak_share'])} of their peak_profit); "
                     f"catches {x['known_bad_caught']}/{x['known_bad']} known bad ({_pc(x['known_bad_caught_share'])}), "
                     f"{x['flagged_caught']}/{x['flagged']} with any evidence ({_pc(x['flagged_caught_share'])})")
    for trait, vals in t["by_trait"].items():
        lines.append(f"  by {trait}: " + "; ".join(
            f"{v} {b['flagged']}/{b['relationships']} any, {b['known_bad']} bad, peak {_usd(b['peak_profit'])}"
            for v, b in vals.items()))
    lines.append("  evidence: " + "; ".join(f"{short[e]} = {t['evidence'][e]}" for e in ev))
    lines.append("  'known bad' = " + " or ".join(short[e] for e in t["known_bad_is"]) + "; 'any' adds conflicts"
                 + (" and the doubtful class" if on else "") + ". Evidence not read: "
                 + (", ".join(short[e] for e in ev if not t["evidence_read"].get(e)) or "none")
                 + ". An unknown confidence counts as the lowest (always sent).")
    if t.get("disputes_error"):
        lines.append(f"  stored verdicts not read for conflicts / rechecks: {t['disputes_error']}")
    return lines


def _benchmark_lines(b: Mapping[str, Any]) -> list[str]:
    lines = ["", f"benchmark {b['file']}: {b['items']} items ({b['expected']['invalid']} invalid, "
                 f"{b['expected']['valid']} valid; " + ", ".join(f"{k} {n}" for k, n in b["by_reason"].items()) + ")"]
    for name in ("second", "nightly"):
        x = b.get(name)
        if x is None:
            continue
        lines.append(f"  {('the files' if name == 'second' else 'the nightly judge') + ':':<20}{x['judged']} judged, "
                     f"{x['not_judged']} not; invalid caught {x['invalid_caught']} (as uncertain "
                     f"{x['invalid_caught_as_uncertain']}), missed {x['invalid_missed']} ({_pc(x['catch_rate'])} caught, "
                     f"95% CI {_ci(x['catch_ci95'])}); valid wrongly rejected {x['valid_rejected']} (as uncertain "
                     f"{x['valid_rejected_as_uncertain']}, {_pc(x['reject_rate'])}); API-equivalent "
                     f"{x['api_cost_usd']} USD")
        if x["missed_ids"]:
            lines.append(f"    missed: {', '.join(x['missed_ids'][:10])}")
    return lines
