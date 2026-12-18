"""``apab study verification``: what a stronger model said, how fast, and what resolution showed.

Reads observe.db read-only (``obs_verify_requests``, ``obs_windows``, ``obs_panel`` /
``obs_panel_rates``, ``obs_rel_truth``) and apab.db ``verification_results`` (joined by the
observe.db's ``verify_uid`` and the request id). Three parts:

1. Validity by provenance, from the ``sample`` trigger only. Per panel stratum h: ``N_h`` panel
   members that need a judgement (``obs_panel`` keys with ``u < pi_h``, not a negRisk partition:
   shape ``partition``), ``m_h`` relationships requested, ``n_h`` answered with a verdict, ``p_h`` the share
   "valid" (Wilson 95 % interval). A sampled relationship's inclusion probability is
   ``pi_h * q`` with ``q`` the request's stored group rate (requests made before schema 7:
   ``pi_h * min(1, m_h / N_h)``), its weight the inverse. Per provenance group the rate is the
   stratified estimate ``sum_h W_h p_h / sum_h W_h`` with ``W_h = N_h / pi_h`` (the estimated
   population of the stratum) over the strata with an answer, its 95 % interval from
   ``sum_h (W_h / W)^2 p~_h (1 - p~_h) / n_h * (1 - n_h / N_h)`` (``p~`` = (valid + 1) / (n + 2), so an
   all-valid stratum still has a variance). "uncertain" counts as not valid.
2. Timeliness of ``near`` / ``open`` requests: where the opportunity was when the verdict arrived
   (``done_ms``) - an ``open`` request's window still open or closed; for ``near``, the first window
   of the relationship opened at or after the request: not opened yet, open, closed, or none -
   by queue wait (picked - requested) and by model time (done - picked).
3. Verdict x resolution state (``obs_rel_truth``), per relationship (its latest verdict).
"""

from __future__ import annotations

import math
import sqlite3
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from apab.observe.verify_requests import NEAR, OPEN, SAMPLE, UID_KEY

BUCKETS_MS: tuple[tuple[str, float], ...] = (
    ("<1m", 60_000), ("1-10m", 600_000), ("10-60m", 3_600_000), ("1-6h", 21_600_000), (">6h", math.inf))
VERDICTS = ("valid", "invalid", "uncertain")
TRUTH_STATES = ("consistent_so_far", "held", "violated", "ambiguous")
_Z = 1.959964


def bucket(ms: float | None) -> str:
    if ms is None:
        return "?"
    for name, below in BUCKETS_MS:
        if ms < below:
            return name
    return BUCKETS_MS[-1][0]


def wilson(k: int, n: int) -> tuple[float, float] | None:
    if n <= 0:
        return None
    p = k / n
    den = 1 + _Z * _Z / n
    mid = (p + _Z * _Z / (2 * n)) / den
    half = _Z * math.sqrt(p * (1 - p) / n + _Z * _Z / (4 * n * n)) / den
    return max(0.0, mid - half), min(1.0, mid + half)


def provenance_of_stratum(stratum: str | None, fallback: str | None = None) -> str:
    parts = (stratum or "").split("|")
    return parts[1] if len(parts) == 3 and parts[1] else (fallback or "unknown")


def _readonly(path: str | Path) -> sqlite3.Connection:
    p = Path(path).expanduser()
    if not p.is_file():
        raise FileNotFoundError(f"no observation database at {p}")
    conn = sqlite3.connect(p.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = 1")
    return conn


def _read_observe(path: str | Path) -> dict[str, Any]:
    conn = _readonly(path)
    try:
        conn.execute("BEGIN")
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}

        def rows(sql: str, table: str) -> list[dict[str, Any]]:
            return [dict(r) for r in conn.execute(sql)] if table in tables else []

        meta = conn.execute("SELECT value FROM obs_meta WHERE key = ?", (UID_KEY,)).fetchone() \
            if "obs_meta" in tables else None
        out = {
            "uid": meta[0] if meta else None,
            "requests": rows("SELECT * FROM obs_verify_requests ORDER BY req_id", "obs_verify_requests"),
            "windows": rows("SELECT id, relationship_id, opened_ms, closed_ms FROM obs_windows", "obs_windows"),
            "panel": rows("SELECT relationship_id, stratum, u, panel_key FROM obs_panel", "obs_panel"),
            "rates": rows("SELECT stratum, pi FROM obs_panel_rates", "obs_panel_rates"),
            "truth": rows("SELECT rid, state, resolved_members, total_members FROM obs_rel_truth", "obs_rel_truth"),
        }
        conn.execute("COMMIT")
    finally:
        conn.close()
    return out


def read_results(catalog: str | Path) -> list[dict[str, Any]]:
    """apab.db ``verification_results`` read-only ([] when the table does not exist yet)."""
    conn = _readonly(catalog)
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if "verification_results" not in tables:
            return []
        return [dict(r) for r in conn.execute("SELECT * FROM verification_results")]
    finally:
        conn.close()


def verification_study(observe_db: str | Path, results: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """The three parts (see the module docstring) as one JSON-ready dict. ``results``: apab.db
    ``verification_results`` rows (``Database.verification_results()``)."""
    obs = _read_observe(observe_db)
    uid = obs["uid"]
    answers = {int(r["req_id"]): dict(r) for r in results if uid is not None and r.get("obs_uid") == uid}
    requests = obs["requests"]
    by_trigger: dict[str, dict[str, int]] = {}
    for r in requests:
        a = answers.get(int(r["req_id"]))
        c = by_trigger.setdefault(str(r["trigger"]), {"requests": 0, "answered": 0, "verdicts": 0, "reused": 0,
                                                      "errors": 0})
        c["requests"] += 1
        if a is not None:
            c["answered"] += 1
            c["verdicts"] += a.get("verdict") is not None
            c["reused"] += bool(a.get("reused"))
            c["errors"] += a.get("verdict") is None
    return {"observe_uid": uid, "requests": by_trigger, "validity": _validity(obs, requests, answers),
            "timeliness": _timeliness(obs, requests, answers), "truth": _truth(obs, requests, answers)}


def _validity(obs: Mapping[str, Any], requests: list[dict[str, Any]], answers: Mapping[int, Any]) -> dict[str, Any]:
    rates = {str(r["stratum"]): float(r["pi"]) for r in obs["rates"]}
    members: dict[str, set[str]] = {}
    for p in obs["panel"]:
        stratum = str(p["stratum"])
        pi = rates.get(stratum)
        if pi is not None and float(p["u"]) < pi and not stratum.startswith("partition|"):
            members.setdefault(stratum, set()).add(str(p["relationship_id"]))
    strata: dict[str, dict[str, Any]] = {}
    for r in requests:
        if r["trigger"] != SAMPLE:
            continue
        stratum = str(r["stratum"] or "")
        s = strata.setdefault(stratum, {"provenance": provenance_of_stratum(stratum, r.get("provenance")),
                                        "pi": r.get("pi"), "q": r.get("q"), "requested": set(), "answers": {}})
        s["requested"].add(str(r["rid"]))
        a = answers.get(int(r["req_id"]))
        if a is not None and a.get("verdict") in VERDICTS:
            s["answers"][str(r["rid"])] = a["verdict"]
    out_strata: dict[str, Any] = {}
    groups: dict[str, list[tuple[float, int, int, int]]] = {}  # provenance -> (W_h, n_h, valid_h, N_h)
    for stratum, s in sorted(strata.items()):
        pi = rates.get(stratum, s["pi"])
        pi = float(pi) if isinstance(pi, int | float) and pi > 0 else 1.0
        m = len(s["requested"])
        size = len(members.get(stratum, ())) or m  # N_h; the requested ones when the panel is not recorded
        verdicts = list(s["answers"].values())
        n, valid = len(verdicts), sum(v == "valid" for v in verdicts)
        q = s["q"]  # the Poisson sample's group rate (schema 7); older requests: the share drawn
        if isinstance(q, int | float) and q > 0:
            inclusion: float | None = pi * float(q)
        else:
            inclusion = pi * min(1.0, m / size) if size else None
        out_strata[stratum] = {
            "provenance": s["provenance"], "pi": pi, "members": size, "requested": m, "answered": n, "valid": valid,
            "invalid": sum(v == "invalid" for v in verdicts), "uncertain": sum(v == "uncertain" for v in verdicts),
            "rate": valid / n if n else None, "ci95": wilson(valid, n), "inclusion": inclusion,
            "weight": 1.0 / inclusion if inclusion else None,
        }
        if n:
            groups.setdefault(s["provenance"], []).append((size / pi, n, valid, size))
    by_prov: dict[str, Any] = {}
    for prov, parts in sorted(groups.items()):
        total = sum(w for w, *_ in parts)
        rate = sum(w * v / n for w, n, v, _ in parts) / total
        var = 0.0
        for w, n, v, size in parts:
            pt = (v + 1) / (n + 2)
            fpc = max(0.0, 1.0 - n / size) if size else 1.0
            var += (w / total) ** 2 * pt * (1 - pt) / n * fpc
        se = math.sqrt(var)
        by_prov[prov] = {"strata": len(parts), "answered": sum(n for _, n, _, _ in parts),
                         "valid": sum(v for _, _, v, _ in parts), "est_population": total, "rate": rate,
                         "ci95": (max(0.0, rate - _Z * se), min(1.0, rate + _Z * se))}
    return {"by_provenance": by_prov, "strata": out_strata}


def _timeliness(obs: Mapping[str, Any], requests: list[dict[str, Any]], answers: Mapping[int, Any]) -> dict[str, Any]:
    windows = {int(w["id"]): w for w in obs["windows"]}
    by_rel: dict[str, list[dict[str, Any]]] = {}
    for w in sorted(obs["windows"], key=lambda w: (w["opened_ms"], w["id"])):
        by_rel.setdefault(str(w["relationship_id"]), []).append(w)
    out: dict[str, Any] = {}
    for trigger in (OPEN, NEAR):
        table: dict[str, dict[str, dict[str, int]]] = {"queue_wait": {}, "model_time": {}}
        waits: list[int] = []
        models: list[int] = []
        for r in requests:
            if r["trigger"] != trigger:
                continue
            a = answers.get(int(r["req_id"]))
            if a is None or a.get("verdict") is None or a.get("done_ms") is None:
                continue
            done = int(a["done_ms"])
            if trigger == OPEN:
                w = windows.get(int(r["window_id"])) if r.get("window_id") is not None else None
                where = "unknown" if w is None else (
                    "open" if w["closed_ms"] is None or int(w["closed_ms"]) > done else "closed")
            else:
                w = next((w for w in by_rel.get(str(r["rid"]), []) if int(w["opened_ms"]) >= int(r["requested_ms"])),
                         None)
                if w is None:
                    where = "no_window"
                elif int(w["opened_ms"]) > done:
                    where = "before_window"
                else:
                    where = "open" if w["closed_ms"] is None or int(w["closed_ms"]) > done else "closed"
            wait = int(a["picked_ms"]) - int(r["requested_ms"]) if a.get("picked_ms") is not None else None
            model = done - int(a["picked_ms"]) if a.get("picked_ms") is not None else None
            if wait is not None:
                waits.append(wait)
            if model is not None and not a.get("reused"):
                models.append(model)
            for part, ms in (("queue_wait", wait), ("model_time", model)):
                cell = table[part].setdefault(bucket(ms), {})
                cell[where] = cell.get(where, 0) + 1
                cell["n"] = cell.get("n", 0) + 1
        out[trigger] = {**table, "median_queue_wait_ms": _median(waits), "median_model_time_ms": _median(models),
                        "answered": len(waits)}
    return out


def _truth(obs: Mapping[str, Any], requests: list[dict[str, Any]], answers: Mapping[int, Any]) -> dict[str, Any]:
    latest: dict[str, tuple[int, str]] = {}
    for r in requests:
        a = answers.get(int(r["req_id"]))
        if a is None or a.get("verdict") not in VERDICTS:
            continue
        done = int(a.get("done_ms") or 0)
        rid = str(r["rid"])
        if rid not in latest or done >= latest[rid][0]:
            latest[rid] = (done, str(a["verdict"]))
    states = {str(t["rid"]): str(t["state"]) for t in obs["truth"]}
    matrix: dict[str, dict[str, int]] = {}
    for rid in set(states) | set(latest):
        v = latest[rid][1] if rid in latest else "no_verdict"
        s = states.get(rid, "no_truth_row")
        row = matrix.setdefault(v, {})
        row[s] = row.get(s, 0) + 1
    return {"matrix": matrix, "states": list(TRUTH_STATES)}


def _median(values: list[int]) -> float | None:
    if not values:
        return None
    v = sorted(values)
    mid = len(v) // 2
    return float(v[mid]) if len(v) % 2 else (v[mid - 1] + v[mid]) / 2.0


def format_study(study: Mapping[str, Any]) -> str:
    """Plain text of :func:`verification_study`."""
    lines = [f"verification study (observe.db {study.get('observe_uid') or 'without requests'})", "", "requests:"]
    for trigger, c in sorted(study["requests"].items()):
        lines.append(f"  {trigger:<7} {c['requests']:>6} requested, {c['answered']} answered ({c['verdicts']} verdicts,"
                     f" {c['reused']} reused, {c['errors']} errors)")
    lines += ["", "validity by provenance (sample trigger; stratified, inclusion-weighted):"]
    val = study["validity"]
    for prov, g in val["by_provenance"].items():
        lo, hi = g["ci95"]
        lines.append(f"  {prov:<14} {g['rate']:.1%}  95% CI {lo:.1%}-{hi:.1%}  ({g['valid']}/{g['answered']} valid over "
                     f"{g['strata']} strata, est. population {g['est_population']:.0f})")
    if not val["by_provenance"]:
        lines.append("  (no answered sample request yet)")
    for stratum, s in val["strata"].items():
        rate = "-" if s["rate"] is None else f"{s['rate']:.1%}"
        weight = "-" if s["weight"] is None else f"{s['weight']:.1f}"
        lines.append(f"    {stratum or '(none)'}: {s['valid']}/{s['answered']} valid ({rate}), requested {s['requested']}"
                     f" of {s['members']} members, pi {s['pi']:g}, weight {weight}")
    lines += ["", "where the opportunity was when the verdict arrived:"]
    for trigger, t in study["timeliness"].items():
        lines.append(f"  {trigger}: {t['answered']} answered, median queue wait {_fmt_ms(t['median_queue_wait_ms'])},"
                     f" median model time {_fmt_ms(t['median_model_time_ms'])}")
        for part in ("queue_wait", "model_time"):
            for b, cell in sorted(t[part].items(), key=lambda kv: [n for n, _ in BUCKETS_MS].index(kv[0])
                                  if kv[0] in dict(BUCKETS_MS) else 99):
                parts = ", ".join(f"{k} {v}" for k, v in sorted(cell.items()) if k != "n")
                lines.append(f"    {part} {b:>6}: n {cell['n']} ({parts})")
    lines += ["", "verdict x resolution state (relationships):"]
    m = study["truth"]["matrix"]
    cols = sorted({c for row in m.values() for c in row})
    lines.append("  " + " " * 12 + "".join(f"{c:>20}" for c in cols))
    for v in sorted(m):
        lines.append(f"  {v:<12}" + "".join(f"{m[v].get(c, 0):>20}" for c in cols))
    return "\n".join(lines)


def _fmt_ms(ms: float | None) -> str:
    if ms is None:
        return "-"
    if ms < 60_000:
        return f"{ms / 1000:.1f}s"
    if ms < 3_600_000:
        return f"{ms / 60_000:.1f}m"
    return f"{ms / 3_600_000:.1f}h"
