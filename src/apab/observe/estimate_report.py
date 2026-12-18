"""``apab study estimates``: the read-only estimates of the observation test, with their uncertainty.

:func:`load_inputs` reads observe.db (``mode=ro``, one read transaction: safe while the observer
writes) and the catalog read-only into plain rows (:class:`Inputs`); :func:`build_estimates` turns
them into a JSON-ready dict with the estimators of :mod:`apab.observe.estimate`;
:func:`format_estimates` prints it. Every estimand and formula: ``docs/observe_estimators.md``.
Nothing here writes a file, places, signs or sends an order.
"""

from __future__ import annotations

import json
import math
import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from apab.observe import estimate as est
from apab.observe.analysis import StudyError, open_readonly, utc_text
from apab.observe.verify_requests import SAMPLE, UID_KEY

DAY_MS = est.DAY_MS
HOUR_MS = 3_600_000
VERDICTS = ("valid", "invalid", "uncertain")
CLASSES = ("valid", "invalid", "uncertain", "not judged")
SURVIVAL_AT_MS = (1_000, 10_000, 60_000, 600_000, 3_600_000)
CIF_AT_DAYS = (1, 7, 30, 90)
TRUTH_CAUSES = ("violated", "held", "ambiguous")
TRUTH_STATES = ("consistent_so_far", "held", "violated", "ambiguous")
FLOOR_MS = 100
DEBOUNCE_S = 0.05  # apab.runtime.core.DEBOUNCE_S (when the sessions' settings do not record it: before schema 9)
WINDOW_RECHECK_S = 1.0  # apab.runtime.core.WINDOW_RECHECK_S (the same)
PROFITS = ("onset", "best", "tw")
# obs_window_suspensions.outcome (schema 9) -> the estimator's end outcome (estimate.OUTCOME_*):
# gone = an end seen inside the suspension (between last_seen_ms and end_bound_ms), lost = loss of
# tracking (censored), replaced / resumed = the opportunity went on (a new window, the same one)
SUSPENSION_OUTCOMES = {"gone": "books_back_no_plan", "lost": "never_seen_again", "replaced": "new_window",
                       "resumed": "resumed"}


@dataclass
class Inputs:
    """Plain rows of observe.db and the catalog (see :func:`load_inputs`)."""

    sessions: list[dict[str, Any]] = field(default_factory=list)
    panel: list[dict[str, Any]] = field(default_factory=list)
    rate_history: list[dict[str, Any]] = field(default_factory=list)
    current_rates: dict[str, float] = field(default_factory=dict)
    coverage: list[dict[str, Any]] = field(default_factory=list)
    windows: list[dict[str, Any]] = field(default_factory=list)
    ladders: dict[int, dict[str, Any]] = field(default_factory=dict)  # window id -> open_profit/open_payout/best
    universe: list[dict[str, Any]] = field(default_factory=list)
    daily: list[dict[str, Any]] = field(default_factory=list)
    landscape: list[dict[str, Any]] = field(default_factory=list)
    landscape_daily: list[dict[str, Any]] = field(default_factory=list)
    requests: list[dict[str, Any]] = field(default_factory=list)
    answers: dict[int, dict[str, Any]] = field(default_factory=dict)  # req_id -> verification_results row
    sample_rates: list[dict[str, Any]] = field(default_factory=list)
    truth: list[dict[str, Any]] = field(default_factory=list)
    markets: dict[str, set[str]] = field(default_factory=dict)  # rid -> member condition ids
    market_events: dict[str, str] = field(default_factory=dict)
    event_tags: dict[str, str] = field(default_factory=dict)
    window_resume_ms: int = est.RESUME_MS  # observe.window_resume_s of the sessions
    evaluation: dict[str, float] = field(default_factory=dict)  # recorded evaluation settings, when present
    eval_timing: list[dict[str, Any]] = field(default_factory=list)  # obs_eval_timing (per minute), when present
    has_rate_history: bool = True
    seed_changes: int = 0
    notes: list[str] = field(default_factory=list)
    # (W5) apab.observe.detail.intervals_gone: UTC days whose closed coverage intervals are in files
    rolled_off: dict[str, Any] = field(default_factory=dict)


# ------------------------------------------------------------------------------- assembly


def _period(inp: Inputs, since: int | None, until: int | None) -> tuple[int | None, int | None]:
    starts = [int(s["started_ms"]) for s in inp.sessions if s.get("started_ms") is not None]
    starts += [int(c["start_ms"]) for c in inp.coverage]
    ends = [int(s["ended_ms"]) for s in inp.sessions if s.get("ended_ms") is not None]
    ends += [int(c.get("end_ms") or c.get("last_alive_ms") or c["start_ms"]) for c in inp.coverage]
    ends += [int(w["last_seen_ms"]) for w in inp.windows]
    t0 = since if since is not None else (min(starts) if starts else None)
    t1 = until if until is not None else (max(ends) + 1 if ends else None)
    if t0 is None or t1 is None or t1 <= t0:
        return None, None
    return int(t0), int(t1)


def _cells(by: Sequence[str] | None, sets: Sequence[Sequence[str]] | None = None) -> list[tuple[str, tuple[int, ...]]]:
    if sets:
        out = [("all", ())]
        for one in sets:
            bad = [b for b in one if b not in est.DOMAINS]
            if bad:
                raise ValueError(f"unknown domain(s) {bad}: choose among {', '.join(est.DOMAINS)}")
            out.append(("x".join(one), tuple(est.DOMAINS.index(b) for b in one)))
        return out
    if by:
        bad = [b for b in by if b not in est.DOMAINS]
        if bad:
            raise ValueError(f"unknown domain(s) {bad}: choose among {', '.join(est.DOMAINS)}")
        return [("all", ()), ("x".join(by), tuple(est.DOMAINS.index(b) for b in by))]
    return [("all", ())] + [(d, (i,)) for i, d in enumerate(est.DOMAINS)]


def build_estimates(inp: Inputs, *, since_ms: int | None = None, until_ms: int | None = None,
                    by: Sequence[str] | None = None, min_clusters: int = 10,
                    sets: Sequence[Sequence[str]] | None = None) -> dict[str, Any]:
    """Every estimate of ``docs/observe_estimators.md`` as one JSON-ready dict. ``by``: one table
    set (one or two domains) besides "all"; ``sets``: several (each one or two domains)."""
    cells = _cells(by, sets)
    t0, t1 = _period(inp, since_ms, until_ms)
    rep: dict[str, Any] = {"period": {"since_ms": t0, "until_ms": t1, "since": utc_text(t0), "until": utc_text(t1)},
                           "notes": list(inp.notes), "cells": [name for name, _ in cells], "min_clusters": min_clusters}
    gone = inp.rolled_off
    if gone.get("days") or gone.get("universe_days"):
        # an interval (a universe row) that reaches into a period beginning at until_ms or later ended after
        # it: still here
        rep["rolled_off"] = {"coverage_days": list(gone["days"]), "universe_days": list(gone.get("universe_days") or ()),
                             "until_ms": gone["until_ms"],
                             "until": utc_text(gone["until_ms"]), "files": len(gone.get("files") or ()),
                             "affects_period": t0 is None or t0 < int(gone["until_ms"])}
    if t0 is None or t1 is None:
        rep["empty"] = "no recorded data in the period (no session, coverage or window)"
        return rep
    design = est.Design(inp.panel, inp.rate_history if inp.has_rate_history else (), inp.current_rates)
    attrs = est.Attributes(design, inp.universe, inp.daily, inp.event_tags)
    cov = est.coverage_intervals(inp.coverage)
    starts = {rid: [iv.start for iv in ivs] for rid, ivs in cov.items()}
    all_rids = set(design.stratum) | set(cov) | {str(w["relationship_id"]) for w in inp.windows}
    clusters = est.clusters_of(inp.markets, inp.market_events, all_rids)
    member_rids = sorted(r for r in design.stratum if design.ever_member(r))
    groups = est.jackknife_groups(clusters[r] for r in member_rids)
    design_notes = []
    if not inp.has_rate_history:
        design_notes.append("rates: current only (no obs_panel_rate_history in this file): pi taken as constant")
    if design.lowered:
        design_notes.append(f"rates LOWERED (forced) in {len(design.lowered)} strata: members left mid-test")
    if inp.seed_changes:
        design_notes.append(f"panel seed changed {inp.seed_changes} time(s): u is that of the current seed")
    rep["design"] = {"members_ever": len(member_rids), "strata": len(design.rate_times), "notes": design_notes}

    def cl(rid: str) -> str:
        return clusters.get(rid, rid)

    unit_time = _unit_times(inp, t1)
    validity = _validity(inp, design, clusters, t1, unit_time)
    sample = validity.pop("sample")  # rid -> (verdict, 1 / q_eff): the verification sample, partitions valid
    for rid in member_rids:
        if design.stratum[rid].startswith("partition|"):
            sample.setdefault(rid, ("valid", 1.0))  # exchange-defined: valid by construction, never requested
    judged = any(f for _v, f in sample.values()) and validity["answered_total"] > 0

    # exposure (section 3)
    pieces = est.exposure_pieces(cov, design, attrs, t0, t1)
    exposure = est.Contribs()
    exposure_sample = est.Contribs()  # members in the verification sample, weighted 1 / (pi q_eff)
    for p in pieces:
        exposure.add(p.dom, cl(p.rid), p.rid, p.w * p.ms / DAY_MS)
        vs = sample.get(p.rid)
        if vs is not None:
            exposure_sample.add(p.dom, cl(p.rid), p.rid, p.w * vs[1] * p.ms / DAY_MS)
    exp_rids = {p.rid for p in pieces}
    rep["exposure"] = {"relationship_days": sum(p.ms for p in pieces) / DAY_MS,
                       "weighted_relationship_days": sum(exposure.value), "members": len(exp_rids),
                       "clusters": len({cl(r) for r in exp_rids}),
                       "clusters_by_market_only": len({c for r, c in est.clusters_of(inp.markets, None, exp_rids).items()
                                                       if r in exp_rids}),
                       "lost_by_end_reason": est.lost_time(cov, design, t0, t1)}

    # episodes (sections 4-6)
    episodes = est.build_episodes(inp.windows, cov, inp.window_resume_ms)
    verdict_of = _latest_verdicts(inp, t1)
    excluded = {"left_censored": 0, "censoring_unknown": 0, "outside_coverage": 0, "not_member_at_onset": 0,
                "onset_outside_period": 0}
    descriptive = {"episodes": 0, "windows": 0}
    onset = est.Contribs()
    onset_valid = est.Contribs()
    episode_count = est.Contribs()
    by_class = {c: est.Contribs() for c in CLASSES}
    prof = {k: est.Contribs() for k in (*PROFITS, "dedup", "onset_valid")}
    prof_by_class = {c: est.Contribs() for c in CLASSES}
    delay_num = {col: est.Contribs() for _d, col in est.DELAYS}
    delay_den = {col: est.Contribs() for _d, col in est.DELAYS}
    delay_unknown = dict.fromkeys((col for _d, col in est.DELAYS), 0)
    time_num = est.Contribs()
    time_valid = est.Contribs()
    time_by_class = {c: est.Contribs() for c in CLASSES}
    km_rows: list[tuple[tuple[str, ...], list[tuple[float, float, bool]], float, str, str]] = []
    dist_rows: list[tuple[tuple[str, ...], dict[str, float | None], float]] = []
    closes = {"gone": 0, "ended_in_suspension": 0, "excluded": 0, "loss_of_tracking": 0, "open_at_end": 0}
    floor = {"single_evaluation": 0, "shorter_than_100ms": 0, "spans_outage": 0, "continued_after_suspension": 0}
    window_ms = suspended_ms = 0.0
    profits_of: dict[int, dict[str, float | None]] = {}
    dedup_input = []
    for ep in episodes:
        p = est.episode_profits(ep, inp.ladders)
        profits_of[id(ep)] = p
        dedup_input.append(((ep.wid, ep.rid, ep.onset_ms), est.episode_resources(ep, inp.markets), ep.onset_ms,
                            ep.end_ms, p["onset"]))
    winners = est.dedup_winners(dedup_input)
    for ep in episodes:
        rid = ep.rid
        if rid not in design.stratum or not design.ever_member(rid):
            if t0 <= ep.onset_ms < t1:
                descriptive["episodes"] += 1
                descriptive["windows"] += len(ep.windows)
            continue
        cls = verdict_of.get(rid, "not judged")
        vs = sample.get(rid)
        fv = vs[1] if vs is not None and vs[0] == "valid" else 0.0  # weight factor of a sample-valid relationship
        for piece in est.window_time_pieces(ep, design, attrs, t0, t1):
            v = piece.w * piece.ms / DAY_MS
            time_num.add(piece.dom, cl(rid), rid, v)
            time_by_class[cls].add(piece.dom, cl(rid), rid, v)
            if fv:
                time_valid.add(piece.dom, cl(rid), rid, v * fv)
        if t0 <= ep.onset_ms < t1:
            for wdw in ep.windows:
                length = max(0, int(wdw["last_seen_ms"]) - int(wdw["opened_ms"]))
                window_ms += length
                suspended_ms += min(length, max(0, int(wdw.get("suspended_ms") or 0)))
        if not t0 <= ep.onset_ms < t1:
            excluded["onset_outside_period"] += 1
            continue
        pi = design.pi_at(rid, ep.onset_ms)
        if pi is None:
            excluded["not_member_at_onset"] += 1
            continue
        lc = ep.first.get("left_censored")
        if lc is None:
            excluded["censoring_unknown"] += 1
            continue
        if lc:
            excluded["left_censored"] += 1
            continue
        if not est.in_coverage(cov.get(rid, []), starts.get(rid, []), ep.onset_ms):
            excluded["outside_coverage"] += 1
            continue
        w = 1.0 / pi
        dom = attrs.at(rid, ep.onset_ms)
        c = cl(rid)
        onset.add(dom, c, rid, w)
        episode_count.add(dom, c, rid, w)
        by_class[cls].add(dom, c, rid, w)  # (a cell missing from a numerator is 0: its keys come from the denominator)
        p = profits_of[id(ep)]
        for k in PROFITS:
            if p[k] is not None:
                prof[k].add(dom, c, rid, w * float(p[k]))
        if p["onset"] is not None:
            if (ep.wid, ep.rid, ep.onset_ms) in winners:
                prof["dedup"].add(dom, c, rid, w * float(p["onset"]))
            prof_by_class[cls].add(dom, c, rid, w * float(p["onset"]))
        for _d, col in est.DELAYS:
            if p[col] is None:
                delay_unknown[col] += 1
            else:
                delay_num[col].add(dom, c, rid, w * float(p[col]))
                delay_den[col].add(dom, c, rid, w)
        if fv:
            onset_valid.add(dom, c, rid, w * fv)
            if p["onset"] is not None:
                prof["onset_valid"].add(dom, c, rid, w * fv * float(p["onset"]))
        dist_rows.append((dom, p, w))
        km_rows.append((dom, est.risk_intervals(ep, t1), w, c, fv))
        last = ep.last
        end, event = est.window_end(last, t1)
        floor["continued_after_suspension"] += ep.continued
        if event and last.get("close_reason") not in est.EVENT_CLOSES:
            closes["ended_in_suspension"] += 1
        elif event:
            closes["gone"] += 1
        elif _closed_before(last, t1) and last.get("close_reason") in est.MARKET_CLOSES:
            closes["excluded"] += 1
        elif _closed_before(last, t1):
            closes["loss_of_tracking"] += 1
        else:
            closes["open_at_end"] += 1
        if len(ep.windows) == 1 and int(ep.first.get("observations") or 0) <= 1:
            floor["single_evaluation"] += 1
        if event and len(ep.windows) == 1 and end - ep.onset_ms < FLOOR_MS:
            floor["shorter_than_100ms"] += 1
        floor["spans_outage"] += int(ep.spans_outage)
    rep["episodes"] = {"observed_onsets": len(onset.value), "excluded": excluded, "closes": closes, "floor": floor,
                       "suspended_share_of_window_time": suspended_ms / window_ms if window_ms else None,
                       "resume_ms": inp.window_resume_ms,
                       "descriptive_outside_panel": descriptive,
                       "onset_uncertainty_ms": _onset_uncertainty(episodes, design, t0, t1),
                       "floor_note": _floor_note(inp)}
    tables: dict[str, Any] = {}
    for name, idx in cells:
        t: dict[str, Any] = {}
        t["onset_rate_per_day"] = est.ratio_table(onset, exposure, idx, groups, min_clusters=min_clusters)
        t["onset_rate_valid_per_day"] = est.ratio_table(onset_valid, exposure_sample, idx, groups,
                                                        min_clusters=min_clusters)
        t["time_share"] = est.ratio_table(time_num, exposure, idx, groups, min_clusters=min_clusters, share=True)
        t["time_share_valid"] = est.ratio_table(time_valid, exposure_sample, idx, groups, min_clusters=min_clusters,
                                                share=True)
        for k in (*PROFITS, "dedup", "onset_valid"):
            t[f"profit_{k}_per_day"] = est.ratio_table(prof[k], exposure_sample if k == "onset_valid" else exposure,
                                                       idx, groups, min_clusters=min_clusters)
        for _d, col in est.DELAYS:
            t[f"profit_{col}_per_episode"] = est.ratio_table(delay_num[col], delay_den[col], idx, groups,
                                                             min_clusters=min_clusters)
        t["duration"] = _km_cells(km_rows, idx, groups, valid_only=False, min_clusters=min_clusters)
        t["duration_valid"] = _km_cells(km_rows, idx, groups, valid_only=True, min_clusters=min_clusters)
        t["profit_distribution"] = _distributions(dist_rows, idx)
        tables[name] = t
    rep["tables"] = tables
    rep["delay_unknown"] = delay_unknown
    rep["judged"] = judged
    rep["by_verdict"] = {
        "episodes": {k: est.ratio_table(by_class[k], episode_count, (), groups, share=True)[0] for k in CLASSES}
        if episode_count.value else {},
        "time": {k: est.ratio_table(time_by_class[k], time_num, (), groups, share=True)[0] for k in CLASSES} if time_num.value else {},
        "profit_onset": {k: est.ratio_table(prof_by_class[k], prof["onset"], (), groups, share=True)[0] for k in CLASSES}
        if prof["onset"].value else {},
    }
    rep["dedup_note"] = ("de-duplicated: overlapping episodes whose baskets share a token (the same money) counted once "
                         "(the largest); an upper bound where a relationship buying those tokens was not tracked")
    rep["closeness"] = _closeness(inp, design, attrs, cells, groups, cl, t0, t1, min_clusters)
    rep["validity"] = validity
    rep["truth"] = _truth(inp, design, attrs, groups, cl, verdict_of,
                          {r: v for r, v in sample.items() if not design.stratum.get(r, "").startswith("partition|")},
                          unit_time, t1, min_clusters)
    return rep


def _unit_times(inp: Inputs, t1: int) -> Any:
    """Relationship -> the time its membership and pi are read at for a per-relationship estimate
    (validity, truth): ``min(T1, its last time in the universe)`` (section 1). The last time is the
    latest of its ``obs_universe`` rows (``valid_to_ms``; an open change-log row: still there), its
    truth row's ``last_in_universe_ms`` and its coverage; a relationship with none is taken at T1."""
    last: dict[str, int] = {}

    def put(rid: str, t: Any) -> None:
        if isinstance(t, int | float):
            last[rid] = max(last.get(rid, int(t)), int(t))

    for u in inp.universe:
        rid = str(u["relationship_id"])
        if u.get("valid_from_ms") is not None and u.get("valid_to_ms") is None:
            put(rid, t1)
        else:
            put(rid, u.get("valid_to_ms") if u.get("valid_to_ms") is not None else u.get("loaded_ms"))
    for t in inp.truth:
        put(str(t["rid"]), t.get("last_in_universe_ms"))
    for c in inp.coverage:
        put(str(c["relationship_id"]), c.get("end_ms") if c.get("end_ms") is not None else c.get("last_alive_ms"))
    return lambda rid: min(t1 - 1, last.get(rid, t1 - 1))


def _floor_note(inp: Inputs) -> str:
    deb = inp.evaluation.get("debounce_s")
    rechk = inp.evaluation.get("window_recheck_s")
    src = "recorded in the sessions' settings" if deb is not None else (
        "neither is recorded in observe.db: the code's defaults")
    note = (f"shortest visible duration: about {(deb if deb is not None else DEBOUNCE_S) * 1000:.0f} ms (debounce) "
            f"between two evaluations; open windows rechecked every "
            f"{rechk if rechk is not None else WINDOW_RECHECK_S:g} s ({src})")
    p50 = sorted(float(r["interval_p50_ms"]) for r in inp.eval_timing if r.get("interval_p50_ms") is not None)
    p95 = [float(r["interval_p95_ms"]) for r in inp.eval_timing if r.get("interval_p95_ms") is not None]
    if p50:  # obs_eval_timing: the interval between two evaluations of a relationship, per minute
        note += (f"; interval between evaluations of a relationship: median of the minutes' p50 "
                 f"{p50[len(p50) // 2]:.0f} ms, largest p95 {max(p95, default=p50[-1]):.0f} ms ({len(p50)} minutes)")
    return note


def _onset_uncertainty(episodes: Sequence[est.Episode], design: est.Design, t0: int, t1: int) -> dict[str, Any] | None:
    """How late after the last clear evaluation the opening was seen (``obs_windows.last_clear_ms``,
    when the recorder stores it): the onset lies in between."""
    gaps = [int(ep.first["opened_ms"]) - int(ep.first["last_clear_ms"]) for ep in episodes
            if ep.first.get("last_clear_ms") is not None and t0 <= ep.onset_ms < t1 and ep.onset_seen
            and design.pi_at(ep.rid, ep.onset_ms) is not None]
    if not gaps:
        return None
    q = est.weighted_quantiles(gaps, [1.0] * len(gaps), (0.5, 0.9))
    return {"n": len(gaps), "p50_ms": q[0], "p90_ms": q[1]}


def _closed_before(w: Mapping[str, Any], t1: int) -> bool:
    c = w.get("closed_ms")
    return c is not None and int(c) < t1


def _km_cells(rows: Sequence[tuple[tuple[str, ...], list[tuple[float, float, bool]], float, str, float]],
              idx: Sequence[int], groups: Mapping[str, int], *, valid_only: bool,
              min_clusters: int = 10) -> list[dict[str, Any]]:
    """Kaplan-Meier per cell (``valid_only``: episodes of verification-sample relationships judged
    valid, weighted 1 / (pi q_eff))."""
    by: dict[tuple[str, ...], list[Any]] = {}
    for dom, pieces, w, c, fv in rows:
        if valid_only and not fv:
            continue
        by.setdefault(est.cell_key(dom, idx), []).append((pieces, w * fv if valid_only else w, c))
    out = []
    for key, items in sorted(by.items()):
        entry, exit_, event, ww, gg = [], [], [], [], []
        cl = set()
        for pieces, w, c in items:
            cl.add(c)
            for e, x, ev in pieces:
                entry.append(e)
                exit_.append(x)
                event.append(ev)
                ww.append(w)
                gg.append(groups.get(c, 0))
        res = est.kaplan_meier(entry, exit_, event, ww, gg, SURVIVAL_AT_MS)
        if len(cl) < 3:
            for v in (*res["survival"].values(), *res["quantiles"].values()):
                v["ci95"] = None
        out.append({"cell": list(key), "episodes": len(items), "clusters": len(cl),
                    "unstable": len(cl) < min_clusters, **res})
    return out


def _distributions(rows: Sequence[tuple[tuple[str, ...], dict[str, float | None], float]],
                   idx: Sequence[int]) -> list[dict[str, Any]]:
    by: dict[tuple[str, ...], list[Any]] = {}
    for dom, p, w in rows:
        by.setdefault(est.cell_key(dom, idx), []).append((p, w))
    out = []
    for key, items in sorted(by.items()):
        cell: dict[str, Any] = {"cell": list(key), "episodes": len(items)}
        for k in ("onset", "size", "best", "tw"):
            vals = [(float(p[k]), w) for p, w in items if p[k] is not None]
            q = est.weighted_quantiles([v for v, _ in vals], [w for _, w in vals], (0.1, 0.5, 0.9))
            cell[k] = {"n": len(vals), "p10": q[0], "p50": q[1], "p90": q[2]}
        out.append(cell)
    return out


def _latest_verdicts(inp: Inputs, t1: int) -> dict[str, str]:
    latest: dict[str, tuple[int, str]] = {}
    for r in inp.requests:
        a = inp.answers.get(int(r["req_id"]))
        if a is None or a.get("verdict") not in VERDICTS:
            continue
        done = int(a.get("done_ms") or 0)
        if done >= t1:
            continue
        rid = str(r["rid"])
        if rid not in latest or done >= latest[rid][0]:
            latest[rid] = (done, str(a["verdict"]))
    return {rid: v for rid, (_d, v) in latest.items()}


def _json(text: Any) -> Any:
    if text is None or isinstance(text, dict | list):
        return text
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return None


def _closeness(inp: Inputs, design: est.Design, attrs: est.Attributes, cells: Sequence[tuple[str, tuple[int, ...]]],
               groups: Mapping[str, int], cl: Any, t0: int, t1: int, min_clusters: int) -> dict[str, Any]:
    """Section 7."""
    thresholds: set[str] = set()
    rows = []
    for r in inp.landscape:  # whole rows: an hour (a day) overlapping the period is in it
        h = int(r["hour_ms"])
        if not (h + HOUR_MS > t0 and h < t1):
            continue
        rid = str(r["relationship_id"])
        h = max(h, t0)
        pi = design.pi_at(rid, h)
        if pi is None:
            continue
        below = _json(r.get("below")) or {}
        thresholds.update(below)
        rows.append((rid, h, 1.0 / pi, float(r.get("usable_ms") or 0), below, est._f(r.get("gap_min"))))
    for r in inp.landscape_daily:
        d = int(r["day_ms"])
        if not (d + DAY_MS > t0 and d < t1):
            continue
        rid = str(r["relationship_id"])
        d = max(d, t0)
        pi = design.pi_at(rid, d)
        if pi is None:
            continue
        rows.append((rid, d, 1.0 / pi, float(r.get("usable_ms") or 0), {}, est._f(r.get("gap_min"))))
    ths = sorted(thresholds, key=float)
    out: dict[str, Any] = {"thresholds": ths, "rows": len(rows), "tables": {}}
    if not rows:
        return out
    den = est.Contribs()
    nums = {c: est.Contribs() for c in ths}
    doms = []
    for rid, t, w, usable, below, _g in rows:
        dom = attrs.at(rid, t)
        doms.append(dom)
        den.add(dom, cl(rid), rid, w * usable / DAY_MS)
        for c in ths:
            ms = (below.get(c) or [0, 0])[0]
            nums[c].add(dom, cl(rid), rid, w * float(ms) / DAY_MS)
    for name, idx in cells:
        part: dict[str, Any] = {"share_below": {c: est.ratio_table(nums[c], den, idx, groups, min_clusters=min_clusters, share=True)
                                                for c in ths}}
        mins: dict[tuple[tuple[str, ...], str], list[Any]] = {}
        for (rid, t, w, _u, _b, g), dom in zip(rows, doms, strict=True):
            if g is None:
                continue
            key = (est.cell_key(dom, idx), rid)
            cur = mins.get(key)
            if cur is None:
                mins[key] = [g, w, t, dom]
            else:
                if g < cur[0]:
                    cur[0] = g
                if t >= cur[2]:
                    cur[1], cur[2] = w, t
        dist: dict[tuple[str, ...], list[tuple[float, float]]] = {}
        share_num = {c: est.Contribs() for c in ths}
        share_den = est.Contribs()
        for (ck, rid), (g, w, _t, dom) in mins.items():
            dist.setdefault(ck, []).append((g, w))
            share_den.add(dom, cl(rid), rid, w)
            for c in ths:
                share_num[c].add(dom, cl(rid), rid, w if g < float(c) else 0.0)
        part["min_gap"] = [{"cell": list(k), "relationships": len(v),
                            **dict(zip(("p10", "p50", "p90"),
                                       est.weighted_quantiles([a for a, _ in v], [b for _, b in v], (0.1, 0.5, 0.9)),
                                       strict=True))} for k, v in sorted(dist.items())]
        part["share_of_relationships_min_below"] = {
            c: est.ratio_table(share_num[c], share_den, idx, groups, min_clusters=min_clusters, share=True) for c in ths}
        out["tables"][name] = part
    return out


def _validity(inp: Inputs, design: est.Design, clusters: Mapping[str, str], t1: int, unit_time: Any
              ) -> dict[str, Any]:
    """Section 8.1. One request per relationship (its latest sample request: the current
    definition; older ones are superseded); errored answers are dropped; per group, the requests
    made after the CUTOFF - the last time the verifier picked a request of the group - are left out
    (they had no chance to be answered yet); q_eff is computed on the rest. Membership and pi are
    read at the relationship's unit time (min(T1, last time in the universe))."""
    q_now: dict[str, float] = {}
    for r in sorted(inp.sample_rates, key=lambda r: (int(r.get("set_ms") or 0), int(r.get("id") or 0))):
        if int(r.get("set_ms") or 0) < t1:
            q_now[str(r["grp"])] = float(r["q"])
    latest: dict[str, dict[str, Any]] = {}
    n_sample = 0
    for r in inp.requests:
        if r.get("trigger") != SAMPLE or r.get("u") is None or int(r.get("requested_ms") or 0) >= t1:
            continue
        n_sample += 1
        rid = str(r["rid"])
        cur = latest.get(rid)
        if cur is None or (int(r.get("requested_ms") or 0), int(r["req_id"])) > (int(cur.get("requested_ms") or 0),
                                                                              int(cur["req_id"])):
            latest[rid] = r
    by_group: dict[str, list[dict[str, Any]]] = {}
    for r in latest.values():
        grp = str(r.get("sample_group") or _group_of_stratum(r.get("stratum"), r.get("provenance")))
        by_group.setdefault(grp, []).append(r)
    all_clusters = {clusters.get(str(r["rid"]), str(r["rid"])) for r in latest.values()}
    jk = est.jackknife_groups(all_clusters)
    sample: dict[str, tuple[str, float]] = {}
    groups_out: dict[str, Any] = {}
    pooled: list[tuple[float, float, str]] = []
    answered_total = 0
    for grp, rs in sorted(by_group.items()):
        q = q_now.get(grp)
        if q is None:
            q = max((float(r["q"]) for r in rs if r.get("q") is not None), default=1.0)
        status: list[tuple[dict[str, Any], str | None]] = []
        errored = 0
        picks: list[int] = []
        for r in rs:
            a = inp.answers.get(int(r["req_id"]))
            done = int(a.get("done_ms") or 0) if a is not None else None
            if a is not None and done is not None and done < t1 and a.get("verdict") in VERDICTS:
                status.append((r, str(a["verdict"])))
                picks.append(int(a.get("picked_ms") or done))
            elif a is not None and done is not None and done < t1 and a.get("verdict") is None:
                errored += 1  # an error is not an answer: dropped
            else:
                status.append((r, None))
        cutoff = max(picks) if picks else None
        late = sum(1 for r, _v in status if cutoff is None or int(r.get("requested_ms") or 0) > cutoff)
        pre = [(r, v) for r, v in status if cutoff is not None and int(r.get("requested_ms") or 0) <= cutoff]
        q_eff, kept, left_out = est.effective_q([float(r["u"]) for r, _v in pre], [v is not None for _r, v in pre], q)
        vals: dict[str, list[float]] = {k: [] for k in VERDICTS}
        ws, gs = [], []
        not_member = 0
        for r, v in pre:
            if v is None or float(r["u"]) >= q_eff:
                continue
            rid = str(r["rid"])
            if rid in design.stratum:
                pi = design.pi_at(rid, unit_time(rid))
                if pi is None:
                    not_member += 1  # never a panel member while it was in the universe
                    continue
            else:
                pi = est._f(r.get("pi")) or 1.0
            w = 1.0 / (pi * q_eff) if q_eff > 0 else 0.0
            ws.append(w)
            gs.append(jk.get(clusters.get(rid, rid), 0))
            for k in VERDICTS:
                vals[k].append(1.0 if v == k else 0.0)
            sample[rid] = (v, 1.0 / q_eff if q_eff > 0 else 0.0)
            if not grp.startswith("import:"):
                pooled.append((1.0 if v == "valid" else 0.0, w, clusters.get(rid, rid)))
        answered_total += len(ws)
        res = est.share_with_interval(vals["valid"], ws, gs)
        groups_out[grp] = {"q": q, "q_eff": q_eff, "cutoff_ms": cutoff, "cutoff": utc_text(cutoff),
                           "relationships": len(rs), "answered": len(ws), "errored": errored,
                           "requested_after_cutoff": late,
                           "unanswered": sum(1 for _r, v in pre if v is None),
                           "left_out_out_of_order": left_out, "not_member": not_member,
                           "valid": res, "seed": grp.startswith("import:"),
                           **{f"share_{k}": (est.share_with_interval(vals[k], ws, gs, min_n=10**9)["share"])
                              for k in ("invalid", "uncertain")}}
    pooled_res = est.share_with_interval([p[0] for p in pooled], [p[1] for p in pooled],
                                         [jk.get(p[2], 0) for p in pooled])
    return {"groups": groups_out, "pooled_without_seed": pooled_res, "sample": sample,
            "superseded": n_sample - len(latest), "answered_total": answered_total}


def _group_of_stratum(stratum: Any, provenance: Any) -> str:
    parts = str(stratum or "").split("|")
    return parts[1] if len(parts) == 3 and parts[1] else str(provenance or "unknown")


def _truth(inp: Inputs, design: est.Design, attrs: est.Attributes, groups: Mapping[str, int], cl: Any,
           verdict_of: Mapping[str, str], sample: Mapping[str, tuple[str, float]], unit_time: Any, t1: int,
           min_clusters: int = 10) -> dict[str, Any]:
    """Sections 8.3 and 8.4 (``sample``: rid -> (verdict, 1 / q_eff) of the verification sample).
    A relationship counts if it was a panel member at its unit time, and ``held`` (every market
    resolved) caps that time at the outcome. Time origin: ``first_coverage_ms`` when the recorder
    stores it, else ``first_seen_ms``."""
    rows: dict[str, list[Any]] = {}
    matrix: dict[str, dict[str, dict[str, float]]] = {}
    sample_matrix: dict[str, dict[str, float]] = {}
    origin_col = "first_coverage_ms" if any(r.get("first_coverage_ms") is not None for r in inp.truth) else "first_seen_ms"
    for r in inp.truth:
        rid = str(r["rid"])
        if r.get(origin_col) is None or int(r[origin_col]) >= t1:
            continue
        state = str(r.get("state"))
        tu = unit_time(rid)
        if state in ("held", "ambiguous") and r.get("learned_ms") is not None:
            tu = min(tu, int(r["learned_ms"]))
        pi = design.pi_at(rid, tu)
        if pi is None:
            continue
        w = 1.0 / pi
        first = int(r[origin_col])
        cause, t = None, t1
        if state == "violated" and r.get("first_violation_ms") is not None and int(r["first_violation_ms"]) < t1:
            cause, t = "violated", int(r["first_violation_ms"])
        elif state == "held" and r.get("learned_ms") is not None and int(r["learned_ms"]) < t1:
            cause, t = "held", int(r["learned_ms"])
        elif (state == "ambiguous" and r.get("learned_ms") is not None and int(r["learned_ms"]) < t1
              and r.get("total_members") is not None and int(r.get("resolved_members") or 0) >= int(r["total_members"])):
            cause, t = "ambiguous", int(r["learned_ms"])
        prov = attrs.at(rid, tu)[est.DOMAINS.index("provenance")]
        for key in ("all", prov):
            rows.setdefault(key, []).append((max(0.0, (t - first) / DAY_MS), cause, w, groups.get(cl(rid), 0), cl(rid)))
        cls = verdict_of.get(rid, "not judged")
        cell = matrix.setdefault(cls, {}).setdefault(state, {"weighted": 0.0, "count": 0})
        cell["weighted"] += w
        cell["count"] += 1
        if rid in sample:
            v, f = sample[rid]
            sample_matrix.setdefault(v, {}).setdefault(state, 0.0)
            sample_matrix[v][state] += w * f
    cif = {}
    for key, rs in sorted(rows.items()):
        res = est.cumulative_incidence([x[0] for x in rs], [x[1] for x in rs], [x[2] for x in rs],
                                       [x[3] for x in rs], TRUTH_CAUSES, CIF_AT_DAYS)
        res["clusters"] = len({x[4] for x in rs})
        res["unstable"] = res["clusters"] < min_clusters
        cif[key] = res
    return {"cif_by_provenance": cif, "verdict_x_truth": matrix, "verdict_x_truth_sample": sample_matrix,
            "time_origin": f"{origin_col}; outcome times are when this process learned them"}


# ------------------------------------------------------------------------------- loader


def _connect_ro(path: str | Path) -> sqlite3.Connection:
    p = Path(path).expanduser()
    if not p.is_file():
        raise StudyError(f"no database at {p}")
    conn = sqlite3.connect(p.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 5000")
    conn.execute("PRAGMA query_only = 1")
    return conn


def load_inputs(observe_db: str | Path, catalog: str | Path | None = None, *, until_ms: int | None = None) -> Inputs:
    """Read observe.db (one read transaction) and the catalog (relationship members, market
    events, event tags, ``verification_results`` of this observe.db) read-only. A table the file
    does not have reads as empty (said in ``notes``)."""
    conn = open_readonly(observe_db)
    inp = Inputs()
    try:
        conn.execute("BEGIN")
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if "obs_sessions" not in tables:
            raise StudyError(f"{observe_db} is not an observation database (no obs_sessions table)")

        def rows(table: str, sql: str, params: Iterable[Any] = ()) -> list[dict[str, Any]]:
            if table not in tables:
                inp.notes.append(f"{table}: not in this file")
                return []
            return [dict(r) for r in conn.execute(sql, tuple(params))]

        def cols(table: str) -> set[str]:
            return {r[1] for r in conn.execute(f"PRAGMA table_info({table})")} if table in tables else set()

        inp.sessions = rows("obs_sessions", "SELECT id, started_ms, ended_ms, end_reason, settings FROM obs_sessions")
        _session_settings(inp)
        inp.panel = rows("obs_panel", "SELECT * FROM obs_panel")
        inp.current_rates = {str(r["stratum"]): float(r["pi"])
                             for r in rows("obs_panel_rates", "SELECT stratum, pi FROM obs_panel_rates")}
        if "obs_panel_rate_history" in tables:
            hist = [dict(r) for r in conn.execute("SELECT * FROM obs_panel_rate_history ORDER BY set_ms, id")]
            inp.rate_history = hist
            inp.seed_changes = sum(1 for h in hist if h.get("change") == "seed" and h.get("prev_seed") is not None)
            inp.has_rate_history = bool(hist) or not inp.current_rates
        else:
            inp.has_rate_history = False
        inp.coverage = rows("obs_coverage", "SELECT relationship_id, start_ms, end_ms, last_alive_ms, blip_ms, end_reason "
                                            "FROM obs_coverage")
        if "obs_detail_days" in tables:
            from apab.observe.detail import intervals_gone  # noqa: PLC0415

            inp.rolled_off = intervals_gone(conn)
        wcols = cols("obs_windows")
        wanted = ("id", "relationship_id", "opened_ms", "last_seen_ms", "closed_ms", "close_reason", "observations",
                  "open_profit", "open_payout", "peak_profit", "tw_profit", "profit_usd_s", "observed_ms",
                  "suspended_ms", "p_100ms", "p_1s", "p_10s", "delays", "left_censored", "tracking_since_ms",
                  "basket_sig", "end_outcome", "last_clear_ms", "end_unseen", "end_bound_ms")
        sel = ", ".join(c if c in wcols else f"NULL AS {c}" for c in wanted)
        inp.windows = rows("obs_windows", f"SELECT {sel} FROM obs_windows")
        if "left_censored" not in wcols and inp.windows:
            inp.notes.append("obs_windows.left_censored missing (file before schema 7): no onset is known to be observed")
        if "obs_window_suspensions" in tables:  # each suspension and its outcome (schema 9)
            last_outcome: dict[int, tuple[int, str | None]] = {}  # the window's latest suspension
            for wid, start, outcome in conn.execute("SELECT window_id, start_ms, outcome FROM obs_window_suspensions"):
                if int(wid) not in last_outcome or int(start) >= last_outcome[int(wid)][0]:
                    # "open" (still suspended) or unknown: None, the inference of section 4 decides
                    last_outcome[int(wid)] = (int(start), SUSPENSION_OUTCOMES.get(str(outcome)))
            for w in inp.windows:
                lo = last_outcome.get(int(w["id"]))
                if lo is not None and lo[1] is not None and w.get("end_outcome") is None:
                    w["end_outcome"] = lo[1]
        if "obs_ladders" in tables:
            for wid, _ts, text in conn.execute("SELECT window_id, ts_ms, ladder FROM obs_ladders ORDER BY window_id, ts_ms"):
                _ladder_into(inp.ladders, int(wid), text)
        ucols = cols("obs_universe")
        uwanted = ("relationship_id", "kind", "provenance", "event_id", "event_liquidity", "event_volume", "loaded_ms",
                   "valid_from_ms", "valid_to_ms")
        usel = ", ".join(c if c in ucols else f"NULL AS {c}" for c in uwanted)
        inp.universe = rows("obs_universe", f"SELECT {usel} FROM obs_universe")
        inp.daily = rows("obs_rel_daily", "SELECT relationship_id, day_ms, event_liquidity_min, event_volume_min, tags, "
                                          "markets FROM obs_rel_daily")
        for d in inp.daily:  # per-market liquidity / volume when the catalog has them (None today)
            ms = _json(d.pop("markets", None))
            if isinstance(ms, list):
                for col, key in (("market_liquidity_min", "liquidity"), ("market_volume_min", "volume")):
                    vals = [float(m[key]) for m in ms if isinstance(m, dict) and isinstance(m.get(key), int | float)]
                    d[col] = min(vals) if vals and len(vals) == len(ms) else None
        lcols = cols("obs_landscape")
        lsel = ", ".join(c if c in lcols else f"NULL AS {c}"
                         for c in ("relationship_id", "hour_ms", "usable_ms", "below", "gap_min"))
        inp.landscape = rows("obs_landscape", f"SELECT {lsel} FROM obs_landscape")
        inp.landscape_daily = rows("obs_landscape_daily", "SELECT relationship_id, day_ms, usable_ms, gap_min "
                                                          "FROM obs_landscape_daily")
        rcols = cols("obs_verify_requests")
        rsel = ", ".join(c if c in rcols else f"NULL AS {c}" for c in
                         ("req_id", "rid", "panel_key", "trigger", "requested_ms", "stratum", "pi", "u", "q",
                          "sample_group", "provenance"))
        inp.requests = rows("obs_verify_requests", f"SELECT {rsel} FROM obs_verify_requests")
        inp.sample_rates = rows("obs_verify_sample_rates", "SELECT * FROM obs_verify_sample_rates")
        tcols = cols("obs_rel_truth")
        tsel = ", ".join(c if c in tcols else f"NULL AS {c}" for c in
                         ("rid", "members", "state", "first_violation_ms", "learned_ms", "first_seen_ms",
                          "resolved_members", "total_members", "last_in_universe_ms"))
        # the time origin of section 8: the recorder's first_covered_ms (schema 9)
        tsel += (", first_covered_ms AS first_coverage_ms" if "first_covered_ms" in tcols
                 else ", NULL AS first_coverage_ms")
        inp.truth = rows("obs_rel_truth", f"SELECT {tsel} FROM obs_rel_truth")
        if "obs_eval_timing" in tables:
            inp.eval_timing = [dict(r) for r in conn.execute(
                "SELECT minute_ms, interval_p50_ms, interval_p95_ms FROM obs_eval_timing")]
        uid_row = conn.execute("SELECT value FROM obs_meta WHERE key = ?", (UID_KEY,)).fetchone() \
            if "obs_meta" in tables else None
        uid = uid_row[0] if uid_row else None
        conn.execute("COMMIT")
    except sqlite3.DatabaseError as exc:
        raise StudyError(f"cannot read {observe_db}: {exc}") from exc
    finally:
        conn.close()
    for t in inp.truth:  # members known to the truth tracker (every relationship ever in the universe)
        members = _json(t.get("members"))
        if isinstance(members, dict) and members:
            inp.markets[str(t["rid"])] = {str(c) for c in members.values()}
    for p in inp.panel:  # fall back to the panel key's condition ids
        rid, key = str(p["relationship_id"]), str(p.get("panel_key") or "")
        if rid not in inp.markets and ":" in key and not key.startswith("event:"):
            inp.markets[rid] = {c for c in key.split(":", 1)[1].split(",") if c}
    _read_catalog(inp, catalog, uid)
    return inp


def _session_settings(inp: Inputs) -> None:
    """``observe.window_resume_s`` of the sessions (the largest) and, when a later package records
    them, the evaluation settings (``evaluation.debounce_s``, ``evaluation.window_recheck_s``)."""
    resume, ev = [], {}
    for srow in inp.sessions:
        st = _json(srow.pop("settings", None))
        if not isinstance(st, dict):
            continue
        r = (st.get("observe") or {}).get("window_resume_s")
        if isinstance(r, int | float):
            resume.append(float(r))
        e = st.get("evaluation")
        if isinstance(e, dict):
            ev.update({k: v for k, v in e.items() if isinstance(v, int | float)})
    if resume:
        inp.window_resume_ms = int(max(resume) * 1000)
    inp.evaluation.update(ev)


def _ladder_into(out: dict[int, dict[str, Any]], wid: int, text: Any) -> None:
    data = _json(text)
    best_profit, best_payout = None, None
    for e in data if isinstance(data, list) else []:
        if not isinstance(e, dict):
            continue
        profit = est._f(e.get("profit"))
        if profit is None and est._f(e.get("payout")) is not None and est._f(e.get("cost")) is not None:
            profit = float(e["payout"]) - float(e["cost"])
        if profit is not None and (best_profit is None or profit > best_profit):
            best_profit, best_payout = profit, est._f(e.get("payout"))
    st = out.get(wid)
    if st is None:
        out[wid] = {"open_profit": best_profit, "open_payout": best_payout, "best": best_profit}
    elif best_profit is not None and (st["best"] is None or best_profit > st["best"]):
        st["best"] = best_profit


def _read_catalog(inp: Inputs, catalog: str | Path | None, uid: str | None) -> None:
    if not catalog or str(catalog) == ":memory:" or not Path(catalog).expanduser().is_file():
        inp.notes.append("no catalog: clusters from obs_rel_truth members only, no market events, no verdicts")
        return
    try:
        conn = _connect_ro(catalog)
    except (StudyError, sqlite3.Error) as exc:
        inp.notes.append(f"catalog unreadable ({exc}): no verdicts, clusters from observe.db only")
        return
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        rids = sorted({str(p["relationship_id"]) for p in inp.panel} | set(inp.markets)
                      | {str(w["relationship_id"]) for w in inp.windows})
        if "relationship_markets" in tables:
            for i in range(0, len(rids), 500):
                chunk = rids[i:i + 500]
                q = f"SELECT relationship_id, condition_id FROM relationship_markets WHERE relationship_id IN " \
                    f"({','.join('?' * len(chunk))})"
                for rid, cid in conn.execute(q, chunk):
                    inp.markets.setdefault(str(rid), set()).add(str(cid))
        cids = sorted({c for ms in inp.markets.values() for c in ms})
        events: set[str] = set()
        if "markets" in tables:
            for i in range(0, len(cids), 500):
                chunk = cids[i:i + 500]
                q = f"SELECT condition_id, event_id FROM markets WHERE condition_id IN ({','.join('?' * len(chunk))})"
                for cid, eid in conn.execute(q, chunk):
                    if eid:
                        inp.market_events[str(cid)] = str(eid)
                        events.add(str(eid))
        events |= {str(u["event_id"]) for u in inp.universe if u.get("event_id")}
        if "events" in tables:
            ev = sorted(events)
            for i in range(0, len(ev), 500):
                chunk = ev[i:i + 500]
                q = f"SELECT event_id, tags FROM events WHERE event_id IN ({','.join('?' * len(chunk))})"
                for eid, tags in conn.execute(q, chunk):
                    t = _json(tags)
                    inp.event_tags[str(eid)] = str(t[0]) if isinstance(t, list) and t else "none"
        if "verification_results" in tables and uid is not None:
            for r in conn.execute("SELECT * FROM verification_results WHERE obs_uid = ?", (uid,)):
                inp.answers[int(r["req_id"])] = dict(r)
        elif inp.requests:
            inp.notes.append("no verification_results for this observe.db in the catalog: every request unanswered")
    except sqlite3.Error as exc:
        inp.notes.append(f"catalog partly unreadable ({exc})")
    finally:
        conn.close()


def estimates(observe_db: str | Path, catalog: str | Path | None = None, *, since_ms: int | None = None,
              until_ms: int | None = None, by: Sequence[str] | None = None, min_clusters: int = 10) -> dict[str, Any]:
    """:func:`load_inputs` then :func:`build_estimates`."""
    inp = load_inputs(observe_db, catalog)
    rep = build_estimates(inp, since_ms=since_ms, until_ms=until_ms, by=by, min_clusters=min_clusters)
    rep["db"] = str(observe_db)
    rep["catalog"] = str(catalog) if catalog else None
    return rep


# ------------------------------------------------------------------------------- text


def _num(x: Any, fmt: str = "{:.4g}") -> str:
    return "-" if x is None or (isinstance(x, float) and not math.isfinite(x)) else fmt.format(x)


def _ci(c: Mapping[str, Any], fmt: str = "{:.4g}") -> str:
    ci = c.get("ci95")
    if not ci and c.get("events") == 0:
        return "no events"
    if not ci:
        return "no interval" if c.get("clusters", 0) < 3 else "-"
    return f"[{_num(ci[0], fmt)}, {_num(ci[1], fmt)}]"


def _flag(c: Mapping[str, Any]) -> str:
    return " unstable" if c.get("unstable") else ""


def _ratio_lines(title: str, cells: Sequence[Mapping[str, Any]], fmt: str = "{:.4g}", *,
                 unit: str = "rel-days", empty: str | None = None) -> list[str]:
    """One line per cell: estimate, interval, the denominator (exposure), the events, clusters,
    relationships, the share of the numerator carried by its 5 largest clusters, and the flags."""
    lines = [f"  {title}"]
    if empty:
        return lines + [f"    {empty}"]
    if not cells:
        return lines + ["    (no data)"]
    if all(c.get("events") == 0 for c in cells):
        return lines + [f"    no events in any of {len(cells)} cell(s): 0, no interval"]
    for c in cells:
        name = "x".join(c["cell"]) or "all"
        top = c.get("top5_share")
        lines.append(f"    {name:<28} {_num(c['estimate'], fmt):>10}  {_ci(c, fmt):<26} "
                     f"{unit} {_num(c['denominator'], '{:.3g}')}, events {c.get('events', 0)}, clusters "
                     f"{c['clusters']}, relationships {c['relationships']}"
                     f"{'' if top is None else f', top-5 clusters {top:.0%}'}{_flag(c)}")
    return lines


def _tail_ci(v: Mapping[str, Any], clusters: int, events: int | None = None) -> str:
    ci = v.get("ci95")
    if ci:
        return f"[{_num(ci[0], '{:.3f}')}, {_num(ci[1], '{:.3f}')}]"
    if events == 0:
        return "no events"
    if clusters < 3:
        return "no interval"
    return "no interval (tail)"


def _ms(x: Any) -> str:
    if x is None:
        return "-"
    x = float(x)
    if x < 1000:
        return f"{x:.0f}ms"
    if x < 60_000:
        return f"{x / 1000:.1f}s"
    if x < 3_600_000:
        return f"{x / 60_000:.1f}m"
    return f"{x / 3_600_000:.1f}h"


def _header(rep: Mapping[str, Any]) -> list[str]:
    p = rep["period"]
    e = rep.get("exposure", {})
    ep = rep.get("episodes", {})
    lines = [f"period {p['since']} - {p['until']} UTC (until exclusive)"]
    if e:
        lines.append(f"exposure {e['relationship_days']:.3f} relationship-days of {e['members']} panel members in "
                     f"{e['clusters']} clusters (market+event; {e['clusters_by_market_only']} by market only); "
                     f"estimated population exposure {e['weighted_relationship_days']:.1f} relationship-days")
        lost = e.get("lost_by_end_reason") or {}
        shed = lost.get("shed", {"ends": 0, "days_to_next": 0.0})
        lines.append(f"time lost to shedding: {shed['ends']} interval ends, {shed['days_to_next']:.3f} weighted "
                     "relationship-days to the next coverage (the controller never sheds a panel member)")
        if lost:
            lines.append("coverage ends by reason (weighted days to the next start): " + ", ".join(
                f"{k} {v['ends']} ({v['days_to_next']:.3f})" for k, v in sorted(lost.items())))
    if ep:
        x = ep["excluded"]
        lines.append(f"episodes with an observed onset: {ep['observed_onsets']}; excluded: " + ", ".join(
            f"{k.replace('_', ' ')} {v}" for k, v in x.items()))
        lines.append(f"outside the panel (descriptive only, never in an estimate): {ep['descriptive_outside_panel']['episodes']} "
                     f"episodes, {ep['descriptive_outside_panel']['windows']} windows")
    return lines


def rolled_off_lines(rep: Mapping[str, Any]) -> list[str]:
    """(W5) Said first: the coverage intervals (and the superseded universe rows) of the days the
    roll-off moved to files are not in this database, and what that does to the period asked for."""
    gone = rep.get("rolled_off") or {}
    days = sorted({*(gone.get("coverage_days") or ()), *(gone.get("universe_days") or ())})
    if not days:
        return []
    what = " and ".join(w for w, k in (("the coverage intervals that ended", "coverage_days"),
                                       ("the universe rows superseded", "universe_days")) if gone.get(k))
    head = (f"COVERAGE ROLLED OFF: {what} on {len(days)} UTC day(s) ({days[0]} .. {days[-1]}) "
            f"are in {gone.get('files')} detail file(s) on the other machine, not in this database")
    if gone.get("affects_period"):
        return [head + f". This period begins before {gone.get('until')} UTC: its exposure, rates, durations, "
                "domains and coverage ends LEAVE THOSE ROWS OUT (INCOMPLETE). Complete figures: a period from "
                f"--since {gone.get('until')} on, or the whole run on a copy with the files imported "
                "(`apab observe detail import --from <share> --into <copy>`)."]
    return [head + f"; this period begins at or after {gone.get('until')} UTC: every row it needs is here."]


def format_estimates(rep: Mapping[str, Any]) -> str:
    """Plain text of :func:`build_estimates`."""
    lines = ["observation test estimates" + (f" ({rep['db']})" if rep.get("db") else "")]
    lines += rolled_off_lines(rep)
    lines += _header(rep)
    for n in rep.get("notes", []):
        lines.append(f"note: {n}")
    for n in rep.get("design", {}).get("notes", []):
        lines.append(f"design: {n}")
    if rep.get("empty"):
        lines.append(rep["empty"])
        return "\n".join(lines)
    ep = rep["episodes"]
    lines.append(f"closes of the counted episodes: {ep['closes']}; floor: {ep['floor']}")
    share = ep.get("suspended_share_of_window_time")
    lines.append(f"suspended share of window time: {_num(share, '{:.2%}')} (suspensions up to "
                 f"{ep['resume_ms'] / 1000:g} s; an end inside one counts as an end at the last sighting)")
    if ep.get("onset_uncertainty_ms"):
        u = ep["onset_uncertainty_ms"]
        lines.append(f"onset seen after the last clear evaluation by p50 {_ms(u['p50_ms'])}, p90 {_ms(u['p90_ms'])}")
    lines.append(f"floor: {ep['floor_note']}")
    lines.append("intervals: 95%, delete-a-group jackknife over clusters; 'unstable' under "
                 f"{rep['min_clusters']} clusters, no interval under 3")
    for name, t in rep["tables"].items():
        lines += ["", f"== by {name}"]
        lines += _ratio_lines("onset rate (opportunities per relationship-day)", t["onset_rate_per_day"])
        nj = None if rep.get("judged") else "nothing judged yet (no answered verification-sample request)"
        lines += _ratio_lines("  of which on relationships judged valid (verification sample, 1/(pi q_eff))",
                              t["onset_rate_valid_per_day"], empty=nj)
        lines += _ratio_lines("share of exposure time in an opportunity", t["time_share"])
        lines += _ratio_lines("  on relationships judged valid (verification sample)", t["time_share_valid"], empty=nj)
        for k, title in (("onset", "at onset"), ("best", "at the best moment"), ("tw", "time-averaged"),
                         ("dedup", "at onset, de-duplicated (overlaps counted once)"),
                         ("onset_valid", "at onset, judged valid")):
            lines += _ratio_lines(f"profit {title}, USDC per relationship-day (not additive)", t[f"profit_{k}_per_day"],
                                  empty=nj if k == "onset_valid" else None)
        for _d, col in est.DELAYS:
            lines += _ratio_lines(f"profit after {col[2:]}, mean per episode (USDC; left out: {rep['delay_unknown'][col]} "
                                  "episodes without a value - closed for another reason before then, or not recorded)", t[f"profit_{col}_per_episode"],
                                  unit="episodes")
        for key, title in (("duration", "duration from observed onset (Kaplan-Meier)"),
                           ("duration_valid", "duration, judged valid")):
            lines.append(f"  {title}")
            if key == "duration_valid" and nj:
                lines.append(f"    {nj}")
                continue
            if not t[key]:
                lines.append("    (no episode with an observed onset)")
            for c in t[key]:
                q = c["quantiles"]
                s = c["survival"]
                cname = "x".join(c["cell"]) or "all"
                lines.append(f"    {cname:<28} episodes {c['episodes']}, events {c['events']}, clusters {c['clusters']}"
                             f"{' unstable' if c.get('unstable') else ''}; "
                             "quartiles " + ", ".join(
                                 f"{_ms(v['ms'])} [{_ms((v['ci95'] or [None, None])[0])}, "
                                 f"{_ms((v['ci95'] or [None, None])[1])}]" for v in q.values()))
                lines.append("      S(t) [followed after t: episodes/clusters; events up to t / after t]: " + ", ".join(
                    f"{_ms(float(k))} {_num(v['s'], '{:.3f}')} {_tail_ci(v, c['clusters'])}"
                    f" [{v.get('at_risk_after', '-')}/{v.get('clusters_after', '-')}; "
                    f"{v.get('events_up_to', '-')}/{v.get('events_after', '-')}]"
                    for k, v in s.items()))
        lines.append("  profit per episode, weighted p10 / p50 / p90 (USDC; size = payout in shares)")
        for c in t["profit_distribution"]:
            cname = "x".join(c["cell"]) or "all"
            lines.append(f"    {cname:<28} " + "; ".join(
                f"{k} {_num(c[k]['p10'])}/{_num(c[k]['p50'])}/{_num(c[k]['p90'])}" for k in ("onset", "size", "best", "tw")))
    bv = rep["by_verdict"]
    lines += ["", "== opportunities by verdict of the relationship (latest verdict of any request; DESCRIPTIVE: open and"
                  " near requests are made because an opportunity appeared and are served by profit when the cap binds)"]
    for part, title in (("episodes", "share of episodes"), ("time", "share of opportunity time"),
                        ("profit_onset", "share of profit at onset")):
        cells = bv.get(part) or {}
        lines.append(f"  {title}: " + (", ".join(f"{k} {_num(v['estimate'], '{:.1%}')} {_ci(v, '{:.1%}')}"
                                                  for k, v in cells.items()) or "(no data)"))
    lines += ["", f"== closeness (landscape: {rep['closeness']['rows']} member rows)"]
    for name, part in rep["closeness"].get("tables", {}).items():
        lines.append(f"  by {name}")
        for c, cells in part["share_below"].items():
            lines += _ratio_lines(f"share of known-gap time with the gap below {c}", cells, "{:.3%}")
        for c, cells in part["share_of_relationships_min_below"].items():
            lines += _ratio_lines(f"share of members whose smallest gap was below {c}", cells, "{:.1%}")
        for c in part["min_gap"]:
            cname = "x".join(c["cell"]) or "all"
            lines.append(f"    smallest gap {cname:<20} members {c['relationships']}: p10 {_num(c['p10'])}, "
                         f"p50 {_num(c['p50'])}, p90 {_num(c['p90'])}")
    v = rep["validity"]
    lines += ["", "== validity by provenance group (verification sample, weights 1/(pi q_eff); Wilson at n_eff)"]
    if not v["groups"]:
        lines.append("  (no sample request)")
    for g, r in v["groups"].items():
        val = r["valid"]
        ci = (f"[{val['ci95'][0]:.1%}, {val['ci95'][1]:.1%}] (n_eff {val['n_eff']:.1f}, clusters {val['clusters']})"
              if val["ci95"] else f"no interval ({val['n']} answered in {val['clusters']} clusters: needs 5 and 3)")
        lines.append(f"  {g:<16}{' (seed, never pooled)' if r['seed'] else ''} valid {_num(val['share'], '{:.1%}')} {ci}; "
                     f"invalid {_num(r['share_invalid'], '{:.1%}')}, uncertain {_num(r['share_uncertain'], '{:.1%}')}; "
                     f"relationships requested {r['relationships']}, answered and kept {r['answered']}, unanswered "
                     f"{r['unanswered']}, errored (dropped) {r['errored']}, requested after the cutoff "
                     f"{r['requested_after_cutoff']} (cutoff {r['cutoff']} = the verifier's last pick in the group), "
                     f"answered out of order {r['left_out_out_of_order']}, not a member while in the universe "
                     f"{r['not_member']}; q {r['q']:.4g}, q_eff {r['q_eff']:.4g}")
    lines.append(f"  superseded requests (an older definition of a relationship re-asked): {v['superseded']}")
    p = v["pooled_without_seed"]
    if p["n"]:
        ci = f"[{p['ci95'][0]:.1%}, {p['ci95'][1]:.1%}]" if p["ci95"] else "no interval"
        lines.append(f"  all groups but the seed: valid {_num(p['share'], '{:.1%}')} {ci} (answered {p['n']})")
    tr = rep["truth"]
    lines += ["", f"== ground truth: cumulative incidence by provenance ({tr['time_origin']})"]
    for key, res in tr["cif_by_provenance"].items():
        lines.append(f"  {key:<16} members {res['n']}, clusters {res['clusters']}"
                     f"{' unstable' if res.get('unstable') else ''}, outcomes {res['events']}")
        for cause, series in res["cif"].items():
            lines.append(f"    {cause:<10} " + ", ".join(
                f"{k} d {_num(s['cif'], '{:.1%}')} {_tail_ci(s, res['clusters'], res['events'][cause])}"
                f" [{s.get('at_risk_after', '-')}/{s.get('clusters_after', '-')}; {s.get('events_up_to', '-')}]"
                for k, s in series.items()))
    lines.append("  verdict x truth (members, weighted 1/pi; raw counts in brackets)")
    for cls, row in sorted(tr["verdict_x_truth"].items()):
        lines.append(f"    {cls:<12} " + ", ".join(f"{s} {c['weighted']:.1f} ({c['count']})" for s, c in sorted(row.items())))
    if tr["verdict_x_truth_sample"]:
        lines.append("  verdict x truth over the verification sample (weights 1/(pi q_eff))")
        for cls, row in sorted(tr["verdict_x_truth_sample"].items()):
            lines.append(f"    {cls:<12} " + ", ".join(f"{s} {w:.1f}" for s, w in sorted(row.items())))
    lines.append("")
    lines.append(rep["dedup_note"])
    return "\n".join(lines)
