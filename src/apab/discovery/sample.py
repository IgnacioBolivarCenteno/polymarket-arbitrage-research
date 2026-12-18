"""A stratified sample of candidate groups and its report: ``apab discover sample`` /
``apab discover llm --sample S`` / ``apab discover sample-report S``.

Before a long pass with an expensive proposer (the Opus pass of profile ``opus_all_x1`` on a fork,
``discovery/fork.py``) a few groups of each pair strength are analysed first, to measure on the
production machine what a group costs (calls, tokens, API-equivalent USD, seconds) and yields
(relationships no other finder has), and to extrapolate to the unseen groups of each stratum.

The sample is drawn from the UNSEEN groups ranked as a run ranks them (the profile's settings),
stratified by the screen's strength of the pair ("likely" / "possible"), with
``random.Random(seed)`` from the key-sorted list of each stratum: the same catalog and seed give
the same sample. It is stored in ``kv["discovery.sample.<name>"]``.
"""

from __future__ import annotations

import json
import math
import random
from collections import Counter
from datetime import datetime
from typing import Any

from apab.config import Settings
from apab.discovery.candidates import pair_strength, ranked_candidate_groups
from apab.storage.db import LLM_FINDER, Database, utc_now_iso

SAMPLE_KV = "discovery.sample."
STRATA = ("likely", "possible")
# What the report cannot know, said with every report.
UNKNOWN = (
    "subscription usage: claude_cli calls are not billed; the share of the 5-hour and weekly limits a group takes "
    "is not reported to the program - read the usage meter before and after the sample run",
    "api_cost_usd is the API-equivalent price of the tokens the backend reported (cache reads priced as input: an "
    "upper bound), not what the subscription charges",
    "failed calls are not linked to a group (their tokens are unknown and recorded at no cost); 'calls' counts the "
    "proposer runs asked",
    "seconds are a group's wall time from its first call to its last reply, with up to max_parallel_calls groups "
    "at once; the pass's hours assume that parallelism and no stop",
    "the extrapolation multiplies by the groups unseen NOW; pairs the screen flags later add to it "
    "(about 160-180 likely and 45-75 possible pairs a day on the run's catalog)",
)


class SampleError(ValueError):
    """A sample could not be drawn / read."""


def sample_key(name: str) -> str:
    return SAMPLE_KV + name


def load_sample(db: Database, name: str) -> dict[str, Any]:
    raw = db.get_kv(sample_key(name))
    if raw is None:
        raise SampleError(f"no sample named {name!r} in this catalog (`apab discover sample --name {name} ...`)")
    return json.loads(raw)


def _unseen_by_stratum(db: Database, settings: Settings) -> dict[str, list[str]]:
    """Stratum -> keys of the unseen screened-pair groups, sorted."""
    out: dict[str, list[str]] = {s: [] for s in STRATA}
    for g in ranked_candidate_groups(db, settings):
        stratum = pair_strength(g)
        if stratum is not None and not db.was_seen(g.key):
            out[stratum].append(g.key)
    return {s: sorted(keys) for s, keys in out.items()}


def draw_sample(db: Database, settings: Settings, *, name: str, likely: int, possible: int, seed: int,
                replace: bool = False) -> dict[str, Any]:
    """Draw and store the sample ``name`` (module docstring): ``likely`` / ``possible`` groups of
    each stratum (all of them when fewer are unseen). Refuses a name already used unless
    ``replace``. Returns the stored record plus the unseen counts."""
    if not name or any(c.isspace() for c in name):
        raise SampleError("the sample name must be a non-empty word")
    if likely < 0 or possible < 0:
        raise SampleError("--likely and --possible must be >= 0")
    if not replace and db.get_kv(sample_key(name)) is not None:
        raise SampleError(f"a sample named {name!r} exists already (--replace draws it again)")
    unseen = _unseen_by_stratum(db, settings)
    rng = random.Random(seed)
    strata: dict[str, str] = {}
    for stratum, wanted in (("likely", likely), ("possible", possible)):
        keys = unseen[stratum]
        for key in rng.sample(keys, min(wanted, len(keys))):
            strata[key] = stratum
    record = {"seed": seed, "strata": dict(sorted(strata.items())), "created_at": utc_now_iso(),
              "requested": {"likely": likely, "possible": possible}, "profile": settings.discovery.profile,
              "model": settings.discovery.bulk_proposer_model,
              "unseen_at_draw": {s: len(k) for s, k in unseen.items()}}
    db.set_kv(sample_key(name), json.dumps(record, sort_keys=True))
    return record


def _seconds(start: str | None, end: str | None) -> float | None:
    if not start or not end:
        return None
    try:
        return (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()
    except ValueError:
        return None


def p90(values: list[float]) -> float | None:
    """The 90th percentile, nearest rank (None for no values)."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(0.9 * len(ordered)) - 1)]


def _mean(values: list[float]) -> float | None:
    return sum(values) / len(values) if values else None


def _group_figures(db: Database, key: str, model: str) -> dict[str, Any] | None:
    """The figures of one sampled group from the proposer events of ``model`` (None: not asked)."""
    events = [dict(r) for r in db._query(
        "SELECT id, runs_asked, runs_ok, call_ids, started_at, finished_at FROM proposer_events "
        "WHERE group_key = ? AND model = ? ORDER BY id", (key, model))]
    if not events:
        return None
    ids = [int(e["id"]) for e in events]
    call_ids = [int(c) for e in events for c in json.loads(e["call_ids"] or "[]") if c is not None]
    tokens_in = tokens_out = 0
    usd = 0.0
    if call_ids:
        marks = ",".join("?" * len(call_ids))
        for r in db._query(f"SELECT input_tokens, output_tokens, api_cost_usd FROM llm_calls WHERE id IN ({marks})",
                           call_ids):
            tokens_in += int(r["input_tokens"] or 0)
            tokens_out += int(r["output_tokens"] or 0)
            usd += float(r["api_cost_usd"] or 0.0)
    seconds = sum(s for e in events if (s := _seconds(e["started_at"], e["finished_at"])) is not None)
    marks = ",".join("?" * len(ids))
    rids = sorted({str(r["relationship_id"]) for r in db._query(
        f"SELECT DISTINCT relationship_id FROM relationship_provenance WHERE finder = ? AND proposer_event IN ({marks})",
        (LLM_FINDER, *ids))})
    found_too = rejected = 0
    new: list[str] = []
    for rid in rids:
        other = db._query(
            "SELECT 1 FROM relationship_provenance p LEFT JOIN proposer_events e ON e.id = p.proposer_event "
            "WHERE p.relationship_id = ? AND (p.finder != ? OR COALESCE(e.model, '') != ?) LIMIT 1",
            (rid, LLM_FINDER, model))
        status = db._query("SELECT status FROM relationships WHERE id = ?", (rid,))
        is_rejected = bool(status) and str(status[0]["status"]) == "rejected"
        if other:
            found_too += 1
        elif is_rejected:
            rejected += 1
        else:
            new.append(rid)
    return {"events": len(events), "calls": sum(int(e["runs_asked"]) for e in events),
            "runs_ok": sum(int(e["runs_ok"]) for e in events), "input_tokens": tokens_in,
            "output_tokens": tokens_out, "api_cost_usd": round(usd, 6), "seconds": round(seconds, 3),
            "proposed": len(rids), "found_too": found_too, "model_only_rejected": rejected, "new": len(new),
            "new_ids": new}


def sample_report(db: Database, settings: Settings, name: str) -> dict[str, Any]:
    """Per sampled group and per stratum: cost, calls, tokens, seconds and yield of the profile's
    proposer (``bulk_proposer_model``), and the extrapolation to the unseen groups of each stratum.

    Per group: ``proposed`` relationships its proposer runs named; ``found_too`` of them have a
    finder other than this model (code, an import, another model's proposer event: on a fork the
    Haiku relationships of fork time); the others are this model's alone: ``model_only_rejected``
    (rejected by the deterministic checks) and ``new`` (the yield: saved PROPOSED, or verified)."""
    sample = load_sample(db, name)
    model = settings.discovery.bulk_proposer_model
    groups: list[dict[str, Any]] = []
    for key, stratum in sorted(sample["strata"].items(), key=lambda kv: (kv[1], kv[0])):
        figures = _group_figures(db, key, model)
        state = "analysed" if figures is not None and db.was_seen(key) else (
            "asked, not complete" if figures is not None else ("skipped" if db.was_seen(key) else "pending"))
        groups.append({"key": key, "stratum": stratum, "state": state, **(figures or {})})
    unseen = {s: len(k) for s, k in _unseen_by_stratum(db, settings).items()}
    parallel = max(1, settings.discovery.max_parallel_calls)
    strata: dict[str, Any] = {}
    for stratum in STRATA:
        done = [g for g in groups if g["stratum"] == stratum and g["state"] == "analysed"]
        figs = {f: [float(g[f]) for g in done] for f in ("api_cost_usd", "calls", "seconds", "new", "found_too",
                                                         "proposed", "input_tokens", "output_tokens")}
        row: dict[str, Any] = {
            "sampled": sum(g["stratum"] == stratum for g in groups),
            "states": dict(Counter(g["state"] for g in groups if g["stratum"] == stratum)), "analysed": len(done)}
        for f in ("api_cost_usd", "calls", "seconds"):
            row[f"mean_{f}"] = _round(_mean(figs[f]))
            row[f"p90_{f}"] = _round(p90(figs[f]))
        for f in ("input_tokens", "output_tokens", "proposed", "found_too", "new"):
            row[f"mean_{f}"] = _round(_mean(figs[f]))
        row["new_total"] = len({rid for g in done for rid in g["new_ids"]})  # one found in two groups: once
        n = unseen[stratum]
        row["unseen_now"] = n
        row["extrapolated"] = None if not done else {
            "groups": n, "calls": _round(n * (row["mean_calls"] or 0)),
            "api_cost_usd": _round(n * (row["mean_api_cost_usd"] or 0)),
            "group_hours": _round(n * (row["mean_seconds"] or 0) / 3600),
            "wall_hours_at_parallel": _round(n * (row["mean_seconds"] or 0) / 3600 / parallel),
            "new_relationships": _round(n * (row["mean_new"] or 0))}
        strata[stratum] = row
    totals = {f: _round(sum((r["extrapolated"] or {}).get(f) or 0 for r in strata.values()))
              for f in ("groups", "calls", "api_cost_usd", "group_hours", "wall_hours_at_parallel",
                        "new_relationships")}
    return {"name": name, "model": model, "profile": settings.discovery.profile, "seed": sample.get("seed"),
            "created_at": sample.get("created_at"), "max_parallel_calls": parallel, "groups": groups,
            "strata": strata, "extrapolated_total": totals, "cannot_know": list(UNKNOWN)}


def _round(x: float | None, digits: int = 4) -> float | None:
    return None if x is None else round(x, digits)
