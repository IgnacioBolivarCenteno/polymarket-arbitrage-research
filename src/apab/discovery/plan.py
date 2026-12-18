"""What a discovery run would do, without any LLM call: ``apab discover plan``.

Reads the catalog and the discovery bookkeeping only (screened events, flagged pairs, seen
groups, analysed group members, llm_calls) and counts: the events the title screen still has to
read and its calls, the candidate groups by kind and pair strength (seen or not, and the unseen
ones a group analysed before already covers - "seen: subset"), the proposer calls of the unseen
groups by tier, and what is left of the whole pass. The groups of pairs the screen has not
flagged yet are unknown before the screen runs: ``screen_pending_events`` says how much of the
screen is left, and the estimate covers only the pairs flagged so far.
"""

from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import Any

from apab.config import Settings
from apab.discovery.candidates import (
    KIND_PAIR,
    TIER_TOP,
    load_events,
    pair_strength,
    ranked_candidate_groups,
    rules_fingerprint,
    tier_of,
)
from apab.discovery.pipeline import proposer_for
from apab.discovery.screen import plan_screening
from apab.storage.db import Database


def discovery_plan(db: Database, settings: Settings, *, now: datetime | None = None) -> dict[str, Any]:
    """The plan of a run (module docstring) as a JSON-ready dict."""
    d = settings.discovery
    now = now or datetime.now(UTC)
    infos = load_events(db, settings)
    out: dict[str, Any] = {"profile": d.profile, "events_open": len(infos)}
    screen_calls = 0
    pending_events = 0
    if d.title_screen:
        plan = plan_screening(infos, db.screened_events(), block_size=d.screen_block_size,
                              min_similarity=d.screen_min_similarity)
        pending_events = sum(len(b.events) for b in plan)
        for block in plan:
            for call in block.calls:
                for n in range(1, d.screen_runs + 1):
                    if not db.was_seen(call.key if n == 1 else f"{call.key}#{n}"):
                        screen_calls += 1
    pairs = Counter(r["strength"] for r in db.screen_pairs())
    out |= {"screen_pending_events": pending_events, "screen_calls": screen_calls, "screen_runs": d.screen_runs,
            "screen_model": d.screen_model, "flagged_pairs": dict(sorted(pairs.items())),
            "screen_min_strength": d.screen_min_strength}
    ranked = ranked_candidate_groups(db, settings, now=now)
    top = max(0, d.top_groups)
    built: Counter[str] = Counter()
    unseen: Counter[str] = Counter()
    subset = 0
    calls: Counter[str] = Counter()
    for g in ranked:
        name = g.kind
        if g.kind == KIND_PAIR:
            name += f":{pair_strength(g)}"
        built[name] += 1
        if db.was_seen(g.key):
            continue
        tier = tier_of(g, top)
        model, _ = proposer_for(d, tier)
        runs = max(1, d.top_proposer_runs if tier == TIER_TOP else d.proposer_runs)
        members = {}
        for cid in g.condition_ids:
            m = next((x for e in g.event_ids for x in infos[e].markets if x.condition_id == cid), None)
            if m is not None:
                members[cid] = rules_fingerprint(m, infos[m.event_id].event.description)
        if db.covering_group(g.kind, members, model=model, runs=runs, exclude=g.key) is not None:
            subset += 1
            continue
        unseen[name] += 1
        calls[f"{tier}:{model} x{runs}"] += runs
    proposer_calls = sum(calls.values())
    out |= {"groups_built": dict(sorted(built.items())), "groups_unseen": dict(sorted(unseen.items())),
            "groups_seen_subset": subset, "intra_event_groups": d.intra_event_groups,
            "top_groups": top, "proposer_calls": dict(sorted(calls.items())),
            "candidate_groups_per_run": d.candidate_groups_per_run,
            "max_llm_calls_per_run": d.max_llm_calls_per_run,
            "remaining_calls": screen_calls + proposer_calls,
            "runs_needed": _runs_needed(sum(unseen.values()), proposer_calls + screen_calls, d)}
    if d.max_calls_per_window > 0:
        since = (now - timedelta(hours=d.window_hours)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        used = len(db.llm_calls_since(since))
        out |= {"window": {"max_calls_per_window": d.max_calls_per_window, "window_hours": d.window_hours,
                           "calls_in_window_now": used,
                           "windows_needed": round((screen_calls + proposer_calls) / d.max_calls_per_window, 1)}}
    return out


def _runs_needed(groups: int, calls: int, d: Any) -> int:
    """Discovery runs the rest of the pass needs at the per-run limits (ignoring the cost caps
    and the call window)."""
    by_groups = -(-groups // max(1, d.candidate_groups_per_run)) if groups else 0
    by_calls = -(-calls // max(1, d.max_llm_calls_per_run)) if calls else 0
    return max(by_groups, by_calls)
