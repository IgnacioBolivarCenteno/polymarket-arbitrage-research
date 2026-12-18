"""Recall check of the bulk proposer against the top proposer (``apab discover compare``).

``compare_proposers`` runs the bulk proposer (``discovery.bulk_proposer_model`` /
``bulk_proposer_effort``) on top-tier candidate groups the top proposer already analysed - its
last complete reply for a group is recorded under ``pipeline.TOP_REPLY_KV`` - and reports per
group which relationships both proposed, only the top proposer proposed and only the bulk
proposer proposed. Two proposals are the same relationship when they have the same
``pipeline.llm_relationship_id``: the same condition ids and the same canonical constraints
(aliases replaced by condition ids), whatever the aliases or the order.

The bulk proposer is asked as a discovery run asks it: the same prompt (system text with
``discovery.prompt_notes``, the current time when "live_now" is among them) and
``discovery.proposer_runs`` runs per group, whose replies are unioned (by relationship id) - the
top proposer's recorded reply is the union of its runs too. A group with a failed run is not
compared (its entry says why).

Proposals only: nothing is checked, verified or saved; the only writes are the llm_calls rows
of the bulk calls (purpose "compare:bulk", with their API-equivalent cost). The discovery cost
caps (``max_cost_usd_per_run`` for this comparison, ``max_cost_usd_per_day`` for the UTC day's
calls of all runs) and ``max_llm_calls_per_run`` apply.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from apab.config import Settings
from apab.discovery.candidates import TIER_BULK, CandidateGroup, ranked_candidate_groups
from apab.discovery.llm import LLMBackend, UsageLimitReached, estimate_cost
from apab.discovery.pipeline import (
    COMPARE,
    FALLBACK_PROPOSER_TOKENS,
    PROPOSE,
    TOP_REPLY_KV,
    CostTracker,
    call_cost,
    estimate_call_cost,
    proposal_to_relationship,
    proposer_for,
)
from apab.discovery.prompts import (
    PROPOSAL_SCHEMA,
    build_proposer_prompt,
    market_refs,
    prompt_time,
    proposer_system,
)
from apab.models import Market, RelationshipStatus
from apab.storage.db import Database

log = logging.getLogger(__name__)

CALL_BUDGET = "max_llm_calls_per_run"
USAGE_LIMIT = "usage_limit"
_KEPT = (RelationshipStatus.VERIFIED, RelationshipStatus.ACTIVE)  # top proposals that passed verification


def top_reply(db: Database, key: str) -> dict[str, Any] | None:
    """The top proposer's last complete reply for the group ``key`` ({"model", "effort", "ids",
    "ts"}), or None when it has none recorded (or the record is unreadable)."""
    raw = db.get_kv(TOP_REPLY_KV + key)
    try:
        reply = json.loads(raw) if raw else None
    except json.JSONDecodeError:
        return None
    if not isinstance(reply, dict) or not isinstance(reply.get("ids"), list):
        return None
    return reply


def _saved(db: Database, rel_id: str) -> dict[str, Any]:
    rel = db.get_relationship(rel_id)
    if rel is None:
        return {"id": rel_id, "status": None}  # proposed but not saved (e.g. left unchecked)
    return {"id": rel_id, "title": rel.title, "constraints": list(rel.constraints),
            "markets": {m.alias: m.condition_id for m in rel.markets}, "status": str(rel.status)}


def _proposed(proposal: Mapping[str, Any], refs: Mapping[str, Market], source: str) -> dict[str, Any] | None:
    try:
        rel, problems = proposal_to_relationship(proposal, refs, source)
    except Exception:  # a malformed proposal has no id: left out of the comparison
        return None
    out: dict[str, Any] = {"id": rel.id, "title": rel.title, "constraints": list(rel.constraints),
                           "markets": {m.alias: m.condition_id for m in rel.markets}}
    if problems:
        out["problems"] = problems
    return out


def _eligible(db: Database, settings: Settings, now: datetime | None) -> list[tuple[CandidateGroup, dict[str, Any]]]:
    """Current top-tier groups (best first) with a recorded top-proposer reply."""
    top = max(0, settings.discovery.top_groups)
    out = []
    for group in ranked_candidate_groups(db, settings, now=now)[:top]:
        reply = top_reply(db, group.key)
        if reply is not None:
            out.append((group, reply))
    return out


async def compare_proposers(
    db: Database, settings: Settings, backend: LLMBackend, *, groups: int = 20, now: datetime | None = None,
) -> dict[str, Any]:
    """Run the bulk proposer on the ``groups`` best top-tier groups the top proposer already
    analysed and compare the replies (see the module docstring). Never raises for LLM problems.

    Returns ``{"bulk_model", "bulk_effort", "groups_requested", "groups_eligible",
    "groups_compared", "llm_calls", "cost_usd" (API-equivalent USD of this comparison),
    "day_cost_usd" (the UTC day's, all runs), "stopped" ("" or what stopped it early:
    "max_cost_usd_per_run", "max_cost_usd_per_day", "max_llm_calls_per_run", "usage_limit"),
    "totals": {"top", "bulk", "both", "only_top", "only_bulk", "top_verified",
    "top_verified_found"}, "recall" (both / top), "recall_verified" (the share of the top
    proposer's relationships that passed verification - VERIFIED or ACTIVE now - the bulk
    proposer found too; None without any), "groups": [{"key", "rank", "reason", "markets",
    "top_model", "bulk_model", "both", "only_top", "only_bulk", "error"}], "errors"}``. The
    entries of both / only_top describe the relationship as saved ({"id", "title",
    "constraints", "markets", "status"}; status None when it was never saved), those of
    only_bulk the bulk proposal ({"id", "title", "constraints", "markets"}, plus "problems" when
    a market ref is unknown)."""
    d = settings.discovery
    model, effort = proposer_for(d, TIER_BULK)
    purpose = f"{COMPARE}:{TIER_BULK}"
    budget = max(0, d.max_llm_calls_per_run)
    costs = CostTracker(db, settings)
    eligible = _eligible(db, settings, now) if groups > 0 else []
    result: dict[str, Any] = {
        "bulk_model": model, "bulk_effort": effort, "groups_requested": groups, "groups_eligible": len(eligible),
        "groups_compared": 0, "llm_calls": 0, "cost_usd": 0.0, "day_cost_usd": 0.0, "stopped": "",
        "groups": [], "errors": [],
    }
    fallback = estimate_cost(model, *FALLBACK_PROPOSER_TOKENS)
    runs = max(1, d.proposer_runs)
    system = proposer_system(d.prompt_notes)
    for group, reply in eligible[:max(0, groups)]:
        if result["llm_calls"] + runs > budget:
            result["stopped"] = CALL_BUDGET
            result["errors"].append(f"LLM call budget of {budget} per run exhausted ({runs} call(s) per group)")
            break
        estimate = runs * estimate_call_cost(db, (purpose, f"{PROPOSE}:{TIER_BULK}"), fallback)
        passed = costs.reached() or costs.would_pass(estimate, "the next comparison")
        if passed is not None:
            result["stopped"] = passed[0]
            result["errors"].append(f"cost cap: {passed[1]}")
            break
        by_cid = db.get_markets(group.condition_ids)
        markets = [by_cid[c] for c in group.condition_ids if c in by_cid]
        entry: dict[str, Any] = {"key": group.key, "rank": group.rank, "reason": group.reason,
                                 "markets": len(markets), "top_model": reply.get("model"), "bulk_model": model,
                                 "both": [], "only_top": [], "only_bulk": [], "error": None}
        if len(markets) < 2:
            entry["error"] = "fewer than two markets in the catalog"
            result["groups"].append(entry)
            continue
        events = {e: ev for e in group.event_ids if (ev := db.get_event(e)) is not None}
        prompt = build_proposer_prompt(markets, events, now=prompt_time(d.prompt_notes, now or datetime.now(UTC)))
        refs = market_refs(markets)
        bulk: dict[str, dict[str, Any]] = {}
        stop = False
        for run in range(runs):
            result["llm_calls"] += 1
            try:
                res = await backend.complete_json(system=system, prompt=prompt, schema=PROPOSAL_SCHEMA, model=model,
                                                  effort=effort, purpose=purpose)
            except UsageLimitReached as exc:
                _record_failure(db, backend, model, purpose, exc)
                result["stopped"] = USAGE_LIMIT
                result["errors"].append(f"usage limit reached: {exc}")
                stop = True
                break
            except Exception as exc:  # LLMError or any other backend failure: this group only
                _record_failure(db, backend, model, purpose, exc)
                which = f" (run {run + 1} of {runs})" if runs > 1 else ""
                entry["error"] = f"bulk proposer failed{which}: {exc}"
                result["errors"].append(f"group {group.key[:12]}: {entry['error']}")
                break
            usd = call_cost(res, purpose)
            costs.add(usd, TIER_BULK)
            db.record_llm_call(res.backend, res.model, purpose, input_tokens=res.input_tokens,
                               output_tokens=res.output_tokens, cost_usd=res.cost_usd, ok=True, api_cost_usd=usd)
            entry["bulk_model"] = res.model
            for proposal in res.data.get("relationships", []):
                item = _proposed(proposal, refs, f"llm:{res.model}")
                if item is not None:
                    bulk.setdefault(item["id"], item)
        if stop:
            break
        if entry["error"] is not None:
            result["groups"].append(entry)
            continue
        top_ids = list(dict.fromkeys(str(i) for i in reply["ids"]))
        top_set = set(top_ids)
        entry["both"] = [_saved(db, i) for i in top_ids if i in bulk]
        entry["only_top"] = [_saved(db, i) for i in top_ids if i not in bulk]
        entry["only_bulk"] = [item for i, item in bulk.items() if i not in top_set]
        result["groups"].append(entry)
        result["groups_compared"] += 1
    result["cost_usd"] = costs.run_usd
    result["day_cost_usd"] = costs.day_usd()
    result["totals"] = _totals(result["groups"])
    t = result["totals"]
    result["recall"] = t["both"] / t["top"] if t["top"] else None
    result["recall_verified"] = t["top_verified_found"] / t["top_verified"] if t["top_verified"] else None
    log.info("compare: %d of %d eligible top-tier groups compared, recall %s (verified %s), %.4f USD%s",
             result["groups_compared"], len(eligible), result["recall"], result["recall_verified"],
             result["cost_usd"], f", stopped: {result['stopped']}" if result["stopped"] else "")
    return result


def _record_failure(db: Database, backend: LLMBackend, model: str, purpose: str, exc: BaseException) -> None:
    # The tokens of a failed call are not known: it is recorded at no cost (as in the pipeline).
    db.record_llm_call(getattr(backend, "name", "?"), model, purpose, ok=False,
                       error=f"{type(exc).__name__}: {exc}"[:500], api_cost_usd=0.0)


def _totals(entries: list[dict[str, Any]]) -> dict[str, int]:
    def verified(items: list[dict[str, Any]]) -> int:
        return sum(1 for i in items if i.get("status") in {str(s) for s in _KEPT})

    compared = [e for e in entries if e["error"] is None]
    both = sum(len(e["both"]) for e in compared)
    only_top = sum(len(e["only_top"]) for e in compared)
    only_bulk = sum(len(e["only_bulk"]) for e in compared)
    found = sum(verified(e["both"]) for e in compared)
    return {"top": both + only_top, "bulk": both + only_bulk, "both": both, "only_top": only_top,
            "only_bulk": only_bulk, "top_verified": found + sum(verified(e["only_top"]) for e in compared),
            "top_verified_found": found}
