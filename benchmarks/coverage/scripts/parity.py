"""Parity of the PRODUCTION discovery path with the benchmarked protocol - no LLM call.

usage: PYTHONPATH=src python benchmarks/coverage/scripts/parity.py [--sample DIR] [--catalog DB]
           [--out FILE.json] [--work DIR] [--extra NEW_DB [--flagged FILE]]

For the sample DIR (pairs/gold.json, pairs/index.json, pairs/prompts, pairs/replies/haiku_x4)
and its catalog DB (the catalog snapshot the sample was drawn from; opened mode=ro&immutable=1,
never written), under discovery.profile "likely_x4". The sample, the catalog and the flagged
pairs are working files of the coverage audit and are not included in this repository, so the
defaults below point to files a fresh checkout does not have; pass --sample and --catalog.

(c) groups: the sampled events (all their markets) are copied into a scratch database (WORK, a
    new temporary directory by default), their pairs are stored as screened pairs with the
    sample's stratum as strength, and production builds its candidate groups
    (``candidates.ranked_candidate_groups``). Compared with the benchmark's groups: same pairs,
    same parts, same members in the same order (the order is the M1..Mn refs of the prompt).
(a) prompts: ``pipeline.run_discovery`` runs on the scratch database with a replay backend; the
    system text and user message of every proposer call it makes are compared byte for byte with
    the stored prompt file (both in the export file layout, ``benchmark.export_prompts``: lines
    over 1500 characters wrapped).
(b) ingestion: the replay backend answers each call with the stored Haiku reply of that group and
    run (r1..r4), so the production parse, deterministic checks, union and save run on them. The
    proposed set per group is compared with what the benchmark scoring read from the same replies
    (the audit's scoring script: every proposal ``benchmark.parse_proposal`` accepts, split into single
    constraints between markets of two events): proposals accepted by both / by one only (with the
    production problem), the share of the benchmark's cross-event constraints the production
    PROPOSED set implies, and the "k of 4" counts against the benchmark's own count of runs.

--extra NEW_DB (a later catalog snapshot): also the intra-event groups production would build
on NEW_DB with their call counts, and the pair groups that change between the catalog and NEW_DB
by cause (for the flagged likely pairs of ``--flagged``).
"""

from __future__ import annotations

import argparse
import asyncio
import difflib
import json
import sys
import tempfile
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve()
WIP = HERE.parents[1]  # the audit's working directory (benchmarks/coverage); tune/ is not included
DEFAULT_SAMPLE = WIP / "tune" / "final2"
DEFAULT_CATALOG = Path("data/apab.db")
DEFAULT_FLAGGED = WIP / "tune" / "flagged.json"
CONFIG = "haiku_x4"
SECTIONS = ("=== SYSTEM PROMPT ===\n", "=== USER MESSAGE ===\n", "=== REPLY JSON SCHEMA ===\n", "=== END ===\n")


# ------------------------------------------------------------------------- comparison helpers (unit-tested)


def split_prompt_file(text: str) -> dict[str, str]:
    """The parts of an exported prompt file: {"system", "user", "schema"} (as written, wrapped)."""
    system_m, user_m, schema_m, end_m = SECTIONS
    if not text.startswith(system_m) or any("\n" + m not in text for m in (user_m, schema_m, end_m)):
        raise ValueError("not an exported prompt file (section markers missing)")
    system, rest = text[len(system_m):].split("\n" + user_m, 1)
    user, rest = rest.split("\n" + schema_m, 1)
    schema = rest.split("\n" + end_m, 1)[0]
    return {"system": system, "user": user, "schema": schema}


def first_difference(a: str, b: str, context: int = 1) -> dict[str, Any] | None:
    """None when ``a == b``, else where they first differ: {"line" (1-based), "a", "b" (the lines),
    "diff" (a few unified-diff lines)}."""
    if a == b:
        return None
    la, lb = a.splitlines(), b.splitlines()
    line = next((i for i, (x, y) in enumerate(zip(la, lb, strict=False)) if x != y), min(len(la), len(lb)))
    diff = list(difflib.unified_diff(la, lb, "benchmark", "production", n=context, lineterm=""))[:12]
    return {"line": line + 1, "a": la[line] if line < len(la) else None, "b": lb[line] if line < len(lb) else None,
            "diff": diff}


def compare_groups(bench: Mapping[str, Sequence[Sequence[str]]],
                   prod: Mapping[str, Sequence[Sequence[str]]]) -> dict[str, Any]:
    """Groups per pair (pair key -> list of parts, each the ordered condition ids) of the benchmark
    against production: per pair "same" (identical parts in order), "same_members_other_order",
    "different", "missing" (no production group) and "extra" (production only)."""
    out: dict[str, Any] = {"same": [], "same_members_other_order": [], "different": [], "missing": [], "extra": []}
    for pair in sorted(set(bench) | set(prod)):
        b, p = [list(x) for x in bench.get(pair, [])], [list(x) for x in prod.get(pair, [])]
        if not p:
            out["missing"].append(pair)
        elif not b:
            out["extra"].append(pair)
        elif b == p:
            out["same"].append(pair)
        elif sorted(map(sorted, b)) == sorted(map(sorted, p)):
            out["same_members_other_order"].append(pair)
        else:
            out["different"].append(pair)
    out["counts"] = {k: len(v) for k, v in out.items() if isinstance(v, list)}
    return out


def vote_agreement(bench_votes: Mapping[str, int], prod_votes: Mapping[str, int]) -> dict[str, Any]:
    """Relationship id -> runs that proposed it, as the benchmark replies show it against
    production's provenance: how many ids agree exactly, the ids that differ, the k histograms."""
    ids = sorted(set(bench_votes) | set(prod_votes))
    differ = [(i, bench_votes.get(i, 0), prod_votes.get(i, 0)) for i in ids if bench_votes.get(i, 0) != prod_votes.get(i, 0)]
    return {"ids": len(ids), "agree": len(ids) - len(differ), "differ": differ[:50], "n_differ": len(differ),
            "bench_histogram": dict(sorted(Counter(bench_votes.values()).items())),
            "prod_histogram": dict(sorted(Counter(prod_votes.values()).items()))}


def atom_agreement(bench_atoms: Sequence[Any], prod_claims: Sequence[Any], prod_atoms: Sequence[Any],
                   bench_claims: Sequence[Any], implies: Callable[[Sequence[Any], Any], bool | None]) -> dict[str, Any]:
    """Of the benchmark's atoms, those the production claims imply (and the rest); of production's
    atoms, those the benchmark's claims do not imply."""
    found = [a for a in bench_atoms if prod_claims and implies(prod_claims, a) is True]
    lost = [a for a in bench_atoms if not (prod_claims and implies(prod_claims, a) is True)]
    extra = [a for a in prod_atoms if not (bench_claims and implies(bench_claims, a) is True)]
    return {"bench": len(bench_atoms), "found": len(found), "lost": lost, "extra": extra}


def problem_category(rel: Any) -> str:
    """Why production did not keep a relationship as PROPOSED, in a few words."""
    if rel is None:
        return "not saved"
    if str(rel.status) == "proposed":
        return "proposed (kept)"
    problems = (rel.verification.get("checks") or {}).get("problems") or []
    if not problems:
        return str(rel.status)
    p = str(problems[0])
    for needle, name in (("feasible worlds", "state space too large (more than strategy.max_states worlds)"),
                         ("at least one of", "negRisk: claims one of a negRisk event's questions must resolve YES"),
                         ("rules out one of", "negRisk: rules out a question winning while the rest resolve NO"),
                         ("confidence is low", "proposer confidence is low"),
                         ("unconstrained", "constraints exclude no world"),
                         ("force market outcomes", "constraints force market outcomes"),
                         ("date ladder", "date ladder backwards"), ("ends on", "date ladder backwards"),
                         ("closed", "a member is closed"), ("tradeable", "too few tradeable members")):
        if any(needle in str(x) for x in problems):
            return name
    return p[:80]


# ------------------------------------------------------------------------- the sample


def _load(sample: Path) -> tuple[Any, dict[str, Any], dict[str, Any]]:
    from apab.discovery.benchmark import load_gold

    gold = load_gold(str(sample / "pairs" / "gold.json"))
    index = json.loads((sample / "pairs" / "index.json").read_text())
    manifest = json.loads((sample / "pairs" / "prompts" / "manifest.json").read_text())
    return gold, index, manifest


def profile_settings(profile: str = "likely_x4") -> Any:
    from apab.config import DiscoverySettings, Settings

    return Settings(discovery=DiscoverySettings(profile=profile))


def build_scratch(catalog: Any, gold: Any, index: Mapping[str, Any], path: Path) -> Any:
    """A scratch database holding every sampled event with all its catalog markets, and the sampled
    pairs as screened pairs (strength: the sample's stratum)."""
    from apab.storage.db import Database

    db = Database(path)
    event_ids = sorted({e for v in index.values() for e in v["event_ids"]})
    events = [ev for e in event_ids if (ev := catalog.get_event(e)) is not None]
    db.upsert_events(events)
    for e in event_ids:
        db.upsert_markets(catalog.markets_for_event(e))
    for v in index.values():
        a, b = sorted(v["event_ids"])
        db.add_screen_pair(a, b, v["stratum"], v.get("relation") or "", "benchmark sample")
    return db


class ReplayBackend:
    """Answers each proposer call with the stored reply of its group and run: the group is found
    by its user message (``prompts``: user message -> group id), the run by the order of the calls
    of that group. Records every call. A reply that does not match the schema raises LLMError, as
    a real backend's would."""

    name = "replay"

    def __init__(self, prompts: Mapping[str, str], replies: Mapping[tuple[str, int], Any], model: str):
        self.prompts = dict(prompts)
        self.replies = replies
        self.model = model
        self.calls: list[dict[str, Any]] = []
        self.count: Counter[str] = Counter()

    async def complete_json(self, *, system: str, prompt: str, schema: dict[str, Any], model: str, effort: str,
                            purpose: str) -> Any:
        from apab.discovery.llm import LLMResult, _validated

        gid = self.prompts.get(prompt)
        self.calls.append({"gid": gid, "system": system, "prompt": prompt, "model": model, "effort": effort,
                           "purpose": purpose})
        if gid is None:
            return LLMResult(data={"relationships": [], "notes": ""}, model=self.model, backend=self.name)
        self.count[gid] += 1
        reply = self.replies.get((gid, self.count[gid]))
        data = {"relationships": list(reply.proposals), "notes": ""} if reply is not None and reply.error is None else None
        if data is None:
            from apab.discovery.llm import LLMError

            raise LLMError(f"no stored reply {gid}.r{self.count[gid]}")
        return LLMResult(data=_validated(data, schema), model=self.model, backend=self.name)


def _cross_atoms(claims: Iterable[Any], market_event: Mapping[str, str], refs: Mapping[str, Any]) -> list[Any]:
    """The single constraints of ``claims`` that use markets of two events, without repeats (each
    one implied both ways by an earlier one is dropped), as the audit's scoring script counts them."""
    from apab.discovery.benchmark import Claim, implies
    from apab.logic.dsl import variables

    atoms: list[Any] = []
    for claim in claims:
        for node in claim.nodes:
            atom = Claim((node,), frozenset(variables(node)), "", None)
            if len({market_event.get(refs[r].condition_id) for r in atom.refs}) < 2:
                continue
            if not any(implies([x], atom) is True and implies([atom], x) is True for x in atoms):
                atoms.append(atom)
    return atoms


def _judged(sample: Path) -> dict[tuple[str, str], str]:
    """(group, constraint text) -> the benchmark judge's verdict (as the audit's scoring script reads them)."""
    verdict: dict[str, Any] = {}
    for f in sorted((sample / "out").glob("judge*.output")):
        raw = f.read_text()
        d = json.loads(raw[raw.find("{"):])
        d = d.get("result") or d
        for r in d["results"]:
            for v in r.get("verdicts") or []:
                verdict[v["id"]] = v["verdict"]
    out: dict[tuple[str, str], str] = {}
    for f in sorted(sample.glob("judge*/claims.json")):
        for gid, v in json.loads(f.read_text()).items():
            for c in v["claims"]:
                if c["id"] in verdict:
                    out[(gid, c["constraint"])] = verdict[c["id"]]
    return out


def run_parity(sample: Path, catalog_path: Path, work: Path) -> dict[str, Any]:
    from apab.discovery.benchmark import (
        ReadOnlyCatalog,
        _wrapped,
        implies,
        load_replies,
        parse_claim,
        parse_proposal,
        parse_time,
    )
    from apab.discovery.candidates import KIND_PAIR, ranked_candidate_groups
    from apab.discovery.pipeline import proposal_to_relationship, proposer_notes, run_discovery
    from apab.discovery.prompts import PROPOSAL_SCHEMA, build_proposer_prompt, prompt_time, proposer_system
    from apab.logic.dsl import to_text

    gold, index, manifest = _load(sample)
    now = parse_time(gold.as_of) or datetime.now(UTC)
    settings = profile_settings()
    d = settings.discovery
    catalog = ReadOnlyCatalog(catalog_path, immutable=True)
    scratch = build_scratch(catalog, gold, index, work / "scratch.db")
    groups_by_id = {g.id: g for g in gold.groups}
    report: dict[str, Any] = {"sample": str(sample), "catalog": str(catalog_path), "now": now.isoformat(),
                              "profile": d.profile, "groups": len(gold.groups),
                              "strata": dict(Counter(v["stratum"] for v in index.values()))}

    # (c) groups
    prod = [g for g in ranked_candidate_groups(scratch, settings, now=now) if g.kind == KIND_PAIR]
    report["c_production_groups_by_kind"] = dict(Counter(g.kind for g in ranked_candidate_groups(
        scratch, settings, now=now)))
    bench_parts: dict[str, list[list[str]]] = defaultdict(list)
    possible_parts: dict[str, list[list[str]]] = defaultdict(list)
    for gid, v in sorted(index.items(), key=lambda kv: (kv[1]["part"], kv[0])):
        pair = "|".join(sorted(v["event_ids"]))
        cids = [m.condition_id for m in groups_by_id[gid].markets]
        (bench_parts if v["stratum"] == "likely" else possible_parts)[pair].append(cids)
    prod_parts: dict[str, list[list[str]]] = defaultdict(list)
    for g in sorted(prod, key=lambda g: (g.details.get("part", 1), g.key)):
        prod_parts["|".join(sorted(g.event_ids))].append(list(g.condition_ids))
    c = compare_groups(bench_parts, prod_parts)
    report["c"] = {**c["counts"], "likely_groups_benchmark": sum(map(len, bench_parts.values())),
                   "likely_groups_production": sum(map(len, prod_parts.values())),
                   "possible_pairs_built_by_production": sum(1 for p in possible_parts if p in prod_parts),
                   "possible_groups_benchmark": sum(map(len, possible_parts.values())),
                   "examples": {k: c[k][:5] for k in ("same_members_other_order", "different", "missing", "extra")}}
    by_cids = {tuple(m.condition_id for m in groups_by_id[gid].markets): gid for gid in index}
    group_of: dict[str, Any] = {}  # benchmark gid -> production group
    for g in prod:
        gid = by_cids.get(tuple(g.condition_ids))
        if gid is not None:
            group_of[gid] = g

    # (a) + (b): one production run over the scratch database with the stored replies
    replies = load_replies(str(sample / "pairs" / "replies"), gold).get(CONFIG, {})
    user_to_gid: dict[str, str] = {}
    for gid, g in group_of.items():
        markets = [scratch.get_market(cid) for cid in g.condition_ids]
        events = {e: scratch.get_event(e) for e in g.event_ids}
        notes = proposer_notes(d, g.kind)
        user_to_gid[build_proposer_prompt(markets, events, now=prompt_time(notes, now))] = gid
    backend = ReplayBackend(user_to_gid, replies, d.bulk_proposer_model)
    run = asyncio.run(run_discovery(scratch, settings, backend, max_groups=100_000, clock=lambda: now))
    report["run"] = {k: getattr(run, k) for k in ("groups_built", "groups_examined", "llm_calls", "proposer_runs",
                                                  "proposed", "pending", "rejected", "duplicates", "new_relationships",
                                                  "provenance_histogram", "stop_reason", "groups_skipped",
                                                  "proposals_split", "split_pieces", "split_pieces_rejected",
                                                  "ladders_saved", "price_links_saved", "number_links_saved")}
    report["run"]["errors"] = run.errors[:20]

    # (a) prompts
    schema = json.dumps(PROPOSAL_SCHEMA, indent=1)
    a_counts: Counter[str] = Counter()
    a_first: list[dict[str, Any]] = []
    seen_calls: set[str] = set()
    for call in backend.calls:
        gid = call["gid"]
        if gid is None:
            a_counts["call_without_benchmark_group"] += 1
            continue
        if gid in seen_calls:  # the 4 runs of a group share one prompt: compare it once (and check they do)
            continue
        seen_calls.add(gid)
        same_runs = {(c["system"], c["prompt"]) for c in backend.calls if c["gid"] == gid}
        a_counts["runs_with_one_prompt" if len(same_runs) == 1 else "runs_with_several_prompts"] += 1
        stored = (sample / "pairs" / "prompts" / f"{gid}.txt").read_text()
        text = _wrapped("=== SYSTEM PROMPT ===\n" + call["system"] + "\n=== USER MESSAGE ===\n" + call["prompt"]
                        + "\n=== REPLY JSON SCHEMA ===\n" + schema + "\n=== END ===\n")
        a_counts["file_identical" if text == stored else "file_different"] += 1
        sp, ss = split_prompt_file(text), split_prompt_file(stored)
        for part in ("system", "user", "schema"):
            diff = first_difference(ss[part], sp[part])
            a_counts[f"{part}_{'identical' if diff is None else 'different'}"] += 1
            if diff is not None and len(a_first) < 6:
                a_first.append({"group": gid, "part": part, **diff})
        efforts = {c["effort"] for c in backend.calls if c["gid"] == gid}
        models = {c["model"] for c in backend.calls if c["gid"] == gid}
        a_counts[f"calls_per_group_{sum(1 for c in backend.calls if c['gid'] == gid)}"] += 1
        a_counts[f"model={','.join(sorted(models))} effort={','.join(sorted(efforts))}"] += 1
    a_counts["likely_groups_not_asked"] = sum(1 for gid, v in index.items() if v["stratum"] == "likely"
                                              and gid not in seen_calls)
    report["a"] = {"counts": dict(sorted(a_counts.items())), "first_differences": a_first,
                   "system_sha1_manifest": manifest.get("system_sha1"), "manifest_notes": manifest.get("notes"),
                   "production_notes": proposer_notes(d, KIND_PAIR),
                   "system_identical_to_manifest_notes": proposer_system(manifest.get("notes") or [])
                   == proposer_system(proposer_notes(d, KIND_PAIR))}

    # (b) ingestion
    judged = _judged(sample)
    rels = {r.id: r for r in scratch.list_relationships()}
    prov_rows = scratch.conn.execute(
        "SELECT relationship_id, group_key, run_index FROM relationship_provenance WHERE finder = 'llm'").fetchall()
    code_ids = {r["relationship_id"] for r in scratch.conn.execute(
        "SELECT relationship_id FROM relationship_provenance WHERE finder != 'llm'").fetchall()}
    prod_votes_by_key: dict[str, dict[str, set[int]]] = defaultdict(lambda: defaultdict(set))
    for r in prov_rows:
        prod_votes_by_key[r["group_key"]][r["relationship_id"]].add(int(r["run_index"]))
    b_tot: Counter[str] = Counter()
    per_group: dict[str, Any] = {}
    lost_rows: list[Any] = []
    bench_votes_all: dict[str, int] = {}
    prod_votes_all: dict[str, int] = {}
    problems: Counter[str] = Counter()
    for gid in sorted(group_of):
        g, gg = group_of[gid], groups_by_id[gid]
        refs = gg.refs
        market_event = {m.condition_id: m.event_id for m in gg.markets}
        cid_to_ref = {m.condition_id: r for r, m in refs.items()}
        runs = [replies[(gid, k)] for k in range(1, d.proposer_runs + 1) if (gid, k) in replies]
        bench_claims, bench_votes = [], Counter()
        claim_rids: list[tuple[Any, str | None]] = []
        props = Counter()
        for reply in runs:
            ids_this_run = set()
            for proposal in reply.proposals:
                claim, _ = parse_proposal(proposal, set(refs))
                try:
                    rid = proposal_to_relationship(proposal, refs, "llm:x")[0].id
                except Exception:
                    rid = None
                if claim is not None:
                    bench_claims.append(claim)
                    claim_rids.append((claim, rid))
                if rid is None:
                    props["no_production_id"] += 1
                    continue
                ids_this_run.add(rid)
                rel = rels.get(rid)
                prod_ok = rel is not None and str(rel.status) == "proposed"
                key = ("bench_accepts" if claim is not None else "bench_malformed") + "|" + (
                    "prod_proposed" if prod_ok else ("prod_rejected" if rel is not None else "prod_not_saved"))
                props[key] += 1
                if claim is not None and not prod_ok and rel is not None:
                    for p in (rel.verification.get("checks") or {}).get("problems") or ["(none recorded)"]:
                        problems[p.split(":")[0][:90]] += 1
            for rid in ids_this_run:
                bench_votes[rid] += 1
        prod_votes = {rid: len(v) for rid, v in prod_votes_by_key.get(g.key, {}).items()}
        for rid, k in bench_votes.items():
            bench_votes_all[f"{gid}:{rid}"] = k
        for rid, k in prod_votes.items():
            prod_votes_all[f"{gid}:{rid}"] = k
        prod_claims = []
        for rid in prod_votes:
            rel = rels.get(rid)
            if rel is None or str(rel.status) != "proposed":
                continue
            claim, _ = parse_claim({rm.alias: cid_to_ref.get(rm.condition_id, "?") for rm in rel.markets},
                                   rel.constraints, set(refs), rel.title, None)
            if claim is not None:
                prod_claims.append(claim)
        bench_atoms = _cross_atoms(bench_claims, market_event, refs)
        prod_atoms = _cross_atoms(prod_claims, market_event, refs)
        agree = atom_agreement(bench_atoms, prod_claims, prod_atoms, bench_claims, implies)
        cids = set(cid_to_ref)
        code_claims = [claim for rid in code_ids if (rel := rels.get(rid)) is not None
                       and all(rm.condition_id in cids for rm in rel.markets)
                       and (claim := parse_claim({rm.alias: cid_to_ref[rm.condition_id] for rm in rel.markets},
                                                 rel.constraints, set(refs), rel.title, None)[0]) is not None]
        for a in agree["lost"]:
            text = to_text(a.nodes[0])
            why = sorted({problem_category(rels.get(rid)) for c, rid in claim_rids
                          if any(to_text(n) == text for n in c.nodes)})
            by_code = bool(code_claims) and implies([*prod_claims, *code_claims], a) is True
            lost_rows.append([gid, text, judged.get((gid, text), "not judged"), why, by_code])
        per_group[gid] = {"bench_atoms": agree["bench"], "found": agree["found"], "extra": len(agree["extra"]),
                          "proposals": dict(props), "replies": len(runs)}
        b_tot["groups"] += 1
        b_tot["groups_all_atoms_found"] += agree["found"] == agree["bench"]
        b_tot["bench_atoms"] += agree["bench"]
        b_tot["found"] += agree["found"]
        b_tot["production_atoms_not_in_benchmark"] += len(agree["extra"])
        for k, v in props.items():
            b_tot[f"proposals {k}"] += v
    # groups where a proposal was split: a piece was stored, or a proposal's own id never was (its
    # pieces may all be duplicates of relationships stored before, e.g. code-layer ones)
    split_groups = ({k.split(":", 1)[0] for k in prod_votes_all if "split_of" in rels[k.split(":", 1)[1]].verification}
                    | {k.split(":", 1)[0] for k in bench_votes_all if k.split(":", 1)[1] not in rels})
    report["b"] = {"totals": dict(b_tot), "lost_atoms": lost_rows[:60], "n_lost": len(lost_rows),
                   "lost_by_judge_verdict": dict(Counter(x[2] for x in lost_rows)),
                   "lost_by_production_reason": dict(Counter(" & ".join(x[3]) for x in lost_rows).most_common()),
                   "lost_valid_by_reason": dict(Counter(" & ".join(x[3]) for x in lost_rows
                                                        if x[2] != "invalid").most_common()),
                   "lost_but_implied_with_code_layer": sum(1 for x in lost_rows if x[4]),
                   "lost_valid_not_implied_with_code_layer": sum(1 for x in lost_rows if x[2] != "invalid" and not x[4]),
                   "lost_valid_groups": sorted({x[0] for x in lost_rows if x[2] != "invalid" and not x[4]}),
                   "production_problems_of_benchmark_accepted": dict(problems.most_common(20)),
                   "votes": vote_agreement(bench_votes_all, prod_votes_all),
                   # the same where no split happened: benchmark ids stored whole, production ids that are no piece
                   "votes_unsplit": vote_agreement(
                       {k: v for k, v in bench_votes_all.items() if k.split(":", 1)[1] in rels
                        and "split_of" not in rels[k.split(":", 1)[1]].verification},
                       {k: v for k, v in prod_votes_all.items() if "split_of" not in rels[k.split(":", 1)[1]].verification}),
                   # ... and in the groups where no proposal was split at all (ids and k must be as before)
                   "votes_groups_without_split": vote_agreement(
                       {k: v for k, v in bench_votes_all.items() if k.split(":", 1)[0] not in split_groups},
                       {k: v for k, v in prod_votes_all.items() if k.split(":", 1)[0] not in split_groups}),
                   "groups_with_split": len(split_groups),
                   "benchmark_ids_split": sum(1 for k in bench_votes_all if k.split(":", 1)[1] not in rels),
                   "llm_relationships": len({k.split(":", 1)[1] for k in prod_votes_all}),
                   "llm_pieces": sum(1 for r in rels.values() if "split_of" in r.verification),
                   "per_group_not_identical": {k: v for k, v in per_group.items()
                                               if v["found"] != v["bench_atoms"] or v["extra"]}}
    summary = scratch.provenance_summary()
    report["b"]["provenance_labels"] = dict(Counter(
        (s["label"] if not s["label"].startswith("llm_") else s["label"]) for s in summary.values()))
    scratch.close()
    catalog.close()
    return report


# ------------------------------------------------------------------------- extras: intra groups, daily changes


def _pair_rows(flagged: Path, strength: str = "likely") -> list[dict[str, Any]]:
    return [{"event_a": r["a"], "event_b": r["b"], "strength": r["strength"], "relation": r.get("relation") or ""}
            for r in json.loads(flagged.read_text()) if r["strength"] == strength]


def intra_report(db_path: Path, now: datetime) -> dict[str, Any]:
    """How many intra-event groups production builds on ``db_path`` and what they would cost in calls."""
    from apab.config import Settings
    from apab.discovery.benchmark import ReadOnlyCatalog
    from apab.discovery.candidates import DEFAULT_MAX_MARKETS_PER_GROUP, _intra_groups, load_events

    db = ReadOnlyCatalog(db_path, immutable=True)
    legacy = Settings()
    infos = load_events(db, legacy)
    groups = _intra_groups(infos, now, DEFAULT_MAX_MARKETS_PER_GROUP)
    d = legacy.discovery
    top = min(d.top_groups, len(groups))  # legacy: the best top_groups non-pair groups go to the top proposer
    out = {"db": str(db_path), "events_open": len(infos), "intra_groups": len(groups),
           "cumulative_event_groups": sum(1 for g in groups if g.details.get("bonus") == 10.0),
           "markets_in_intra_groups": sum(len(g.condition_ids) for g in groups),
           "calls_haiku_x4": 4 * len(groups),
           "calls_legacy_tiers": {"top (proposer_model x top_proposer_runs)": top * d.top_proposer_runs,
                                  "bulk (Haiku x proposer_runs)": (len(groups) - top) * d.proposer_runs}}
    db.close()
    return out


def _groups(db: Any, settings: Any, rows: Sequence[Mapping[str, Any]], now: datetime) -> tuple[dict[str, Any], dict]:
    from apab.discovery.candidates import (
        DEFAULT_MAX_MARKETS_PER_GROUP,
        _pair_groups,
        load_events,
        rules_fingerprint,
    )

    infos = load_events(db, settings)
    out: dict[str, Any] = {}
    for g in _pair_groups(infos, rows, now, DEFAULT_MAX_MARKETS_PER_GROUP):
        events = {e: infos[e].event for e in g.event_ids}
        ms = {m.condition_id: m for e in g.event_ids for m in infos[e].markets}
        out[g.key] = {"pair": "|".join(sorted(g.event_ids)),
                      "members": {c: rules_fingerprint(ms[c], events[ms[c].event_id].description) for c in g.condition_ids}}
    return out, infos


def daily_report(old_path: Path, new_path: Path, flagged: Path, now_old: datetime) -> dict[str, Any]:
    """Pair groups of the flagged likely pairs that a run on ``new_path`` would ask again after a
    complete pass on ``old_path``, by cause, plus an estimate of new pairs per day."""
    from apab.discovery.benchmark import ReadOnlyCatalog

    settings = profile_settings()
    rows = _pair_rows(flagged)
    old_db, new_db = ReadOnlyCatalog(old_path, immutable=True), ReadOnlyCatalog(new_path, immutable=True)
    old, old_infos = _groups(old_db, settings, rows, now_old)
    new, new_infos = _groups(new_db, settings, rows, now_old)
    old_members: dict[str, dict[str, str]] = defaultdict(dict)  # pair -> every member of its old groups
    for v in old.values():
        old_members[v["pair"]].update(v["members"])
    causes: Counter[str] = Counter()
    for key, v in new.items():
        if key in old:
            continue
        before = old_members.get(v["pair"])
        if not before:
            causes["pair new to the groups (an event gained its first candidate markets)"] += 1
        elif any(c not in before for c in v["members"]):
            causes["new member"] += 1
        elif any(before[c] != h for c, h in v["members"].items()):
            causes["rules changed"] += 1
        else:
            covered = any(all(c in o["members"] and o["members"][c] == h for c, h in v["members"].items())
                          for o in old.values() if o["pair"] == v["pair"])
            causes["closed member only: skipped as seen: subset" if covered
                   else "closed member only: parts re-cut (asked again)"] += 1
    # new pairs: groups of the snapshot's likely pairs with an event first listed in the last 3 days
    first_listed: dict[str, datetime] = {}
    for eid, info in old_infos.items():
        times = [t for m in info.markets if (t := _iso(m.created_at)) is not None]
        if times:
            first_listed[eid] = min(times)
    recent = {e for e, t in first_listed.items() if now_old - timedelta(days=3) <= t <= now_old}
    recent_groups = sum(1 for v in old.values() if set(v["pair"].split("|")) & recent)
    new_events = [e for e in new_infos if e not in old_infos]
    days = (_db_time(new_db) - _db_time(old_db)).total_seconds() / 86400 if _db_time(new_db) and _db_time(old_db) else 3.0
    out = {"old": str(old_path), "new": str(new_path), "days_apart": round(days, 2),
           "likely_pairs": len(rows), "groups_old": len(old), "groups_new": len(new),
           "groups_gone": sum(1 for k in old if k not in new),
           "changed_groups_by_cause": dict(causes),
           "per_day": {k: round(v / days, 1) for k, v in causes.items()},
           "new_pairs_estimate": {"snapshot_events_first_listed_in_last_3_days": len(recent),
                                  "their_likely_pair_groups": recent_groups,
                                  "per_day": round(recent_groups / 3, 1),
                                  "open_events_new_in_second_catalog": len(new_events)}}
    old_db.close()
    new_db.close()
    return out


def _iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def _db_time(db: Any) -> datetime | None:
    row = db.conn.execute("SELECT MAX(updated_at) FROM markets").fetchone()
    return _iso(row[0]) if row and row[0] else None


# ------------------------------------------------------------------------- main


def _print(report: Mapping[str, Any]) -> None:
    print(json.dumps(report, indent=1, default=str))


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--sample", type=Path, default=DEFAULT_SAMPLE)
    ap.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG)
    ap.add_argument("--work", type=Path, default=None, help="scratch directory (default: a new temporary one)")
    ap.add_argument("--out", type=Path, default=None, help="write the report as JSON")
    ap.add_argument("--extra", type=Path, default=None, help="second catalog: intra-event groups and daily changes")
    ap.add_argument("--flagged", type=Path, default=DEFAULT_FLAGGED)
    ap.add_argument("--skip-parity", action="store_true", help="only the --extra part")
    args = ap.parse_args(argv)
    work = args.work or Path(tempfile.mkdtemp(prefix="apab-parity-"))
    work.mkdir(parents=True, exist_ok=True)
    report: dict[str, Any] = {}
    if not args.skip_parity:
        report["parity"] = run_parity(args.sample, args.catalog, work)
    if args.extra is not None:
        from apab.discovery.benchmark import load_gold, parse_time

        now = parse_time(load_gold(str(args.sample / "pairs" / "gold.json")).as_of) or datetime.now(UTC)
        report["intra_new"] = intra_report(args.extra, now)
        report["intra_old"] = intra_report(args.catalog, now)
        report["daily"] = daily_report(args.catalog, args.extra, args.flagged, now)
    if args.out is not None:
        args.out.write_text(json.dumps(report, indent=1, default=str) + "\n")
    _print(report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
