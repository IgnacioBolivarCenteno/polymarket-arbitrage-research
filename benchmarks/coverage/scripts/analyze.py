"""Coverage audit, step 4: the cross-event relationships the proposer found in the flagged pairs, and
whether today's candidate grouping ever shows their markets together.

usage: analyze.py DB SLICE_DIR PAIRS_GOLD REPLIES_DIR
writes SLICE_DIR/relations.json and prints the coverage numbers.
A relationship = one atomic constraint whose markets come from both events of the pair. It is
"covered" when one current candidate group holds all of its markets.
"""
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

from apab.config import Settings
from apab.discovery.benchmark import Claim, implies, load_gold, load_replies, parse_proposal
from apab.discovery.candidates import _load_events, ranked_candidate_groups
from apab.logic.dsl import to_text, variables
from apab.storage.db import Database

db = Database(sys.argv[1])
slice_dir, gold_path, replies_dir = Path(sys.argv[2]), sys.argv[3], sys.argv[4]
strength = sys.argv[5] if len(sys.argv) > 5 else "likely"  # which screened pairs the gold file was drawn from
settings = Settings()
gold = load_gold(gold_path)
replies = load_replies(replies_dir, gold)

infos = _load_events(db, settings)
market_event = {m.condition_id: eid for eid, info in infos.items() for m in info.markets}
question = {m.condition_id: m.question for info in infos.values() for m in info.markets}
groups = ranked_candidate_groups(db, settings)
groups_of: dict[str, set[int]] = defaultdict(set)
for gi, g in enumerate(groups):
    for c in g.condition_ids:
        groups_of[c].add(gi)

relations, per_pair = [], {}
stats = Counter()
for g in gold.groups:
    refs = g.refs
    cid = {r: m.condition_id for r, m in refs.items()}
    atoms: list[Claim] = []
    answered = False
    for by_key in replies.values():
        for (gid, _), reply in by_key.items():
            if gid != g.id or reply.error:
                continue
            answered = True
            for proposal in reply.proposals or []:
                claim, _ = parse_proposal(proposal, set(refs))
                if claim is None:
                    stats["malformed proposals"] += 1
                    continue
                for node in claim.nodes:
                    atom = Claim((node,), frozenset(variables(node)), "", None)
                    if not any(implies([x], atom) is True and implies([atom], x) is True for x in atoms):
                        atoms.append(atom)
    stats["pairs answered"] += answered
    cross = []
    for atom in atoms:
        evs = {market_event[cid[r]] for r in atom.refs}
        if len(evs) < 2:
            stats["same-event claims"] += 1
            continue
        cids = sorted(cid[r] for r in atom.refs)
        shared = set.intersection(*(groups_of[c] for c in cids)) if all(c in groups_of for c in cids) else set()
        cross.append({"pair": g.extra.get("pair"), "group": g.id, "constraint": to_text(atom.nodes[0]),
                      "markets": {r: question[cid[r]] for r in sorted(atom.refs)}, "cids": cids,
                      "covered": bool(shared)})
    per_pair[g.id] = {"pair": g.extra.get("pair"), "titles": [e.title for e in g.events], "cross": len(cross),
                      "covered": sum(r["covered"] for r in cross), "together": g.extra.get("together"),
                      "answered": answered}
    relations += cross

# the same relationship can come out of two pairs' prompts only if the pairs share both events: they do not
(slice_dir / ("relations.json" if strength == "likely" else f"relations_{strength}.json")).write_text(json.dumps({"relations": relations, "pairs": per_pair}, indent=1))
with_rel = [p for p in per_pair.values() if p["cross"]]
print(dict(stats))
print(f"pairs checked {len(per_pair)}; with at least one cross-event relationship {len(with_rel)}; "
      f"of those, fully covered today {sum(p['covered'] == p['cross'] for p in with_rel)}, "
      f"partly {sum(0 < p['covered'] < p['cross'] for p in with_rel)}, not at all {sum(p['covered'] == 0 for p in with_rel)}")
print(f"cross-event relationships {len(relations)}; covered today {sum(r['covered'] for r in relations)} "
      f"({100 * sum(r['covered'] for r in relations) / max(1, len(relations)):.0f}%)")
for p in sorted(with_rel, key=lambda p: -(p["cross"] - p["covered"]))[:25]:
    print(f"  {p['cross'] - p['covered']:3d} missed of {p['cross']:3d} | {p['titles'][0][:48]} <> {p['titles'][1][:48]}")

# sampled slices: confirmation rate per stratum (pair grouped together today or not) and the estimate for the
# whole list of likely pairs (SLICE_DIR/pairs.json)
if any(p["together"] is not None for p in per_pair.values()):
    likely = [p for p in json.loads((slice_dir / "pairs.json").read_text()) if p["strength"] == strength]
    est = {}
    for flag in (True, False):
        mine = [p for p in per_pair.values() if p["together"] is flag and p["answered"]]
        ok = [p for p in mine if p["cross"]]
        total = sum(1 for p in likely if p["together"] is flag)
        rate = len(ok) / max(1, len(mine))
        est[flag] = total * rate
        print(f"stratum together={flag}: {total} {strength} pairs, sampled {len(mine)}, confirmed {len(ok)} ({100 * rate:.0f}%), "
              f"relationships in confirmed pairs {sum(p['cross'] for p in ok)} (covered {sum(p['covered'] for p in ok)}) "
              f"-> about {est[flag]:.0f} confirmed pairs in the slice")
    print(f"estimated share of confirmed pairs that today's grouping shows together: "
          f"{100 * est[True] / max(1e-9, est[True] + est[False]):.0f}% ({est[True]:.0f} of {est[True] + est[False]:.0f})")
