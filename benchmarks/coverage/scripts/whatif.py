"""Coverage audit, step 5: which simple changes of the candidate grouping would have shown the confirmed
related event pairs together, and how many event pairs each would put in front of a proposer.

usage: whatif.py DB SLICE_DIR [SLICE_DIR...]
Uses SLICE_DIR/pairs.json (similarity and neighbour ranks of every screened pair) and
SLICE_DIR/relations.json (which checked pairs have a confirmed cross-event relationship). Sampled
slices are weighted back to their full list of likely pairs.
"""
import json
import sys
from pathlib import Path

from apab.config import Settings
from apab.discovery.candidates import (
    _load_events,
    cosine_neighbours,
    event_document,
    inverted_index,
    tfidf_vectors,
)
from apab.storage.db import Database

db = Database(sys.argv[1])
infos = _load_events(db, Settings())
docs = {eid: event_document(info.event, info.markets) for eid, info in sorted(infos.items())}
vectors = tfidf_vectors(docs)
index = inverted_index(vectors)

confirmed = []  # (weight, tfidf, best rank, together today, slice)
for d in map(Path, sys.argv[2:]):
    pairs = {(p["a"], p["b"]): p for p in json.loads((d / "pairs.json").read_text())}
    checked = json.loads((d / "relations.json").read_text())["pairs"]
    likely = [p for p in pairs.values() if p["strength"] == "likely"]
    sampled = any(c.get("together") is not None for c in checked.values())
    for c in checked.values():
        p = pairs[tuple(c["pair"])]
        if not c["cross"]:
            continue
        if sampled:
            stratum = [x for x in likely if x["together"] is p["together"]]
            n = sum(1 for x in checked.values() if pairs[tuple(x["pair"])]["together"] is p["together"])
            weight = len(stratum) / n
        else:
            weight = 1.0
        rank = min(p["rank_b_for_a"] or 10 ** 6, p["rank_a_for_b"] or 10 ** 6)
        confirmed.append((weight, p["tfidf"], rank, p["together"], d.name))
total = sum(w for w, *_ in confirmed)
print(f"confirmed related event pairs: {len(confirmed)} checked, weighted total {total:.0f}")
for name in sorted({c[4] for c in confirmed}):
    mine = [c for c in confirmed if c[4] == name]
    w = sum(c[0] for c in mine)
    print(f"  {name}: weighted {w:.0f}, together today {100 * sum(c[0] for c in mine if c[3]) / w:.0f}%")
print(f"together today (all slices): {100 * sum(w for w, _, _, t, _ in confirmed if t) / total:.0f}%")

# catalog-wide workload of each rule: distinct event pairs it would put together
ranked = {}
for eid in sorted(infos):
    sims = cosine_neighbours(vectors, eid, index) if vectors.get(eid) else {}
    ranked[eid] = sorted(sims.items(), key=lambda x: (-x[1], x[0]))


def workload(threshold: float, k: int | None) -> int:
    seen = set()
    for eid, order in ranked.items():
        for other, s in (order if k is None else order[:k]):
            if s < threshold:
                break
            seen.add((min(eid, other), max(eid, other)))
    return len(seen)


print("\nrule (pair shown together if similarity >= t and within the top k neighbours of either event)")
print(f"{'t':>5} {'k':>5} {'confirmed pairs shown':>22} {'event pairs in catalog':>23}")
for t, k in [(0.3, 3), (0.3, 5), (0.3, 10), (0.3, 20), (0.3, None), (0.2, 10), (0.2, 20), (0.2, None),
             (0.1, 10), (0.1, 20), (0.1, 50), (0.1, None), (0.05, 50), (0.05, None), (0.0, 20), (0.0, 50), (0.0, 100)]:
    hit = sum(w for w, s, r, _, _ in confirmed if s >= t and s > 0 and (k is None or r <= k))
    print(f"{t:5.2f} {str(k or 'all'):>5} {100 * hit / total:21.0f}% {workload(t, k):23,d}")
