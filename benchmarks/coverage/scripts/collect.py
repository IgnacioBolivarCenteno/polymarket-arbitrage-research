"""Coverage audit, step 2: merge the screening outputs of a slice into candidate event pairs and
mark, for each pair, what today's candidate grouping does with it.

usage: collect.py DB SLICE_DIR TASK_OUTPUT...
writes SLICE_DIR/pairs.json: [{a, b, sources: {config: flags}, strength, relations, tfidf, rank_a_in_b,
rank_b_in_a, together: bool (both events have a market in one current candidate group)}]
"""
import json
import sys
from collections import defaultdict
from pathlib import Path

from apab.config import Settings
from apab.discovery.candidates import (
    _load_events,
    cosine_neighbours,
    event_document,
    inverted_index,
    ranked_candidate_groups,
    tfidf_vectors,
)
from apab.storage.db import Database

db = Database(sys.argv[1])
slice_dir = Path(sys.argv[2])
settings = Settings()
events = json.loads((slice_dir / "events.json").read_text())["events"]
by_id = {e["id"]: e for e in events}

found: dict[tuple[str, str], dict] = {}
files_per_config: dict[str, int] = defaultdict(int)
bad = 0
for task_file in sys.argv[3:]:
    raw = Path(task_file).read_text()
    d = json.loads(raw[raw.find("{"):])
    d = d.get("result") or d
    for r in d["results"]:
        files_per_config[r["config"]] += 1
        for p in r["pairs"] or []:
            a, b = p["a"].strip().upper(), p["b"].strip().upper()
            if a not in by_id or b not in by_id or a == b:
                bad += 1
                continue
            key = (min(a, b), max(a, b))
            item = found.setdefault(key, {"a": key[0], "b": key[1], "sources": defaultdict(int), "strength": "possible",
                                          "relations": []})
            item["sources"][r["config"]] += 1
            if p["strength"] == "likely":
                item["strength"] = "likely"
            if len(item["relations"]) < 3:
                item["relations"].append(f"{r['config']}: {p['relation']}")

infos = _load_events(db, settings)
docs = {eid: event_document(info.event, info.markets) for eid, info in sorted(infos.items())}
vectors = tfidf_vectors(docs)
index = inverted_index(vectors)
market_event = {m.condition_id: eid for eid, info in infos.items() for m in info.markets}
together: set[tuple[str, str]] = set()
groups = ranked_candidate_groups(db, settings)
for g in groups:
    evs = sorted({market_event[c] for c in g.condition_ids if c in market_event})
    for i, x in enumerate(evs):
        for y in evs[i + 1:]:
            together.add((x, y))
print("catalog:", len(infos), "events;", len(groups), "candidate groups;", len(together), "event pairs share a group")

neighbours: dict[str, dict[str, float]] = {}


def near(eid: str) -> dict[str, float]:
    if eid not in neighbours:
        neighbours[eid] = cosine_neighbours(vectors, eid, index) if vectors.get(eid) else {}
    return neighbours[eid]


def rank(of: str, among: str) -> int | None:
    """Place of ``of`` among the neighbours of anchor ``among`` (1 = most similar)."""
    sims = near(among)
    if of not in sims:
        return None
    order = sorted(sims.items(), key=lambda x: (-x[1], x[0]))
    return 1 + [e for e, _ in order].index(of)


out = []
for key, item in sorted(found.items()):  # noqa: B007 (sorted by key, the key itself is in item)
    ea, eb = by_id[item["a"]]["event_id"], by_id[item["b"]]["event_id"]
    item["sources"] = dict(item["sources"])
    item["tfidf"] = round(near(ea).get(eb, 0.0), 3)
    item["rank_b_for_a"], item["rank_a_for_b"] = rank(eb, ea), rank(ea, eb)
    item["together"] = (min(ea, eb), max(ea, eb)) in together
    item["titles"] = [by_id[item["a"]]["title"], by_id[item["b"]]["title"]]
    out.append(item)
(slice_dir / "pairs.json").write_text(json.dumps(out, indent=1))

configs = sorted(files_per_config)
print("files per config:", dict(files_per_config), "| unusable pair entries:", bad)
print("candidate event pairs:", len(out), "| likely:", sum(p["strength"] == "likely" for p in out))
for c in configs:
    mine = [p for p in out if c in p["sources"]]
    print(f"  {c}: {len(mine)} pairs, likely {sum(p['strength'] == 'likely' for p in mine)}, "
          f"together today {sum(p['together'] for p in mine)}")
for i, c in enumerate(configs):
    for d2 in configs[i + 1:]:
        both = sum(1 for p in out if c in p["sources"] and d2 in p["sources"])
        print(f"  both {c} and {d2}: {both}")
print("together today:", sum(p["together"] for p in out), "of", len(out),
      "| tfidf >= 0.3:", sum(p["tfidf"] >= 0.3 for p in out),
      "| in each other's top 3:", sum(1 for p in out if (p["rank_b_for_a"] or 99) <= 3 or (p["rank_a_for_b"] or 99) <= 3))
