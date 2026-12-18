"""Read-only: would the title screen put two events in front of the screener together?

    python scripts/screen_pair_check.py --config CONFIG CONDITION_ID_A CONDITION_ID_B
    python scripts/screen_pair_check.py --config CONFIG --survey

Opens the catalog read-only, loads the events as the screen does (``load_events``), and prints for
the two markets' events: the line the screener reads, whether each event is recorded as screened
and when, the similarity the plan measures between them (they share a call when they sit in the
same block, or when it is at least ``discovery.screen_min_similarity``), how many screened events
each is that similar to, and the stored ``screen_pairs`` rows that hold either. Writes nothing.

``--survey``: every cross-event relationship of the catalog whose markets lie in exactly two events
the screen reads, by who found it (``source``): how its pair of events stands with the screen
(flagged likely / possible / not flagged) and how similar the two events are by the plan's
measure. The relationships found WITHOUT the screen (the code layer, an import) are a sample of
real related pairs: the share of them the screen did not flag "likely", and the share below the
similarity at which two blocks meet, is what the screen cannot show the proposer.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict

from apab.config import load_settings
from apab.discovery.candidates import cosine_neighbours, inverted_index, load_events, tfidf_vectors
from apab.discovery.screen import event_line, screen_document
from apab.storage.db import Database


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("condition_ids", nargs="*")
    ap.add_argument("--survey", action="store_true")
    args = ap.parse_args()
    if not args.survey and len(args.condition_ids) != 2:
        ap.error("two condition ids, or --survey")
    settings = load_settings(args.config)
    db = Database.reader(settings.general.db_path)
    d = settings.discovery
    print(f"screen: block {d.screen_block_size}, min similarity {d.screen_min_similarity}, min strength "
          f"{d.screen_min_strength}, runs {d.screen_runs}")
    infos = load_events(db, settings)
    of_market = {m.condition_id: eid for eid, info in infos.items() for m in info.markets}
    rows = {str(r["event_id"]): str(r["screened_at"]) for r in db._query("SELECT event_id, screened_at FROM screen_events")}
    print(f"events the screen reads now: {len(infos)}; recorded as screened: {len(rows)}")
    eids = []
    for cid in args.condition_ids:
        eid = of_market.get(cid)
        if eid is None:
            hit = db._query("SELECT event_id FROM markets WHERE condition_id = ?", (cid,))
            print(f"{cid}: NOT among the events the screen reads"
                  + (f" (in the catalog under event {hit[0][0]}: closed, or not tradeable, or taker-delayed)" if hit
                     else " (not in the catalog)"))
            continue
        eids.append(eid)
        info = infos[eid]
        print(f"{cid}: event {eid}, screened_at {rows.get(eid, 'NOT SCREENED')}")
        print("   line: " + event_line(eid, info.event, info.markets))
    if len(eids) == 2 and eids[0] != eids[1]:
        vectors = tfidf_vectors({e: screen_document(i.event, i.markets) for e, i in sorted(infos.items())})
        index = inverted_index(vectors)
        a, b = eids
        na, nb = cosine_neighbours(vectors, a, index), cosine_neighbours(vectors, b, index)
        print(f"similarity between the two events: {na.get(b, 0.0):.3f} (they meet across blocks at >= "
              f"{d.screen_min_similarity})")
        for e, n in ((a, na), (b, nb)):
            close = [x for x, s in n.items() if s >= d.screen_min_similarity]
            print(f"   event {e}: {len(close)} events at or above the similarity, {sum(1 for x in close if x in rows)} "
                  "of them screened")
        lo, hi = sorted(eids)
        pair = db._query("SELECT * FROM screen_pairs WHERE event_a = ? AND event_b = ?", (lo, hi))
        print("screen_pairs row for the pair: " + (str(dict(pair[0])) if pair else "NONE"))
    for e in eids:
        got = db._query("SELECT * FROM screen_pairs WHERE event_a = ? OR event_b = ? ORDER BY updated_at", (e, e))
        print(f"screen_pairs rows holding event {e}: {len(got)}")
        for r in got[:12]:
            other = r["event_b"] if r["event_a"] == e else r["event_a"]
            title = infos[other].event.title if other in infos else "(not read now)"
            print(f"   {r['strength']:9} flags {r['flags']} with {other} | {title[:70]} | {str(r['relation'])[:90]}")
    if args.survey:
        survey(db, infos, of_market, d.screen_min_similarity)
    counts = db._query("SELECT strength, COUNT(*) AS n FROM screen_pairs GROUP BY strength")
    print("all screen_pairs by strength: " + ", ".join(f"{r['strength']} {r['n']}" for r in counts))
    db.close()
    return 0


BINS = ((0.05, "<0.05"), (0.1, "0.05-0.1"), (0.2, "0.1-0.2"), (0.5, "0.2-0.5"), (2.0, ">=0.5"))


def survey(db: Database, infos: dict, of_market: dict[str, str], min_similarity: float) -> None:
    vectors = tfidf_vectors({e: screen_document(i.event, i.markets) for e, i in sorted(infos.items())})
    index = inverted_index(vectors)
    flagged = {(str(r["event_a"]), str(r["event_b"])): str(r["strength"])
               for r in db._query("SELECT event_a, event_b, strength FROM screen_pairs")}
    members: dict[str, set[str]] = defaultdict(set)
    for r in db._query("SELECT rm.relationship_id, rm.condition_id FROM relationship_markets rm JOIN relationships r "
                       "ON r.id = rm.relationship_id WHERE r.kind = 'cross_event'"):
        members[str(r[0])].add(of_market.get(str(r[1]), "?"))
    meta = {str(r["id"]): (str(r["source"]), str(r["status"]))
            for r in db._query("SELECT id, source, status FROM relationships WHERE kind = 'cross_event'")}
    near_cache: dict[str, dict[str, float]] = {}
    table: dict[str, Counter[str]] = defaultdict(Counter)
    pairs_seen: dict[str, set[tuple[str, str]]] = defaultdict(set)
    skipped = Counter()
    for rid, evs in members.items():
        source = meta.get(rid, ("?", "?"))[0]
        group = source.split(":")[0] + (":" + source.split(":")[1] if source.startswith("import:") else "")
        if "?" in evs:
            skipped["a market the screen does not read now"] += 1
            continue
        if len(evs) != 2:
            skipped[f"{len(evs)} events"] += 1
            continue
        a, b = sorted(evs)
        if (a, b) in pairs_seen[group]:
            continue  # each pair of events once per finder
        pairs_seen[group].add((a, b))
        if a not in near_cache:
            near_cache[a] = cosine_neighbours(vectors, a, index) if vectors.get(a) else {}
        sim = near_cache[a].get(b, 0.0)
        t = table[group]
        t["pairs of events"] += 1
        t["screen: " + flagged.get((a, b), "not flagged")] += 1
        t["similarity " + next(name for top, name in BINS if sim < top)] += 1
        t["below the meeting similarity"] += sim < min_similarity
    print(f"survey: cross-event relationships {len(members)}; left out: {dict(skipped)}")
    cols = ["pairs of events", "screen: likely", "screen: possible", "screen: not flagged", "below the meeting similarity",
            *("similarity " + name for _top, name in BINS)]
    for group in sorted(table):
        print(f"  found by {group}: " + "; ".join(f"{c} {table[group][c]}" for c in cols))


if __name__ == "__main__":
    raise SystemExit(main())
