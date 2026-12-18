"""Coverage audit, step 3: one benchmark group per flagged pair of events (both events' markets, full
data), as an apab-discovery-gold draft, so `apab discover benchmark export` writes the proposer prompts.

usage: make_pairs_gold.py DB SLICE_DIR OUT_JSON MAX_PER_EVENT STRENGTH[,STRENGTH]
"""
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

from apab.config import Settings
from apab.discovery.benchmark import GoldGroup, GoldSet, save_gold
from apab.discovery.candidates import _load_events
from apab.storage.db import Database

db, slice_dir, out, cap, strengths = sys.argv[1], Path(sys.argv[2]), sys.argv[3], int(sys.argv[4]), sys.argv[5].split(",")
infos = _load_events(Database(db), Settings())
events = {e["id"]: e for e in json.loads((slice_dir / "events.json").read_text())["events"]}
pairs = [p for p in json.loads((slice_dir / "pairs.json").read_text()) if p["strength"] in strengths]
if len(sys.argv) > 6:  # SAMPLE_PER_STRATUM [SEED]: a random sample of the pairs together today and of those not
    import random
    rng = random.Random(int(sys.argv[7]) if len(sys.argv) > 7 else 1)
    k = int(sys.argv[6])
    strata = {flag: [p for p in pairs if p["together"] is flag] for flag in (True, False)}
    print("strata:", {flag: len(v) for flag, v in strata.items()}, "sample per stratum", k)
    pairs = sorted((p for v in strata.values() for p in rng.sample(v, min(k, len(v)))), key=lambda p: (p["a"], p["b"]))
groups, index, cut = [], {}, 0
for n, p in enumerate(pairs, 1):
    gid = f"x{n:03d}"
    markets, evs = [], []
    for side in (p["a"], p["b"]):
        info = infos[events[side]["event_id"]]
        cut += len(info.markets) > cap
        markets += info.markets[:cap]
        evs.append(info.event)
    groups.append(GoldGroup(id=gid, kind="pair", markets=markets, events=evs,
                            extra={"pair": [p["a"], p["b"]], "event_ids": [e.event_id for e in evs],
                                   "together": p["together"]}))
    index[gid] = {"a": p["a"], "b": p["b"], "markets": len(markets), "together": p["together"]}
now = datetime.now(UTC).isoformat()
save_gold(GoldSet(name=f"coverage_{slice_dir.name}", created=now[:10], groups=groups, as_of=now,
                  notes="coverage audit: one group per flagged pair of events"), out)
sizes = sorted(v["markets"] for v in index.values())
print(len(groups), "groups; markets per group min/median/max", sizes[0], sizes[len(sizes) // 2], sizes[-1],
      "| event sides cut to", cap, "markets:", cut)
