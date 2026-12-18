"""Coverage audit, step 1: build a slice (all open events carrying one tag) and its screening files.

usage: slices.py DB OUT_DIR BLOCK_SIZE TAG [TAG...]     (one slice per TAG, in OUT_DIR/<slug>/)

Writes events.json (the slice: E-ids, catalog ids, titles, markets), all.txt (every event, one
line each) and blocks/p_<i>_<j>.txt (blocks i and j of BLOCK_SIZE events: every pair of events
of the slice shares at least one of these files).
"""
import json
import re
import sys
from pathlib import Path

from apab.config import Settings
from apab.discovery.candidates import _load_events
from apab.storage.db import Database

MAX_ITEMS = 14

db_path, out_root, block = sys.argv[1], Path(sys.argv[2]), int(sys.argv[3])
infos = _load_events(Database(db_path), Settings())


def one(text: str) -> str:
    return " ".join(str(text or "").split())


def line(eid: str, info) -> str:
    e, ms = info.event, info.markets
    if len(ms) == 1 and not e.neg_risk:
        q = one(ms[0].question)
        body = "1 market" + ("" if q.lower() == one(e.title).lower() else f": {q}")
    else:
        items = [one(m.group_item_title) or one(m.question) for m in ms]
        shown = "; ".join(items[:MAX_ITEMS]) + (f"; (+{len(items) - MAX_ITEMS} more)" if len(items) > MAX_ITEMS else "")
        kind = "outcome list, at most one resolves YES" if e.neg_risk else "separate yes/no markets"
        body = f"{len(ms)} markets ({kind}): {shown}"
        if not e.neg_risk and items and all(i == items[0] for i in items):
            body = f"{len(ms)} markets ({kind}): " + "; ".join(one(m.question) for m in ms[:MAX_ITEMS])
    end = (e.end_date or ms[0].end_date or "")[:10]
    return f"{eid} | {one(e.title)} | ends {end or '?'} | {body}"


HEAD = """EVENTS (id | title | end date | its markets). Each market is a yes/no question; an "outcome list"
event has one market per listed outcome.
"""

for tag in sys.argv[4:]:
    chosen = sorted((i for i in infos.values() if tag in i.event.tags), key=lambda i: i.event.event_id)
    out = out_root / re.sub(r"[^a-z0-9]+", "_", tag.lower()).strip("_")
    (out / "blocks").mkdir(parents=True, exist_ok=True)
    events, lines = [], []
    for n, info in enumerate(chosen, 1):
        eid = f"E{n:03d}"
        events.append({"id": eid, "event_id": info.event.event_id, "title": info.event.title,
                       "neg_risk": info.event.neg_risk, "liquidity": info.event.liquidity,
                       "markets": [{"cid": m.condition_id, "question": m.question,
                                    "item": m.group_item_title} for m in info.markets]})
        lines.append(line(eid, info))
    (out / "events.json").write_text(json.dumps({"tag": tag, "events": events}, indent=1))
    (out / "all.txt").write_text(HEAD + "\n".join(lines) + "\n")
    blocks = [lines[i:i + block] for i in range(0, len(lines), block)]
    files = 0
    for i in range(len(blocks)):
        for j in range(i + 1, len(blocks)):
            (out / "blocks" / f"p_{i:02d}_{j:02d}.txt").write_text(HEAD + "\n".join(blocks[i] + blocks[j]) + "\n")
            files += 1
    if len(blocks) == 1:
        (out / "blocks" / "p_00_00.txt").write_text(HEAD + "\n".join(blocks[0]) + "\n")
        files = 1
    chars = sum(len(x) for x in lines)
    print(f"{tag}: {len(events)} events, {sum(len(e['markets']) for e in events)} markets, {len(blocks)} blocks, "
          f"{files} block files, listing {chars:,} chars")
