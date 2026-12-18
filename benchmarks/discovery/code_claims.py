"""Write what the code layer finds in each group of a gold set (code ladders, price links, number
links) as proposer-style relationships, so the "+ code" columns can be scored without the
markets' rules text.

The code layer reads the full rules of each market. The gold files in this repository hold the
markets' ids and questions but not their rules (Polymarket's text, not redistributed here), so
this script runs on a gold file WITH the rules and its output, `code_claims.json`, is what
`table.py` and the tests read. The output holds only this project's relationships: titles,
market refs, aliases and constraints.

    PYTHONPATH=src python benchmarks/discovery/code_claims.py OUT.json NAME=GOLD.json [NAME=GOLD.json ...]
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from apab.config import Settings
from apab.discovery import benchmark as bm
from apab.discovery.ladders import find_ladders
from apab.discovery.numbers import find_number_links
from apab.discovery.prices import find_price_links

FORMAT = "apab-discovery-code-claims"


def code_relationships(gold: bm.GoldSet, settings: Settings) -> dict[str, list[dict]]:
    """group id -> the code layer's relationships over the group's refs, as ``benchmark.score``
    computes them with ``code=True`` (same finders, same settings, the gold's ``as_of`` as now)."""
    now = bm.parse_time(gold.as_of)
    finders = [find_ladders, *([find_price_links] if settings.discovery.code_price_links else []),
               *([find_number_links] if settings.discovery.code_number_links else [])]
    out: dict[str, list[dict]] = {}
    for g in gold.groups:
        cid_to_ref = {m.condition_id: ref for ref, m in g.refs.items()}
        rels = []
        for finder in finders:
            for rel in finder(g.markets, g.events_by_id, settings, now=now).relationships:
                rels.append({"title": rel.title,
                             "markets": [{"ref": cid_to_ref[rm.condition_id], "alias": rm.alias} for rm in rel.markets],
                             "constraints": list(rel.constraints)})
        out[g.id] = rels
    return out


def load(path: str | Path, name: str) -> dict[str, dict[tuple[str, int], bm.Reply]]:
    """The stored claims of gold set ``name`` as a reply config named ``code`` (one run), ready
    to be merged into ``load_replies``'s result and scored with ``code=False``."""
    data = json.loads(Path(path).read_text())
    if data.get("format") != FORMAT:
        raise bm.BenchmarkError(f"{path}: not an {FORMAT} file")
    groups = data["gold_sets"][name]["groups"]
    return {bm.CODE_CONFIG: {(gid, 1): bm.Reply(gid, bm.CODE_CONFIG, 1, rels) for gid, rels in groups.items()}}


def main() -> None:
    if len(sys.argv) < 3:
        raise SystemExit(__doc__)
    settings = Settings()
    out = {"format": FORMAT, "version": 1,
           "notes": "The code layer's relationships per group (code ladders, price links, number links), "
                    "computed on the gold files with the markets' rules; refs are the group's M1..Mn.",
           "gold_sets": {}}
    for spec in sys.argv[2:]:
        name, path = spec.split("=", 1)
        gold = bm.load_gold(path)
        out["gold_sets"][name] = {"as_of": gold.as_of, "groups": code_relationships(gold, settings)}
    Path(sys.argv[1]).write_text(json.dumps(out, indent=1, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
