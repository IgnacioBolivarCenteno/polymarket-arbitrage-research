"""Print the README's result table for one gold set: per configuration the recall of each run,
of the first 1, 2 and 3 runs united with the code layer, and the mistakes (trap hits) of each
of those unions.

`apab discover benchmark score` unions all runs of a configuration; this script scores the first
N runs as well, with the same scorer (apab.discovery.benchmark.score). The code layer reads the
markets' rules, which the gold files here do not hold, so its relationships come from
`code_claims.json` (written by `code_claims.py` on the gold files with the rules) and are scored
as the config "code", exactly as `score(..., code=True)` scores them.

    PYTHONPATH=src python benchmarks/discovery/table.py \
        --gold benchmarks/discovery/gold_v2.json --replies /tmp/apab-bench/replies/gold_v2
"""

from __future__ import annotations

import argparse
from pathlib import Path

import code_claims

from apab.discovery import benchmark as bm

HERE = Path(__file__).resolve().parent


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--gold", type=Path, required=True)
    ap.add_argument("--replies", type=Path, required=True, help="Directory with one sub-directory per config.")
    ap.add_argument("--code-claims", type=Path, default=HERE / "code_claims.json",
                    help="The code layer's relationships per group (default: code_claims.json next to this script).")
    args = ap.parse_args()

    gold = bm.load_gold(args.gold)
    replies = bm.load_replies(args.replies, gold)
    code = code_claims.load(args.code_claims, gold.name)

    def with_code(reps: dict) -> dict:
        return bm.score(gold, {**reps, **code}, unions=[[name, bm.CODE_CONFIG] for name in sorted(reps)],
                        code=False)

    full = with_code(replies)
    total = full["gold"]["gold"]
    found_code = full["configs"][bm.CODE_CONFIG]

    def pct(found: int) -> str:
        return f"{found / total:.0%}"

    print(f"{gold.name}: {total} gold, {full['gold']['traps']} traps")
    print(f"code layer alone: {pct(found_code['found'][0])} ({found_code['found'][0]}), "
          f"mistakes {found_code['mistakes'][0]}")
    print("| config | one run (each) | 1 run + code | 2 runs + code | 3 runs + code | mistakes (1/2/3 runs + code) |")
    print("|---|---|---|---|---|---|")
    for name, rep in full["configs"].items():
        if name == bm.CODE_CONFIG:
            continue
        cells, mistakes = [], []
        for n in range(1, rep["repeats"] + 1):
            subset = {name: {key: r for key, r in replies[name].items() if key[1] <= n}}
            u = with_code(subset)["unions"][f"{name}+{bm.CODE_CONFIG}"]
            cells.append(f"{pct(u['found'])} ({u['found']})")
            mistakes.append(str(u["mistakes"]))
        cells += [""] * (3 - len(cells))
        runs = ", ".join(f"{pct(f)} ({f})" for f in rep["found"])
        if rep["repeats"] > 1:
            runs += f"; mean {rep['recall_mean']:.0%}"
        print(f"| {name} | {runs} | " + " | ".join(cells) + f" | {'/'.join(mistakes)} |")


if __name__ == "__main__":
    main()
