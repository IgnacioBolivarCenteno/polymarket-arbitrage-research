# Discovery benchmark

**What it measures.** The discovery pipeline shows a proposer model a group of Polymarket markets
(with their full rules) and asks for the logical relationships between them: implications,
"at most one", "exactly one", equivalences. This benchmark measures, on fixed groups with a
known answer (a gold set), how many of the true relationships a proposer configuration finds
(recall) and how many false ones it asserts (mistakes). A proposal counts as finding a gold item
when the proposals imply it (`apab.discovery.benchmark.implies`), so a model need not use the
same wording or the same split into constraints.

**Headline result** (gold_v2: 30 groups, 180 markets, 102 gold relationships, no sports). The
code layer alone finds 72%. Two Haiku runs plus the code layer find 95% with no mistake, one
Sonnet run 98%, one Opus run 100%. The product sends the bulk of the groups to Haiku with the
code layer and the top-ranked ones to Sonnet.

**Data.** The files hold the markets' ids, questions, outcome names, dates and flags, and the
gold relationships. The rules text the models read is Polymarket's and is not redistributed here;
it can be fetched from Polymarket's public catalog API by condition id while the markets are
listed. The reply files keep what the scorer reads (titles, market refs, aliases, constraints,
confidence); the models' free-text reasoning, edge cases, risks and notes are left out.

**Reproduce** (no model call; a few seconds):

```sh
mkdir -p /tmp/apab-bench && tar -xJf benchmarks/discovery/replies.tar.xz -C /tmp/apab-bench
apab discover benchmark score --gold benchmarks/discovery/gold_v2.json \
    --replies /tmp/apab-bench/replies/gold_v2 --no-code
PYTHONPATH=src python benchmarks/discovery/table.py \
    --gold benchmarks/discovery/gold_v2.json --replies /tmp/apab-bench/replies/gold_v2
PYTHONPATH=src python benchmarks/discovery/table.py \
    --gold benchmarks/discovery/gold_v1.json --replies /tmp/apab-bench/replies/gold_v1_notes
PYTHONPATH=src python benchmarks/discovery/table.py \
    --gold benchmarks/discovery/gold_v1.json --replies /tmp/apab-bench/replies/gold_v1
```

`score --no-code` prints one row per configuration: the gold items found by each run, the union
of the first N runs, precision and mistakes (the "one run" column below). The code layer (code
ladders, price links, number links) reads the markets' rules, so on these files it must not run:
without `--no-code`, `score` runs it on empty rules and reports it finding nothing. `table.py`
scores the "+ code" columns with the code layer's relationships stored in `code_claims.json`
(computed once by `code_claims.py` on the gold files with the rules; scored exactly as
`score(..., code=True)` scores them) and prints the two result tables below; the last command
prints the first Haiku-against-Opus test. Every command prints exactly the numbers in the
tables below. `tests/test_discovery_benchmark.py` asserts the main ones.

## Files

| file | what it is |
|---|---|
| `gold_v2.json` | the gold set that matches production (format `apab-discovery-gold`, version 1; market and event descriptions empty) |
| `gold_v2_verdicts.json` | every claim pooled for gold_v2, with who proposed it and each judge's vote |
| `gold_v1.json` | the first gold set (half of it sports markets) |
| `replies.tar.xz` | 930 reply files: `replies/gold_v2/<config>/`, `replies/gold_v1/<config>/`, `replies/gold_v1_notes/<config>/`, one file per group and run (`<group>.r<k>.json`, format `apab-discovery-reply`) |
| `code_claims.json` | the code layer's relationships in each group of both gold sets (titles, refs, aliases, constraints) |
| `code_claims.py` | writes `code_claims.json` from gold files that hold the rules; `load()` reads it as the config "code" |
| `table.py` | prints the result tables (1, 2 and 3 runs united with the code layer) |

The replies ship as one archive because they are many small files. No reply file carries token
usage, so `score` prints no cost; the costs below come from the token counts of the runs, which
are not included. A trap's `counterexample` in the gold files and the judges' counterexamples in
`gold_v2_verdicts.json` are short summaries written for this repository; the judges' full texts
quote the rules and are not included.

## Gold sets

- **gold_v2**: 30 groups and 180 markets sampled from the catalog of 2026-11-09 with
  `apab discover benchmark sample` (seed 20261109), without markets that delay taker orders
  (production skips those). 102 gold relationships and 1 trap (a claim judged uncertain).
  Pooled gold: every distinct atomic claim of Opus x1, Sonnet x1, nine Haiku runs and the code
  ladders (121 claims) was judged by two independent Opus judges, a third on disagreement;
  valid -> gold, uncertain -> trap; items implied by a group's other gold items were then
  dropped. `gold_v2_verdicts.json` holds every claim with its votes. A pooled gold flatters the
  models that built the pool: what nobody proposed is not in it.
- **gold_v1**: 30 groups and 182 markets from the catalog of 2026-11-08, from a first
  Haiku-against-Opus test. About half the markets are sports markets that delay taker orders.
  87 gold relationships, 4 traps (claims judged invalid or uncertain, each with a
  counterexample) and 1 unknown claim. Gold = the first Haiku run's proposals (presumed valid)
  plus the Opus proposals judged valid; the file's `notes` and each item's `basis` say where
  each item comes from. Its replies saw "created: unknown" for every market.

All runs: effort medium, one agent per (group, run) that reads the exported prompt file and
answers through the reply schema.

## Results

Recall = gold items implied by the union of a configuration's claims. "+ code" adds the code
layer (code ladders, price links, number links; `code_claims.json`), which production always
runs first. Mistakes = traps implied.

### gold_v2 (102 gold, 1 trap; no sports): the set that matches production

"old line" and "new line" are two wordings of the metadata line of a market that is not
negRisk. The old line reads "no (independent binary market; it CAN resolve 50-50)"; with it
Haiku drops sound ladders (in one run it proposed nothing for a group, citing only that line).
The new line, the one the product uses, reads "no (independent binary market; it resolves 50-50
only as its rules say)". The prompt notes (`live_now`, `outcome_sets`, `shared_5050`) are
optional paragraphs of the proposer prompt (`discovery.prompt_notes`).

| configuration | one run (each) | 1 run + code | 2 runs + code | 3 runs + code | mistakes |
|---|---|---|---|---|---|
| code layer alone | 72% | | | | 0 |
| Haiku, live_now + outcome_sets, old line (`h_live_os`) | 85%, 65%, 76% | 88% | 92% | 93% | 1 |
| Haiku, live_now + outcome_sets, **new line** (`h_live_os_nr`) | 90%, 89%, 84% | 94% | **95%** | 97% | 0 |
| Haiku, all three notes, old line (`h_all`) | 87%, 87%, 86% | 90% | 92% | 92% | 0 |
| Haiku, all three notes, new line (`h_all_nr`) | 89%, 85%, 85% | 90% | 93% | 93% | 0 |
| Sonnet, all three notes, old line (`sonnet`) | 98% | 98% | | | 0 |
| Opus, all three notes, old line (`opus`) | 100% | 100% | | | 0 |

What two Haiku runs plus code miss with the new line (5 of 102) are links of two threshold
ladders inside one event, where part of the ladder was created months after the rest: Zcash
"dip to $X by December 31" (group s008, 3 links) and "5-year Treasury yield hit X% before
2027" (s010, 2 links). Sonnet misses only the two Treasury links, Opus none. The rules of these
markets are identical, so the code ladders could learn them; they defer the Zcash family as
"reference unclear" because one rules text serves both the "dip to" and the "reach" markets.
The one mistake (s016) is a date ladder between two "Sanchez out" markets where only one
excludes a caretaker period.

### gold_v1 (87 gold, 4 traps; half sports), Haiku with the old line

| notes | one run (mean) | 1 run + code | 2 runs + code | 3 runs + code | mistakes (2 runs + code) |
|---|---|---|---|---|---|
| none (`h_none`, 2 runs) | 63% | 78% | 87% | | 1 |
| live_now (`h_live`) | 67% | 74% | 83% | 86% | 0 |
| live_now + outcome_sets (`h_live_os`) | 74% | 83% | **89%** | 90% | 2 |
| live_now + shared_5050 (`h_live_5050`) | 77% | 77% | 83% | 83% | 2 |
| all three (`h_all`) | 77% | 78% | 79% | 83% | 4 |

Code layer alone: 28%, no mistakes. Opus x1 (`replies/gold_v1/opus_v1`): 97%, 4 mistakes.
All four traps are in sports groups (both-teams-to-score half against full time, abandoned or
awarded matches), which production leaves out and the verifier rejects.

Runs of one configuration differ by up to about 9 points (h_live_os on gold_v2 by 20), so only
the larger gaps mean something: `shared_5050` makes the runs overlap more without finding more
(worse unions on gold_v1, no better on gold_v2), and the new line removes the bad runs.

### Defaults these results set

- `discovery.prompt_notes = ["live_now", "outcome_sets"]`, and the new non-negRisk line.
- Bulk tier (`bulk_proposer_model`, Haiku): on these groups the second run adds 1 to 9 points
  and the third 0 to 3. The default `discovery.proposer_runs` is 4 because of the cross-event
  pair groups measured in the coverage audit (`benchmarks/coverage/README.md`), where more
  cheap runs still help.
- `discovery.proposer_model` is Sonnet, one run (`top_proposer_runs = 1`): 98% against Opus's
  100% on gold_v2 at about half the cost per group.
- Nothing proposed is traded or counted before the Opus verifiers accept it, so a proposer's
  rare mistake costs a verifier call, not money.

## Cost (API-equivalent, from the runs' token counts; not in the reply files)

| step | cost |
|---|---|
| Haiku proposer, one group, one run (production call, no tools) | about $0.003 |
| Sonnet proposer, one group | about $0.03 |
| Opus proposer, one group | about $0.065 |
| Opus verifier, one call (two per relationship) | about $0.085 |
| whole catalog (about 5,300 groups), two Haiku runs | about $35-40, once; then only new groups |
| this benchmark: one Haiku agent / one Opus judge (with the agent's fixed context) | $0.005 / $0.14 |
| judging gold_v2 (121 claims, 66 Opus judges) | about $10 |

## Other commands

```sh
apab discover benchmark sample --db data/apab.db --out gold_v3_draft.json --groups 30 --seed 3
apab discover benchmark export --gold gold_v3_draft.json --out /tmp/prompts --notes live_now,outcome_sets
apab discover benchmark run    --gold gold_v3_draft.json --out /tmp/replies \
    --config haiku=claude-haiku-5-5:medium:live_now,outcome_sets:2 --repeats 3
apab discover benchmark merge  --gold gold_v3_draft.json --adjudications adj.json --out gold_v3.json
```

`sample` draws new groups, with the markets' rules, from a catalog database (`apab catalog sync`
writes one); `export` writes the prompt files an agent answers; `run` calls the model backend
(`--backend`), records each call and applies the discovery cost caps; `merge` folds adjudicated
claims into a draft gold set. `export` and `run` need a gold file that holds the rules: on the
gold files here the prompts would lack them. The scripts that pooled the claims of gold_v2 and
ran the judges were working files and are not included in this repository.
