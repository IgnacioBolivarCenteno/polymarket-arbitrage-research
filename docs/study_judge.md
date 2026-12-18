# `apab study judge`: is judging after a window opens early enough?

This document describes `apab study judge`, the study that measures how much of the recorded
opportunity a trader would still have had if a relationship is judged (verified by a model) only
after its first window opens, and how far the judge's verdicts can be trusted.

Read-only (observe.db, its exported detail files, the catalog's `verification_results` and
`llm_calls`; every database opened `mode=ro`, read in short statements). Safe while the observer
and the nightly job run. Code: `src/apab/observe/judge_study.py`.

```sh
apab --config ~/apab/config.toml study judge                     # text
apab --config ~/apab/config.toml study judge --json              # the same figures as JSON
  [--delays 0,15,20,60,300] [--since 2026-12-06] [--until 2026-12-20]
  [--detail-dir /path/to/copied/detail/files] [--max-windows 5000] [--db ...] [--catalog ...]
  [--doubtful-roi 0.5|none] [--verdicts-from FILE_OR_DIR ...] [--in-time-s 300] [--cases-from FILE_OR_DIR ...]
# from another checkout against the observation's data:
PYTHONPATH=<checkout>/src python -m apab.cli --config ~/apab/config.toml study judge
```

With no verdict for this observe.db (`verification_results.obs_uid` = observe.db's `verify_uid`)
it prints "no verdicts yet" and exits 0.

## What is recorded, for whom

- Windows (`obs_windows`), samples (`obs_samples`) and size ladders (`obs_ladders`) are written for
  EVERY tracked relationship: the panel members always, the others as capacity allows. An
  untracked relationship has no window. So window figures are totals over what was recorded, not
  estimates of the catalog; one line gives the panel members' figures weighted by 1 / `pi`.
- The window row stays in observe.db for the whole run, with `open_profit`, `peak_profit`,
  `peak_ms`, `tw_profit`, `profit_usd_s`, `observed_ms`, `strategy_ok`, `gate_failures` and the
  delay profile (`p_100ms`, `p_1s`, `p_10s` = the probe profit at the first positive evaluation at
  or after opened + 0.1 / 1 / 10 s, `delays` = when).
- Samples and ladders roll off each night into `<archive>/detail/YYYY/MM/DD[.n].detail.jsonl.zst`
  (`obs_detail_days`); the size guard can also drop them. The study reads observe.db first, then
  the files of the rolled-off days under the archive directory and every `--detail-dir`, and says
  per UTC day where the detail was found (`observe.db`, `file`, `partial`, `missing`).
- A sample is written when the probe (cost, profit) changes, at most once per
  `observe.sample_interval_s`; a ladder at most every `observe.ladder_interval_s`. The profit at a
  moment t is the LAST recorded point at or before t (step function).

## The three parts

1. Windows and the four profit measures by the relationship's verdict (valid / invalid /
   uncertain / not judged / partition: negRisk partitions are never judged), by provenance group,
   shape, kind, failure category and panel membership; the share of each measure on relationships
   judged invalid; the judge's coverage (judged / all with a window, by count and by profit). The
   judge takes the largest `peak_profit` first: the judged set is not a random sample, and the
   invalid share is that of the judged top. The `sample` requests are random per provenance group:
   their validity with a Wilson 95 % interval is the unbiased figure (`study verification` gives
   the stratified, inclusion-weighted one).
2. For relationships judged valid, a verdict known at t: windows opened at or after t count whole;
   the window seen open at t counts from t on (profit at t, peak after t, USDC-seconds after t,
   time after t); earlier windows are lost. t = first window's opening + d for each delay; + the
   relationship's own judge time (`done_ms - picked_ms`, "as measured"); the end of the first
   window ("only later windows"); the verdict's `done_ms` ("next night", the nightly judge's schedule).
   Shares are of the total over all the valid relationships' windows (d = 0).
3. Counts: candidates (`obs_panel`), tracked (`obs_universe.tracked`), with a window, judged, by
   provenance group; per UTC day the new candidates, the relationships with their first window,
   windows and judge calls; the judge's `llm_calls` (purpose `verify` inside a judgement's
   [picked, done]): calls, billed `cost_usd`, API-equivalent `api_cost_usd` per call, tokens.

4. The recorded verdict's time `T_v` (from when a trader could act on it), below.

## Part 4: judged in time, and the profit after the recorded verdict (`--in-time-s`, default 300)

`T_v` per relationship judged, for its current definition (the `def_hash` of its latest verdict
row of this observe.db; rows of an older definition are ignored):

| case | `T_v` | source |
|---|---|---|
| a verdict made with calls | `done_ms` of its FIRST row with `calls > 0` and not reused | that row's `source_trigger` (a row without one: its `trigger`) |
| answered by reuse only | `done_ms` of the earliest row with calls for the same relationship and definition in ANY observe.db (where the verdict was made) | that row's |
| reused, no row with calls anywhere (a template or a verdict stored on the relationship) | the reused answer's own `done_ms` (a late bound) | `template` / `catalog` |
| replaced by a recheck after a conflict, header with a time | the header's time (the second verdict, the one acted on) | `recheck` |
| the same, header without a time | none: TIME UNKNOWN, left out of every part-4 figure (the first verdict's `done_ms` would credit the judge with what the later second verdict did); counted in `without_time`, their peak in `without_time_peak` | `recheck_no_time` |
| `--verdicts-from` | the catalog verdict's `T_v` (the file re-judges the same request; its rows carry no time) | `file` |
| a file verdict without a catalog verdict | none: left out and counted (`without_time`) | `file` |

Source groups: `open_day` (the day judge), `open` (the night's open requests), `other`
(sample, near, template, catalog, recheck, file). The recheck's header is
`recheck after a conflict (<ids>) at <UTC ISO time, seconds, Z>: ...`; `picked_ms` /
`done_ms` stay the first judgement's.

- **Judged in time** = `T_v <= first window opened + S` (`--in-time-s S`), over the judged
  relationships (every judged class) with a window in the period read; a relationship's first
  window is its first in the period. Count and share by source group, per source, by UTC day of the
  first window (with the groups' in-time / count), and the median and p90 of `T_v - first opened`
  (negative: judged before the window opened, e.g. a sample).
- **After the recorded verdict**: part 2's rule with t = `T_v` per relationship (windows opened
  at or after `T_v` whole, the one open at `T_v` from `T_v` on, earlier ones lost), for the
  plainly valid ones (the doubtful ones apart when the class is on), and the same sum for the
  invalid ones as "avoided"; per group "all", `open_day`, `open`, `other`, each with its shares of
  ITS OWN recorded total and the absolute sums (`kept`, `total`). Uncertain verdicts are left out
  of these sums (they count in "judged in time").
- The windows open at `T_v` that part 2 did not need have their samples and ladders read apart
  (observe.db, then the detail files as part 2), so part 2's `detail` figures are unchanged;
  `part4.detail` says how many and where.
- JSON: `part4` = `time_from` (count per case above), `time_from_text`, `source_detail`,
  `in_time` (`by_source`, `by_source_detail`, `by_day`, `without_time`), `after_verdict`
  (`valid`, `valid_doubtful` or null, `invalid_avoided`: each with `lines`, `without_time` and
  `without_time_peak` = the recorded `peak_profit` of the relationships left out, also printed
  under the table), `detail`. Part 4 is the last section of the text.

## Doubtful "valid" verdicts (`--doubtful-roi`, default 0.5)

A relationship judged valid whose largest window had a return above the threshold is its own
class `valid_doubtful`. The return is the `peak_roi` of the relationship's window with the
largest `peak_profit`, over the whole run (whatever `--since` / `--until` read), the same
definition as the dashboard's recorded table (`observe/dashboard.py`: `DOUBTFUL_ROI`,
`with_doubt`; repeated in `judge_study.py`, keep the two alike). Why: real arbitrage of this kind
returns a few percent; in the recorded observation four relationships judged valid with returns
of 86 % to 478 % (reversed threshold ladders) carried 96 % of the valid ones' `peak_profit`, so
without this class the timing table would describe them, not the plausible ones.

- Part 1: a `valid_doubtful` row in every table; the shares of each measure on invalid, on
  valid_doubtful and on plain valid (`invalid_share`, `doubtful_share`, `valid_share`); a
  "doubt peak" column per dimension; the coverage counts the doubtful ones apart.
- Part 2: the timing table is computed for the plain valid ones only; a second table, the same
  lines, for the doubtful ones (`part2_doubtful`). Each table says the ABSOLUTE total its shares
  are of ("recorded total (= 100%)") and the `peak_profit` kept per line in USDC.
- The header lists the largest doubtful ones (rid, peak_profit, peak_roi); `--json` lists 20.
- `--doubtful-roi 0` (or `none`): no such class; the doubtful ones count as plain valid.
- An observe.db without `peak_roi` has no doubtful class (named under "absent").

The panel line of part 1 ("weighted 1/pi") says "too few to say" with the count when fewer than
30 panel members have a window in the period.

## Second verdicts from files (`--verdicts-from`, repeatable)

A file written by `apab discover judge --out FILE` (a JSON list of rows: `id`, `verdict`,
`failure_category`, `confidence`, `judge_s`, `arrow_tests` under the `arrow_test` note, the checked
`cases` under the `cases` note (each with `checked`: `breaks` / `does_not_break` /
`unknown_alias`; see the `cases` note in `docs/daily.md`), `error`),
or a directory: its `*.json` files, sorted by name. For a relationship with a row there, the
row's verdict (and failure category) REPLACES the catalog's in every table, the sample
validity included. A row with an `error` or without a verdict is ignored and counted; a
relationship in several rows takes the last one read; a file that is not such a list is
reported and skipped. The output says how many relationships took a verdict from the files, how
many changed class (catalog class -> file class, doubtful class included, with the files'
failure categories and the `peak_profit` of their windows in the period that moved with them)
and which files were read. The "as measured" line uses the row's own judge time (`judge_s`)
when it has one, else the catalog's (`done_ms - picked_ms`); part 2 says how many came from
each. "next night" stays the catalog's first verdict time (the nightly judge's). The files'
rows do not name the notes used; only the presence of `arrow_tests` is counted.

## A second model's opinion

The workflow (nothing here stores a verdict; the nightly judge's verdicts stay as they are):

```sh
# 1. a sample (read-only): 50 top-money + 50 random of the valid ones, plus the disputed ones
apab study judge-sample --since 2026-12-05 --class valid --top-money 50 --random 50 --seed 1 \
    --disputed --out ~/judge-sample.txt
# 2. a second model judges it (decide only; rows in the file only; see the nightly judge in docs/daily.md)
apab discover judge --from-file ~/judge-sample.txt --model M [--effort E] --out ~/second.json --max 40 [--resume]
# 3. read it
apab study judge --since 2026-12-05 --verdicts-from ~/second.json --sample ~/judge-sample.txt
```

`study judge-sample` takes the relationships with a window opened in the period (`--since` /
`--until`) whose stored verdict (this observe.db's latest) is `--class` (`valid` includes the
valid_doubtful ones): the `--top-money N` with the largest recorded `peak_profit` (summed over
their windows of the period), then `--random N` drawn with `--seed` from the REST of the class
(a plain random sample of the class minus the top), then with `--disputed` every relationship
with a window in the period, whatever its verdict now, whose stored verdict was replaced by a
recheck after a conflict, that is part of a conflict (`verify.find_conflicts` on the stored
verdicts), or that is valid_doubtful (`--doubtful-roi`), and is not in the groups before. Each id
appears once, with the first group that took it; a top / random one that is disputed too stays
in its group (counted as "also disputed"), so the random part stays unbiased. The file has one
`id<TAB>reason` per line after a `#` header; `discover judge --from-file` reads the id (the part
before the tab). It prints the count and the `peak_profit` of each group.

### The second-opinion table (with `--verdicts-from`)

Added under "second verdicts from files" (the change table above is unchanged; JSON
`verdicts_from_files.second_opinion`):
- `pairs`: the catalog's stored verdict (first; `none` without one) x the file's (second);
- `valid_to_not_valid`: first valid, second invalid or uncertain, the largest `peak_profit` first:
  both failure categories, both confidences, `open_gap` (top-of-book gap at the opening of the
  relationship's window with the largest `peak_profit`, whole run) and the period's `peak_profit`;
- `by_reason` (with `--sample IDS.txt`; else one group `all`, which is NOT a random sample): per
  reason, judged, first valid, of them second not valid, the rate with its Wilson 95 % interval
  ("too few to say" when the interval is wider than the estimate), the money rate (the
  `peak_profit` of the not-valid ones / that of the first-valid ones: the top part's
  money-weighted figure). The random part's rate is the unbiased one (for the class minus the top);
- `cost`: from the rows (`discover judge --model` writes it): the API-equivalent cost
  per relationship (mean over the rows that carry one; rows with an error are not counted),
  calls, tokens, seconds, and at that price: judging every relationship the nightly judge called
  valid with a window in the period, once, and every first window per day (the mean of part 3's
  first windows per day).

### Part 5: does the judge know when it is unsure (no model call)

JSON `part4.judge_confidence` (kept inside part 4 so the study's top-level keys do not change).
The relationships with a window in the period whose FIRST verdict was valid (for one rechecked
after a conflict, the first verdict and confidence named in the recheck header), by that
verdict's confidence (`low` / `medium` / `high`; anything else apart, sent always), against later
evidence:
- `overturned`: replaced by a recheck after a conflict and no longer valid;
- `in_conflict`: part of a conflict among the stored verdicts (one side is wrong, not
  necessarily this one);
- `contradicted`: a `--verdicts-from` file says `invalid` (uncertain does not count);
- `violated`: `obs_rel_truth.state = violated`;
- `doubtful`: valid_doubtful (only with the class on; the word is never printed when it is off).
"Known bad" = overturned, contradicted or violated; "any" adds conflicts and doubtful. Per bucket:
count, with any evidence, known bad, per evidence, `peak_profit` and the flagged part of it. Then
one line per confidence level c present: sending every "valid" at or below c to a second model
catches this share of the known bad ones (and of the flagged ones), sending this share of the
valid ones (and of their `peak_profit`). The same counts by trait: the shape (from the panel
stratum), the number of implications between two markets (`verify.relationship_arrows` of the
catalog's relationship: 0, 1, 2-3, 4-9, 10+) and the opening return band (`open_roi` of the
window with the largest `peak_profit`: < 1 %, 1-5 %, 5-20 %, 20-50 %, >= 50 %). Evidence that could
not be read (no file, no `obs_rel_truth`, the catalog's stored verdicts unreadable) is named.
Caveat: only some errors are ever found out (resolution takes weeks; a conflict needs a second
relationship over the same markets), so "known bad" is a floor, and a bucket with few known bad
ones says little.

### A fixed test set for any model (`--benchmark`)

`apab study judge-sample --benchmark OUT.json [--answers FILE] [--held-max N --seed S] [--out IDS.txt]`
writes the relationships whose right answer is known from evidence other than one model's word,
each with `expected` and `reason`, first match wins: given by hand (`--answers`, lines
`id<TAB>valid|invalid<TAB>why`), violated at resolution (invalid), overturned by a recheck after a
conflict AND the conflict was a `same_arrow` one (another verdict found the same arrow wrong:
invalid), held at resolution and in no conflict (valid as far as known; `--held-max` keeps a
seeded draw of them). It ignores `--since` / `--until`. With `--out` the ids are also written
(reason `benchmark-<reason>`) for `discover judge --from-file`. Then
`apab study judge --verdicts-from RUN.json --benchmark OUT.json` scores the run (JSON
`benchmark.second`) and the nightly judge's stored verdicts (`benchmark.nightly`): invalid ones
caught (as uncertain too) and missed, with the catch rate's Wilson interval; valid ones wrongly
rejected; not judged; the run's API-equivalent cost.

## The judge's cases: each window by its own basket (`--cases-from`)

The judge rules on a relationship's whole constraint set; a window buys ONE basket, which relies on
one side of it. Under the `cases` note (`apab discover judge --from-file IDS --note cases --model M
--out FILE`; the row format is described under the `cases` note in `docs/daily.md`) a rejected relationship's row lists its
**cases**: outcomes the markets' rules allow that the claimed constraints forbid (`outcomes`: alias
-> YES / NO / HALF), each `remote` (an unusual, specific event nothing points to) or `plausible`
(it can happen in the ordinary course), and `checked` by the code (`breaks` when the outcomes really
are impossible under the constraints; a case the code could not decide is `breaks` too, with an
`unproven` reason, counted). `--cases-from FILE_OR_DIR` (repeatable; a directory: its `*.json`,
read with the `--verdicts-from` loader) then classes, window by window, the relationships those rows
reject with at least one case checked `breaks`. Each such window's basket (`traits.legs`: alias,
outcome, shares) is put to every such case:

- **valid_basket**: no case pays this basket less than its guaranteed payout (the judge's objection
  does not touch what the window bought: `xor(DEC27, NOTSOLVED)` rejected because both can resolve
  YES, while the window buys YES of both and is paid twice then);
- **valid_remote**: some cases pay it less, and every one of them is remote (it holds except in a
  remote, specific case: a 7-hour time-zone gap on the last day, a tie-break rule);
- **invalid**: one of the cases that pay it less is plausible (a reach other than `remote` counts
  as plausible).

Tolerance: a cent per 100 USDC of payout. The guaranteed payout is the least the basket pays over
the worlds of the catalog's constraints (the relationship's current definition). The least a
basket pays in a case (`observe/basket_cases.py`): the case's YES / NO outcomes are fixed; a
constraint the case's outcomes make false is dropped (it is what the case breaks), one they make
true is met, one that names a market resolved HALF is dropped (cautious); a leg on a HALF market
pays half a unit per share whatever its side. The markets not fixed split into independent
components (two markets in one component when a kept constraint names both); each component's
worlds are enumerated (`logic.states.enumerate_states`, the fixed outcomes forced, at most 4096
worlds) and its least taken; a component that cannot be enumerated (too many worlds or too much
work, or no world because the kept constraints contradict each other once the case is fixed) is
taken as free: the answer is then only CAUTIOUS (never above the truth), and the window is counted
`cautious`. No 2^n over the whole relationship: a 26-market ladder takes milliseconds.

What changes and what does not:
- A row that says **valid** changes nothing (the file makes nothing valid by itself). A row not
  valid with no case checked `breaks` (or whose relationship is not in the catalog, or whose
  constraints do not parse) gives its verdict (invalid / uncertain) to all its windows, as does a
  re-classed relationship to its windows without legs (counted `no legs`).
- The two classes are classes of their own in every table that lists classes, in the order
  `valid`, `valid_basket`, `valid_remote`, `valid_doubtful`, ..., and are NEVER added into
  `valid`: part 1's rows and its shares (`basket_share`, `remote_share`; two more columns "basket
  peak" and "remote peak" in each dimension's table), and they count as judged in the coverage.
  A relationship can have windows in several classes: it counts in each class it has a window
  in (the `all` row counts it once; `part1.unit` says so).
- Parts 2 and 4 time the plain valid ones only (the two classes are not in them); the failure
  category, the sample validity and part 4's verdict sources stay the catalog's (or
  `--verdicts-from`'s) verdict.
- Without the option the two classes do not exist and every table is as described above.

The re-classed table (text under "cases from files", JSON `cases_from`): per relationship
re-classed, its id, the catalog's verdict and category, the file's verdict, its windows of the
period and their `peak_profit` by new class, the windows without legs, and for `valid_remote` the
`why` (first 100 characters) of the case that made the first such window remote; sorted by the
period's `peak_profit`, the 30 largest in the text, all in the JSON (`relationships_table`). Also:
`by_class` totals, `cases_checked` (count per `checked` value), `usable_cases` and
`usable_cases_unproven`, `windows_classed`, `windows_no_legs`, `windows_cautious`, `classify_s`.

An example (synthetic data, 300,000 windows, 120 relationships rejected with cases):

```
  valid_remote  relationships    70 windows    31610 peak_profit      953,160
  invalid       relationships   120 windows    28512 peak_profit      862,015
  relationship                 catalog verdict/category          file             basket w/peak       remote w/peak      invalid w/peak no legs  why (valid_remote)
  r80                          invalid/wrong_direction           invalid               0 / 0.00            0 / 0.00        535 / 17,870      61
  r535                         valid/none                        invalid               0 / 0.00        473 / 16,493          53 / 1,145      53  the end dates differ by seven hours on the last day
```
