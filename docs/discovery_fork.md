# A fork of the catalog for a second proposer (the Opus pass)

This document describes how a second proposer runs over a copy ("fork") of a catalog that a
running observation uses, without disturbing that observation, and how its results are merged
into the catalog of a later observation in which every relationship is labelled by who found it.

The first observation uses the relationships the `likely_x4` profile found (a Haiku proposer,
four runs per group, on the LIKELY pairs of the title screen). An Opus pass, one run per group
over ALL flagged pairs (likely and possible), is made on a FORK of that catalog, which the first
observation never sees; `apab discover merge-fork` (below) merges it into a copy of the catalog
for a second observation.

## What the fork is, and what it must never be

- A new catalog file in a directory of its own (`~/apab-opus/`: config, data, discovery lock,
  logs), made once by `apab discover fork`. The source is opened read-only and is never written.
- NEVER the catalog of a running observer or of the nightly job: never run `apab observe ...`,
  `apab daily` or `apab daily install-launchd` with the fork's config (`install-launchd` writes
  `com.apab.daily.plist` unless `--label` names another job: with the default label it would
  replace the observation's nightly job).
- Forking while the nightly job writes the source is safe (SQLite's online backup of a
  consistent snapshot; the writer is not blocked), but a group the job is analysing at that moment
  is simply unseen in the fork. Prefer a time outside the nightly job.

## What the fork resets (in the copy only), and why each is safe

| reset | why | why it is safe |
|---|---|---|
| `discovery_seen` rows not starting with `screen:` | the "group analysed" marks are not per model: Opus would find every group Haiku analysed already seen | the title screen's call marks, `screen_pairs` and `screen_events` stay (model independent, paid for); the "seen: subset" skip filters by model, so Haiku's group members (kept) never skip an Opus group |
| `llm_calls` (all rows) | the cost caps of the day, the cost estimates and the call window (`max_calls_per_window`) start fresh for the fork | the source keeps the history; `proposer_events.call_ids` and `relationship_provenance.call_id` of copied rows point at deleted ids, which no new call reuses (AUTOINCREMENT: the copy keeps `sqlite_sequence`); nothing but the sample report reads calls through those ids, and it reads only the fork's new events |
| kv `discovery.budget_attempts:*`, `discovery.failed_runs:*`, `discovery.reopened:*`, `discovery.top_reply:*` | the per-group bookkeeping of Haiku's analyses (work-budget retries, failures in a row, groups queued again, stored top-tier replies) | each is rebuilt by the fork's own runs; a reopened mark only made a group skip the subset check, and every group is unseen in the fork anyway |

Kept: relationships with status and provenance (an Opus proposal with an existing id gets its own
provenance row and no status change: "found too"), proposer events, verdict templates, the
catalog. Written: `kv["catalog.fork"]` = `{from, at, label, max_proposer_event,
max_relationship_rowid}`, the baseline of the later merge.

## Profile `opus_all_x1`

Title screen on (2 replies), `screen_min_strength = "possible"`, split pairs, no intra- or
cross-event groups, `top_groups = 0`, the bulk proposer = `discovery.opus_proposer_model`
(default `claude-opus-5-5`, the config's Opus id) at effort `high`, ONE run per group, the
likely_x4 notes, code layer on, `verify_mode = "on_demand"`. Caps (defaults of the profile, a
config may change them): 4 calls in parallel, 350 calls per 5-hour window, 600 USD
(API-equivalent) per run and per UTC day. `discovery.stop_at_utc` (or `apab discover llm --until`)
starts no group at or after that UTC time; the run ends with stop reason `deadline` and the next
run goes on. "HH:MM" is that time of the run's UTC day (a session started after it starts nothing).

## Commands (on the observation's machine)

```sh
cd ~/apab && . .venv/bin/activate
# 1. the fork (outside the nightly job), with the observation's config
apab --config ~/apab/config.toml discover fork --into ~/apab-opus/data/apab.db --label opus-pass-1
# 2. its own config: a copy of the observation's, with three changes
cp ~/apab/config.toml ~/apab-opus/config.toml
#    [general]   data_dir = "data"   db_path = "data/apab.db"     (relative: to ~/apab-opus)
#    [discovery] profile = "opus_all_x1"
export APAB_CONFIG=~/apab-opus/config.toml
# 3. what the pass is (no model call): groups by screened_pair:likely / :possible, Opus calls
apab discover plan
# 4. the sample: 40 likely + 40 possible groups
apab discover sample --name s80 --likely 40 --possible 40 --seed 20261206
# 5. read the subscription's usage meter, run the sample (no title screen), read the meter again
apab discover llm --sample s80 --until 21:30 --json-summary ~/apab-opus/data/s80-run.json
#    (stopped by the window, the usage limit or the stop time: the same command resumes)
# 6. the report: per group and per stratum, and the extrapolation to the whole pass
apab discover sample-report s80          # --json for the figures
# 7. the full pass, in sessions spread over the weekly reset, each ending before 22:00 UTC (next section)
```

Groups under way at the stop time finish (at most `llm_timeout_s` per call), hence 21:30.

## The sessions of the full pass: a local refresh, not a network sync

`apab catalog sync` on the fork costs 27 minutes of the public API next to the running observer,
and a session after it would pay again for the title screen of every event the observation's
nightly job screened since the fork, and re-fetch every member's rule text first (37,963 fetches in 747 s).
Instead, refresh the fork from the observation's catalog on the same machine:

```sh
export APAB_CONFIG=~/apab-opus/config.toml
# before each session (any time outside a session of the fork; safe while the nightly job runs)
apab discover fork-refresh --from ~/apab/data/apab.db
# the session: possible groups first (about three times the new relationships per call)
nice -n 10 apab discover llm --strength possible --until 21:30 --json-summary ~/apab-opus/data/pass-$(date -u +%F).json
#    once `apab discover plan` shows no screened_pair:possible group unseen:
nice -n 10 apab discover llm --strength likely --until 21:30 --json-summary ~/apab-opus/data/pass-$(date -u +%F).json
apab discover plan                       # groups_unseen per strength: what is left
```

- `fork-refresh` copies from the observation's catalog (opened read-only, never written; one
  snapshot) `events`, `markets` (new rows and rows that differ: the observation's row wins), the clarification check
  times (`market_clarification_checks`, the later time wins) and the title screen's work
  (`screen_events`, `screen_pairs`, the `screen:` marks of `discovery_seen`). Never relationships,
  provenance, proposer events, group marks, kv or `llm_calls`. It refuses a catalog that is not a
  fork and a source other than the one the fork was made from (`--any-source` to override), and
  takes the fork's discovery lock (not during a session). It reports the rows per table.
- In the middle of the nightly sync it sees the sync's last committed state: the markets and
  events of a sync are one transaction (all or nothing); the clarification refresh after it stores
  one market at a time, so a refresh then has some members' new clarifications and check times and
  not yet the others (the next refresh brings them; a group's own refresh before the model sees
  it stays in any case).
- `--strength likely|possible` analyses only the unseen screened-pair groups of that strength,
  ranked as the profile ranks them, with no title screen (as `--sample`); the same command
  resumes. Sessions with it pay no screen: the observation's nightly job screens the new events
  and the refresh brings its pairs. (A session without it screens, on the fork, the events the
  observation has not screened yet: paid twice.)
- Rule texts: the fork's config needs `discovery.skip_members_refresh = true`. The model step
  then skips the refresh of the relationship members' clarifications at its start (the refresh of
  each group's own markets right before the model sees it stays). With the copied check times
  alone, `clarifications_fresh_h` would have to be 24 (the nightly sync at 22:00 UTC, sessions
  08:00-21:30) and would still cover only the members of the OBSERVATION's relationships: the fork's
  own Opus relationships are not the observation's, nobody's sync checks them, and they would be fetched at
  every session's start (thousands, growing with the pass).
- Next to a running observer: start sessions with `nice -n 10` and set
  `discovery.max_parallel_calls = 2` or `3` in the fork's config (settings, not code).

The fork's config, in addition to step 2: `[discovery] skip_members_refresh = true`
(and `max_parallel_calls = 2`).

## The second observation: merge the fork into a copy of the first one's catalog

When the first observation ends (observer stopped, nightly job not running), make the second
observation's catalog a COPY of the first one's and merge the fork into the copy. The merge refuses a target whose data directory has a live
observer (monitor, supervisor or worker lock held) or nightly job (`daily.lock`), a fork whose
discovery lock is held (a session running), the fork as target, and a file that is not a fork. It
holds the target's discovery lock while it works.

```sh
# 1. the copy: a plain SQLite backup of the first catalog (not `discover fork`, which forgets the
#    group marks, llm_calls and per-group kv that the second observation's nightly Haiku step goes on with)
mkdir -p ~/apab-run2/data && sqlite3 ~/apab/data/apab.db ".backup '$HOME/apab-run2/data/apab.db'"
#    the second config: a copy of the first with its own data_dir / db_path, wide_models and a
#    panel_rates key for llm_wide_only (section "Labels in the second observation")
export APAB_CONFIG=~/apab-run2/config.toml
# 2. what the merge would do (writes nothing), then for real
apab discover merge-fork --fork ~/apab-opus/data/apab.db --implied --dry-run
apab discover merge-fork --fork ~/apab-opus/data/apab.db --implied
```

What it does (`src/apab/discovery/merge.py`):

- It merges the fork's proposer events after its baseline (`kv["catalog.fork"].max_proposer_event`),
  their provenance rows and the relationships they name. Events get NEW ids (the target's later
  Haiku events took the fork's numbers): the map is in `kv["catalog.merge.<label>"]` (label default:
  the fork's), with the fork's path and baseline, the `--implied` pairs and the counts of each run.
  Model calls are not copied: the merged events' `call_ids` are `[]`, the rows' `call_id` NULL (the
  fork keeps its costs; the second observation's cost caps and call window never see them).
- An id the target has: provenance rows added ("found too"); the relationship row is not touched.
- An id it lacks: inserted with the fork's members, constraints, reasoning, risks and source,
  re-checked against the target's markets as `import-seed` does: a member the target does not know,
  or a member closed / inactive (e.g. closed between the Opus session and the merge), SKIPS it
  (counted by reason; the second observation could not observe it); otherwise the deterministic checks give PROPOSED
  or REJECTED (never VERIFIED / ACTIVE; a verdict the fork had is not carried). A code source of it
  in the fork comes along (its label stays honest).
- `--implied`: an id the target lacks is first compared with the target's relationships on the SAME
  member set (not negRisk partitions): logic that implies each other is "found too, worded
  differently" (provenance on the existing one, no insert); one direction only is inserted and
  counted. The test is exact enumeration over the members' outcomes (the DSL is boolean); an
  undecided comparison is never taken as equal.
- Idempotent: a second run adds nothing ("nothing new to merge"); after more Opus sessions only the
  new events are merged. One transaction per 200 events, the kv record written in it.
- Not merged: `discovery_seen`, `discovery_group_members`, the rest of the kv. The second
  observation's nightly Haiku step goes on as in the first: it never sees the Opus groups as analysed (its marks and group members
  are its own), and a Haiku proposal of a relationship the merge inserted is "found too" on it.
- The report: events merged; found too by the target's label before the merge; new by status after
  the re-check and by the pair strength of their group; with `--implied` the matched, one-way and
  undecided counts and the new count without it; skipped by reason.

## Labels in the second observation

The second config sets `discovery.wide_models = ["claude-opus-5-5"]` (the Opus pass; a served snapshot
id counts as its model). The proposer rows of those models never count for a relationship's label,
k or n: a relationship Haiku or a code finder found keeps the label and group of the first observation whatever Opus said;
one found ONLY by the wide pass (no code finder, no other model, no import) is `llm_wide_only`, a
provenance group of its own (panel stratum `<shape>|llm_wide_only|<tier>`, its own verification
sample). `provenance_summary` adds `found_by` to every relationship: the sorted list of `code`,
`llm` (a model that is not wide), `wide`, `import` (a code relationship the wide pass found again:
`code`, `found_by = ["code", "wide"]`). With `wide_models` empty, as in the first observation, every label is the same as without it.

The second config also needs a `panel_rates` key for the new group, e.g.
`"*|llm_wide_only|*" = 0.2` (or the `default` covers it), chosen with `apab panel plan` like the
others. `found_by` is in the catalog only (`relationship_provenance`): observe.db stores the
provenance GROUP per relationship (`obs_universe.provenance`, the requests' `provenance`), not the
finders, so the analysis reads `found_by` from the catalog, which goes with the observation's data.
