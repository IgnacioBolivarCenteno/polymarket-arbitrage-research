# Daily upkeep: `apab daily`

The reference of `apab daily`, the nightly job of a long observation run: its steps, the reload
hold, how to stop it, the nightly judge, the clarifications warnings, exit codes and scheduling.
For operators who schedule and read it, and developers who change a step.

One command for the daily work of a long observation run, safe to run twice and explicit about
what happened. The observer keeps running; it picks new relationships up at its first reload
after the job (the reload hold, below).

```
apab --config config.toml daily [--json] [--dry-run] [--only STEP,...] [--skip STEP,...]
                                [--allow-api-billing] [--wait-lock SECONDS]
apab --config config.toml daily install-launchd --at 04:20 [--print] [--label NAME] [--replace]
```

## The reload hold

A real run (not `--dry-run`) with at least one of `sync`, `code`, `llm` among its steps writes
`<data_dir>/observe/reload_hold.json` (`{"by": "daily", "pid", "since_ms", "until_ms"}`) at its
start and removes it when the last of those steps ends (the `verify` and `report` steps after it
change nothing the observer follows: the night's judge, hours of model calls, holds no reload), or
at the run's end, whatever happens (a normal end, a failed step, an exception).
While it is there, the observer's coordinator (`observe.workers` >= 2) keeps its universe: a
periodic reload that falls due is not started. When the file goes, ONE reload takes everything the
job changed (the sync's closed markets, the code layer's and the model's new relationships), so
workers restart for a move at most once a night, instead of at almost every 5-minute reload while
relationships arrive over hours (one such night without the hold: 23 restarts in two hours, 765
windows cut). `until_ms` =
start + `observe.reload_hold_max_s` (default 28800 = 8 h; 0 = no hold); it is never refreshed:
a killed job holds the observer no longer than that. The session's first plan is never held, and
the workers keep working (and refreshing their own markets) on their assignment meanwhile. Manual
commands (`apab catalog sync`, `apab discover ...`) write no hold. Never delete the file by hand
while a job runs ([`observe_runbook.md`](observe_runbook.md) section 4).

The job takes `<data_dir>/daily.lock` BEFORE it writes the hold and keeps it until the file is
gone, so a hold always has its job behind it. The coordinator (and the doctor, by the same test)
treats a hold as VOID when nobody stands behind it: its `pid` is not a live process, no process
holds `daily.lock` (the pid was reused by another program), or the lock names another pid. A void
hold holds nothing: the due reload goes ahead at that check, the coordinator logs
`reload_released` with `reason: holder_gone` once, `observe status` shows no held reload, and the
doctor's `reload_hold` line is WARN ("a void reload hold file is left": the job was killed with
`-9` or crashed). The file itself is left where it is (nobody deletes it; the next job overwrites
it): a stale one is harmless. No grace is needed at the job's start: the lock is always taken first.

## Stopping the job

`kill -TERM <pid>` (or SIGHUP, or Ctrl+C = SIGINT) stops `apab daily` cleanly:

* the reload hold is removed AT ONCE (the observer reloads at its next check);
* the running step is interrupted: Python code at the next instruction; a step that runs an event
  loop (`sync`, `llm`) has its main task cancelled, which reaches every call in flight (a model
  call's `claude` CLI child is killed); a `subprocess` child (the ship's `rsync`/`ssh`) is killed;
  open transactions roll back (the roll-off works in many small transactions: a stop between two
  leaves each one whole, and the next run continues where the rows begin; a stop while a detail
  file or a shipped copy is written leaves a `.part` file that the next run does not use or
  overwrites); the discovery and ship locks are released;
* the steps not begun are not run (`skipped`, "not run: the job was stopped (signal SIGTERM)");
* the daily lock is released and the RUN RECORD IS WRITTEN as usual: the finished steps as they
  were, the interrupted one with status `stopped` ("interrupted: signal SIGTERM"), `"stopped":
  {"signal", "ignored"}` and exit code 3; `discovery.last_run` says `result: stopped`.

A second signal while it cleans up is logged and ignored (`stopped.ignored` lists it): the cleanup
runs to its end. A C call that blocks (a write to an unresponsive network share) delays the stop
until it returns. `kill -9` leaves the hold file and writes no record; the hold is then void (above).

## Steps (in this order; a failed step does not stop the later ones)

| step | what it does | dry run |
|---|---|---|
| `sync` | catalog sync from Gamma, then the rules-change check | nothing (no network) |
| `code` | negRisk partitions, code ladders, price links, number links (no model) | counts what would be saved |
| `detail` | observe.db's detail rows (samples, ladders, marks, hourly landscape, daily traits, telemetry), the closed coverage intervals that ended, and the superseded universe rows that stopped being in force, on UTC days that ended more than `observe.db_detail_keep_days` ago, written to `detail/YYYY/MM/DD.detail.jsonl.zst` in the archive directory and indexed for the ship (`apab observe detail roll`; nothing is deleted here) | the days it would export |
| `ship` | `apab archive ship` to `observe.archive_ship_to` (skipped when unset): the hourly files AND the detail files | files waiting |
| `rolloff` | deletes from observe.db the rows of every detail file that has a matching receipt (shipped and read back), in transactions of at most 2,000 rows; a file's coverage intervals leave only after their whole daily summary (`obs_coverage_days`) is written and put in force by one transaction (readers count either the intervals or the summary, never both; the deletes then write about 140 bytes per interval); the last row of each detail table stays until a later one exists; WARNING while files wait for a ship (their rows stay) | the files whose rows it would delete |
| `prune` | `apab archive prune`: shipped files older than `observe.archive_keep_days` | what would be deleted |
| `llm` | LAST before the report (so the ship never waits for model calls, and new relationships do not arrive during the roll-off's deletes): the discovery pass under `discovery.profile`: unseen (new or changed) groups only, inside `max_llm_calls_per_run`, the cost caps and `max_calls_per_window` / `window_hours`, under `<data_dir>/discovery.lock` | the plan and the calls this run would make at most |
| `verify` | the nightly judge (below; off by default: `discovery.nightly_verify`): decide-only verdicts on the observer's pending `open` and `sample` verification requests, recorded in `verification_results`; NOT a hold step | pending requests by trigger, tonight's allowance and the queue |
| `report` | markets new / closed, groups proposed, calls made, relationships added by provenance, relationships whose markets all closed, bytes shipped / pruned, free disk; `day_judge` (only while `discovery.judge_open` is on, or when it judged in the last two UTC days): the judge on the first window's own rows (`source_trigger = 'open_day'`) of the last whole UTC day (`utc_day`, `judged`, `calls`, `valid` / `invalid` / `uncertain`, `delay_s_median` from the request to the verdict) and `today_so_far` (the same for the UTC day in progress) | counts |

A cap or a usage limit ends the `llm` step cleanly (`stop_reason`, `resume_after`); the rest waits
for the next run. One proposal, reply or group that raises (a bug, a database error) never ends the
step: it is logged and counted (`groups.failed`, `groups.failed_runs` of the step's summary), the
group stays unseen and is asked again the next night. A proposal rejected by the checks is always
saved REJECTED, also when its legs repeat an alias (the first leg of each alias is stored, the
others are named in its problems). If the pass still raises, the step is FAILED and its summary
says what was done up to there (`catalog`: calls, groups and new relationships the catalog
recorded since the step began); the `report` step counts the calls from what was made. A second run the same day only asks what is still unseen. An unreachable ship
destination is a warning (nothing is deleted). `--wait-lock` lets the `llm` step wait for a running
`apab discover verify` to release the discovery lock; by default it fails at once.

## The nightly judge: the `verify` step

An Opus judge (`discovery.verifier_model`) gives a verdict on every relationship that had a window
(its `open` request) and on the random verification sample (`sample` requests), every night, under
a cap, without changing anything the observer tracks. Its record is `verification_results` in the
catalog (the existing columns: `verdict`, `failure_category` (`wrong_direction` for a reversed
implication), `confidence`, `issues` with the counterexample, `model`, `calls`, `requested_ms`,
`picked_ms`, `done_ms`, `status_after`). `done_ms - picked_ms` is the judge's own time for that
relationship (taken around its own judgement, not the queue's wait); `done_ms - requested_ms` the
delay after the request (for `open`: after the window opened).

What it NEVER does, whatever the config says:

* change a status: it refuses to run (step FAILED, "refused: discovery.verify_requests_change_status
  is true ...") when `discovery.verify_requests_change_status` is true;
* reuse or write a verdict template, bump a template counter, mark a template in conflict or
  suspend the relationships that inherited one (`template_reuse` is forced off for the step, and a
  verification from a request is decide-only: `_Session.decide(writes=False)`; this also holds for
  `apab discover verify --from-requests` with template reuse on);
* fetch clarifications (that would write the catalog's markets): the rules as stored are judged;
* serve `near` requests (none of the cap flows to them);
* judge a RETIRED relationship or a negRisk partition (a RETIRED one's request is answered with an
  error row, as `--from-requests` does);
* change observe.db (read-only) or any schema.

What it judges is the relationship AS IT WAS WHEN IT WAS REQUESTED (its window opened, the sample
was drawn), on its rules as stored in the catalog (closed markets keep their text):

* the deterministic checks of the markets' state of TODAY do not decide: "market X is closed" and
  "only N tradeable market(s)" (not active, closed, not accepting orders, order book off, in
  resolution / resolved) are run on the markets as if open; each one that would have rejected is
  added to the verdict's `issues` as `skipped at judging (state of today): ...`, and the model is
  asked. The checks of the relationship's LOGIC (constraints, aliases, a market used twice, the
  worlds, an unconstrained or forcing claim, negRisk exhaustiveness, date ladders, a placeholder
  member) still decide without a call;
* a member whose rules are gone from the catalog (no market row, or no rules text) cannot be
  judged: an error, the request stays pending;
* the judge is shown the stored rules, clarifications, end and creation dates and event texts, and
  NOTHING about the markets' state today: no "currently tradeable", no "(closed)" mark on the
  event's other markets; never a price or a resolution status (no verifier prompt has those). With
  the `live_now` note, the prompt's current time is the request's time (`requested_ms`), when the
  markets were open.

`apab discover verify --from-requests` without `verify_requests_change_status` judges the same way
(its verdicts go to the same `verification_results`). Everything that saves a status
(`apab discover verify`, `--from-requests` with `verify_requests_change_status`, a discovery run)
works as usual: a closed market rejects there, and the prompt says whether a market is
tradeable.

Its model calls are recorded in `llm_calls` like every other call, and count in the catalog's
call window (`max_calls_per_window` / `window_hours`) and the cost caps (`max_cost_usd_per_run` per
relationship, `max_cost_usd_per_day` shared with the `llm` step that ran just before).

Order: `open` requests first, by their window's peak profit (best first), then the oldest; then the
`sample` round-robin over the provenance groups, each in increasing `u` (the validity estimate
needs that order). A relationship with requests of both triggers is judged once (for the first);
the other request is answered with the same verdict (`reused`). A relationship that already has a
verdict for its current definition (from `--from-requests`, an earlier night) is answered from it,
no call. PROPOSED, VERIFIED, ACTIVE, SUSPENDED and REJECTED relationships are all judged
(`verify_judge_any_status`), decide only; `status_after` is the status as it is (unchanged).

Limits: at most `verify_max_per_night` relationships judged with model calls per UTC day (every
request verification of the day counts, so a second `apab daily` the same day adds nothing), split
`verify_night_share_open` / `verify_night_share_sample` (an unused share goes to the other);
`verify_parallel` relationships at once under one hold of `<data_dir>/discovery.lock` (a share is
reserved before a judgement starts and given back when it made no call); no new judgement after
`verify_max_minutes`. A usage limit ends the step WARNING ("usage limit, N left"): nothing is
retried that night, the rest stays pending. A reached cost cap or call window ends it WARNING the
same way, naming the cap. A judgement that fails (a call error) is counted and its request stays
pending for the next night. A cap or the time limit ends it OK. `verify_max_per_day` /
`verify_max_per_window` are not used by the step: they cap `apab discover verify --from-requests`,
which counts the step's verifications too (the same `verification_results`).

The step's line in `apab daily` (its summary in the record has the same under named keys):
`N judged (C call(s)), R reused, E error(s); valid/invalid/uncertain open a/b/c; sample a/b/c;
wrong_direction W; pending left ...; judge time median S s, p90 S s; delay median H h; K invalid
with windows (peak profit P); conflicts X [(rechecked n, no longer valid m, c call(s))]; stopped:
done|cap|time limit|usage_limit|cost_cap|window_budget`.

What a night costs: one call per relationship judged (`verify_requests_num_verifiers` = 1; a
relationship rejected by the deterministic checks costs none), so N pending open/sample
relationships cost min(N, `verify_max_per_night`) calls, about 1-3 minutes each at Opus with
`verify_parallel` = 4: 150 relationships in about 40-110 minutes.

| setting (`[discovery]`) | default | |
|---|---|---|
| `nightly_verify` | false | the step runs only when true |
| `verify_request_triggers` | `["open", "sample"]` | in this order of priority; `near` is not accepted |
| `verify_night_share_open` / `_sample` | 0.7 / 0.3 | shares of the night's cap |
| `verify_max_per_night` | 150 | relationships judged with calls per UTC day (0: none) |
| `verify_max_minutes` | 180 | no new judgement after this |
| `verify_parallel` | 4 | relationships judged at once |
| `verify_judge_any_status` | true | false: PROPOSED and template-suspended only |
| `verify_requests_num_verifiers` | 1 | judges per request verification (also `--from-requests`, `discover judge`) |
| `verify_requests_change_status` | false | must stay false (the step refuses otherwise) |
| `verify_conflict_recheck` | false | true: each "valid" side of a conflict is judged once more (below) |
| `verifier_notes` | `["live_now"]` | add `"arrow_test"` for the arrow tests (below); `"cases"` is for `discover judge --note cases` only (below) |

`apab discover judge --id RID [--id ...] [--json]` runs the same judge on the given relationships,
whatever their status, and prints the verdict, failure category, confidence, issues and the judge's
time, and which checks it skipped as the markets' state of today (see above). It writes nothing but
the `llm_calls` rows (no `verification_results` row, no status, no template): for trying the judge
(e.g. on the reversed ladders) before the step is switched on. The prompt's time is the
relationship's first request in observe.db (its `open` one first), else its creation.
`--from-file PATH` adds the ids of a file (one per line, `#` starts a comment); `--note NAME`
(repeatable) adds a verifier note for this call only, so a note can be tried against the run's
config without editing it; `--out PATH` also writes the rows as JSON (with `arrow_tests` under
the `arrow_test` note, the checked `cases` under the `cases` note, and `answered` when the code
did not accept a "valid"). A `--from-file` line may carry a reason after a tab (the
files `apab study judge-sample` writes): only the part before the tab is the id.

A second opinion: `--model M [--effort E]` judges with that model (and effort) for this call only,
instead of `discovery.verifier_model` / `verifier_effort`; the config file is not changed. Like
every `discover judge` run it is decide only: its verdicts are NOT stored in
`verification_results` (the nightly judge's stored verdict stays as it was), no status changes,
no template is stored; they live in the `--out` file only, which `apab study judge
--verdicts-from FILE` reads ([`study_judge.md`](study_judge.md)). Its calls are recorded in `llm_calls` as
usual (purpose `verify`, the model that answered). Each row carries `judge_model` /
`judge_effort` (asked), `model` (served), `calls`, `input_tokens`, `output_tokens`, `cost_usd`
(billed: 0 on a subscription), `api_cost_usd` (the tokens at list prices; a backend that reports
no tokens is priced at the conservative constant) and `judge_s`.
`--max N` judges at most N relationships (the rest are printed as not judged). The `--out` file is
rewritten whole after each relationship (to `FILE.part`, then renamed over `FILE`): a stop (a
usage limit, a cost cap, Ctrl-C, a kill) leaves a readable JSON list of every row judged so far;
rows never judged are not written. An existing `--out` file is only continued with `--resume`:
the ids it holds with a verdict are skipped, the others (new, or a row with an error) are judged
and added, so a run stopped by a usage limit continues without paying twice. A file holding rows
of another `judge_model` is refused (one file, one opinion).

### The arrow tests (`arrow_test` note, off by default)

The judge has been seen to answer "valid" on a threshold ladder written the wrong way round while
stating the true fact that runs the other way. With `"arrow_test"` in `discovery.verifier_notes`
(or `discover judge --note arrow_test`) the judge is told to test every implication exactly as
written before its verdict: what YES of each side requires (for a threshold: the inequality on the
measured quantity), a world with A YES and B NO (a value BETWEEN the two thresholds, both markets
resolved with it), each direction of `<->` on its own; and to list each test in the answer's
required `arrow_tests` (`constraint`, `a_yes_when`, `b_yes_when`, `test_world`, `holds`). The code
does not accept a "valid" whose tests miss an implication of the relationship (`A -> B`, each
direction of `A <-> B`, those inside `all(...)`; `at_most_one` / `exactly_one` need none) or have
`holds: false`: it is stored "uncertain" (failure category `other`) with the first issue
`arrow tests incomplete: no test of ...` or `an arrow test failed: ...`. How a test names an
implication: written out (several in one entry, separated by ";"); a bundle by its parts
(`A or B -> C`, `A -> B and C`, `A -> not (B or C)`); or with an elision that spells exactly one
claimed implication (`A -> not (B or ... or K)`: the antecedent and the arrow written out). For a
relationship of more than 12 implications (a ladder against a partition: dozens of arrows, which
the judge tests "of the same form together") a "valid" is also accepted when an entry is
abbreviated, at least 2 claimed implications are tested, and no written-out test is the reverse of
a claimed implication; the row then carries `arrow_tests_grouped` (`explicit` of `claimed`). A
short ladder needs every arrow. Without the note the
prompt, schema and behaviour stay the same (a test pins their hashes).

### The cases (`cases` note: `discover judge` only)

A window buys one basket, which relies on one side of a relationship's constraints; whether the
judge's objection hurts that basket depends on the outcomes it leads to. With `--note cases`
(normally with `arrow_test` and `live_now`) the judge lists in the answer's required `cases` every
distinct way the markets' rules allow outcomes the claimed constraints forbid:
`outcomes` (the markets the case fixes, by alias:
`YES`, `NO` or `HALF` = a 50-50 resolution; the others left out), `breaks` (the constraint as
written), `reach` (`remote`: an unusual, specific event nothing at present points to;
`plausible`: the ordinary course; in doubt plausible) and `why`. The verdict keeps its meaning: a
"valid" has no case; a verdict not valid because the rules are too unclear may have none.

The model writes `outcomes` as a list of `{alias, outcome}` (structured outputs accept no object
with free keys); the row carries it as the object alias -> outcome of the format. The code checks
every case (`prompts.check_cases`) with the arbitrage engine's own enumeration
(`logic.states.enumerate_states`, whose `exactly_one` / `at_most_one` groups are categorical
choices, not 2^n): `checked` is `unknown_alias` when the case names an alias the relationship does
not have; `breaks` when no YES/NO world agreeing with the case's outcomes satisfies all the
constraints; else `does_not_break` (no case: kept in the row, ignored by readers). A `HALF` market
pays half of each side, so it satisfies neither a YES nor a NO claim: the case breaks unless ONE
world of the other markets satisfies the constraints for every YES/NO reading of its HALF markets
(each constraint is copied per reading, the HALF alias replaced by true/false; at most 8 HALF
markets per case). Only the constraints linked to the case's markets through shared aliases are
enumerated; more feasible worlds than the bound (1,000) means a world exists. A case the check
cannot decide (the enumeration's work bound, more than 8 HALF markets, constraints the DSL
rejects) stays `breaks` (the judge's word) with `unproven` saying why. A "valid" with a case
checked `breaks` becomes "uncertain" (failure category `other`, `answered` "valid") with the first
issue `a listed case breaks the constraints: <outcomes> breaks <constraint>`. A check of a case on
a 26-market `at_most_one` / `exactly_one` or a 26-step ladder takes about a millisecond.

Nothing of the cases is stored. Were `cases` put into `verifier_notes`, the nightly
judge would still work: the schema asks for the list, the check above applies (a "valid" with a
breaking case is stored "uncertain"), and `verification_results` keeps only the verdict, category,
confidence and issues, so the list itself is not stored (only a path that saves the
relationship, never the nightly judge's decide-only one, would keep it inside the relationship's
`verification` JSON, as it keeps `arrow_tests`: harmless, read by nothing).

### Conflicts among the verdicts (no model call)

After the night's judgements the step looks at the latest verdict of every relationship in
`verification_results` (for its current definition) and puts each implication between two
markets in a canonical form on condition ids (aliases differ between relationships; an arrow and
its contrapositive are one). A conflict is:

* `same_arrow`: the same implication in a relationship judged valid and in one judged invalid
  with `wrong_direction`;
* `reversed_arrow`: an implication in a relationship judged valid whose reverse is in another one
  judged valid (both hold only if the two markets always resolve alike; not counted when either
  relationship claims the equivalence itself).

Their count and ids are in the step's line and summary (`conflicts`). `apab discover judge-conflicts
[--json]` runs this pass alone on the stored verdicts, read-only (it can run with the run's config
from another checkout). With `verify_conflict_recheck = true` each side judged valid (not rechecked
before) is judged ONCE more, inside the step's lock and time limit, with the `arrow_test` note
forced on and the other side's finding (its counterexample, or the reverse implication) shown as a
claim to check that may be wrong. Its `verification_results` rows then carry the second verdict
(no schema change): `issues` starts with `recheck after a conflict (<conflict ids>) at <UTC ISO time>: first verdict
valid / <category> / confidence <c> / model <m>; ...`, then the second verdict's issues, then the
first's (prefixed `first verdict: `); `calls` of the row that made the first call grows by the
recheck's calls (2 in all); `picked_ms` / `done_ms` stay the first judgement's. Decide only, like
everything the judge does: no status, no template.

## The sync step's clarifications warning

After the listing the `sync` step fetches the clarifications the exchange published for every
member market of a relationship whose rules are checked (one request per event). A changed
clarification changes the rules fingerprint, and the rules check suspends the relationships
using that market. A member whose clarifications could not be fetched keeps what was stored: its
rules are unknown, not unchanged (fail closed), and the step ends as a WARNING:

`catalog sync incomplete: clarifications of N relationship member(s) could not be fetched (HTTP
429: a, budget: b, other: c; K checked; oldest check X h ago, M never checked) - ...`

and the step's result carries the same under `clarifications`: `checked`, `changed`,
`not_fetched`, `not_fetched_by` (`429` / `budget` / `other`), `oldest_check_age_h` (the age of the
oldest check among the members; null when none was ever checked), `never_checked`, `rate_limited`
(requests answered HTTP 429), `pauses`, `paused_s`, `pace_per_s` (the pace the refresh ended at;
null: the client's own), `stopped` (`budget`, `429`, `failures` or null), `seconds`.

How the refresh paces itself:

- HTTP 429 is not a failure. The whole refresh pauses once (the server's `Retry-After`, else
  15 s, doubling up to 300 s), asks that request again and goes on at half its pace, halved again
  at each pause, never under one request per 2 s. After 12 pauses in a row without one answer it
  gives up (`stopped: 429`). Other failures (5xx, timeouts): three in a row end it.
- `discovery.clarifications_budget_s` (1200; 0: none): after that long nothing more is asked; the
  members left are `budget`.
- Each fetch is noted (`market_clarification_checks` in the catalog database), and the members
  never checked, then those checked longest ago, are asked first. So what one night could not
  fetch is first the next night, and a warning on its own does not mean the same members are
  skipped every night.

When it needs a person: `budget` or `429` counts on some nights are expected and repair
themselves. Look when `oldest_check_age_h` is over 72 (three days: some member's rules have not
been looked at for that long), when `never_checked` does not fall from one night to the next, when
`not_fetched` grows night after night, or when `other` is not 0 two nights running (that is not
the rate limit: the cause is in the first members named in the message and in
`observe/logs/daily.*.log`). The observer's workers use the same address for their own requests
(5 a second in all) while the sync runs; moving the daily job to a quieter hour, or raising the
budget, are the two things a person can do. Nothing here is a reason to stop the observer.

## The llm step's clarifications refresh

The `llm` step (and `apab discover llm`) refreshes the same members' clarifications before its rules
check, so a clarification posted since the sync suspends now:

- Members whose clarifications were fetched less than `discovery.clarifications_fresh_h` hours ago
  (6; the sync's check times above; 0: every member at every run) are not asked again. The nightly
  sync runs an hour before, so on a normal night nothing is asked: the log says
  `the clarifications of all N relationship member(s) were checked within 6 h ... not refreshed
  again`, and nothing is reported as an error.
- The others are asked as the sync asks them (HTTP 429 waited out, the same budget).
- What could not be fetched is reported in markets and events:
  `the clarifications of N market(s) in M event(s) could not be fetched (HTTP 429: a, budget: b,
  other: c; K of L asked fetched, F fresh not asked) - ...`. Those markets keep their stored rules;
  a group with one of them is refreshed again before the models see it and is not analysed if that
  fails (fail closed).
- The run's summary carries `members_refresh`: `members`, `fresh`, `asked`, `fresh_h`, and when it
  asked: `checked`, `changed`, `not_fetched`, `not_fetched_events`, `not_fetched_by`,
  `rate_limited`, `stopped`, `seconds`.

## Exit codes and records

* `0` every step ok, warning or skipped; `1` a step failed; `2` could not start (another `apab daily`
  holds `<data_dir>/daily.lock`, a bad option); `3` stopped by a signal (above, "Stopping the job";
  takes precedence over `1`).
* Each run is appended to `<data_dir>/observe/daily/<UTC date>.json` (`{"date", "runs": [...]}`), and a
  summary is stored in the catalog key `discovery.last_run`, which the observer's status file and the
  dashboard show. A dry run records neither.

## Scheduling (macOS, launchd)

`apab daily install-launchd --at HH:MM [--label NAME]` writes `~/Library/LaunchAgents/<NAME>.plist`
(default `com.apab.daily`)
(`StartCalendarInterval`, local time; a run missed while the machine slept starts at wake) running
`apab --config <file> daily --json`, logs in `<data_dir>/observe/logs/daily.*.log`. It prints the
`launchctl bootstrap` / `bootout` commands and never runs them, never uses sudo. The plist's PATH
includes `/opt/homebrew/bin`, `/usr/local/bin` and `~/.local/bin` so the Claude Code CLI is found;
set `discovery.claude_cli_path` to an absolute path if it lives elsewhere.

A second scheduled job from ANOTHER config and directory (for example a second discovery pass in
`~/apab-opus/`) needs its own label: `apab --config ~/apab-opus/config.toml daily install-launchd --at HH:MM --label
com.apab.daily.opus`. Its logs go to that config's own `<data_dir>/observe/logs/`. A plist of the
same label that runs another config (another program or working directory) is never overwritten:
the command refuses (exit 2) and names the job it would replace, unless `--replace`.

The judge on the first window has its own LaunchAgent, `apab discover judge-open install-launchd
[--mode watch|tick] [--every SECONDS] [--print] [--replace] [--label NAME]` ([`judge_open.md`](judge_open.md)):
`~/Library/LaunchAgents/com.apab.judge-open.plist`, logs `<data_dir>/observe/logs/judge-open.{out,err}.log`,
the same PATH. A plist of that label for the same config in the other mode is overwritten (switching
mode); for another config it is refused unless `--replace`.

## The benchmark seed: `apab discover import-seed`

```
apab discover import-seed --from <benchmark directory> [--name opus_only_v1] [--dry-run] [--json]
```

The benchmark directory is the coverage benchmark's working tree (`<sample>/pairs/gold.json` and
the score files); only its summary, `benchmarks/coverage/README.md`, is in this repository.

Imports the constraint atoms that only the strongest proposer found in the coverage benchmark (the
`lost` lists of each sample's `score_pairs_r13p.json`, else `score_pairs.json`): one relationship per
judged-valid atom whose legs are all open markets now, saved PROPOSED (REJECTED when the deterministic
checks fail, as a fresh proposal would be) with source and provenance `import:<name>`. Both screen
strata (likely, possible) are imported; the stratum and the benchmark origin are stored under
`verification.import`. Dead atoms are counted per sample. A second import changes nothing. When a
later discovery pass proposes the same relationship, its finder is added next to the import row,
and the panel keeps the relationship in its `import:<name>` provenance group (sample it with a rate
key such as `"*|import:*|*" = 1.0`).
