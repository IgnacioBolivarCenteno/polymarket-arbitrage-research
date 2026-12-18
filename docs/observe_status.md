# `status.json`: the state of a running `apab observe`

The schema of the status file the observer writes, for anyone who reads it: an operator checking a
run, a script or dashboard built on it, or a developer extending it.

`apab observe` rewrites `<data_dir>/observe/status.json` every `observe.status_every_s` (default
5 s) and once more when it ends. The file is replaced atomically (temp file + rename): a reader
sees a whole document or the previous one, never half of one. Read it instead of talking to the
process; `apab observe status --json` prints it with the verdict fields added (below). Code:
`src/apab/observe/status.py`.

Conventions: times are epoch milliseconds (`*_ms`), durations seconds (`*_s`), sizes bytes or GB as
named. A value that is not known is `null`. Non-finite numbers are written as `null`. A section
whose provider failed is `{"error": "<Type>: <message>"}`; the other sections are still written.
New keys may appear in any section without a schema change; `schema` changes when a key is
removed or its meaning changes.

## Top level

| key | meaning |
|---|---|
| `schema` | `1` |
| `state` | `starting` (loading the universe), `running`, `stopping` (a stop was asked; shutting down), `stopped` (the final write) |
| `written_ms` | when the document was made |

## `process`

`pid`, `started_ms`, `heartbeat_ms` (taken on the event loop: a stale heartbeat means a hung or
dead process), `uptime_s`, `version` (apab), `git_commit` (of the checkout the code runs from, or
null), `python`, `executable`, `host`, `platform`, `status_every_s`, `session_id` (row of
`obs_sessions`), `end_reason` (null while running; `stopped`, `duration`, `cancelled`,
`error: ...`, `stop timed out`).

### `process.cpu`: the CPU ledger

Where this process's CPU went, in every process's document (the one process, the coordinator, each
worker; the coordinator's `workers[]` entries carry each worker's as `cpu`). Always on, no
setting. `apab observe status` prints one line per process, shares of the process's CPU:
`cpu: 1,559 s; loop 81% (frames 22%, evaluations 31%, tick 2%, other 24%), reload 9%, archive 4%,
other 6%` (then `cpu w0: ...` per worker; sections and threads under 0.5% are left out of the line).

Two caveats. **Cumulative since the process started**: for a period (an hour, one test run)
take the difference of two readings (`apab.observe.cpu_ledger.diff`); a restarted
worker starts again from 0. **The sections are wall time on the loop** (`time.perf_counter`
around code that does not wait): that is the loop thread's CPU unless the thread was descheduled
(an oversubscribed machine) or waited for the interpreter lock held by another thread (a reload's
`_prepare`, the status thread): then a section is larger than its CPU and `loop.other` smaller, and
can even go below 0.

| key | meaning |
|---|---|
| `process_s` | `time.process_time()` at the reading: every thread of the process |
| `threads.loop` | the event-loop thread's own CPU (`time.thread_time()`, read by the loop when it builds the status) |
| `threads.<job>` | each job run in a worker thread through `apab.observe.stall.in_thread`, by its name: `reload` (the universe's stamp and `_prepare`), `release-memory`, `flush` (the store flush), `status` (the thread providers and the file write), `controller`, `subscription-order`, `archive-guard`, `coverage-checkpoint`, `daily-done`; the coordinator also `worker-stats`, `assign-*`. The thread's `time.thread_time()` difference around the job; a job still running at the reading is not in yet |
| `threads.archive` | the archive writer thread (its `writer_cpu_s`: compression, file writes) |
| `threads.other` | `process_s` minus all of the above: the compiled core's I/O threads (`observe.core_sockets = "rust"`: TLS and the WebSocket protocol), `asyncio.to_thread` work not run through `in_thread` (closing the core's sockets, joining a worker), the stall watchdog (`apab-stall-watchdog`, a look every poll), a worker's coordinator-pipe watcher, jobs in progress |
| `loop.frames` | Python's sockets: each frame's decode and `MarketFeed._process_frame` (book update, listeners, dirty marks, observer hooks), timed every frame (about 0.15 us a frame). The core's sockets: each drain's whole time (`CoreSockets._drain`: taking the queue, every frame's `_process_frame`, the resync tasks) |
| `loop.evaluations` | the evaluation pass's holds (`eval_sched.run_pass`: from the first evaluation to the yield, or to the pass's end) plus the delay-profile rechecks (`run_delay_rechecks`): `process_relationship` with its skip check, the observer, the bookkeeping |
| `loop.tick` | the per-second `tick()` (sleep / feed / socket / start-up / overload checks, usability fan-out, coverage, archive checks, memory log, gc freeze) |
| `loop.status` | the loop part of a status build (`StatusPublisher.snapshot`: every loop provider). Its thread part is `threads.status` |
| `loop.reload` | installing a new universe on the loop (`_install`; a reload whose inputs did not change installs nothing) |
| `loop.flush` | only where the flush runs on the loop (the replay bench); live it runs in a thread: `threads.flush` |
| `loop.other` | `threads.loop` minus the sections: the sockets (Python's: TLS, the WebSocket protocol, `websockets`), asyncio itself, the feed's ping / lag / roll jobs, the controller's period on the loop, the resolution and CLOB-check jobs, the coordinator's whole loop, everything not timed. The sections never nest, so this is what the sockets and the untimed jobs cost |
| `gap` | inside `loop.evaluations`: what the gap function (`GapFunction.evaluate`: reading the costs and solving) took. `gap_us` / `gaps` in all (microseconds, evaluations); `gap_us_<shape>` / `gaps_<shape>` / `relationships_<shape>` per solver shape (`partition`, `chain`, `vertices`, `lp`); beside them the recorder's `evals`, `eval_ms` (the whole evaluation), `eval_skips`, `quick_skips`, `solves` (the plan solver), `solver_memo_hits`. `gaps_unusable` counts with `gaps_<shape>`. Absent (null) in the coordinator |
| `plan` | inside `loop.evaluations`: the plan solver's load, cumulative since the process started (`Observer.plan_costs`). Per step `<step>_ms` / `<step>_n`: `token_inputs` (the solver inputs of an evaluation that may have a plan), `probe` (the probe solve at `observe.probe_budget_usd`; a memo hit is not one), `ladder` (the size ladders' solves, the delay ladders' and the virtual position's own budget), `verdict` (the real strategy's verdict at an opening), `open` / `update` (opening a window / a positive evaluation of an open one, OUTSIDE the ladder solves and the verdict they make). Inside the MILP solver, every caller in the process (`apab.arb.solver.SOLVE_STATS`): `lp_relax_n` / `lp_relax_ms` (HiGHS' LP relaxation, one per `_solve`) against `branch_bound_n` / `branch_bound_ms` (the branch and bound when the rounded relaxation is not good enough), `rounding_resolves`. And `solves`, `memo_hits` (the solver memo: the same inputs as last time), `plan_deferred` (evaluations whose re-solve the schedule `observe.window_resolve_*` deferred; 0 with it off), `windows_open`, `highs_threads` (0 = HiGHS' own threads, 1 = one thread: `observe.solver_threads` as applied in this process; the `plan:` line then says `HiGHS 1 thread`). `fruitless_n` / `fruitless_ms` (probe solves, part of `probe`, that found no plan or raised), `slow_solves` (probe and ladder solves over 100 ms), `probe_backed_off` (evaluations whose probe waited: `observe.probe_backoff_*`), `probe_backoff_broken` (waits the gap guard ended), `ladders_stretched` (windows whose periodic ladder waited beyond `ladder_interval_s`: `observe.window_ladder_fraction`, counted once a wait); (the duty cycle of [`observe_operations.md`](observe_operations.md); present only with `probe_backoff_fraction` or `window_resolve_fraction` on) `probe_backed_off_nogap` (of `probe_backed_off`: waits without a known gap, a needed book unusable), `probe_recovery` (probes made at once in a wait because the books were usable again), `duty_deferred` (of `plan_deferred`: re-solves deferred by the duty cycle alone), `suspended_deferred` (evaluations of a suspended window not solved), `suspended_unsolved` (windows suspended without a solve), `resume_solves` (solves of a suspended window at the return of its books); in `top` also `fruitless`, `fruitless_ms`, `slow`, `backed_off` and `tracked` (in the universe now: a relationship shed or unloaded keeps its costs since the process started). The `plan:` line adds `fruitless N (S s), slow N` and, when not 0, `backed off N`, `ladders stretched N`. `top`: the 15 relationships with the most plan-solver time (probe and ladder solves) since the process started, each `id`, `solves`, `ms`, `memo_hits`, `window_open` and `window_since_ms` (now), `tokens` and `levels` (ask and bid levels) of its last solver inputs. `apab observe status` prints a `plan:` line (`plan w<i>:` per worker) under each `cpu:` line: solves, memo hit share, probe / ladder / token-input / open+update seconds, LP and B&B seconds, deferred, the costliest relationship. Null in the coordinator. Costs: two clock reads around calls of a millisecond and more |
| `counts` | beside the seconds, for per-unit costs: `frames` (handled), `evaluations` (relationships handed to the evaluation, skips included), `ticks`, `flushes`, `status_builds`, `reloads` (installs) |

## `feed`

`tokens_subscribed`, `tokens_usable` (subscribed minus the books the feed counts `dirty`; null when
the feed does not count them) and `stats`: whatever `MarketFeed.stats()` returns, passed through
unchanged (connections, connected, per-shard entries, frames, reconnects, ...; its keys belong to
the feed and may grow, e.g. lag and Mbit/s). `connections_planned` / `connections_open` (the feed's
connections and those up) and `connection_budget` (`polymarket.ws_max_connections`: what one address
may hold; the doctor's `connections` check compares the plan with it).

`core`: the book store in use, `kind` `"rust"` (the compiled core `apab_core`) or `"python"`,
`version` (the core's, null when it is not installed), `setting` (`observe.core`), and with the
core `frames_core` / `frames_refused` (messages the core decoded and applied / left to the
feed's Python path: odd frames, e.g. `last_trade_price`), without it `import_error`. With
workers, each `workers[]` row has `core` (its `kind`). `observe status` prints it as the `core:` line.

`core.sockets`: the feed's sockets, `kind` `"python"` (websockets on the loop) or `"rust"`
(the core's actors, `observe.core_sockets`). With `"rust"` also: `io_threads`, `setting`,
`frames_read` / `bytes_read` (by the actors), `frames_handled` (in the drain), `frames_dropped`
(messages of a connection the feed had closed already: never handled), `queued_frames` (waiting
now), `queue_high_frames` / `queue_high_bytes` (the most waiting at once, the whole process),
`panics` (actors that panicked; each closed its connection), `open`, `drains` (in the figures
below: the last 4,096 drains), `events_per_drain` (`p50`, `p99`), `drain_ms` (`p50`, `p99`, `max`
since the start), and information that no rule reads: `net_lag_ms` (`p50` / `p99` / `max` /
`n` of the last 4,096 data lag samples counted to the ACTOR's receipt instead of to the handling:
the network and the exchange alone) and `pong_rtt_net_ms` (`median` / `max` over the connections
of the last PING -> PONG round trip to the actor's read). The recorded and trusted figures keep
their meaning (`stats.shards[].lag_ms`, `pong_rtt_ms`, lag gaps, `max_feed_lag_ms`: to the
HANDLING, the loop's delay included); `stats.frame_wait_ms` is receipt -> handled with either
sockets, and with `"rust"` its receipt is the actor's (prompt), so it shows the loop's delay
directly. Each `workers[]` row has `core_sockets` (its `kind`). The `core:` line ends with
`; sockets rust (N I/O thread(s), drain p99 ... ms, queue high ... frames)`.

`core.eval`: where the evaluations' cost reading runs, `kind` `"rust"` (the compiled core:
`observe.core_eval` is `"rust"` / `"auto"` and the store is the core's 0.3.0 or later) or
`"python"`, and `setting` (`observe.core_eval`). With `"rust"` also these counters of the process
since its start: `calls` (evaluations whose cost reading ran in the core), `unchanged_calls` (skip
tests answered there, `observe.eval_on_top_change_only`), `books_read` (books whose freshness and
top it read: the Python path's `fresh_entry` calls), `lazy` (of them handed to the evaluation's
view unbuilt, as a marker), `lazy_resolved` (markers a later reader turned into the snapshot: the
quick filter, the solver, the recorder, virtual positions; `lazy - lazy_resolved` snapshots were
never built), `members_reused` (members whose books had not changed since that relationship's
last evaluation: their results reused) and `solved` (partition / chain optima computed in the
core). Each `workers[]` row has `core_eval` (its `kind`). The `core:` line ends with
`; eval rust (N evaluations, M skip tests)`.

`stats.refusal`: whether the exchange refuses new connections (HTTP 4xx/5xx to the WebSocket
handshake; 429 seen above about 458 connections), one state for every process of the machine
(`observe/ws_refusal.json`): `state` `open` / `refused` (nothing opens but one try per wait) /
`recovering` (accepted again, opening at `pace_per_s` until the pace is back), and while not open
`since_ms` (the first refusal of the episode), `refused_ms`, `status`, `refusals`, `tries`,
`wait_s`, `next_try_ms` (refused) or `resumed_ms` (recovering); per process `refused_here`,
`tries_here`, `recycles_held` (lag recycles not made while refused). `stats.lag_episodes` (times a
connection became lagging), `stats.lag_recycles` (connections closed and reopened for lagging
`polymarket.feed_lag_recycle_s`), and with `polymarket.feed_lag_recycle_min_gap_s` > 0 (both 0
without it): `stats.lag_recycles_postponed` (connections whose due recycle had to wait for its turn,
counted once per wait) and `stats.lag_recycles_spared` (of those, the ones that recovered while they
waited and were never closed: the share spared / postponed says whether the pacing was right). In
the coordinator's `status.json` these are the workers' sums. Local lateness: `stats.loop_drift_ms` (the
drift probe: how late a 100 ms timer of this process fired over the last `feed_lag_recover_s`,
`p95` / `max` / `n` / `window_s`), `stats.local_late_ms` (the worst of that drift and the per-second
frame-wait p95 over the same window: at least half of `max_feed_lag_ms` means this process is late
itself), `stats.lag_recycles_local` (lag recycles NOT made because the lateness was local, counted
once per episode of a connection: it is recycled later if it still lags once the process has been
on time for `feed_lag_recover_s`) and `stats.ping_overdue_skipped` (PING-overdue timers that fired
more than a sixth of `max_feed_lag_ms` late themselves and therefore marked nothing). `stats.reconnects_by_reason`
counts a refused handshake as `refused` (a network failure stays `connect_failed`). The screen of
`apab observe status` says it in one line: "exchange: the exchange refuses new connections (HTTP 429)
since HH:MM UTC; N of M connections up; next try HH:MM UTC". That is NOT a reason for exit 1 (the
exit code stays what the rest says): the observer is at work, the connections that are up keep
working, the others are in a `feed_down` gap, it recovers by itself, and a restart would only open
everything again.

## `universe`

`relationships_total` (candidates in `observe.statuses` before any filter), `relationships_tracked`
(evaluated now), `relationships_in_panel` (core-panel members tracked; null without a panel),
`panel` (the panel counts), `tokens_tracked`, `share_tracked` (tracked / total: the total is every relationship of the catalog in `observe.statuses`, the ended ones too), `relationships_ended` (skipped as `no_tradeable` or `event_closed`: their markets are closed, resolved or in resolution), `relationships_open` (total - ended), `share_tracked_open` (tracked / open: the figure the status line and the dashboard show), `markets`
(tradeable markets observed), `skipped` (why the others were left out, by reason), `reloads`
(`rebuilt` / `unchanged` reloads of this process, `last_reason` of the last rebuild
(`start`, `always` (the one process), `catalog`, `assignment`, `panel`, `resolved`,
`clob_records`, comma-separated) and `offset_s`, the worker's reload phase).

## `windows`

`open_now`, `profit_now_usd` (sum of the current probe profit of the open windows),
`distinct_now`, `profit_distinct_usd` (the same, each opportunity counted once: below),
`opened_today_utc`, `opened_this_process`, `opened_last_hour`, `opened_last_day`,
`opened_since_ms`. The last-hour / last-day counts cover this process only (a restart starts them
again; `opened_since_ms` says from when). History is in `observe.db` (`apab study report`).

`open_now` and `profit_now_usd` are per relationship: the catalog holds several relationships over
the same markets that say the same thing (or one contains another), and when that link is
mispriced each of them has a window with the same basket, so the same money is counted several
times. `distinct_now` (number of opportunities) and `profit_distinct_usd` (their profit) count it
once, by the study's rule ([`observe_estimators.md`](observe_estimators.md) 6.3, here among the windows open now): two
open windows are the same opportunity when their current baskets (bought token ids; the
recorder's window keeps them, the row's `basket_sig` is the opening one) share a token; a group is
a connected component; its profit is the largest current profit among its windows. Both are null
when the observer cannot tell (no basket on its windows, any error); never an error of the
section. With workers both are summed over the workers; that is exact, because relationships
that share a token are always in the same worker (`apab.observe.assignment`: the unit is a
connected component of the token graph; the balance never splits one; a join moves relationships
after stopping the workers concerned). A worker without the figures makes them null.

## `top`

Up to 20 relationships ranked by current interest: open windows first, by current profit, then the
others by smallest gap (distance to profit at the top of the book, per 1 USDC of payout; negative
= profitable). Each: `id`, `kind`, `label` (title), `gap`, `window_open`, `profit` (USD, open
windows), `size` (open window: cost of the probe basket in USD; otherwise the USDC of payout the
top-of-book levels can supply), `age_s` (open window: time open; otherwise age of the latest
evaluation), and for an entry without a window `why_no_window`: the first reason, in this order,
that the latest evaluation opened none: `not_profitable` (gap >= 0), `unusable_books` (a book of
the gap's basket is not fresh now), `market_excluded` (a basket market is not tradeable or has a
taker delay), `below_min_profit` (-gap x size below the observation's minimum profit, 0.001 USD),
`below_min_size` (the top-of-book size is below a leg's minimum order size, or a leg's notional at
that size below `strategy.min_buy_notional_usd`), else `no_plan` (the solver found no basket at the
probe budget anyway). An open window also has `group` (the id of its opportunity's representative:
the window with the largest profit, ties the smallest id; `windows` above) and `group_size`
(relationships with an open window in that opportunity); the representative of a group of more
than one has `group_others` (`id`, `label` of the others, at most 20). Ties in profit are ranked
by id, so a group's representative is listed whenever one of its members is. Why a negative gap can have no window: the gap prices the cheapest covering
basket at the top of the book with no minimum size, while a window needs a real plan at
`observe.probe_budget_usd` that respects minimum order sizes, the minimum buy notional and the
minimum profit with every leg filled at its limit price; a thin top level (often a cheap leg whose
few shares are worth less than $1) gives a negative gap and no plan. There is no debounce between
the two: the gap and the window decision come from the same evaluation.

## `jobs`

One entry per job of the run (`feed`, `evaluate`, `resync`, `reload`, `resolutions`, `status`,
`windows`, `tick`, `flush`, `delays`, `health`, and `status_file`, the writer of this file):
`state` (`running`; `restarting`: crashed, waiting for its backoff; `degraded`: restarted less than
10 minutes ago; `ended`: returned, e.g. disabled), `started_ms`, `last_run_ms` and
`last_duration_s` (periodic jobs: the last run), `last_error`, `last_error_ms`, `restarts`,
`backoff_s` (the next delay grows 1 s, 2 s, 4 s ... up to 5 min; back to 1 s after 10 minutes
without a crash).

## `storage`

`archive_mb_per_day` (the compressor's output over the last status interval only, a few seconds:
an instantaneous figure, what the stop summary prints as `archive=...MB/day`; for disk planning use
`apab archive status`'s `write_bytes_per_day`, the archive files' growth over the time they cover in
the last 24 h, which the doctor's `disk` check reads), `observe_db_bytes` (observe.db and its WAL, the file on disk), `observe_db_used_bytes` (its
pages in use, not free, + the WAL: what `observe.max_db_gb` is compared with; the detail roll-off
frees pages that later rows reuse, so the file stops growing while this goes up and down by a day of
detail), `observe_db_growth_mb_per_day` and `observe_db_growth_basis` (of the bytes in use:
with the roll-off working, the summaries' growth; the slope over the last day this process saw, or
the average since the first session before an hour of it), `observe_db_drop_tier` (0, or the
size guard's tier: 1 = telemetry, ladders and marks are NOT written, 2 = window samples neither;
each tier is a `detail_dropped` gap), `detail` (read every 10 min: `held_from_day` the first UTC
day of detail still in observe.db, `rolled_off_days`, `waiting_ship` files exported and not yet
shipped and verified, `waiting_delete`, `last_export_ms`, `last_delete_ms`), `observe_db_free_bytes` (pages free for
reuse: a delete does not shrink the file), `free_disk_gb` (the data directory's drive),
`archive_gb` (the raw-feed archive directory, measured at most once a minute; null when archiving
is off), `archive_free_disk_gb`, `archive_guard` (the disk guard's state when the runtime has one:
`paused`, `pause_reason`, `last_actions`, ...; else null), `db_lock_waits` (this process's waits for
observe.db's write lock since it started: `transactions`, `lock_wait_ms_total`, `lock_wait_ms_max`,
`lock_waits_over_100ms`; and how long it held the lock itself, lock to commit: `lock_hold_ms_max`,
`lock_holds_over_100ms`; a hold of a second or more is logged, event `db_lock_held` with `what`;
with workers each worker's own file has its own).

## `gaps`

`open`: the gaps open now (`feed_down`, `overload`, `archive_drop`, `archive_stopped`, ...), each
`{"since_ms", "detail"}`; `counts`: gaps opened this session by kind (a `sleep` gap is opened and
closed at once, so it only shows here); `lag_p50_ms` / `lag_p95_ms`: evaluation lag in the minute so
far.

## `controller`, `discovery`

`controller.signals`: `wait_ms` (frames' wait in this process between receipt and handling, median
of the per-second p95 over 5 s), `loop_delay_p95_ms`, `backlog_age_ms`, `cpu_pct` (the load signals:
only these shed) and `lag_ms` (the feed lag, recorded, decides nothing: a late network is a `lag`
gap). `feed.stats.frame_wait_ms`: that wait over the last minute (`p95_median`, `p95_max`, `max`, `n`).
`controller.signals.stall_ms` (only when there was one): the worst loop stall since the previous
period (recorded, decides nothing). `controller.signals.backlog_p50_ms` / `backlog_max_ms` (only
when the backlog sampler runs): the period's time-weighted median and worst sample of the
backlog age; the median is what the marks judge (`backlog_age_ms` stays the sample at the tick).
`controller.state` says what it is doing in plain words: "keeping up", "late for 40 s:
shedding 10% (100% tracked)", "taking back: 85% tracked, next step (10% of the load) in 60 s",
"holding (sleep): ..."; beside it `level_since_ms` (when the level began), `late_periods` (late periods
among the last `shed_window_periods`), `settling` (within `settle_s` of a shed), `shed_step` /
`readd_step` (the next steps' shares), `readd_in_s`, `kept_up_share` (of the quiet window), and
`last_apply_ms` (ms each step of the last action held the loop). With workers the merged
`controller` has `states`, `since_ms` and `shares` per worker; `observe status` prints one line
per worker. Top level `eval_sched`: `slice_ms`, `passes`, `evaluated`, `yields`,
`dropped_repeats`, `longest_hold_ms`, `last_pass_ms`, `last_pass_size` of the evaluation passes. `controller` as a whole is what `runtime.controller_status()` returns, null when the runtime has
no controller. `discovery`: the summary of the last discovery run when the catalog records
one (catalog kv key `discovery.last_run`, JSON), else null.

## `stall`

The stall recorder of this process (`src/apab/observe/stall.py`, [`observe_operations.md`](observe_operations.md), "The
stall recorder"): `enabled`, `threshold_ms` (`observe.stall_log_ms`); `last_hour` (`count`:
stalls over the threshold in the last hour, `worst_ms`); `session` (`count`, `worst_ms` since the
process started); `causes` (up to 10: `cause` = job name or `gc0`/`gc1`/`gc2`/`unknown`, `n`,
`worst_ms`, most frequent first); `last` (the last stall as logged: `at_mono`, `stall_ms`, `job`,
`cause`, `frames`, `samples`, `gc`, `gc_ms`, `rss_mb`, `state`, `window_ms`, `cpu_ms`,
`proc_cpu_ms`, `waiting_for`, `threads`, `ru`); `states` (stalls per state `busy` / `waiting` /
`not_run` / `mixed`); `waiting_for` (up to 5 `{thread, n, worst_ms}`, the threads the loop
waited for in `waiting` stalls); `suppressed` (lines over the hourly cap);
`jobs_slow` (job -> `n`, `worst_ms` of runs that held the loop over 100 ms); `gc` (`gen0` / `gen1`
/ `gen2`: collections `n`, `total_ms`, `max_ms` since the start); `gc_threshold`; `gc_freeze`
(`enabled`, `full_every_s`, `freezes`, `last_ms` /
`max_ms` of the collection before a freeze, `collected`, `automatic_full`: false once the
automatic full collections are off). In the coordinator's `status.json` (workers): `stall` merges
the workers' (`last_hour` and `session` with `count` summed, the worst and its `worst_worker`;
`causes`, `states` and `waiting_for` summed) plus `coordinator` (the coordinator's own section); each entry of `workers` adds
`stall_hour_worst_ms` and `stall_hour_count`.
`stall.coordinator.checks`: how late the coordinator's own loop came to its checks (the
stall recorder watches the event loop, not that coroutine: a check that awaits something for long
shows only here): `interval_ms` (`check_s`), `late` (checks at least `late_over_ms`, 1,000, after
they were due; each logs `coordinator_check_late`), `worst_ms` / `worst_step` (the worst lateness
of the session and the step of the round before it that took longest: `check_workers`, `status`,
`worker-stats`, `flush`), `last_ms` / `last_step` (the last late one). A check more than 10 s late
is what writes a `sleep` gap.

## With worker processes (`observe.workers` >= 2)

`status.json` is written by the coordinator; each worker writes its own file of the same schema
(`observe/workers/worker-<i>.json`). The coordinator's document keeps every key above:
`process` is the coordinator's (`role: "coordinator"`, `workers`, plus `rss_mb_total`: coordinator
and workers, `rss_mb_max_worker`); `feed` sums the workers (counts summed, every key with lag,
delay, age, `_ms`, p50 / p95 / max: the worst worker; `shards` concatenated with `worker`);
`universe` has the coordinator's totals and the workers' tracked counts summed, and
`universe.reloads.held`: the reload hold the coordinator is honouring (`by`, `since_ms`,
`until_ms`: wall ms; set when a periodic reload fell due while `observe/reload_hold.json` was in
force, null when none ([`daily.md`](daily.md), "The reload hold"); `apab observe status` then prints
"universe reload held by the daily job since HH:MM UTC, until at most HH:MM UTC"); `windows` sums;
`top` merges the workers' lists (each entry with `worker`); `gaps.open` gives each kind once with
the `workers` that have it, `counts` sums (the coordinator's `startup`, `sleep`, `worker_down`
included); `controller` is the worst level with `levels` per worker; `jobs` holds `coordinator` and
each worker's jobs as `w<i>:<job>`. Added in the coordinator's document: `workers` (one entry per worker: `pid`, `alive`, `state`,
`restarts`, `last_exit`, `assigned`, `load_estimate`, `load_share` / `size_share` (its share of the
work and of the size, relationships by default, in the plan in force; null before the first plan), `heartbeat_age_s`, `uptime_s`, `rss_mb`,
`cpu_s`, `relationships_tracked`, `tokens_subscribed`, `tokens_usable`, `connections`, `connected`,
`refusal` (its feed's refusal state), `lag_p95_ms`, `gaps_open`, `windows_open`, `controller_level`) and `assignment` (`relationships`, `reloads`, `moves`, `reload_last_s` / `reload_max_s`: how long the last / the longest reload of the session took, selection to the workers' message; `relationships_per_worker`, `load_share`, `size_share`: lists per worker of the plan in force, also in the coordinator's `assignment` log line).
`process.cpu_s` (CPU seconds so far) is in every process's document. `rss_mb` is read on macOS
too (libproc `proc_pid_rusage`, `ri_resident_size`). `process.footprint_mb` (macOS only:
`ri_phys_footprint`, compressed and swapped pages included; null elsewhere) is what the memory
guards (`observe.rss_restart_mb`, `observe.worker_rss_restart_mb`) compare where it exists: in a
laptop run the resident size stayed at 2.9-3.8 GB against a footprint of 6.8-8.1 GB.
With `observe.archive`: `storage.archive_gb` is the whole archive directory (every worker's files)
in every document; `storage.archive_guard` is the coordinator's guard (one for the whole directory)
in `status.json` and null in a worker's own file (workers do not guard).

Also: `process.evaluations` (evaluations so far) in every process's document; the
coordinator's `memory_guard` (`rss_restart_mb`: `observe.worker_rss_restart_mb`, null when off;
`min_interval_s`, `restarts`, `last`: `at_ms`, `key` = the worker, `rss_mb`, `limit_mb`), `gap_s` (the
shortest time between two memory restarts of different workers: 300 s, never more than
`min_interval_s`, which is per worker) and `last_over_s` (how long the last restarted
process had been over the limit, from its first heartbeat above it; also in the log line
`rss_over`).
`supervisor.json` has the same `memory_guard` for `observe.rss_restart_mb` (key 0: its child), and
its `restarts` list the reason `memory`. The `startup` gap's `detail` gains `bookless` (tokens the
exchange says have no order book), `pending` and `pending_ids` (still without a book when it
closed) when there were any.

## Added by `apab observe status --json`

`path`, `stale` (heartbeat older than 3 x `status_every_s`), `alive` (the pid exists on this
machine), `healthy` (alive, not stale, not stopped), `heartbeat_age_s`, `exit_code` (0 healthy, 1
stale / dead / stopped / stopping / paused, 2 no status file), `paused` and `paused_until_ms` (a
pause asked with `apab observe pause` or the dashboard, from `control.json`; null: until resumed), `stopping` ("stop requested" / "pause
requested": asked, the observer still alive) and `supervisor` (from `supervisor.json`: `state`
(`paused` during a pause), `pid`, `alive`, `want`, `child_pid`, `restart_count`, `last_reason`,
`last_restart`, `next_start_ms`, `heartbeat_ms`, `paused`, `paused_until_ms`; null when no
supervisor ever ran here). The screen says "PAUSED ... until HH:MM UTC (not a fault)", and
"network: NONE since HH:MM UTC" when every feed connection is down, and "exchange: ..." while the
exchange refuses new connections (see `feed`); the `workers:` line gives each worker's connections
up and "REFUSED by the exchange".

`judge_open` (only when `discovery.judge_open` is on, or its state file exists: else no key and no
line): the judge on the first window ([`judge_open.md`](judge_open.md)), from its state file,
pause file, lock files, the installed LaunchAgent and the config only (no database read). `enabled`;
`word` (`off`, `on`, `paused (until X)`, `nightly job`, `backing off (<reason>) until HH:MM UTC`,
`crash loop (sleeps until HH:MM UTC)`, `refused (...)`); `mode` (`watch` / `tick`: the installed
plist's, else the state file's) and `installed` (the plist's mode, null: none); `watcher_running`
(`judge_open.lock` held); `state` (the watcher's); `beat_age_s`; `rss_mb`, `rss_peak_mb` (the
watcher), `tick_peak_mb` (the last tick's process); `paused` (the pause file in force); `night_judge`;
`backoff_until_ms`, `backoff_reason` (only while in force); `crash_until_ms`, `last_error`,
`orphan`; `today` (`judged`, `calls`, `valid`, `invalid`, `uncertain`, `errors`, `reused`,
`delay_s_median`: zeros once the UTC day changed and no tick has run since); `budgets` (`hour`,
`5h`, `day_own`, `day_total`: [used, limit]); `last_tick_ms`, `last_result`; `change_status`;
`limits` (`hang_s`, `interval_s`, `max_tick_s`, `rss_warn_mb`); `line` (the screen's line). The
screen's line before the supervisor's: `judge on open: <word>; watcher running (beat N s ago, N MB,
peak N MB) | tick mode | watcher NOT RUNNING; today N judged (valid a / invalid b / uncertain c),
median delay S s; budget hour x/40, 5h y/120, day z/250 (all judgements w/150); last tick HH:MM UTC
(result)`. It never changes the exit code. The dashboard's `/api/status` carries the same object
under `judge_open` (absent likewise), shown as one line in "What the judge says".
