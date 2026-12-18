# Operating `apab observe` unattended

The reference of the mechanisms that keep a long observation run going: the supervisor, control,
status, doctor, logs, the observer's internal scheduling and load control, observe.db over weeks,
and worker processes. For developers and for operators who want to know why the runbook says what
it says; the operating steps themselves (what to run, what healthy looks like, symptoms and what to
do) are in [`observe_runbook.md`](observe_runbook.md). Preflight and health check:
`apab observe doctor` (below).

Everything here works with one config file; use an absolute path (`apab --config /path/config.toml
...`) or set `APAB_CONFIG`. Files live in `<data_dir>/observe/`:

| file | written by | what |
|---|---|---|
| `status.json` | the observer, every 5 s | its state; schema in [`observe_status.md`](observe_status.md) |
| `supervisor.json` | the supervisor, at each change and every 5 s | state, child pid, restarts |
| `control.json` | `apab observe start|stop|restart|pause|resume` | what the supervisor should do |
| `logs/observe-YYYYMMDD.jsonl` | the observer | JSON lines, one file per UTC day |
| `logs/supervisor-YYYYMMDD.jsonl` | the supervisor | the same, for the supervisor |
| `logs/supervisor.{out,err}.log` | launchd | stdout / stderr of the LaunchAgent |

## Start

- Normal (survives logout, reboot, crashes; macOS): install the LaunchAgent once, then load it.
  `apab --config /abs/config.toml observe install-launchd` writes
  `~/Library/LaunchAgents/com.apab.observe.plist` (it runs `apab observe supervise` with this
  Python, at login, and launchd restarts the supervisor if it dies) and prints the two commands:
  `launchctl bootstrap gui/$(id -u) <plist>` to load (starts now) and `launchctl bootout gui/$(id -u)
  <plist>` to unload. apab never runs them and never needs sudo. `--print` shows the plist only.
- By hand in a terminal (or under another service manager): `apab observe supervise` (Ctrl-C stops
  supervisor and observer). Arguments after `--` go to `apab observe`, e.g.
  `apab observe supervise -- --duration 3600`.
- Without a supervisor (tests): `apab observe [--duration S]`.

The supervisor: restarts the observer when it exits with a code other than 0 (2 s, doubling to
5 min; back to 2 s once it stayed up an hour) or when its heartbeat is older than
`observe.hang_timeout_s` (120 s: SIGTERM, SIGKILL after `stop_timeout_s` + 5 s); restarts it the
same way, counted with the reason `ended`, when it exits cleanly (code 0, e.g. a SIGTERM to the
observer alone) while the run is wanted; leaves it stopped after `stop` / `pause`, its own stop
(TERM / INT, launchd bootout, Ctrl-C) or an elapsed `--duration`; the hang rule reads only the
heartbeat (an observer waiting for the network is not hung); holds `caffeinate -dimsu` on macOS so
the machine does not sleep; only one runs per data directory (`supervisor.lock`). The LaunchAgent
also raises the open-file limit to 8192 (one socket per feed connection; the macOS default is 256).

## Stop, start, restart

`apab observe stop` / `start` / `restart` write `control.json`; the supervisor acts within a second.
`stop` stops the observer cleanly and keeps it stopped (also across reboots) while the supervisor
stays; `start` starts it now (no backoff wait); `restart` stops and starts it. They exit 1 when no
supervisor is running (the wish is still recorded and the next supervisor obeys it).
`apab observe pause [--minutes N]` is a deliberate stop by the operator (`control.json`
`{"want": "stopped", "action": "pause", "resume_at_ms"}`): the observer (and every worker) stops
cleanly, the session, its windows and its coverage end with the reason `pause` (not a fault); with
`--minutes` the supervisor starts it again by itself at that time (also after its own restart),
else `apab observe resume` (= `start`).

A stop (SIGTERM, SIGINT, SIGHUP, or `stop` above) closes open windows with reason `stopped`,
checkpoints the landscape and coverage, ends the session in `observe.db`, writes a final status with
`state: "stopped"` and exits 0 within `observe.stop_timeout_s` (30 s). If it does not finish by then
the process exits with code 1 (`event: stop_timeout` in the log); the next start closes what was
left open (windows as `restart`). A session killed without a stop (SIGKILL, power loss) has no end
in `obs_sessions`; the next start ends it at its last sign of life in observe.db (latest coverage
checkpoint, window sighting, gap, universe load) with `end_reason` "crash (no clean stop; ...)"
(log event `session_closed_unclean`). `obs_sessions.universe` counts distinct followed `markets`
and `tokens`; `member_markets` is the sum over relationships.

## Status

`apab observe status` (one screen) or `apab observe status --json` (the file plus `stale`, `alive`,
`healthy`, `supervisor`). Exit code: **0** healthy, **1** stale, dead or stopped, **2** no status
file (never ran with this data directory). Fields: [`observe_status.md`](observe_status.md). Look
first at: `state`, `heartbeat_age_s`, `feed.stats.connected` vs `connections`, `jobs` entries not
`running`, `gaps.open`, `storage.free_disk_gb`, `supervisor.restart_count` and `last_reason`.

## Doctor

`apab observe doctor [--json] [--offline] [--port 8765]` checks, one line each with `OK` / `WARN` /
`FAIL` and what to do: the settings load and no key variable
(`POLYMARKET_PRIVATE_KEY`, `POLYMARKET_API_*`) is set (FAIL: the observer runs without keys); the
catalog (last sync, WARN over 36 h; open markets; relationships by status and provenance; FAIL with
nothing to observe); observe.db's schema, the panel and the verification sample rates (WARN for a
group whose rate is 1.0 with more than twice `observe.verify_sample_per_group` members); free disk
against the archive settings (days of archive that fit at the measured rate, else 10 GB/day); the
shipping destination (mounted on another drive, writable, a probe file reads back identical, then
deleted); the open-file limit; on macOS `caffeinate`, AC power and the LaunchAgents; the clock
against the exchange (`GET /time`, WARN above 500 ms, FAIL above 5 s; the only network call,
skipped with `--offline`); a running observer (level, lag, usable share, backlog, memory, last
error, restarts in 24 h; FAIL when it holds the lock but its status is older than three periods);
the dashboard port. Exit 0 without a FAIL, else 1. It never starts or stops anything and takes no
lock (the lock probe is a shared `flock` released at once). Code: `src/apab/observe/doctor.py`.

## Verification sample rates

`apab observe sample-rate list [--json]` shows per provenance group the rate q in force, the panel
members, the expected sample size and when and why q was set. `apab observe sample-rate set <group>
<q> [--yes]` appends a new rate (q in (0, 1], e.g. `0.25` or `40/160`; asks for confirmation; an
unknown group or a q outside the range is refused, exit 2). History is append-only
(`obs_verify_sample_rates`); a running observer uses the new rate from its next start. Change it
between tests only.

## Logs

JSON lines: `ts` (epoch ms), `time`, `level`, `logger`, `msg`, `event`, extra fields, `exc`
(traceback). Every line has an `event`; warnings and errors of the operations code use fixed names,
others a name derived from the message (`apab.monitor:feed_d_of_d_connection_s_down`). Useful:
`grep -h '"level": "ERROR"' logs/observe-*.jsonl`, and the events `job_crashed`, `job_restarted`,
`fatal_job_error`, `status_write_failed`, `stop_timeout`, `loop_stall`, `job_slow`, `child_crashed`, `child_hung`,
`child_killed`, `child_restart_scheduled`. Kept `observe.log_keep_days` (14) days and
`observe.log_max_mb` (500 MB) in total, oldest deleted first. The human-readable log stays on stderr
(and the one-line status every minute).

## Inside the observer

The load controller sheds on this process's own lateness only (frame wait after receipt, loop
delay, evaluation backlog); a late or stalled connection is a `lag` gap for ITS tokens and a
reconnect, never a shed. Every level change and every shed / re-add batch is one log line
(`controller: level ...`) with the event `controller_level` / `controller_shed` /
`controller_readd` (also in each worker's `logs/observe-w<i>-*.jsonl`); the rules are below.

### Lag reconnects, paced: `polymarket.feed_lag_recycle_min_gap_s`

A connection with one lag sample over `polymarket.max_feed_lag_ms` is lagging at once (its books
unusable until no sample exceeded the limit for `feed_lag_recover_s`); lagging for
`feed_lag_recycle_s` (20 s) it is closed and reopened for fresh snapshots. That is right for one
late connection. When the line or the exchange is behind, every connection of every process
passes 20 s within the same seconds. In one recorded evening (4 workers, 265 connections of 500
tokens, a feed of 80 to 99 Mbit/s) 125 to 133 connections were recycled in one 10 s slot, 252
within 20 s, several times an evening (1,696 `socket_down` gaps in 5.5 h, each connection down 12 s
on average), i.e. up to 126,000 book snapshots asked for on a line that was already late, for a lag
that drains by itself (lag gaps: median 9 s, 90% under 34 s, longest 88 s).

`feed_lag_recycle_min_gap_s` (default 0: off, every due connection is recycled at its own check)
paces them per process: after one lag recycle the next waits at least this long, and of the
connections waiting the one lagging longest goes first. A connection that waits stays lagging
(unusable: lag may cost opportunities, never correctness) and is not recycled at all when it
recovers meanwhile. A single late connection among healthy ones is recycled at once, as with the
setting off (no recycle within the gap, nobody waiting before it). The hold while the exchange
refuses new connections comes first. The checks are a ping interval (1 s) apart, so a turn is
taken 0 to 1 s after the gap ended. The silence rule (`ws_pong_timeout_s`) is not paced.

Local lateness. Lag is measured when a frame is HANDLED, so a stall of the process's own event loop
(one solve can hold it 2.3 s) makes every connection of that process look late at once although
the network is fine; reopening them cures nothing, makes 500 books unusable each and asks for their
snapshots. The feed therefore measures its own lateness: a 100 ms timer records how late it fires
(`loop_drift_ms`), and the frame wait (received, not yet handled) is known already. When the worse
of the two reached half of `max_feed_lag_ms` (750 ms) within the last `feed_lag_recover_s` (5 s), a
connection due for a lag recycle is kept (`lag_recycles_local`) and recycled at a later check if it
still lags once the process has been on time for `feed_lag_recover_s` (its late samples are then
the network's). A connection late on its own (the process on time) is recycled as usual. Its books
stay unusable while its samples are late, either way. A PING-overdue timer that fired more than a
sixth of `max_feed_lag_ms` late proves nothing (the PONG may be waiting in this process): it marks
nothing (`ping_overdue_skipped`) and the next check decides. While a process stays late (for
instance at 100% CPU), a connection that is also truly late on the network is not recycled until
the process catches up; the silence rule (`ws_pong_timeout_s`) still reopens a dead one. No setting.

Choosing a value: **2.0** is a reasonable start. A process then reopens at most one connection per
2 s (250 snapshots a second per process, 1,000 over 4 workers, instead of all 62 x 500 at once); in
the 10 to 20 s in which a mass recycle happens, 5 to 10 of a worker's 62 connections go, and a whole
round takes 2 to 3 minutes, which bounds how long a connection that does not recover stays
unusable. It cannot be shown on a test bed (the cause is the line). What to read after a run, per
worker (`observe/workers/worker-<i>.json`, `feed.stats`) and in the gaps:

- `lag_recycles_spared` / `lag_recycles_postponed`: the share of waiting connections that
  recovered without a recycle. High (over a half): the pacing saved those reconnects, a longer gap
  (5.0) may save more. Low (under a quarter): the lag did not drain within a round and the pacing
  only delayed the reconnects: back to 0, or shorter.
- `lag_recycles` against `lag_episodes` (the evening above: 408 of 8,148 per worker in 5.5 h) and
  the `socket_down` gaps: their number, their seconds, the most in one 10 s slot (unpaced: 125 to
  133; with 2.0 at most about 5 per worker).
- the `lag` gaps' durations (the evening above: median 9 s, p90 34 s, max 88 s) and seconds per
  worker: if the tail grows, connections waited unusable for a lag that the reconnect would have
  ended sooner.
- windows closed by `lag` (the evening above: 4,647 of 6,381) and the usable share
  (`tokens_usable` / `tokens_subscribed`) in the busy stretches; `mbit_s` beside them.

### The compiled core: `observe.core`

`"auto"` (default): the order books and the decoding of the feed's messages run in the compiled
module `apab_core` when it is installed, else in Python (one log line at start says so);
`"rust"`: the core or no start; `"python"`: the Python store. What is recorded is identical
either way (a differential test of thousands of sequences, the pinned replay digests both ways).
The core decodes and applies a whole message without the interpreter lock and calls the book
listeners once per changed token per message (with the number of changes); the sockets, the
connection policy, the evaluation and the recorder stay in Python. Build, check and fall back:
[`core_build.md`](core_build.md).

### The sockets in the core: `observe.core_sockets`

`"python"` (default): the `websockets` library reads the feed on the event loop. `"rust"`: the
core's connection actors (`observe.core_io_threads` I/O threads, 1 by default) do TLS, the
WebSocket protocol, the read and the receipt stamp without the interpreter lock and queue the
messages; the loop handles everything queued in one call (the drain) as it handles a message read
by `websockets` (the books change only there; per connection in socket order). Each connection's
queue is bounded (64 messages or 1 MiB): when it is full its actor stops reading, TCP pushes back,
and a loop that is behind shows as lag, not as memory. `"auto"`: the core's when `observe.core`
resolves to the core, the core is 0.2.0 or later and no proxy is configured, else Python's. What
changes in the figures: the frame wait (receipt -> handled) shows the loop's delay directly (the
receipt is prompt); the lag figures that decide trust (data lag, the PONG round trip) are still
taken where a message is handled, so they are never more optimistic than with Python's sockets;
the status adds the network part alone (`feed.core.sockets.net_lag_ms`, `pong_rtt_net_ms`).

### The evaluation pass

After the 50 ms debounce the dirty relationships are evaluated oldest first (by their first book
change not evaluated yet, then by id) and the pass gives the event loop back after
`observe.eval_slice_ms` (2 ms) of evaluation, not after every relationship: the feed waits at
most one slice, the pass resumes after one turn of the feed. A relationship that changes again
while it waits keeps its first change's time: the backlog signal and the recorded lateness count
from it. Measured (`python -m apab.observe.backlog_bench`, real time, 5,000 frames a second): after
a 1 s stall at 8,500 relationships the backlog is under 200 ms again in 1.3 s and stays there (one
yield per relationship: 2.5 s, and back over the mark for 13 s).

### Re-solving standing windows: `observe.window_resolve_*`

A relationship with an open window is evaluated about once a second (the window recheck), and
without these settings every such evaluation builds the solver inputs and re-solves the plan (HiGHS
MILP, 5 to 30 ms) unless the memo hits. Windows of wrong relationships stay open for hours, so a
few of them take much of a worker's CPU (`process.cpu.plan` in the status, `plan:` line of
`observe status`: [`observe_status.md`](observe_status.md)). Three settings, OFF by default:

| setting | default | meaning |
|---|---|---|
| `window_resolve_fraction` | 0.0 (off) | an open, unsuspended window older than `window_resolve_min_age_s` is re-solved at most every min(fraction x its age, `window_resolve_max_s`) |
| `window_resolve_max_s` | 300 | the longest interval |
| `window_resolve_min_age_s` | 5 | a younger window is re-solved at every evaluation |

With it on (e.g. 0.02: a window 1,000 s old is re-solved every 20 s), an evaluation of such a window
whose solve is not due runs the gap function as always (landscape, near thresholds, verification
hooks, latest gap) and then, instead of the solver inputs and the solve, checks that the window's
LAST PLAN is still feasible on the current books (its legs' shares re-priced on their tokens'
current ask ladders with the solver model's own arithmetic: depth, limit prices, order minimums,
budget, the guaranteed profit at limit and walked prices). Only then is the solve deferred: the
window counts as seen (`last_seen_ms`, `observations`, its open time to the landscape), its
time-weighted profit goes on with the last plan RE-PRICED on the current books (its payout minus
the walked cost: a feasible plan's profit, so a lower bound of what the solver would find) and its
peak may rise to that value; the virtual positions are valued as always (counter `plan_deferred`).

Never deferred (solved as without the setting): the opening of a window; a window younger than
the minimum age; a suspended window (and so its resumption); every evaluation where the gap says no
plan can exist or the quick filter proves none (the window closes at that evaluation as always);
unusable books (no gap, a basket token without a fresh book: suspended at once; for a relationship
dearer than `probe_backoff_free_ms` these follow the duty cycle below); inconsistent books (the
solver path marks them dirty); a basket market no longer tradeable (closes "excluded" at once); a
last plan the current books no longer carry; the delay profile's evaluations (opened + 100 ms, 1 s,
10 s: `p_100ms`, `p_1s`, `p_10s`); an overdue size ladder (`observe.ladder_interval_s`: the tick's
re-evaluation and the `obs_ladders` rows as without the setting); the first evaluation in a new UTC
hour; the first after a reload that rebound the relationship (new definition, fees, markets); and
every evaluation once the interval has passed.

What it changes in the records (the rest is the same; a replay of a recording with the setting on
and off checks it): the window's plan VALUES between two solves: `obs_windows.peak_profit` /
`peak_roi` / `peak_ms` and `tw_profit` / `profit_usd_s` (between solves they follow the last plan
re-priced, a lower bound: a larger or another plan only a solve would see is missed; never above
the values without the setting by more than the solver's 0.1% optimality gap), `close_cause` of a
"gone" close (its "before" books are those of the last solve) and `basket_changes` (a basket change
waits for the next solve); `obs_samples` (fewer: the probe values change only at solves);
`obs_landscape.best_profit` (from solves only). Window openings and closes (times and reasons),
`last_seen_ms`, `observations`, `observed_ms`, suspensions, ladders, delays, virtual positions, gaps
and every other landscape column are the same, because a deferral needs the last plan to be still
feasible: the solver would have found a plan (at least as good) at that evaluation too. The session
row (`obs_sessions.settings.observe`) records the three values. Not covered: a solver that fails to
find the plan that exists (HiGHS stopped by `strategy.solver_time_limit_s`, or two failed rounding
re-solves: `rounding_resolves`); and a basket change only a deferred solve would have seen, which
can change a later suspension's outcome (it resumes only with the same basket, else "replaced").

### Slow solves of large relationships

Three settings for the slow single solves of large (24- to 48-token) relationships that hold the
loop; the first two are OFF by default, the third keeps the standard cap.

**`probe_backoff_fraction`** (0.0 = off), `probe_backoff_free_ms` (20), `probe_backoff_max_s`
(30). For a relationship WITHOUT an open or suspended window whose last three probe solves in a
row found no plan (or raised), its next probe solve waits min((d - free) / fraction, max) after the
last one, d the cheapest of the three (ms, the observer's clock). With 0.02: 300 ms waits 14 s,
25 ms waits 0.25 s, under 20 ms never. A probe that finds a plan (or a memo hit with a plan)
resets it. Three in a row, so that one solve measured slow by a pause never makes a cheap
relationship wait. During the wait an evaluation runs the gap function and everything that hangs
on it (landscape gaps, near thresholds, verification hooks, latest gap) and stops before the
solver inputs: no memo test, no solve. Such an evaluation is NOT a clear one: `last_clear_ms`
and the left-censoring stay at the last real evaluation. The landscape counts it with its gaps
and no profit. When the gap says no plan can exist, the evaluation is as always (a clear one) and
the wait is NOT reset: the three costs describe the model's size, not the market.

The guard (`probe_backoff_guard`, default "value_size"; `probe_backoff_size_margin` 0.1): each of
the three fruitless probes keeps the gap it was made at (value, size). During a wait the probe is
made AT ONCE when the current gap is better than at all three: its value below their smallest by
the gap's own margin, or its size (USDC of payout the top-of-book levels supply) above their
largest by 10%. Such a probe, if fruitless, enters the three like any other (the bar moves), and
one that finds a plan opens the window without delay. A fruitless probe whose gap is not known (no
gap, inconsistent books, a gap error) enters the row WITHOUT a gap, so unusable books do not switch
the back-off off: the guard compares with the probes that had a gap only, and an evaluation without
a gap simply waits (see "The duty cycle" below). Counters `probe_backed_off`,
`probe_backoff_broken` (waits ended by the guard), per relationship `backed_off` in `top`; one
INFO line (`... backs off ...`: id, d, wait) the first time a relationship waits in a process.
"value" (value only) and "none" (no guard) exist for measurement.

What can still differ in the records with the back-off on, for these relationships only: an
opening with NO improvement of the top-of-book gap since the last three failed solves (by the
margins above) is seen up to the wait late (`opened_ms`, and with it the duration, delays,
`near_ms`, `tw_profit`, the landscape's open time and best profit; bounded below by the window's
`last_clear_ms`), or, when it ends inside the wait, not at all. Such openings are mostly the solver
at its time limit deciding differently on the same books. The gap's own record (landscape gap
columns, near thresholds, verification hooks) is complete either way.

Nothing else changes: closes, windows already open, and every relationship whose probes are
cheap or find plans.

**The duty cycle**, no setting of its own: with `probe_backoff_fraction` and / or
`window_resolve_fraction` on, the solves of one relationship stay near that fraction of wall time
WHATEVER the state of its books. Without it, a network wobble that made books unusable would switch
the back-off and the re-solve schedule off; a few 40-token relationships could then take more than
a core, the worker's own lateness would mark its sockets lagging, and it would not recover. A
relationship's "cost" is its last probe solve (ms, the observer's clock); a cost at or below
`probe_backoff_free_ms` (20 ms) changes nothing at all (cheap relationships are solved at every
evaluation, `tests/test_observe_l1.py` (e)).

- No window, no gap (a needed book unusable, a gap error): the back-off's wait holds (only the
  wait counts; counter `probe_backed_off_nogap`) and the row of three is kept. Exception: when the
  books are usable again after an evaluation in the wait found them unusable, ONE probe at once
  (`probe_recovery`; a window may have appeared meanwhile), once a wait. So at most two probes a
  wait: books flapping usable / unusable for 10 minutes on a 300 ms relationship cost 23 s of
  solves (1,046 probes, 314 s without the duty cycle).
- A suspended window (`window_resolve_fraction` on): re-solved only when its duty cycle allows it
  (cost / `window_resolve_fraction` after its last solve, at most `window_resolve_max_s` and
  `window_resume_s` / 2), once its resume time is up (the close "lag" as always), and AT ONCE when
  its basket's books are all usable again (the resume decision; once a wait: `resume_solves`).
  Other evaluations: `suspended_deferred` (no solve; landscape gaps and virtual positions as
  always; never a clear evaluation).
- An open window whose basket book becomes unusable while its duty cycle waits: suspended at once
  WITHOUT a solve (`suspended_unsolved`), as the solve would have found its basket unusable.
- A young window (below `window_resolve_min_age_s`) and one without a known gap (a book outside its
  basket unusable): its opening solve, the delay profile's solves (opened + 100 ms / 1 s / 10 s),
  the overdue ladder, the new hour's and the first after a reload are made as always; other
  re-solves wait for the duty cycle when its last plan still holds (`duty_deferred`, part of
  `plan_deferred`); a last plan the books no longer carry is solved at once, as always.

What it changes in the records, for relationships whose solve costs more than 20 ms only: an
opening on books that were unusable is seen up to one wait late (the wait is (cost - 20 ms) /
fraction: 14 s for 300 ms at 0.02), as with usable books under the guard above; a suspension's
resume or "replaced" / "gone" outcome can come up to one duty wait later when its books flap (its
`end_ms` is that solve's time), so `suspended_ms` can be longer and `observations` fewer; a basket
change of a young window waits for the duty cycle like that of an older one. Suspension starts,
close times and close reasons are the same as without the duty cycle on the tests' scripts. Not
bounded by the duty cycle: an open window whose last plan no longer holds (each such solve either
finds a plan that then holds or closes the window) and the ladder solves.

**`window_ladder_fraction`** (0.0 = off). An open window's periodic size ladder is due every
max(`ladder_interval_s`, fraction x its age), at most `window_resolve_max_s` (300 s). With 0.02 a
window older than 25 minutes gets fewer `obs_ladders` rows, each as it would have been at that
moment. The re-solve schedule's ladder condition (`_plan_due`) uses the same due time, so with
`window_resolve_fraction` on such a window's plan values (peak, time-weighted profit, samples,
`basket_changes`) are refreshed up to every 300 s instead of every 30 s; the last-plan check still
decides every deferral, so openings and closes stay. The ladder at the opening and the delay
ladders (opened + 100 ms / 1 s / 10 s) are untouched. Counter `ladders_stretched`.

**`ladders_per_tick`** (4, the standard cap). Periodic ladders taken in one tick at most; later ones
wait (`ladders_deferred`) and are taken at the next tick or at their window's next evaluation
with the allowance left. One ladder of a large model is 5 to 6 solves, so 4 in one tick can hold
the loop for over a second; 1 spreads them. What it changes: the periodic ladders' rows come later
(`obs_ladders.ts_ms`, a second per ladder queued) when several fall due in the same second, and
with many windows the cadence stretches (about one ladder a second per process).

### HiGHS on one thread: `observe.solver_threads`

The plan solver is HiGHS (through `scipy.optimize.milp`; `observe.gap_lp = "highs"` also reaches it
through `linprog`). HiGHS starts a process-global task scheduler at its first run with worker
threads of its own (half the machine's hardware threads) that work or spin during every solve:
that is most of `process.cpu.threads.other` on a worker with many solves (about +55% CPU per solve
measured on a Linux test machine; a laptop's busiest worker: 223 s of 932). `observe.solver_threads`:

| value | meaning |
|---|---|
| 0 (default) | HiGHS' own choice: no option passed |
| 1 | `threads=1` passed to every HiGHS call of the observer's processes (the plan solver, the gap function's `"highs"` path): no extra thread |

Any other value is refused by the config. The observer (the one process, every worker, the replay
bench: `--set observe.solver_threads=1`) applies it when its runtime is built, before its first
HiGHS run (the scheduler is fixed then; switching back to 0 in a running process stops passing the
option, the scheduler keeps one thread). scipy passes the option to HiGHS verbatim with a warning,
silenced once when the setting is applied; a scipy that refuses or drops the option stops the start
(the doctor's `solver_threads` line FAILs with the reason). The status: `process.cpu.plan.highs_threads`,
`HiGHS 1 thread` in the `plan:` line; the doctor names what will run and what runs.

Identity: shown by tests, NOT guaranteed by HiGHS' documentation. Checked on a Linux test machine:
`tests/test_solver_threads_parity.py` (300 seeded models of realistic shapes, each solved in two
fresh processes, plans compared by `float.hex`; the few whose solve nears the 0.2 s time limit are
left out: their answer depends on the clock), the pinned replay digests, a recording of a live
workers test and the window re-solve test bed. **Run the parity test on the machine itself** (its
interpreter and scipy) before switching it on: `.venv/bin/python -m pytest -q -p no:cacheprovider
tests/test_solver_threads_parity.py`. The paper-trading code paths outside the observer are
not affected. Tests: `APAB_TEST_SOLVER_THREADS=1` runs the whole suite with one thread.

### The load controller's rules

Setting relationships aside is the LAST resort: every relationship set aside is observation lost,
while a few hundred ms of delay loses nothing (late books are marked by lag gaps anyway). The marks
are a laptop's normal (event-loop delay p95 up to about 250 ms), a shed needs seconds of backlog
or frame wait for about two minutes, and taking back is a matter of minutes. Every `period_s`
(5 s). A period is **late** when a signal is above its high mark: the frame wait (`high_lag_ms`
3,000), the loop delay p95 (`high_loop_ms` 1,000), the backlog (`high_backlog_ms` 3,000), judged
on the period's time-weighted median (`signals.backlog_p50_ms`: samples every `backlog_sample_s`,
0.5 s; a sample taken late after a stall stands for the whole stall). The CPU above `high_cpu_pct`
is not lateness by itself (`shed_on_cpu = false`). A period **keeps up** when every signal is below
its low mark (frame wait 1,000, loop 300, backlog 1,000, CPU `low_cpu_pct` 70 %).

- **Shed only on sustained lateness**: the last `confirm_periods` (2) periods late AND at least
  `shed_late_periods` (20) of the last `shed_window_periods` (24): late for 100 of the last 120 s
  before a shed (a true overload of 6 s backlog sheds 95 s after it began; one stall, several
  stalls a minute apart, a backlog that clears within a minute or two never). Late observation
  meanwhile is recorded as such (the evaluation's lateness, an `overload` gap for a minute with its
  p95 over 1 s), never as on time.
- **One shed, then watch**: for `settle_s` (30 s) after a shed no period counts as late (its
  effect, and the lateness its own work caused, are not load); then 20 of 24 again (the next step
  about 125 s after the previous).
- **Steps**: the first shed of an episode removes `shed_step` (10 %) of the estimated load and at
  most the same share of the sheddable relationships (`shed_step_rels` x the step: a 15 %-of-load
  step without this cap removed 35-43 % of the relationships in a dry run); each further step of
  the same episode x `shed_step_growth` (1.5) up to `shed_step_max` (30 %).
- **Emergency**: the backlog median above `emergency_backlog_ms` (15,000) or the frame wait above
  `emergency_lag_ms` (15,000; 0 = `polymarket.max_feed_lag_ms`) for `emergency_s` (120 s; the
  reconnect burst after an outage reaches 5 s for 30 s): `emergency_step` (half) of the non-panel
  load is shed; if it lasts another `emergency_s`, everything but the core panel. The core panel is
  never shed.
- **Taking back**: a re-add step is due when the last `readd_after_s` (60 s) since the last
  re-add were quiet: at least `readd_quiet_share` (80 %) of the periods kept up; a single late
  period counts against the share, it does not empty the stretch (`quiet_resets_on_spike = false`);
  a sustained overload does. The step: `readd_step` (25 %) of the tracked load, x `readd_step_growth` (2)
  after each step up to `readd_step_max` (100 %): from 60 % to everything in about 2 minutes
  of calm (a step a minute: 25 %, then 50 %). A re-add followed by a sustained overload within
  `probation_s` (180 s: longer than the 100 s an overload takes to be sustained) is undone (that
  step only), the step halves and the wait doubles up to `readd_after_max_s` (300 s). A shed
  relationship stays out at least `min_shed_s` (60 s), a re-added one in at least `min_tracked_s`.
- **Hold**: no decision during a sleep, every socket down, the start-up or a lag of every socket,
  nor `grace_after_gap_s` (300 s) after: the catch-up after an outage (the reconnect burst) and a
  worker's restart (its own start-up gap) are covered. Not covered: the catch-up after a gap of MANY
  but not all sockets; the marks above make a shed for it unlikely (it needs seconds of backlog for
  100 of 120 s).
- **Cheap actions**: a shed / re-add is applied over several turns of the loop (the shed itself,
  its windows closing `shed` and its coverage ending `shed` first; the re-add; the subscriptions
  in one batch, their order sorted in a thread; the coverage of the re-added; the universe rows of
  the changed relationships only; the sweep's gap functions in slices). Measured at 8,500
  relationships: the longest hold 35-60 ms for a 10-50 % shed or re-add, 96 ms for an emergency
  (applied in one block: 150-640 ms). `controller.last_apply_ms` in the status shows each step.

`PRE_S2_RULES` (in `apab.observe.controller`) is a much quicker rule set kept as settings for
comparison (it sheds after two late periods in a row, 15 % of the load, and takes back in 5 % steps after
300 s of calm); the tests of the simpler mechanics run under it. `python -m
apab.observe.controller_sim controller.csv` replays rule sets over an exported `obs_controller`
(open loop: see the module's docstring for what it can and cannot show).
In `apab study report`, `clean_h` = observed time minus every gap of the whole process, minus, for a
`lag` / `feed_down` gap of only some connections, its time x the largest share of connections it
covered (overlapping ones summed, at most 1 at any instant; `partial_lost_h`): never over-claimed.
A job that crashes is logged with its traceback (`job_crashed`), counted and restarted after a
backoff (1 s doubling to 5 min, reset after 10 min without a crash); the run goes on and `jobs`
shows it `restarting` / `degraded`. Only these end the run (exit 1, the supervisor restarts it):
the single-instance lock file was removed or replaced; every observe.db flush failed for 5 minutes;
a stop. The trading monitor (`apab monitor`) works differently: any crashed job stops it.

## observe.db over weeks

What grows with the run is DETAIL (window samples every second, size ladders, virtual-position
marks, the hourly landscape, the daily traits with their books, controller / sweep / timing
telemetry): about 0.55 GB a day at 33,200 relationships by a synthetic day, and (measured on a
laptop, 35,500 relationships) the coverage intervals, 0.62 GB a day (about 145 per relationship and
day: every feed interruption longer than `observe.coverage_blip_s` ends the interval of every
relationship on that socket), and the universe change log, 0.2 GB a day in a run with many starts
and sheds. The daily job's `detail` step writes all of this, for every UTC day that ended more than
`observe.db_detail_keep_days` (2) ago, to a file beside the raw archive, `ship` ships and verifies
it with the hourly files, `rolloff` deletes its rows from observe.db (only with a matching receipt,
in pieces that hold the write lock milliseconds).

What leaves, besides the detail tables:

- `obs_coverage`: the CLOSED intervals, whole (never cut at midnight), with the day they ENDED in.
  An open interval stays; so does the row with the largest id. Before a file's first interval
  is deleted, what the observation machine still needs of all its intervals is in
  `obs_coverage_days`: per relationship and UTC day the covered and blip time inside the day, the
  intervals ended there by reason, the first and last covered instant (about 35,500 rows, 5 MB, a
  day at that size). These rows are put in force by one transaction on the file's ledger row
  (`obs_detail_days.summary_ms`, with `deleted_rows`): from then on a reader counts the file's
  intervals through the summary and not the ones still in the table, before it the other way
  round; nothing leaves before its summary is in force and nothing counts twice. A query by hand
  that adds `obs_coverage` and `obs_coverage_days` WHILE a delete runs (or after one was stopped,
  until the next night continues it) counts the file's remaining intervals twice: use
  `apab.observe.coverage.coverage_bulk`, which leaves them out.
- `obs_coverage` (schema 15 and later) has no index on (relationship, start) and its index on the
  end holds the open intervals only, so a worker's flush does not write a page per interval opened
  (measured on a table of a laptop run's size: about 84 GB a day written with two full indexes,
  30 GB without; of these 14 to 16 GB are the 60 s checkpoint of the open intervals), and the
  roll-off's delete, in rowid order, writes 140 bytes per interval (with the full indexes: 14,800).
  The first start of schema 15 code on an older file drops the old indexes in one transaction
  (about 10 s on 14 million intervals, before any worker runs). The dashboard's relationship page
  reads the table for its interval list: about 1 s at that size.
- The row with the largest rowid of each detail table stays too (it leaves with a later file of
  its day once a later row exists): a table is never emptied, so that no rowid of a file is ever
  given to another row (`obs_controller` and `obs_sweep` are written rarely).
- `obs_universe`: the rows no longer in force that were SUPERSEDED for their relationship (a later
  row of it exists), with the day they stopped being in force. The row in force of every
  relationship, and the last row of one that left, stay: "the latest row of a relationship"
  reads the same.

An interval (a universe row) that was open, or not superseded yet, when its day's file was written
is listed in the file's ledger row (`obs_detail_days.hold`) and never deleted by that file; if it
later gets an end inside that day (a dead process's intervals are closed at their last checkpoint
by the next start), the day's next file (`DD.1.detail...`) takes it.

Who reads what afterwards, on the observation machine:

| reader | after the roll-off |
|---|---|
| `apab.observe.coverage.coverage_bulk` / `coverage_ms` | the SAME covered time for a range of whole UTC days (intervals still here + `obs_coverage_days`); a range that cuts a day that left is refused (`CoverageRolledOff`), not guessed |
| `apab study estimates` (`estimate.py`, `estimate_report.py`) | MARKED: its second line says `COVERAGE ROLLED OFF: ... (days) ... INCOMPLETE` when the period begins before the end of the last day that left (JSON `rolled_off`); the same figures for a period that begins there or later (`--since`); the whole run on a copy with the files imported |
| `apab study report` (`analysis.py`) | the same: it does not read the intervals, and takes each relationship's latest universe row |
| dashboard, a relationship's page | the last 50 intervals; `coverage.days` (the daily rows) and `coverage.note` for the days that left; the 7-day figure adds them (the same figure; the day the 7 days begin in pro rata) |
| `apab.observe.coverage.universe_at` | the same for a time after the days that left; refused (`UniverseRolledOff`) for an earlier one |
| `apab panel show`, the observer's own start (crash closing, checkpoints) | the same: they read open rows and the latest row only |
| `observe status`, `observe doctor` | they do not read the intervals; `observe detail status` adds the days whose intervals and universe rows are in files |
| `apab observe db-size` | marks the tables that roll off (`*`) and splits the growth into what rolls off and what stays |

What stays for the whole run: sessions, windows with their statistics (the largest: about 5 kB a
window), virtual positions and outcomes, gaps, the open coverage intervals and `obs_coverage_days`,
the universe rows in force, the landscape's daily rows, panel, truth, verification, assignment,
worker stats and the ledger `obs_detail_days`. The rows that will leave are in the file for
`db_detail_keep_days` + the running day + a night: at a laptop run's 1.0 GB a day of them, 3.5 GB
with the default 2 days; the doctor's `observe_db` projects the limit with what stays, above that
(by table, when the plain projection says the limit is near). A delete does not shrink the file:
the next days' rows reuse the freed pages, so the file stops growing at its high-water mark; to
give the space back, `VACUUM` with the observer STOPPED (about 4 s per GB measured on Linux; it
holds the whole file). `apab observe detail status` says what is held and what waits;
`apab observe detail import --from <share> --into <copy.db>` puts rolled-off days back into a copy
for a whole-run study (`apab study report --db` says which days are not in the file it reads).

The size guard (`observe.max_db_gb`, on the bytes in use) is the last line: past it, telemetry,
ladders and marks are not written, 3 % further window samples neither; each tier is a
`detail_dropped` gap (a detail gap: it takes nothing from the observed time, the study report
names its hours), an ERROR line every hour, the doctor FAILs; below 97 % of the limit it ends by
itself. Windows, positions, gaps and coverage are always written.

### The open windows' rows: `observe.window_checkpoint_s`

A standing open window changes at every sighting (`last_seen_ms`, `observations`, the time-weighted
profit: 22 bytes), and writing that rewrites its whole row (a leaf page and, for a row over 4 kB,
an overflow page) at every flush: with about 45 standing windows, 77 pages a second, two thirds of
the log's frames. With `observe.window_checkpoint_s` > 0 the running state stays in memory and the
row is written:

- when the window opens and when it closes, whatever closes it (gone, excluded, a suspension's end,
  shed, sleep, a reload without it or that moves it to another worker, a stop, a pause, a worker's
  restart by the memory guard): the close writes everything, so **a run that stops without a crash
  holds the same rows as with the setting off**;
- at the start of a suspension and at the resume from one; with every `obs_samples` or `obs_ladders`
  row of the window; when a delay of its profile (100 ms, 1 s, 10 s) is resolved: no row of another
  table ever refers to a time after the window's `last_seen_ms` in the file;
- for all open windows together every `window_checkpoint_s` seconds, and right before each 60 s
  coverage checkpoint (so the file never holds a coverage end later than what it knows of the
  windows open then).

0 (the default) is off: every flush. A value above 60 acts as 60 (the coverage checkpoint's call).
Measured on a test bed of 44 standing windows: 1.19 GB an hour into the log and the file at 0,
154 MB at 15, 80 MB at 60, and 72 % fewer write transactions. What a crash costs with 60: the
windows a dead process leaves open are closed (`restart`) at the `last_seen_ms` the file holds, so
their `closed_ms`, `last_seen_ms`, `observations`, `observed_ms`, `profit_usd_s` (and `tw_profit`,
a peak reached without a new sample, `basket_changes`) are those of up to 60 s earlier than with
the setting off, never earlier than the window's last sighting before the end given to the
process's coverage, which is its last checkpoint (up to 60 s before the death) with or without the
setting. The session's end estimated from its last sign of life can move back by as much. Readers
while it runs: `apab observe status`, the status files and the dashboard's numbers read the process
(as it is); the dashboard's window lists, `apab study report` and `apab study estimates` read the
file: an open window's running columns are up to the period old there (its age on the dashboard is
computed from the clock, not from `last_seen_ms`; nothing is judged stale or dead by that column).
Counters when on: `window_updates_held`, `window_checkpoints`, `window_checkpoint_rows`.

### The stall rule

A process whose event loop did not turn for `observe.stall_gap_ms` (0: `polymarket.max_feed_lag_ms`,
1.5 s: the wait after which a book is not trusted) records a `stall` gap over that span, measured by
the stall recorder's heartbeat whether or not the stall is logged. Every coverage interval of that
process ends at the stall's start and its books count as unusable until confirmed after it, as after
a sleep, so coverage never claims the span. A shorter stall is inside the lag the books are allowed;
a stall long enough to be a sleep (over the tick interval + 10 s) is recorded once, as a `sleep`.

## The stall recorder and the garbage collector

Every observer process (the one process, each worker, the coordinator) runs a stall recorder
(`src/apab/observe/stall.py`), always on and cheap: a heartbeat on the event loop every 50 ms and a
watchdog thread that looks every 50 ms. When the loop has not turned for `observe.stall_log_ms`
(default 250; 0 = off), the watchdog samples the loop thread's Python stack a few times while the
stall lasts; when the loop turns again ONE log line is written, event `loop_stall`, with:
`stall_ms` (how long the loop did not turn), `job` (the scheduled job on the stack: the name of
`RuntimeCore._periodic` (`tick`, `status`, `controller`, ...) or the task's outermost coroutine:
`evaluate`, `feed`, `reload`, ...), `cause` (the job, or `gc2` / `gc1` / `gc0` when garbage
collections held most of the stall, `unknown` when nothing was sampled), `frames` (up to 3 distinct
stacks, innermost first, `file:function:line<...` and how many samples each), `samples`, `gc` (each
collection in the stall: generation, ms, whether on the loop thread), `gc_ms`, `rss_mb`. At most 30
such lines an hour (also `job_slow` and the rest counted as `suppressed`; the next line says
`suppressed_before`). A scheduled job whose own steps held the loop over 100 ms (the time between
its resumptions and its next await, not the time it waited on a thread) logs `job_slow` (`job`,
`held_ms`, `wall_ms`). The status file's `stall` section has the last hour's count and worst, the
session's, the causes, the gc totals per generation ([`observe_status.md`](observe_status.md));
`observe status` prints a `loop stalls:` line; the doctor's check `loop_stall` WARNs when a stall of
the last hour reached 1,000 ms (the controller's backlog mark: one such stall can start a shed).
The controller's `obs_controller.signals` JSON carries `stall_ms` (the worst stall since the
previous period) when there was one.

What a `loop_stall` line means: the event loop of that process did nothing else for `stall_ms`:
no frame was read, no evaluation ran, the backlog aged by that much. `cause: gc2` is CPython's full
garbage collection; any other cause names the code (read `frames`).

**Busy or waiting, and for whom.** Each heartbeat also notes the loop thread's own CPU time
(`time.thread_time`), the process's (`time.process_time`) and `getrusage` counters; a `loop_stall`
line adds: `window_ms` (the heartbeat interval that contained the stall), `cpu_ms` (CPU the LOOP
THREAD used in it), `proc_cpu_ms` (the whole process), `ru` (`nivcsw` involuntary context
switches, `majflt` major page faults, `nvcsw` voluntary ones, over the stall), `threads` (the other
threads that were running Python code while the watchdog looked: `name: innermost<...frames xN`,
most frequent first; threads waiting on a lock, a queue or a select are left out), `waiting_for`
(the thread seen most) and `state`:

- `busy`: the loop thread computed at least 60% of the window: its own code held it (`frames`,
  `job` say what);
- `waiting`: it did not, but other threads of the process did (`proc_cpu_ms - cpu_ms` at least
  40%): the loop waited for the interpreter lock. Every socket read gives the lock up; while a
  CPU-bound thread runs, the loop gets it back only after a switch interval (5 ms) per read, so the
  loop crawls for as long as the thread computes. `waiting_for` names the thread (threads the
  program starts are named `apab-<job>` while they run: `apab-reload`, `apab-controller`,
  `apab-status`, `apab-flush`, `apab-coverage-checkpoint`, `apab-subscription-order`,
  `apab-archive`, ...);
- `not_run`: neither computed: the system did not run the process (other programs, page-ins:
  `ru.majflt`, `ru.nivcsw`), or it waited outside Python;
- `mixed`: in between.

`cause` is `gc<n>` only when the collections on the loop thread were at least half of the stall (a
collection inside a longer stall stays in `gc` / `gc_ms`); `thread:<name>` when it waited for that
thread; `not_run`; else the job. The status's `stall` section counts `states` and `waiting_for`
(thread, `n`, `worst_ms`); `observe status` and the doctor's `loop_stall` print them. A `job_slow`
line of the `tick` carries `steps` (its slowest steps this run, ms: `observer.ladders_x<n>`,
`observer.samples`, `observer.vpositions`, `observer.landscape`, `coverage`, `feed`, ...).

**The universe reload.** A worker's 5-minute reload first reads, in its thread, a stamp of
what the result depends on: the catalog's `PRAGMA data_version` (it changes when another
connection commits: a catalog sync, discovery; observe never writes the catalog), the worker's
assignment, the panel's size and rates, the markets reported resolved, and the CLOB records that
only a rebuild applies. Unchanged: nothing is rebuilt (about 15-35 ms in the thread; a full
rebuild holds each worker's loop 0.5-1 s and its thread 1-2.5 s, in all workers in the same
second). Changed: the full rebuild (status `universe.reloads`: `rebuilt`, `unchanged`,
`last_reason`: `catalog`, `assignment`, `panel`, `resolved`, `clob_records`, `start`). The one
process (`observe.workers` < 2), `observe.max_days_to_resolution` > 0 and the controller's token
cap always rebuild. Worker i of K reloads i/(2K) of a period after worker 0 (`offset_s`), a reload
the coordinator asks for waits i x 5 s, and the landscape checkpoints are spread the same way.
`python -m apab.observe.convoy_bench WORK` measures the cases offline (frames read from real
sockets while each runs).

The garbage collector: a 41-hour dry run showed a stall of 0.5 s at the start, over 1 s after 30
hours, about once a minute in every worker. That is CPython's automatic full (generation-2)
collection: it walks every tracked container of the heap (a worker holds about 1.2 million:
books' levels, evaluators, markets, the recorder's state) and found nothing to free (measured
offline with `python -m apab.observe.stall_bench`). So with `observe.gc_freeze = true` (default),
once the start-up has ended each process makes one full collection (inside the `startup` gap),
freezes the heap (`gc.freeze()`: never walked again) and turns the automatic full collections off
(generation-2 threshold 10^9); the young generations go on collecting, with thresholds (700, 10)
instead of Python 3.13's (2000, 10): their longest pause 50 ms instead of 235 ms at worker size,
the same total time. Every `observe.gc_full_every_h` (24; 0 = never) one deliberate full
collection of what is not frozen runs from the tick (a stall of about 0.5 s at worker size, named
`gc2` in its `loop_stall` line; `stall.gc_freeze.last_ms`). The cost: a reference cycle that
becomes garbage stays until that collection (a frozen one for good); none was found in any full
collection after the start-up nor after a universe reload. Recorded values do not change (the
replay digests are the same with it on and off).

The REST resync (every `polymarket.rest_resync_interval_s`, lengthened to about 4 minutes for a
worker's 30,000 tokens) applies its books 250 at a time with a yield to the loop in between (in
one go it would hold a worker's loop 1-2 s); each book is still applied whole against the book
held at that moment.

## Worker processes (`observe.workers`)

`observe.workers = 1` (default): one process, exactly as above. `observe.workers = K >= 2`: `apab
observe` is a COORDINATOR (it holds the lock, owns the session row and `status.json`, writes no
feed data) that starts K WORKER processes (`multiprocessing`, "spawn" start method), staggered by
`observe.worker_stagger_s`. Code: `src/apab/observe/workers.py`, `assignment.py`.

- Assignment: relationships that share a token are followed by the same worker (connected
  components of the token graph); new components go to the least loaded worker (load: book
  changes per hour from `obs_landscape` of the last day, else the number of tokens); a component
  stays with its worker across reloads. When a new relationship joins components of two workers,
  the smaller part moves: both workers are restarted (their windows close and their coverage ends
  `worker_restart`, a censoring). History: `obs_assignment` (open rows = in force).
- The coordinator makes the panel decisions and the verification sample (once, global counts);
  workers read them. Each worker gets `polymarket.max_requests_per_second / K` (the REST budget is
  shared, not multiplied) and a stop timeout of 0.7 x `observe.stop_timeout_s`.
- A worker that dies or hangs (status heartbeat older than `observe.hang_timeout_s`) is restarted
  with the supervisor's back-off (2 s doubling to 5 min); what it left open is closed at its last
  sign of life (coverage at its last checkpoint, `crash`) and a `worker_down` gap with its
  `worker` number covers the time. If the coordinator dies, each worker sees its pipe close (or its
  parent change) and stops by itself. Each worker holds `observe/workers/worker-<i>.lock` while it
  lives; a new worker of the same index, and a new coordinator before it closes anything, waits
  for such a lock (up to `observe.stop_timeout_s` + 6 s, then kills the holder): a worker of a dead
  coordinator never writes into the next session. Never delete these files.
- A sleep of the machine is one `sleep` gap (the coordinator's, plus each worker's own copy, which
  `apab study report` counts apart); nobody is restarted for it (the hang limit runs from the wake).
  The coordinator's periodic reload (the universe selection, about 9 s at 35,000 relationships)
  runs beside its loop (`assignment.reload_last_s`, `stall.coordinator.checks` in the status), so a
  long reload never makes a check late enough to be taken for a clock jump.
- The reload hold (`observe.reload_hold_max_s`, default 28800 = 8 h; 0 = none): a real `apab
  daily` with `sync`, `code` or `llm` writes `<data_dir>/observe/reload_hold.json` (`{"by":
  "daily", "pid", "since_ms", "until_ms"}`, `until_ms` = its start + the setting, never refreshed)
  and removes it at its end, however it ends. When a periodic reload falls due, the coordinator
  reads that file (one small read; nothing else in the loop changes): while a hold is in force
  (the file present, readable, `until_ms` in the future) the reload is not started, and it is read
  again at each check (every 0.5 s) until the hold ends (file gone, `until_ms` passed, or anything
  unreadable: any doubt is no hold); the reload then starts at once and takes everything the job
  changed in ONE plan, so a night's new relationships restart workers for a move at most once.
  The session's first plan is never held, nor anything but the periodic universe reload. Log events
  (coordinator): `reload_held` (`by`, `since_ms`, `until_ms`) when a hold begins to be honoured,
  `reload_released` (`by`, `held_s`, `reason`: `ended` (the job removed it), `expired` (its
  `until_ms` passed), `holder_gone` (void, below)) when it ends. A hold nobody stands behind is
  void: its `pid` not alive, or no process holding `<data_dir>/daily.lock`, or the lock naming
  another pid (`status.reload_hold_state`, the one test the coordinator and the doctor share); the
  reload then goes ahead, `reload_released` `holder_gone` is logged once per hold file, and the
  coordinator never deletes the file. Status: `universe.reloads.held`
  ([`observe_status.md`](observe_status.md)), one `apab observe status` line (none for a void
  hold); doctor `reload_hold` (WARN "a void reload hold file is left" for a void one: harmless, but
  the job was killed with -9 or crashed). A job stopped with SIGTERM / SIGHUP / SIGINT removes its
  hold at once ([`daily.md`](daily.md), "Stopping the job"). Meanwhile each worker keeps working on
  its assignment and its own 5-minute reload goes on: it rebuilds its relationships from the
  catalog when the catalog changed (a market the sync closed leaves its universe), checks its
  markets over the CLOB and drops the ones reported resolved; none of this needs the coordinator.
  Only relationships new to the catalog wait for the coordinator's reload. The one process
  (`observe.workers = 1`) does not honour the hold: its reload also runs the CLOB checks and
  resolved markets, so it reloads on schedule.
- A relationship's saved state (open positions, ground truth, the hour's landscape row) stays with
  the worker that followed it last; one that comes back to another worker is a move (both restart).
  `apab observe status` says `NO WORKER AT WORK` (exit 1) when the coordinator runs but no worker does.
- observe.db: one file, K + 1 writers (WAL, 60 s busy timeout, writes in threads). Ids are given
  in memory in disjoint classes (writer j of K + 1 gives ids = j mod K + 1). Rows of gaps, timing,
  controller, sweep, coverage, windows and universe carry `worker` (NULL: one process or the
  coordinator); `apab study report` counts a worker's gap apart (`worker_gaps`, `worker_hours`),
  never as time lost for everything.
- Files: `observe/workers/worker-<i>.json` (each worker's status, same schema), logs
  `logs/observe-w<i>-YYYYMMDD.jsonl`; `status.json` is the aggregate
  ([`observe_status.md`](observe_status.md)).
- The raw archive (`observe.archive = true`): each worker archives its own tokens into its own
  files (`archive/YYYY/MM/DD/HH.w<i>.jsonl.zst`, `index.w<i>.jsonl`, `scope.w<i>.json`); the
  coordinator alone runs the disk guard over the whole directory (its pause reaches every worker
  over the pipe: K + 1 `archive_paused` gaps), seals the file a dead worker left and writes the
  merged `scope.json`. Readers see one archive ([`observe_archive.md`](observe_archive.md),
  "Worker processes").
- Stop, start, update: the same commands as one process ([`observe_runbook.md`](observe_runbook.md)
  section 5); stopped = no coordinator, no worker, every `observe/workers/worker-*.lock` free
  (doctor `worker_procs`).
- Start-up: a process's `startup` gap closes when 99% of its subscribed tokens hold a book or are
  known to have none. Once every feed connection is up and no new book arrived for 3 s, the tokens
  still without a book are asked over REST (`POST /books`, within the process's request budget);
  a token the answer leaves out has no order book and is no longer waited for (one the answer
  includes is, until the feed delivers it). So the start-up does not depend on K. The 300-s limit
  stays as the last resort (log event `startup_timed_out` with the count and a few token ids).
  Closing the start-up claims nothing: a relationship is covered only while every one of its
  books is usable.
- Balance: each relationship's cost is its book updates plus 23.5 x its evaluations per usable
  hour over the last day (`obs_landscape`; fitted on a live test: CPU % of a core = 0.317 x
  updates + 7.45 x evaluations, in millions per hour, + about 4 per process). Without a
  measurement: tokens x the median cost per token. At a session start nothing runs yet, so the
  plan is made from scratch with the best estimate; inside a session it is sticky (a move restarts
  two workers): no automatic rebalancing there.
- Feed connections: worker i opens its connections at `polymarket.ws_opens_per_s` / K, only in its
  own time slots (slot i of every K, on the machine's monotonic clock), so after an outage all
  workers together reconnect no faster than one process; its reconnect jitter is seeded by i.
- Refused connections: a handshake the exchange answers with HTTP 4xx/5xx (429: too many
  connections from this address) stops the opening of EVERY process of the machine through one
  file, `observe/ws_refusal.json` (written atomically under a `flock` of `ws_refusal.json.lock`;
  read before every open, so a worker that restarts obeys it from its first open). Nothing opens
  then but ONE try for all processes after `polymarket.ws_refusal_wait_s` (60 s), doubling per
  refused try up to `ws_refusal_wait_max_s` (900 s); accepted, opening resumes at half the earlier
  pace (all processes together, not below 1 per second) and doubles back after each
  `ws_refusal_recover_s` (600 s) without a refusal. While refused nothing closes a working
  connection to reopen it (no lag recycle, no compaction). A network failure is not a refusal: the
  feed's own back-off (ceiling 30 s) applies. Status and log lines:
  [`observe_status.md`](observe_status.md) (`feed.stats.refusal`); what to do: the runbook's
  symptom table. The doctor's `connections` check compares the planned connections with
  `polymarket.ws_max_connections` (300).
- Memory safety net (0 = off): a worker whose resident memory stays above
  `observe.worker_rss_restart_mb` for three heartbeats is restarted CLEANLY (asked to stop as for a
  move: it closes its windows and coverage itself, `worker_restart`; a `worker_down` gap with
  `why: memory` until its successor runs), one worker at a time, the same worker at most once
  every `observe.worker_rss_restart_min_s` (3600), and two different workers at least 300 s apart
  (the interval is per worker, so a second worker over the limit does not wait an hour above it).
  The log line `rss_over` says how long the process had been over the limit. The supervisor does
  the same for its child (the one process, or the coordinator's own memory) with
  `observe.rss_restart_mb` (restart reason `memory`, same minimum interval). Reads memory only.
  Status `memory_guard`, `supervisor.json` and the doctor show the limit and the last such restart.
- Counters per session and worker: `obs_worker_stats` (schema 12; frames, evaluations, CPU s,
  peak MB, observe.db transactions and lock waits, processes, restarts), written by the
  coordinator every minute and at the end; `apab study report` prints one line per worker.

### One rule for every death

The time between the end given to a dead process's coverage and the start of the gap that covers
its death is never left in neither: the gap starts no later than the earliest end its coverage was
given. A worker that crashed or was killed as hung: its coverage ends at its last checkpoint (up to
60 s before), and its `worker_down` gap starts there (not at its last heartbeat). A worker killed
because it did not stop in time (a stop, a move): a `worker_down` gap from its coverage end to the
kill. A session that ended without a stop (the one process: `UNCLEAN_END`; a coordinator with its
workers): at the next start, a `crash` gap (one process) or a `worker_down` gap per worker, from
the earliest end given to that process's coverage to the session's end.

## When the status is stale or dead

1. `apab observe status`: is a supervisor alive? If not (macOS): `launchctl print
   gui/$(id -u)/com.apab.observe` (loaded?), `logs/supervisor.err.log`.
2. If the supervisor is alive it restarts a hung observer after `hang_timeout_s`; look at
   `supervisor.last_reason` (`crash` with an exit code, `hang`) and the last errors:
   `grep -h '"level": "\(ERROR\|CRITICAL\)"' logs/observe-$(date -u +%Y%m%d).jsonl | tail`.
3. Repeated crashes at start (backoff growing to 5 min): run `apab observe --duration 60` in a
   terminal to see the error (exit 3: Polymarket unreachable; exit 2: config error; exit 1: other,
   e.g. another observer holds the data directory).
4. `apab observe restart` forces a fresh start; `apab observe stop` then `start` if it keeps failing
   and you need it quiet while investigating.
