# The judge on the first window (`apab discover judge-open`)

How the day judge works and is operated: its two modes, the gates it passes before each
judgement, its budgets and back-off, its robustness rules, the LaunchAgent, what the status and
the doctor show, and its files. For operators who switch it on and developers who change it. Code:
`src/apab/discovery/judge_open.py` (light: gates, files, the watcher) and
`src/apab/discovery/judge_open_tick.py` (one tick: `DayJudge`).

## What it is

The nightly judge (`apab daily` step `verify`) gives a decide-only verdict on each relationship
the observer asked about, but hours late. This judge does the same within seconds to minutes of
a relationship's FIRST window (its `open` request), day and night, so a verdict is known while
the relationship's profit is still to come. Same judge, same prompt, same guards: decide only,
no status change, no template, no clarification fetch, one judge call per relationship
(`verify_requests_num_verifiers`), judged as of the request's time. Its rows in
`verification_results` are the night's rows with ONE difference: `source_trigger = 'open_day'`.
It never touches observe.db (read-only) and takes no discovery lock.

Off by default (`discovery.judge_open = false`): then the watcher and the tick only report `off`,
and nothing in the nightly job or anywhere else behaves differently.

## Two modes, one judging code

- **watch** (the default mode, `apab discover judge-open watch`; a LaunchAgent with KeepAlive):
  a resident process (about 34 MB) that polls every `judge_open_poll_s` (10 s) with
  cheap reads only. When fresh open requests wait and every gate passes, it starts ONE tick as a
  child process in its own process group and waits for it, beating. The judging code (about
  70 MB more) and the `claude` child live only as long as that tick. The command hands over
  (exec) to the lean `python -m apab.discovery.judge_open watch --config FILE` so the command
  line's own imports are not kept resident (`--in-process` keeps them).
- **run** (one tick; the fallback mode, a LaunchAgent every `judge_open_interval_s` = 120 s):
  the gates, then the judging until nothing fresh is left or `judge_open_max_tick_s` (300 s).
  `--dry-run` (gates, budgets and queue; no lock, no call, no write: the catalog opened
  read-only), `--json`, `--max-judgements K` (at most K judgements in this tick, for a trial).

Switch to the fallback when the watcher uses considerably more memory than expected (above
about 300 MB resident after a day): bootout, install the tick plist, bootstrap.

## The gates (in order; each ends the tick, exit 0 unless said)

1. `off` (`judge_open` false); `refused` (`verify_requests_change_status` true; exit 1).
2. `paused` (the pause file).
3. `busy`: another watcher or tick holds `judge_open.lock` (a tick started by the watcher runs
   under the watcher's hold).
4. `night judge`: the nightly `verify` step announced itself (`judging-night.lock`) or holds
   `judging.lock`. The other steps of the nightly job do NOT stop the day judge.
5. `backing off`: its own back-off (state file), or a usage limit another process met (the newest
   failed `llm_calls` row with `UsageLimitReached`: its reset time, else its time + 60 min).
6. `budget (<which>)`: see below.
7. `idle`: nothing fresh to judge (only now is observe.db read).
8. `memory`: under `judge_open_min_available_mb` (2048) available.
9. `backend`: the billing guard refused or the CLI is not logged in (exit 1; a 60-minute back-off).

Before EACH new judgement the tick checks again: pause, the night, the budgets, memory, its time
limit. A failing check starts nothing more; a judgement in flight ends (about 14-20 s). One
still in flight 60 s after the time limit is cancelled (its `claude` child killed; the request
stays pending). Around each judgement it holds `judging.lock` and checks again under it that the
request is not answered yet (the night may have answered it meanwhile: then no call).

## What it picks

Pending `open` requests of observe.db not older than `judge_open_max_age_min` (180; older ones are
left to the night), with a window peak of at least `judge_open_min_peak_usd` (0 = no floor),
fewer than `judge_open_max_attempts` (2) failed day attempts and past the 10-minute wait after a
failure. Order: the window's peak profit so far (largest first), then the newest request.
`sample` and `near` requests are never served by day. A relationship judged already for its
definition is answered from that verdict without a call (`reused`).

## Budgets (from the catalog; a restart loses nothing)

| budget | default | counts |
|---|---|---|
| `judge_open_max_calls_per_hour` | 40 | calls of its own rows (`source_trigger = 'open_day'`), rolling hour, by `done_ms` |
| `judge_open_max_calls_per_5h` | 120 | the same over 5 hours |
| `judge_open_max_per_day` | 250 | its own relationships judged with calls, UTC day |
| `verify_max_per_night` | 150 | ALL request judgements of the UTC day, night and day: the one daily total |

The night's `night_allowance` counts the day's rows (trigger `open`), so its open share is what
the day left. The cost caps and the call window of discovery apply to every call as always.

## Back-off (never a retry storm)

- Usage limit on its own call: nothing new starts; back-off until the reset time named in the
  message, else 60 min doubling at each consecutive limit (60, 120, 240, at most 300), back to 60
  after a successful call. At most `judge_open_parallel` calls fail per back-off period.
- A usage limit met by another process (in `llm_calls`): waits without trying (gate 5).
- Cost cap or call window: until their resume time, else 30 min.
- A failed judgement (timeout, bad answer): no row, the request stays pending, one attempt
  counted (before the call: a crash counts it too); three in a row end the tick with a 10-minute
  back-off. A login failure (`LLMAuthError`): 60 minutes.

## Robustness (the watcher)

- Every model call has its timeout (`llm_timeout_s`); every read of the watcher's poll (catalog
  read-only, observe.db read-only) is interrupted after 10 s (sqlite progress handler), on
  connections opened per poll and closed; the tick's catalog waits at most the busy timeout (5 s)
  for a lock, and the tick as a whole is bounded by its hard deadline.
- The loop beats (`beat_ms` in the state file) at every poll and every second while a tick runs.
  A watchdog thread ends the process hard (exit 3, after SIGKILL to the tick's process group)
  when the loop has not beaten for `judge_open_hang_s` (0 = `llm_timeout_s` + 120 s).
- A tick has a hard deadline (`judge_open_max_tick_s` + 120 s): the watcher kills its group
  past it; the tick's own watchdog kills its `claude` children and exits when it passes it or
  when the watcher that started it is gone.
- Planned restarts, always BETWEEN ticks: above `judge_open_rss_restart_mb` (400) resident, and
  after `judge_open_max_uptime_h` (12). Exit 0; launchd starts it again.
- Crash loop: every start is logged in the state file (`starts`); more than 5 starts in 10
  minutes and the watcher sleeps 10 minutes before doing anything (state `crash loop`, no call),
  then 20, 40, 60 if it goes on; the count goes back to 0 once a start ran 30 minutes.
- A start finds a tick left behind by a hard kill (`child_pid` still alive) and reports it in
  `orphan` (it does not kill it blindly).
- Wake from sleep or a clock jump (the wall clock ran over a minute past the monotonic one):
  logged; budgets and back-off are by wall time and read afresh at every poll; requests now older
  than the age limit go to the night; the first tick waits one poll for the network.
- The config is read again when the config file's mtime changes; the pause file at every poll.
- SIGTERM / SIGINT (`launchctl bootout`, Ctrl+C): the tick gets SIGTERM (it cancels its
  judgement: the request stays pending, its `claude` child is killed), then SIGKILL after 10 s;
  the state says `stopped`; exit 0.

Exit codes: 0 a clean stop, a planned restart or any gate of a tick; 1 a tick refused
(`verify_requests_change_status`, the backend); 2 the config cannot be read; 3 the watchdog;
4 another watcher runs; 5 an unexpected error (`last_error` in the state file).

## Pause and resume

`apab discover judge-open pause [--hours H]` writes `observe/judge_open.pause` (JSON: since,
until or null, by); `resume` removes it. A paused judge starts nothing (a judgement in flight
ends); `--hours` ends the pause by itself. Pause it, for example, when memory runs short
([`observe_runbook.md`](observe_runbook.md) section 4). Off for good: `discovery.judge_open = false` (read at the next poll) or bootout.

## The night

With `judge_open` on, the nightly `verify` step first takes `judging-night.lock` (the day judge
starts nothing more), then `judging.lock` for its whole run, waiting up to the watchdog's limit
+ 60 s for a day judgement in flight; it never needs the discovery lock for this. With
`judge_open` off it touches neither. The recheck after a conflict stays nightly.

## Operations: the LaunchAgent, what the operators see

`apab discover judge-open install-launchd [--mode watch|tick] [--every SECONDS] [--print] [--replace]
[--label NAME]` writes `~/Library/LaunchAgents/com.apab.judge-open.plist` (or `<NAME>.plist`):

| key | watch (default) | tick (the fallback) |
|---|---|---|
| `ProgramArguments` | `<python> -m apab.discovery.judge_open watch --config <file>` | `<python> -m apab.discovery.judge_open run --config <file> --json` |
| `KeepAlive` / `ThrottleInterval` | true / 30 | - |
| `StartInterval` | - | `--every`, else `judge_open_interval_s` (120; 30 at least) |
| `RunAtLoad` | true | false |
| both | `ProcessType` Background, `Nice` 10, `LowPriorityIO` true, `ExitTimeOut` 30 (a stop needs up to 12 s), `WorkingDirectory` the config's directory, logs `<data_dir>/observe/logs/judge-open.{out,err}.log`, `EnvironmentVariables` PATH as the daily plist (so `claude` is found) and `PYTHONUNBUFFERED` | |

`<python>` is the interpreter running the command (the run's venv): the lean entry point, so the
command line's own imports are never resident. The command prints the `launchctl bootstrap` /
`bootout` commands and never runs them (no sudo). The same config in the other mode is overwritten
(switching mode: `launchctl bootout gui/$(id -u)/com.apab.judge-open`, install the other mode,
`launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.apab.judge-open.plist`); a plist of
that label for another config is refused (exit 2) unless `--replace`. With `judge_open = false` it
still writes the plist and says that the watcher will idle until the config switches it on.

What the operators see (from the state file, the pause file, the lock files, the installed plist and
the config only: no database read, no import of the judging code):

- `apab observe status`: one line `judge on open: ...` ([`observe_status.md`](observe_status.md)) and `judge_open` in
  `--json`; never a change of the exit code. Nothing when the judge is off and its state file does not
  exist.
- `apab observe doctor`, check `judge_open` (absent likewise): OK off; OK on and beating (watch) or
  ticking (tick); FAIL on together with `verify_requests_change_status`; WARN watcher not running
  (the label not installed / not loaded, `judge_open.lock` free), WARN a stale beat (older than the
  watchdog's limit + 60 s), WARN no tick for 3 x `judge_open_interval_s` + `judge_open_max_tick_s`
  (tick mode), WARN a crash loop (with `last_error`), WARN a login / backend refusal, WARN errors over
  half of today's attempts (3 errors at least), WARN watcher above 300 MB ("consider tick mode"); a
  usage-limit (or cost / window) back-off, a pause and the night judge are noted in an OK. The
  `launchd` check lists `com.apab.judge-open` while the judge is on; the `memory` check adds the
  watcher's `rss_mb` and the last tick's peak.
- Dashboard: one line in "What the judge says" (state, today's judged and verdicts, the median delay
  from request to verdict, budgets used, watcher memory); `judge_open` in `/api/status`. A day
  verdict shows in the split within 90 s (`VERDICTS_EVERY_S`).
- `apab daily`'s report: `day_judge` ([`daily.md`](daily.md)).
- What to do about each: [`observe_runbook.md`](observe_runbook.md) section 4 (symptoms) and
  section 6 (never run a tick by hand while the watcher is installed).

## Files (under `general.data_dir`)

| file | what |
|---|---|
| `judge_open.lock` | one watcher or tick (flock, never stale, never deleted) |
| `judging.lock` | one request judgement at a time (the day around each judgement, the night for its run) |
| `judging-night.lock` | the night step announces itself |
| `observe/judge_open.json` | the state (atomic, merged; `judge_open.json.lock` guards the merge) |
| `observe/judge_open.pause` | the pause |
| `observe/logs/judge-open-YYYYMMDD.jsonl` | starts, ends, wakes, restarts, config reloads, each tick that judged or changed result, one idle line an hour |

State file keys. The watcher: `mode`, `pid`, `state` (starting, idle, work states, `night judge`,
`crash loop`, `judging`, `stopped`, `restart (memory)`, `restart (uptime)`, `crashed`, `hang`),
`watch_detail`, `beat_ms`, `rss_mb`, `rss_peak_mb`, `started_ms`, `starts` [{ms, prev}],
`crash_sleeps`, `crash_until_ms`, `child_pid`, `tick_exit`, `tick_peak_mb`, `orphan`,
`last_wake_ms`, `last_error`, `pending_fresh`, `budgets`. The tick: `ts`, `result`, `detail`,
`enabled`, `paused`, `backoff_until_ms` / `backoff_until`, `backoff_reason`,
`consecutive_limits`, `today` {judged, calls, verdicts {valid, invalid, uncertain},
wrong_direction, judge_s_median, delay_s_median, reused, errors}, `budgets` {hour, 5h, day_own,
day_total: [used, limit]}, `pending_fresh`, `left_to_night`, `attempts` {rid: [n, next_ms]},
`last_judged`, `last_tick`.

`apab discover judge-open status [--json]` prints the state file and the gates as they are now.
