# `apab observe dashboard`: a local page for the observation run

`apab observe dashboard` serves a local web page that shows an observation run at a glance,
running or stopped. This document covers what it reads and writes, how to read each part of the
page, how the machine is sampled, its history file, its safety rules and its JSON endpoints; it is
for the operator watching a run and for developers changing the page.

```
apab --config /abs/config.toml observe dashboard [--host 127.0.0.1] [--port 8765] [--allow-control]
```

A separate process (standard library only; code `src/apab/observe/dashboard.py`, page
`src/apab/observe/dashboard_static/index.html`, everything inline, no external request). It reads
`<data_dir>/observe/status.json`, `supervisor.json`, `control.json` and `<data_dir>/observe.db`
(opened `mode=ro`, each query aborted after 1 s; a missing file, table or a locked database gives
`null` / an error string, never a broken page). It never imports the observer runtime, so it runs
whether the observer is running, stopped, hung or has never run. It also reads the catalog
(`general.db_path`, `mode=ro`, cached) for the relationship titles of the recent windows; without
the catalog the page shows the ids. The ranking shows, for an entry without a window, its
`why_no_window` ([`observe_status.md`](observe_status.md), `top`). Ctrl-C stops it; the observer is
not affected.

What it writes: the supervisor's `control.json` (only through the buttons, via the same
`write_control` as `apab observe start|stop|restart|pause`) and its own
`<data_dir>/observe/dashboard_history.jsonl` (below). Reading observe.db or the catalog can leave
their `-wal` / `-shm` files in place (SQLite needs them to read a WAL database); neither database
is ever written, and each read is one short statement (no read transaction is held between
statements), so it holds no lock the observer or the nightly job waits on.

**An older observer, a newer dashboard.** Everything the page shows is computed in the dashboard's
process from what the observer already writes, so a newer dashboard can run against a run whose
observer runs older code, from another checkout, without restarting the observer:

```
PYTHONPATH=<other checkout>/src <the run's venv>/bin/python -m apab.cli --config <the run's config> observe dashboard
```

The history file stays readable both ways: an older dashboard skips keys it does not know, a newer
one reads a missing key as null. The LaunchAgent (`observe install-launchd --dashboard`) runs the
run's checkout; to run another one under it **(macOS)**: `launchctl bootout
gui/$(id -u)/com.apab.dashboard`, then `plutil -insert EnvironmentVariables.PYTHONPATH -string
<other checkout>/src ~/Library/LaunchAgents/com.apab.dashboard.plist`, then `launchctl bootstrap
gui/$(id -u) ~/Library/LaunchAgents/com.apab.dashboard.plist`. To go back: bootout, `plutil -remove
EnvironmentVariables.PYTHONPATH <plist>`, bootstrap. Running `install-launchd --dashboard` again
writes a plist without `PYTHONPATH`, so it always points back to the run's checkout.

The page refreshes the state and tiles every 2 s, the tables every 30 s, the charts every 10 s (7
days: every minute). Colours mean state only: green running and healthy / keeping up / quiet, amber
a warning (stale heartbeat, starting/stopping, an open outage, a job not running, controller not
`ok`, low disk, no supervisor; the observer behind; the machine hot), blue the machine busy (not a
fault), grey a pause you asked for (not a fault), red stopped.

## Profitable now: each trade once

Several relationships of the catalog can hold the same trade (the same link worded several ways,
or a larger relationship that contains a smaller one): when it is mispriced, each has an open
window with the same basket, the same profit and size. The page counts it once
(`windows.distinct_now` / `profit_distinct_usd`, [`observe_status.md`](observe_status.md)):

- tile **Profitable now**: the opportunities open now, and under it the relationships with an open
  window (the same trade can sit under several);
- tile **Profit available now**: each trade counted once, at probe size, and under it the sum
  over relationships;
- **Most interesting relationships now**: one row per opportunity (its representative, the
  window with the largest profit); "same trade under N more relationships" under its name opens
  the list of the others (a click on one opens its history, as a row click does). Rows without a
  window are one per relationship;
- **Recent windows** stays one row per relationship (they are records).

With a status file of an older observer (no such fields) the tiles and the table count per
relationship.

## What the judge says

Each night a judge (`apab daily`, step `verify`: one call of a strong model per relationship,
[`daily.md`](daily.md)) reads a relationship's rules and records a verdict in the catalog
(`verification_results`): **valid**, **invalid** or **uncertain**. It changes nothing: the
observer keeps recording windows of relationships judged invalid. Those are exactly the ones with
the largest "profit" (a threshold ladder written the wrong way round makes a basket look like free
money). So the page says how much of the profit it shows sits on which verdict.

A verdict is one model's reading, not a fact: **the judge errs both ways**. In the recorded run,
every judged-valid case with a return above 50 % was a judge error, so such a one is counted apart as **doubtful**
("judged valid, return over 50 %: probably a judge error"; the constant `DOUBTFUL_ROI` = 0.5 in
`dashboard.py`). **Nothing on the page is money**: every profit is a paper figure for one probe
basket at the best prices seen.

- **The verdict of a relationship**: its latest `verification_results` row without an error (by
  `done_ms`), of this run (`obs_uid` = observe.db's `obs_meta.verify_uid`; when observe.db has
  none, every row): valid, invalid, unclear (uncertain) or not judged yet (no row). Rows of an
  older definition of the relationship are not told apart (the catalog's definition hash is not
  computed here).
- **The verdict of an opportunity** (a trade counted once, with the profit of its largest
  window). A verdict speaks only for the basket of its own relationship, so the opportunity takes
  its verdict from the relationships that hold EXACTLY the basket of that largest window (the
  same link worded several ways): invalid when every judged one of them is invalid; valid when
  one is valid and none invalid; unclear when valid and invalid meet (the judge contradicts
  itself), or the only verdicts are uncertain (or invalid next to uncertain); not judged when
  none has a verdict. A relationship in the same group with ANOTHER basket (it only shares an
  order book) lends no verdict: its row carries the mark of its own basket. A valid opportunity
  whose current return (profit / cost) is above 50 % is doubtful.
- **Tiles**: under "Profitable now" the opportunities by verdict; under "Profit available now"
  the headline stays the same (each trade once, every verdict), the part **judged valid** (without
  the doubtful) is the second number, then doubtful / judged invalid / unclear / not judged yet, and
  "The headline includes unconfirmed and false profit."
- **Where the split comes from.** The status file has only the totals and, in `top`, at most 20
  rows. So the split is computed from observe.db's open windows (`closed_ms` NULL), read-only,
  grouped by the observer's own rule (`status.opportunity_groups`: baskets sharing a token are one
  trade, its profit the largest). It can differ a little from the headline: another moment (the
  status file is written every few seconds, the split every 10 s; the window's row reaches the
  file within seconds, or with `observe.window_checkpoint_s`), the profit can be up to a second
  older, and observe.db keeps a window's OPENING basket (`basket_sig`) where the observer groups by
  the current one. The split's parts always add up to the split's own total; when that total
  differs from the headline by a cent or more, the line says "(of $T in observe.db at HH:MM)" and
  the tooltip says why.
- **An open window's current profit**, best first: its latest `obs_samples` row; the status file's
  `top` row (current, at most 20 relationships); its latest `obs_ladders` row's entry at the probe
  budget (`observe.probe_budget_usd` of the latest `obs_sessions.settings`); its re-evaluations at
  opened + 10 s / 1 s / 100 ms (`p_10s`, ...); its opening values. Samples and ladders are detail:
  the nightly `detail` step exports each completed UTC day and, once the file is shipped and
  verified, deletes that day's rows, of windows still open too; both are written only when the
  values change. So a window open since before 00:00 UTC whose profit has not changed since keeps
  neither, and outside the top 20 only the opening is left. Such windows are counted:
  `summary.judge.stale_values` (windows, and the profit of the opportunities whose figure is that
  old; `value_sources` per source), and the tooltip says "N of these use the profit at opening: no
  newer value is stored".
- **The first read.** No open row is older than the observer's start (`process.started_ms`: the
  start closes every window left open), but the run's rows since then are many (about 10,000 a
  day). The first read walks them on the `opened_ms` index in pieces of 5,000 (a 5-s deadline
  each; a piece cut by its deadline halves the next ones), at most 2 s per sampler tick, and goes
  on from where it stopped at the next tick, also after a failed piece. Until it is done the tile
  says "still reading observe.db" (`summary.judge.reading`), not an error. Later reads take only
  the windows opened in the last minutes plus the known open ones by id.
- **Tables**: a muted mark per row (valid / doubtful / invalid and its failure category / unclear /
  not judged); rows judged invalid are dimmed, never coloured. In "Most interesting relationships
  now" an open window's mark is its trade's verdict (the row's own one in the tooltip), a row
  without a window its relationship's; "hide the ones judged invalid" hides those rows (remembered
  in this browser, `localStorage`). In "Recent windows" the mark is the relationship's verdict,
  doubtful by the window's `peak_roi`. The relationship view lists the judge's rows (when,
  trigger, verdict, category, confidence, the first three lines of the issues).
- **Recorded so far** (the card "What the judge says"): for the last 24 hours (windows opened
  then) and since the run began: relationships with a window, windows, and the sum over
  relationships of each one's **largest** `peak_profit` (one probe basket per relationship, the
  measure of the study, [`study_judge.md`](study_judge.md)), by the verdict known NOW (doubtful by that window's
  `peak_roi`). A paper figure at probe size, not money that could have been taken; the same trade
  under several relationships counts under each. Computed in the history sampler's thread, at
  most every 10 minutes, shown "as of HH:MM"; never on a request. observe.db keeps `obs_windows`
  for the whole run and has no index that answers this alone, so it is read ONCE in pieces of
  5,000 rows (the `opened_ms` index, a 5-s deadline each), at most 2 s per sampler tick with a
  short pause between pieces, and then kept up to date: windows opened more than 15 minutes ago
  are folded in, one still open is re-read by id until it closes, newer ones and the last 24 hours
  are read each time. The table appears once the first fold is done ("still reading the run"
  until then, `judge_progress.recorded`); a later refresh that fails keeps the last good table
  with its "as of".
- **History**: two series, `profit_judged_valid_usd` (without the doubtful) and
  `profit_judged_invalid_usd` (file keys `pjv`, `pji`), with the verdicts known when the sample was
  taken (a later verdict does not rewrite the past). The chart "Profit available now ... and the
  part the judge confirms" appears once the history holds such a figure.
- **Without verdicts** (no catalog, a catalog without `verification_results`, no row for this run)
  nothing of this is read or shown: `summary.judge` and `judge_recorded` are null, the rows carry no
  mark, the page shows no verdict at all. With the observer not running there is no split (as the
  tiles).

Cost: the verdict map is one query every 90 s (a few thousand rows); the open windows, every 10 s,
one indexed range of the last minutes plus a lookup per open window; nothing scans a table on a
request. Both long reads run in the history sampler's thread (no thread of their own), so a tick
takes at most about 4 s more while they are under way. Measured on Linux on a 1.2 GB observe.db of 150,000 windows of about 8 kB each over 14 days, 50 open,
the OS cache dropped first: the first read of the open windows 4.9 s in 3 ticks (longest 2.2 s),
the first fold 4.8 s in 3 ticks (longest 2.1 s), a later open-window read 0.01 s, a later
"recorded so far" refresh 0.4 s (0.05 s warm). A catalog or observe.db that is locked or slow keeps the last good figures (`error` says
why) and never fails a request.

## Does other use of the machine hurt the observer?

How to read the page:

1. Top left, **Observer** (the word "behind" is the load controller's own rule):
   - `behind` (amber): the load controller is overloaded or in emergency (its rule for sustained
     lateness, [`observe_operations.md`](observe_operations.md)), or an outage of kind overload is open (a minute whose
     evaluation delay p95 was above 1 s);
   - `partly followed` (amber): it keeps up, with relationships set aside (shed) that it takes
     back step by step; the controller's sentence says when the next step is due;
   - `network late` (amber): a connection is more than `observe.controller.high_lag_ms`
     (3,000 ms by default) behind the exchange, an outage of kind lag or feed down is open, or the
     event loop's delay p95 is above `high_loop_ms` (1,000 ms by default): the network's lateness,
     not a shed;
   - `keeping up` (green); `paused` (grey) when you paused it.
   The three delay figures measure different things and may well disagree: **feed delay**: how
   late the exchange's messages reach this machine on the worst connection (the network and the
   exchange, plus the wait below); **frame wait**: how long a received message waits inside the
   observer before it is handled; **backlog**: the age of the oldest relationship waiting for
   its evaluation (the median over the controller's last 5-second period), the one the load
   controller sheds on.
2. Top right, **This machine**: `quiet`, `busy` (blue) or `hot` (amber), with the numbers: other
   programs' CPU (in cores, out of the machine's), the observer's CPU, free memory and pressure,
   heat, other network traffic. Hot: the CPU is slowed by heat (`CPU_Speed_Limit` under 100) or a
   thermal warning is recorded. Busy: other programs use at least 25 % of the cores (2.5 of 10 cores), or
   memory pressure is warning / critical or under 2 GB is free, or other traffic is at least
   5 Mbit/s, or the load average is above the number of cores.
3. The line under them says whether the two coincide: "behind while the machine is quiet" means it
   does not coincide with your use (Wi-Fi stalls look like this: a few connections far behind while
   the CPU is low); "behind while busy" means they coincide; compare a period to see more.
4. **History**: the observer's charts above, the machine's below, on one time axis, so a stream or a
   heavy job lines up with what the observer did. The line is the average of each interval, the
   pale band reaches the highest value in it (a 10-second stall shows in the band even on the
   7-day view). Grey = paused by you; hatched = the machine was not measured (the dashboard was not
   running; the observer's level, sheds and outages are then filled in from observe.db).
5. **Compare a period**: give a start and an end (or drag across a chart), e.g. the evening you
   watched streams; the table shows that period against the same length just before and just after.
   A figure in bold amber is clearly worse during than both before and after (by more than a
   quarter). It shows that things coincide, never why.
6. **Pause**: "Pause 30 min / 1 h / 2 h / until I resume" before something heavy; the observer stops
   cleanly and (timed) starts again by itself; "Resume" starts it at once. The time is marked
   paused, not as a fault, and "compare a period" leaves it out of the observer's figures.

## The machine (sampled by the dashboard, never by the observer)

`src/apab/observe/machine.py`, standard library only, every 10 s in the dashboard's own process
(10 s: a stall of a few seconds still lands in one sample's maximum, and the cost stays small).
Nothing the observer does or records depends on it. **Totals only**: no name of a process, window,
network, host or user is read, kept or shown. A value the platform cannot give is `null`.

| value | macOS | Linux |
|---|---|---|
| cores, load average | `os.cpu_count`, `os.getloadavg` | the same |
| CPU in use, all programs (`cpu`, cores) | Mach `host_statistics` (`HOST_CPU_LOAD_INFO`, ctypes); fallback the sum of `ps -A -o %cpu=` | `/proc/stat` |
| observer CPU (`obs_cpu`) | difference of `process.cpu_s` of the coordinator and every worker (`workers[].cpu_s`) between status files | the same |
| other programs (`other_cpu`) | `cpu - obs_cpu` (never below 0) | the same |
| heat (`speed_limit`, `therm`) | `pmset -g therm` at most once a minute; Apple silicon prints no `CPU_Speed_Limit` while nothing is slowed (null = no limit reported), "No thermal warning level has been recorded" = 0 | null |
| memory (`mem_free_gb`, `mem_pressure` 0 / 1 / 2) | `sysctl kern.memorystatus_level kern.memorystatus_vm_pressure_level hw.memsize` (the free percentage `memory_pressure` prints) | `/proc/meminfo` `MemAvailable`, `/proc/pressure/memory` |
| network (`net_in`, `net_out`, Mbit/s) | `netstat -ibn`, `<Link#>` rows, loopback / tunnels / peer links left out | `/proc/net/dev`, the same |
| other traffic (`other_net`) | `max(0, net_in - 1.10 x observer Mbit/s) + max(0, net_out - 0.11 x observer Mbit/s)`: the observer counts payload, the wire carries about 10% more in and 11% of it out in acknowledgements (measured on a laptop; approximate) | the same |
| Wi-Fi signal (`wifi_dbm`) | null (no cheap command gives it without the network's name) | `/proc/net/wireless` |

Cost (`/api/status` `machine.sampler_cost`, measured): on Linux 0.13 ms of CPU per sample (0.001 %
of a core); with the macOS pattern of subprocesses (two per sample, a third every minute) about
5 ms per sample, 0.05 % of one core, measured on Linux with similar commands; the figure of the
machine it runs on is on the page.

## The history file

`<data_dir>/observe/dashboard_history.jsonl`: one JSON line every 10 s while the dashboard runs,
8 days kept (rewritten once an hour beyond that). Per sample: `state` (`paused` when you paused
it), and short keys for the observer's feed delay (mean and the worst connection's maximum),
event-loop delay (p95 and max), evaluation delay p95 (the worst worker), usable share, share
tracked, open windows and their profit (per relationship and each opportunity once; older lines
have no distinct figures; with verdicts, the part judged valid and judged invalid), controller level (the worst over the workers), relationships set aside and shed in the
interval, reconnects and outages opened by kind (lag, overload, feed down, other) in the interval,
the kinds open, observer CPU; the machine's cores, load, CPU, other CPU, speed limit, thermal level,
free memory, pressure, traffic in / out / other, Wi-Fi. Null values and zero counts are left out:
about 270 bytes a line, **about 19 MB for 8 days** (69,120 lines); in memory it is kept as columns
(about 10 MB). Lines of the older 30-s format still load (their counters are unknown).

Where the file has a hole (the dashboard was not running), the observer's series are filled from
observe.db minute by minute: running / stopped / paused from `obs_sessions` (an end reason with
`pause`), the controller's level and sheds from `obs_controller`, outages opened and open (and a
lag outage's `peak_lag_ms`) from `obs_gaps`. `obs_worker_stats` holds one cumulative row per
session and worker, not a time series, so CPU and memory per worker cannot be filled. The machine's
series stay empty there ("not measured"). To have no holes, keep the dashboard running with its
LaunchAgent:

```
apab --config /abs/config.toml observe install-launchd --dashboard   # ~/Library/LaunchAgents/com.apab.dashboard.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.apab.dashboard.plist
```

It runs `apab observe dashboard --host 127.0.0.1` (never `--allow-control`; the plist builder refuses
both), as a low-priority background process (`ProcessType Background`, `Nice 10`, low-priority
I/O), restarted by launchd when it exits; output in `observe/logs/dashboard.{out,err}.log`.

## Compare a period

`/api/compare?from=&to=` and `apab observe dashboard-compare --from --to [--json]` (times: epoch
ms, or ISO 8601; without a zone, UTC; no dashboard needs to run). The rule: the period against the
same length just before and just after (after ends at now at the latest). Per part: how much was
measured (observer data, machine measured, minutes paused), feed delay of the worst connection (mean,
p95, max), evaluation delay p95 (mean, max), event-loop max, reconnects, outages opened by kind,
time the controller was overloaded or in emergency / recovering and its worst level, relationships
shed and the most set aside at once, usable share (mean, lowest), observer CPU, other programs'
CPU, load, speed limit, thermal level, free memory, pressure, other traffic (mean, max). The
observer's figures leave out time paused by you; where the history has a hole, levels, sheds and
outages come from observe.db and the machine's figures are empty (a note says how much was measured).

## Safety

- Default bind `127.0.0.1`. Every request must carry a `Host` this machine answers to (a loopback
  name; with another `--host` also an IP literal or this machine's name), which stops DNS rebinding.
- A random token is made at start and embedded in the page; `POST /api/control` needs it in the
  `X-Dashboard-Token` header, and is refused (403) with an `Origin` other than the page's own or a
  cross-site `Sec-Fetch-Site`.
- With `--host 0.0.0.0` (to look from another computer of the home network) the page is read-only
  (no buttons, no token, POST refused) unless `--allow-control` is also given. Anyone on that
  network who can open the page can then press the buttons.
- No shell command is ever run; a relationship id from the URL is only a bound SQL parameter.

## JSON endpoints (GET unless stated)

All times epoch ms, unknown values `null`. Database-backed answers carry `db`: `ok`, `missing`
(no observe.db yet) or `error: ...`, and `errors` (per part) when one query failed; a part whose
table does not exist is `null`.

| endpoint | answer |
|---|---|
| `/api/status` | `observer` and `machine` (the two tiles: `word`, `tone`, `reasons`, `numbers`; `machine.sampler_cost`), `together`, `pause` (`paused`, `until_ms`), `workers` (the processes table), `thresholds`; `summary` (what the page shows: `state` = never run / starting / running / stopping / stopped / stale / not running, `tone` = ok / warn / stop, `detail`, `issues`, `uptime_s`, `restarts_today` (supervisor restarts since local midnight), `share_tracked`, `share_panel`, `mbit_s`, `feed_lag_ms`, `loop_delay_ms`, `eval_lag_p95_ms`, `profitable_now`, `profit_now_usd` (per relationship), `distinct_now`, `profit_distinct_usd` (each opportunity once; null from an older observer), `opened_last_hour`, `opened_today`, `archive_gb`, `observe_db_gb`, `free_disk_gb`, `judge` (null without verdicts or while the observer is not running; while the first read is under way `reading` (`rows_read`, `read_to_ms`) and no `by_class`; else the open opportunities by the judge's verdict: `by_class` {`valid`, `valid_doubtful`, `invalid`, `unclear`, `unjudged`: `count`, `profit_usd`}, `opportunities`, `profit_usd` (the split's own total), `windows`, `value_sources` (open windows per source of their profit: `sample`, `status`, `ladder`, `delay`, `opening`), `stale_values` (`windows`, `profit_usd` at the opening values or seconds after), `as_of_ms`, `source`, `doubtful_roi`, `verdicts`, `relationships_by_verdict`, `verdicts_read_ms`, `error`, `reading` null), ...); `status` (the raw status file; with verdicts each `top` row has `verdict`: `class` (the trade's for an open window), `own`, `category`, `confidence`, `done_ms`), `judge_recorded` (null without verdicts or before its first computation: `as_of_ms`, `since_ms`, `doubtful_roi`, `day` and `all`: `relationships`, `windows`, `peak_sum_usd`, `by_class` with the same three per class), `judge_progress` (null without verdicts: `open_windows` {`complete`, `rows_read`, `read_to_ms`}, `recorded` {`complete`, `rows_folded`, `folded_to_ms`, `error`}), `verdict` (stale / alive / healthy as in `apab observe status`), `supervisor`, `control_file`, `control` (`enabled`, `reason`) |
| `/api/history?hours=24` | `points` (at most 720 buckets: `t`, `state`, `paused` and `measured` (shares of the bucket), `src: db` when filled from observe.db, every series of the history file: the mean and `<name>_max` for delays, CPU and traffic, `<name>_min` for usable share, free memory and speed limit, the sum for counts), `step_ms`, `start_ms`, `end_ms`; `hours` up to 192 |
| `/api/compare?from=&to=` | `periods` (before / during / after), `rows` (`key`, `label`, `unit`, `group`, `before`, `during`, `after`), `notes`, `rule` |
| `/api/relationship?id=<rid>` | `title` and `catalog_kind` (from the catalog, null when unknown), `now` (its entry in the status `top`, if any), `universe` (latest `obs_universe` row: provenance, panel, pi, tracked), `panel`, `windows` (latest 50), `landscape_hourly` (168), `landscape_daily` (60), `coverage` (`intervals`, `covered_ms_7d`, `share_7d`), and when those tables exist `verify_requests`, `truth` (`obs_rel_truth`), `controller`; with verdicts `verdict` (the relationship's mark), `verdicts` (its judge rows, newest first: `trigger`, `verdict`, `failure_category`, `confidence`, `done_ms`, `requested_ms`, `error`, `issues` (first 3 lines), `issues_more`, `model`, `reused`, `class`; null when unreadable) and `verdicts_error` |
| `/api/windows?limit=50` | `windows`: latest `obs_windows` rows (opened, closed, reason, profits, cost), each with `title` (and `kind` when the row has none) from the catalog, null when unknown; with verdicts `verdict` (the relationship's, `class` doubtful by the row's `peak_roi`) |
| `/api/gaps?limit=20` | `gaps`: latest `obs_gaps` rows (outages: feed_down, lag, sleep, ...) |
| `/api/controller?limit=20` | `decisions`: latest `obs_controller` rows; `null` before the load controller exists |
| `POST /api/control` | body `{"action": "start" | "stop" | "restart" | "resume"}` or `{"action": "pause", "minutes": 30 | 60 | 120 | ... | null}` (null: until resumed; resume = start), header `X-Dashboard-Token`; answers `want`, `resume_at_ms`, `supervisor_running`, `message` |

The feed's numbers (Mbit/s, lag, event-loop delay) are looked up by candidate key names kept in
one place, `FEED_KEYS` in `dashboard.py` (`feed.stats`, then `feed`, then `controller.signals`;
the feed lag falls back to the worst socket's `lag_ms`). If the feed renames a key, add it there.
