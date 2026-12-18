# Runbook: operating an observation run

For the operator who installs `apab observe` on a machine and keeps it recording for days or
weeks: what to install and configure, what healthy looks like, what to do about each symptom, and
what never to do while a run is live. The mechanisms behind these steps are in
[`observe_operations.md`](observe_operations.md) (supervisor, control, logs, workers),
[`observe_status.md`](observe_status.md) (every status field),
[`observe_dashboard.md`](observe_dashboard.md), [`observe_archive.md`](observe_archive.md) (raw
archive, shipping, the network share) and [`daily.md`](daily.md).

The program runs on macOS and Linux (native Windows is not supported: the observer uses POSIX file
locks). Steps marked **(macOS)** use launchd, `caffeinate`, `pmset`, an SMB share or Finder; the
LaunchAgents are the only service files the program writes. On another system, run
`apab observe supervise` and `apab daily` under a service manager of your choice. Steps marked
**(untested)** were not exercised by the test runs. In the examples the config file is
`~/apab/config.toml`; always pass it with `--config` (or `export APAB_CONFIG=~/apab/config.toml`
once per terminal) and run the commands from the checkout with its virtual environment active
(`. .venv/bin/activate`), so `apab` is the checkout's code.

## 1. What runs, what it writes

| process | started by | writes (under `<data_dir>`) | network |
|---|---|---|---|
| supervisor (`apab observe supervise`) | the LaunchAgent `com.apab.observe` (or a terminal) | `observe/supervisor.json`, `observe/supervisor.lock`, `observe/logs/supervisor-YYYYMMDD.jsonl`; holds `caffeinate` on macOS | none |
| observer (`apab observe`, the supervisor's child) | the supervisor | `observe.db` (+ `-wal`, `-shm`), `observe/status.json` every 5 s, `observe/logs/observe-YYYYMMDD.jsonl`, `monitor.lock`, the raw archive `archive/YYYY/MM/DD/HH.jsonl.zst` (+ `index.jsonl`) | Polymarket public market data: Gamma, CLOB REST (`/books`, `/time`, market info), the market WebSocket |
| with `observe.workers = K` >= 2, the observer is a coordinator + K workers | the coordinator (`apab observe`) starts its workers itself | coordinator: `status.json`, `observe/logs/observe-YYYYMMDD.jsonl`, `monitor.lock`, the session row, the archive's guard (`archive/guard_state.json`, `scope.json`, seals and prunes); worker i: `observe/workers/worker-<i>.json` (its status), `observe/workers/worker-<i>.lock` (held while it lives), `observe/logs/observe-w<i>-YYYYMMDD.jsonl`, its rows in `observe.db`, its archive files `archive/YYYY/MM/DD/HH.w<i>.jsonl.zst` (+ `index.w<i>.jsonl`, `scope.w<i>.json`) | the coordinator: Gamma at reloads; each worker: its own WebSocket connections and 1/K of the REST budget |
| control (`apab observe start/stop/restart/pause/resume`, dashboard buttons) | you | `observe/control.json` (what the supervisor should do) | none |
| dashboard (`apab observe dashboard`) | you, in a terminal (or its LaunchAgent) | `observe/dashboard_history.jsonl`; reads the rest read-only | none (listens on 127.0.0.1:8765) |
| daily job (`apab daily`) | the LaunchAgent `com.apab.daily` (or you) | the catalog (`apab.db`), `observe/daily/<UTC date>.json`, archive receipts; copies the archive to the share and prunes shipped files | Gamma (catalog sync); the LLM steps use the Claude CLI if `discovery.llm_backend` is set |
| request verifier (`apab discover verify --from-requests`) | you, if verification by a stronger model is run | the catalog's `verification_results` (reads `observe.db` read-only) | the Claude CLI / API (model calls); Gamma |
| judge on the first window (`apab discover judge-open watch`, [`judge_open.md`](judge_open.md)) | the LaunchAgent `com.apab.judge-open` (KeepAlive; or, in tick mode, one tick every `judge_open_interval_s`), only once `discovery.judge_open` is switched on | the catalog's `verification_results` (`source_trigger = 'open_day'`) and `llm_calls`; `observe/judge_open.json` (its state), `observe/judge_open.pause`, `observe/logs/judge-open-YYYYMMDD.jsonl`, `observe/logs/judge-open.{out,err}.log`, `judge_open.lock`, `judging.lock`, `judging-night.lock`; reads `observe.db` read-only | the Claude CLI (model calls) |

Never happens here: no private key, no API secret, no wallet, no order is ever placed or cancelled.
`apab observe` has no trading code at all; it refuses nothing because it needs nothing.
`execution.mode` is `paper` (the only mode).

## 2. First installation

```sh
git clone <repository URL> ~/apab && cd ~/apab
python3 -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
cp config.example.toml ~/apab/config.toml
```

Edit `~/apab/config.toml`. The values that matter (everything else: keep the example's):

| setting | what it does | suggestion |
|---|---|---|
| `general.data_dir`, `general.db_path` | where everything is written (relative paths are relative to the config file) | `data_dir = "data"`, `db_path = "data/apab.db"`; a data directory used only by the observation |
| `observe.archive` | records the raw feed (needed to recompute anything later) | `true` |
| `observe.archive_scope` | `"panel"`: only the core panel's tokens are archived (about 1.7 GB a day per 1,000 panel tokens at the activity measured in a cloud test, zstd 9); `"all"`: every subscribed token (over 100 GB a day for the whole market). Without a panel and with `"panel"` NOTHING is archived (doctor WARN `archive_scope`) | `"panel"` |
| `observe.archive_ship_to` | the share the daily job copies the archive to | e.g. `/Volumes/apab-archive` ([`observe_archive.md`](observe_archive.md), Windows receiver) |
| `observe.archive_max_gb`, `archive_min_free_gb`, `archive_keep_days` | the disk guard: cap, free-space floor, days kept after shipping | with ~30 GB free: 18 / 8 / 2 |
| `observe.max_markets` | the market budget of the observed universe (2 tokens per market): a CAP, relationships beyond it are not followed (doctor check `universe`) | above the number of open markets to follow the whole market, e.g. `80000` (the whole market was about 119,000 tokens during the recorded run) |
| `observe.workers` | worker processes (the feed and the evaluation are split over them) | `4` for the whole market on a laptop (measured: 0.36-0.45 of a core each, 6.2 GB in total after 3 hours) |
| `polymarket.ws_max_assets_per_connection`, `ws_max_connections` | tokens per WebSocket connection, and the number of connections one address may hold (doctor check `connections`) | `500` and `300` (the defaults): 240 connections for the whole market; at 200 tokens per connection the exchange refused everything beyond about 458 connections (HTTP 429) |
| `observe.worker_rss_restart_mb`, `observe.rss_restart_mb` | a worker / the whole observer is restarted cleanly above this memory (0 = off) | `2500` and `7000` |
| `observe.stall_log_ms`, `observe.gc_freeze`, `observe.gc_full_every_h` | the stall recorder's threshold (a `loop_stall` log line when the event loop did not turn this long); the garbage-collection policy (after the start-up: freeze the heap and no automatic full collection, each of which stalled the loop about a second; one deliberate full collection a day) | keep the defaults (`250`, `true`, `24`) |
| `observe.debug_memory_every_s` | a debug log of memory by structure; its walk can cause a short lag gap | `0` (off) |
| `observe.controller.*` | the load controller (`enabled = true`): sheds relationships only as a last resort, when the observer stays LATE (frame wait above 3,000 ms, loop delay p95 above 1,000 ms or the backlog median above 3,000 ms) in the last 2 and 20 of the last 24 periods (5 s each: about 100 s), 10 % of the load first, then watches 30 s; re-adds once 80 % of the last `readd_after_s` (60 s) kept up (loop p95 below 300 ms, backlog and frame wait below 1,000 ms), 25 % then 50 % then everything, a step a minute; `emergency_*` (backlog median or frame wait over 15 s for 120 s) sheds half, then down to the core panel if it lasts. It decides nothing (level `hold`) during a sleep, every socket down, the start-up or a lag of every socket, nor for `grace_after_gap_s` (300 s) after. `observe status` says in words what it is doing (`controller:` line) | keep the defaults |
| `observe.gap_lp` | how the gap of large relationships is solved: `simplex` (fast) or `highs` (~10x CPU) | `simplex` |
| `observe.panel_rates`, `observe.panel_seed` | the core panel (never shed; the statistics rest on it). `apab panel plan --budget-tokens N` proposes rates | set ONCE before the run starts, never changed during it |
| `observe.verify_requests`, `verify_sample_per_group`, `verify_near_gap`, `verify_seed` | which relationships the verifier is asked about; the sample rate per group is fixed in observe.db the first time | keep the defaults; never change `verify_seed` during the run |
| `discovery.verify_requests_change_status` | whether verifier answers change statuses | `false` (must stay false) |
| `discovery.verify_max_per_day`, `verify_max_per_window`, `verify_share_sample` / `_open` / `_near` | the verifier's caps (40 a day, 15 per 5 h) and each trigger's share of every cap (0.6 / 0.25 / 0.15; what a trigger cannot use goes to the others in the order sample, open, near) | keep the defaults |

Then:

```sh
apab --config ~/apab/config.toml init            # creates the database if it does not exist
apab --config ~/apab/config.toml catalog sync    # one clarification request per event; with a large catalog
                                                 # expect minutes ("clarifications: ..." progress lines every 30 s)
apab --config ~/apab/config.toml daily --dry-run # what the daily job would do (no network)
apab --config ~/apab/config.toml daily           # sync + code-layer relationships + report
apab --config ~/apab/config.toml observe doctor  # every line OK or an understood WARN; exit 0
```

A 10-minute foreground run:

```sh
apab --config ~/apab/config.toml observe --duration 600
# in a second terminal while it runs:
apab --config ~/apab/config.toml observe status
apab --config ~/apab/config.toml observe doctor
```

Then the LaunchAgents **(macOS; the `--print` forms show the plist without writing it)**:

```sh
apab --config ~/apab/config.toml observe install-launchd     # writes ~/Library/LaunchAgents/com.apab.observe.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.apab.observe.plist   # starts now and at login
apab --config ~/apab/config.toml daily install-launchd --at 04:20
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.apab.daily.plist
launchctl print gui/$(id -u)/com.apab.observe | head     # loaded?
```

Optional, so the dashboard's history (and "compare a period") has no holes while nobody looks:
`observe install-launchd --dashboard` writes `com.apab.dashboard.plist` (127.0.0.1 only, never
`--allow-control`; load it the same way; [`observe_dashboard.md`](observe_dashboard.md)).
A LaunchAgent runs only while its user is logged in: after the machine lost power and started
again, the run starts again only at the next login; the unclean end is closed and its gap
recorded at that start.

Machine settings **(macOS, untested)**: plugged in, lid open; System Settings > Battery > Options:
prevent automatic sleeping on power adapter; Date & Time set automatically. The supervisor holds
`caffeinate -dimsu` itself. Mount the share ([`observe_archive.md`](observe_archive.md)) and tick
"remember password".

## 3. Daily routine and what healthy looks like

```sh
apab --config ~/apab/config.toml observe doctor --json     # exit 0 = no FAIL
apab --config ~/apab/config.toml observe status            # exit 0 healthy, 1 stale/dead/stopped, 2 never ran
apab --config ~/apab/config.toml archive status --json     # last ship, files waiting
cat ~/apab/data/observe/daily/$(date -u +%F).json          # today's daily run(s) (a dry run writes none)
```

`apab daily` runs by itself at the time given to `install-launchd`; run it by hand if today's file
is missing. Healthy (the example figures come from a Linux test with 4,000 markets / 8,000 tokens
and from a laptop run; another machine will differ):

| field (`status --json`) | healthy | look closer |
|---|---|---|
| `healthy`, `state` | `true`, `running` | anything else |
| `heartbeat_age_s` | under 15 | over 15 (3 status periods): hung |
| `feed.stats.connected` / `connections` | equal (40/40) | fewer for minutes |
| `feed.tokens_usable` / `tokens_subscribed` | above 0.95 (7,965 / 8,000 seen) | below 0.9 |
| feed lag (`feed.stats.shards[].lag_ms`, the dashboard's "Delay") | below 500 ms: under 100 ms on a direct home line (probe p95 41 ms), 110-450 ms through a cloud proxy | above 1,000 ms; 1,500 makes books unusable (the controller's `*_lag_ms` marks apply to the frames' wait in the process, not to this lag) |
| `controller.level` | `ok` or `recovering` | `overloaded` / `emergency` for more than 15 minutes |
| `controller.signals.backlog_p50_ms` (the period's median; `backlog_age_ms` is the sample at the tick) | under 200 (the low mark); a single stall shows in `backlog_max_ms` and `backlog_age_ms`, not in the median | above 1,000 for minutes, or above 5,000 (emergency) |
| `controller.state` (`observe status`: the `controller:` line) | "keeping up", or "taking back: N% tracked, next step ... in N s" after a shed | "late for N s: shedding" more than a few times an hour, or "taking back ... waiting: N% of the last 60 s kept up" for an hour |
| `universe.share_tracked_open` (the status line's percentage: tracked of the relationships whose markets are open for trading) | 1.0 with the whole-market budget, apart from minutes after a shed | under 1.0 for hours with no shed |
| `universe.share_tracked` (tracked of ALL relationships in the catalog) | falls a little every day: markets close and resolve, their relationships stay in the catalog for the study (`relationships_ended` grows) | (not a health figure) |
| `universe.relationships_in_panel` vs `universe.panel.members` | equal | fewer tracked than members |
| `gaps.open` | `{}` | an entry open for more than a few minutes |
| `storage.free_disk_gb` | above `archive_min_free_gb` + 2 | near the floor; `archive_guard.paused: true` |
| `supervisor.restart_count` | grows by 0-1 a day | several a day |
| memory (doctor's `observer` line; on macOS `status.json` has no `rss_mb`: the doctor reads it with `ps`) | flat (1.4 GB seen) | rising every day |
| with workers: `workers[].state` / `alive` | every worker `running`, `alive: true` | `restarting` / `down`; `NO WORKER AT WORK` |
| with workers: `workers[].restarts` | 0-1 a day each | climbing (a restart loop) |
| with workers: `process.rss_mb_total`, `workers[].rss_mb` (doctor `memory`, `observer`) | flat after the first hour (K = 4, 5,000 tokens: 1.5 GB in total; the whole market at K = 4 was projected at 5-6.5 GB) | one worker rising every day; total above 8 GB |
| `storage.db_lock_waits.lock_waits_over_100ms` (each process's own) | 0 (a K = 4 test: 0, max wait 34 ms; a laptop run: 8 in 90 min, max 456 ms, harmless: the waits are in the writer threads, never the event loop) | growing; `lock_hold_ms_max` (how long the process itself held the lock) over 1,000 ms (event `db_lock_held` names what) |

## 4. Symptoms and what to do

All commands take `--config ~/apab/config.toml` (left out here). `logs/` means
`~/apab/data/observe/logs/`; "grep events" means
`grep -h '"event": "<name>"' logs/observe-$(date -u +%Y%m%d).jsonl | tail`.

| symptom | how to recognise it | do | do NOT |
|---|---|---|---|
| observer PAUSED | `observe status` exit 1, "PAUSED ... until HH:MM UTC" (or "until resumed"); `supervisor.json` `paused: true` | nothing if the pause was meant: it is recorded as `pause`, not a fault, and ends at its time by itself; `observe resume` ends it now | treat it as a stop or a crash |
| observer not running | `observe status` exit 1, `DEAD`/`STOPPED`; doctor `observer` WARN "supervisor wants it running" | `observe status` shows `supervisor`: none → `launchctl print gui/$(id -u)/com.apab.observe`, `logs/supervisor.err.log`, then `launchctl bootstrap ...` again; `want=stopped` → `observe start` (a stop is remembered across restarts and reboots: a new supervisor stays idle until `start`) | run a second `apab observe` by hand while a supervisor is up |
| restarted with `last_reason: ended` | the observer exited cleanly (exit 0, e.g. a SIGTERM to it alone) while the run was wanted: the supervisor restarted it like a crash (counted, event `child_ended`) | nothing for one; a loop: as "restarts in a loop" | - |
| restarts in a loop | `supervisor.restart_count` climbing, `last_reason: crash`, events `child_crashed`, `child_restart_scheduled` with backoff up to 300 s | `observe stop`, then `observe --duration 60` in a terminal to see the error (exit 3: Polymarket unreachable; 2: config error; 1: other); fix, `observe start` | delete `observe.db` or lock files to "reset" it |
| overloaded / emergency > 15 min | `controller.level`; the `controller:` line of `observe status` (e.g. "late for 300 s: shedding 22%"); dashboard Observer `behind`; doctor `observer` WARN | normal for minutes (it sheds a step, watches 30 s, sheds the next only if still late for 100 of 120 s); for longer: is something else using the CPU (`top`)? Lower `observe.max_markets` at the next planned restart | change `observe.controller.*` or panel settings mid-run |
| sheds too often / takes too long to take them back | `grep -h '"event": "controller_shed"' logs/observe-w<i>-$(date -u +%Y%m%d).jsonl \| wc -l` (each worker; one process: `logs/observe-*.jsonl`); `"event": "controller_readd"` for the re-adds; `observe status` `controller:` lines; `universe.share_tracked` | per worker, count today's `controller_shed` lines, the time from each one to the next `controller_level` line with `"state": "keeping up"` (back to full), and the worst `share_tracked` seen. Normal: rare (a shed needs seconds of backlog for about two minutes), back to full within about 2-5 minutes of calm. More than that points at a machine too small for the universe: fewer markets or more workers at the next planned restart | change `observe.controller.*` mid-run |
| feed lag high | `lag` gaps in `gaps.counts`; shard `lag_ms` > 600; `feed_lagging` | check the network; the feed recycles lagging sockets by itself; if every socket lags, see "exchange outage" | restart repeatedly (each restart re-snapshots every book) |
| usable share low | `tokens_usable / tokens_subscribed` < 0.9 | wait 1-2 minutes after a start or reconnect (books re-snapshot); persistent: look for `feed_down` / `lag` gaps | - |
| the loop stalls | `observe status`: `loop stalls: N in the last hour, worst X ms (w<i>); causes: ...; states: busy xN, waiting xN, ...; waited most for <thread> xN`; doctor `loop_stall` WARN (a stall of 1,000 ms or more in the last hour); events `loop_stall` (and `job_slow`) in `logs/observe-w<i>-*.jsonl` (each worker) or `logs/observe-*.jsonl` | grep events `loop_stall` in each worker's log and read the worst ones: `stall_ms`, `state`, `cause`, `cpu_ms` / `window_ms`, `waiting_for` and the first entry of `threads` (a `waiting` stall), the first entry of `frames` (a `busy` one), `ru` (a `not_run` one), `gc_ms`; for `job_slow` of the `tick` its `steps`. `state: busy` = the loop's own code (`frames`); `waiting` = another thread of the process held the interpreter lock (named in `waiting_for`); `not_run` = the machine did not run the process (look at `ru.majflt`: page-ins; swap). `cause: gc2` once a day (`observe.gc_full_every_h`) is expected (about 0.5-1.5 s); `gc2` more often, or any other cause above about 200 ms several times an hour, is worth a look at the code the `frames` name. A reload whose inputs did not change rebuilds nothing (`observe status --json`: `universe.reloads`), so bursts in all workers in the same minute every 5 minutes point at reloads that rebuild: compare `universe.reloads` of each worker | change `observe.gc_*`, `observe.stall_log_ms` or the controller settings; restart because of it |
| observe.db near its limit | doctor `observe_db` WARN (the limit within 7 days at the measured growth of the bytes in use; when that says "near", the doctor splits the growth by table into what "rolls off to files" and what "stays", and projects the limit with what stays above the rows waiting to leave; or "the roll-off lags": the oldest detail held is more than 2 days older than `observe.db_detail_keep_days`) or FAIL (over `observe.max_db_gb`: the size guard does NOT write telemetry, ladders and marks, then window samples; `detail_dropped` gaps say so; event `db_limit` every hour); `observe status`: `storage: ... OVER observe.max_db_gb: NOT WRITING detail` | `apab observe detail status` and `apab archive status --json`: if files wait for a ship, the share is the cause: mount it ([`observe_archive.md`](observe_archive.md)) and run `apab daily --only detail,ship,rolloff`; then the doctor again (the tier ends by itself below 97 % of the limit). `apab observe db-size` shows which tables grow | delete rows by hand, VACUUM a live file, or prune with `--force-unshipped`; raise `observe.max_db_gb` only when the disk has room for it |
| a roll-off that failed | the daily file's `detail` or `rolloff` step FAILED (`errors`), or WARNING "file(s) wait for a verified ship" for more than one night; `apab observe detail status`: `waiting for a verified ship` | WARNING: the ship did not reach the share (its own row, "archive ship ..."): fix that, the next night continues by itself. FAILED: `grep -h 'detail:' data/observe/logs/daily.*.log \| tail` (the daily job's log, not the observer's); running `apab observe detail roll` again is safe (it never deletes a row that is not in a shipped and verified file) | delete a `detail/` file or its index line, or edit `obs_detail_days` |
| evaluation backlog growing | `controller.signals.backlog_p50_ms` rising (the median, not a single stall); `gaps.lag_p95_ms` high; `eval_sched.last_pass_ms` long | the controller sheds after 20 late periods of 24 (backlog median above 3 s); if it stays: `observe restart` once | kill -9 the observer |
| memory growing | doctor `observer` memory rising day over day | compare the figures day by day; if it passes about a third of the machine's memory (a rule of thumb, not measured), `observe restart` at a quiet moment, or set the memory restart limits (section 2) | - |
| disk nearly full / archive paused / pruned | `storage.free_disk_gb` near `archive_min_free_gb`; `archive_guard.paused: true`; gaps `archive_paused`, `archive_pruned`; log `ARCHIVE PAUSED` | ship: `archive ship` (needs the share), then `archive prune`; free other space. Observing goes on while the archive is paused | delete archive files by hand; set `archive_drop_unshipped = true` unless losing unshipped data is acceptable |
| shipping failing / receiver offline | `archive ship` exit 3 "destination unreachable"; doctor `shipping` WARN "does not exist or is not mounted" | wake the receiving machine, mount the share (Finder Cmd-K or `osascript -e 'mount volume "smb://<receiver>.local/apab-archive"'`, **macOS, untested**), `archive ship` again; exit 1 = a file failed (named) | prune with `--force-unshipped` |
| the daily job stuck in its ship step | an `apab daily` process hours old at 0% CPU; nothing new on the share; `archive status`: files unshipped; the next day's job does not start. On macOS, the first time a job started by launchd touches a network volume, the system asks on screen "python would like to access files on a network volume" and the job waits for the answer (a terminal has its own permission, so the doctor's `shipping` check passes all the same) | **(macOS)** click "Allow" on the machine's screen (the job then goes on by itself); the permission is listed under System Settings > Privacy & Security > Files and Folders > Python > Network Volumes. After installing the daily LaunchAgent, or after a Python upgrade, run the job once while someone is at the screen: `launchctl kickstart gui/$(id -u)/com.apab.daily` | delete `ship.lock` / `daily.lock`; unmount the share while the question is on screen |
| clock offset large | doctor `clock` WARN > 500 ms, FAIL > 5 s; log "the local clock is ... off the exchange clock" | set the system time automatically (macOS: System Settings > General > Date & Time, **untested**; Linux: an NTP client); then doctor again | - |
| catalog sync failing | doctor `catalog_sync` WARN (> 36 h); today's `daily/<date>.json` shows `sync` failed | `daily --only sync` by hand; read its error; Gamma unreachable is a network problem | edit `apab.db` |
| the exchange refuses new connections (HTTP 429) | `observe status`: "exchange: the exchange refuses new connections (HTTP 429) since HH:MM UTC; N of M connections up; next try HH:MM UTC" (exit 0: not a fault), per worker "REFUSED by the exchange" on the `workers:` line; `feed.stats.refusal.state` `refused` (then `recovering`); events `ws_refused`, `ws_refusal_try`, `ws_refused_again`, `ws_refusal_resumed`, `ws_refusal_over`; a `feed_down` gap for the connections not up; doctor `connections` WARN/FAIL when too many are planned | nothing: it recovers by itself (one try for all processes after 1, 2, 4, 8 then every 15 minutes; once accepted it opens at half the pace, back to full after 10 minutes per doubling). The connections that are up keep working. Lasting over an hour: the planned connections are above what this address may hold (the doctor's `connections` line); at the next planned restart raise `polymarket.ws_max_assets_per_connection` (more tokens per connection) or lower `observe.max_markets` | restart the observer or the supervisor (a restart opens everything again); delete `observe/ws_refusal.json`; change `ws_*` settings or `max_markets` mid-run |
| exchange outage (all sockets down) | `feed.stats.connected` 0; gap `feed_down` open; dashboard "Outage open: feed_down" | nothing: the feed reconnects and the gap records the outage; check `curl -sS https://clob.polymarket.com/time` | restart in a loop |
| controller level `hold` | `controller.level = hold`, `controller.hold` = `sleep` / `feed_down` / `startup` / `lag`, then `grace:<kind>` for 300 s; `obs_controller` level rows with `components.hold` | nothing: after a pause the catch-up lag is not load, so nothing is shed. A shed after a sleep needs its own overload AFTER the grace time | change `observe.controller.*` |
| the machine slept or rebooted | gap `sleep` in `gaps.counts`; `supervisor.started_ms` recent; a session ended with reason "crash (no clean stop ...)" in `apab study report` | after a reboot launchd starts the supervisor at login (the machine must log in by itself: auto-login, **macOS, untested**); check `observe status`; find why it slept (on battery? `pmset -g batt`, **macOS, untested**) | - |
| schema-version message after an update | doctor `observe_db` WARN "written by newer code"; this code never refuses a file: observe.db is migrated forward by adding tables and columns | you are on an older checkout than the one that last wrote the file: update the checkout again, doctor, start | delete observe.db, run old code on purpose |
| dashboard unreachable | browser cannot open http://127.0.0.1:8765/; doctor `dashboard_port` | start it in a terminal: `observe dashboard`; port taken by something else: `observe dashboard --port 8766`. It does not affect the observer | - |
| one worker down or restarting (`observe.workers` >= 2) | `observe status`: `workers:` line shows `w<i> restarting` / `down`, `last_exit` (reason `crash` / `hang`, exit code); `gaps.open.worker_down` with `workers: [i]`; doctor `worker_procs` WARN; events `child_crashed` / `child_killed` / `child_hung` in `logs/observe-*.jsonl` (the coordinator's) | nothing for one restart: the coordinator restarts it after 2 s (doubling to 5 min), closes what it left at its last sign of life and the `worker_down` gap records the time (from its last coverage checkpoint, up to 60 s before the death, to its successor's start). Its own error: `grep -h '"level": "ERROR"' logs/observe-w<i>-$(date -u +%Y%m%d).jsonl \| tail` (events `worker_failed`, `job_crashed`) | kill the coordinator to "reset" a worker; delete `worker-<i>.lock` |
| a worker restarting in a loop | `workers[i].restarts` climbing (doctor `worker_procs` WARN at 3), the same `last_exit` each time | `observe stop`; read the worker's last error (`grep -h '"event": "worker_failed"' logs/observe-w<i>-*.jsonl \| tail -3`, then its `ERROR` lines); `observe start` once; if it loops again, leave it stopped and fix the cause | change `observe.workers` mid-run without a stop |
| `NO WORKER AT WORK` | `observe status` exit 1 with that word; the coordinator alive, no worker running and the start-up over | `observe restart` once; if it comes back, `observe stop` and read the workers' last errors | - |
| a start-up that takes minutes (workers or one process) | after a start `gaps.open.startup` stays open, `controller.level = hold` (`hold: startup`). Normal: under a minute; each process's own `startup` gap closes when 99% of its tokens have a book or are known to have none (tokens without an order book are asked over REST once the feed is quiet: event `startup_bookless` with their count). Long: event `startup_timed_out` (300 s reached; the count and a few token ids) or `startup_probe_failed` in that process's log (`logs/observe-w<i>-*.jsonl` for a worker) | nothing: it ends by itself at 300 s at the latest (the gap then says how far it got) | restart because of it (a restart starts it again) |
| database lock waits (workers) | `storage.db_lock_waits.lock_waits_over_100ms` growing in a worker's or the coordinator's status (`observe status --json`; each worker's in `observe/workers/worker-<i>.json`); event `db_lock_wait` | a few are harmless (writes run off the event loop and wait up to 60 s); many per hour: compare the counts and `lock_wait_ms_max` over days | copy, VACUUM or open observe.db for writing |
| memory per process / in total (workers) | doctor `memory` (projected vs available) and `observer` (total, and the memory restart limit when set); `observe status`: `workers: K, memory N MB in total; w0 ... MB`; `apab study report`: one line per worker with its peak MB | compare with yesterday; one worker growing day over day: keep its figures; total above about half the machine's memory: `observe restart` at a quiet moment. On macOS the resident size understates compressed memory: `footprint <pid>` (**macOS**) (pids: `observe status --json`, `workers[].pid`) | - |
| a worker restarted for memory (only when `observe.worker_rss_restart_mb` / `observe.rss_restart_mb` is set; 0 = off, the default) | a `worker_down` gap with `why: memory`; `workers[i].last_exit.reason = memory`; status / `supervisor.json` `memory_guard` (limit, last such restart); for the one process or the coordinator: `supervisor.last_reason = memory`. At most one every `observe.worker_rss_restart_min_s` (3600 s) | nothing: it is a clean restart (windows and coverage closed `worker_restart`). More than one a day: the limit is too low for the universe, or memory grows | change the limits mid-run |
| the core's sockets cannot go on (only with `observe.core_sockets = "rust"` / `"auto"`) | a worker (or the one process) exits with code 70 and is restarted: `last_exit` code 70, the log line `core sockets: cannot open a connection: ... - the process exits (code 70)`; or, for ONE connection, the WARN/ERROR line `core sockets: the actor of connection N panicked: ...` (that connection reconnects, the rest keeps working) | nothing for one: it is restarted (code 70) or reconnected (a panic). More than one a day, or a restart loop: set `observe.core_sockets = "python"` and restart (section 5); the lines are in `grep -h "core sockets" logs/observe-*$(date -u +%Y%m%d).jsonl \| tail` | delete lock files; downgrade the core |
| a worker replaced after a hang | event `child_hung` then `child_started` for the same worker; `last_exit.reason = hang`; a `worker_down` gap of about `hang_timeout_s` (120 s) | nothing for one; several a day: look at that worker's last `loop_stall` and `ERROR` lines | - |
| a sleep with workers | ONE sleep: a `sleep` gap of the coordinator plus one copy per worker (K + 1 rows; `gaps.counts.sleep` counts all of them, `apab study report` counts the sleep once); nobody is restarted for it (the hang limit runs from the wake); a few seconds of `feed_down` / `lag` after the wake while sockets reconnect | nothing; find why it slept (above) | count the K + 1 rows as K + 1 sleeps |
| a worker lock held with no coordinator | doctor `worker_procs` FAIL "worker lock(s) ... held with no coordinator running" | wait `observe.stop_timeout_s` + 10 s (40 s) and run the doctor again: such a worker stops by itself when it sees its coordinator gone, and the next start waits for it and then ends it. Still held after a minute: `observe start` (the start ends it) | `kill -9`, delete the lock file |
| the archive with workers | each worker writes its own files `HH.w<i>.jsonl.zst`; `archive status` / `verify` show them together; a guard pause is one `archive_paused` gap of the coordinator plus one per worker (K + 1 rows); after a worker died its file shows as `unfinished` in `archive verify` and as `"sealed": true` once the coordinator's check (within a minute) indexed it; it ships and prunes like any file | nothing: an unfinished file of a dead worker is readable up to its last flush (a few seconds lost) and is reported by `verify`, not an error. Disk: as "disk nearly full" above | delete or move a `.w<i>` file or `index.w<i>.jsonl` |
| new relationships do not appear / the universe does not change (`observe.workers` >= 2) | `observe status`: "universe reload held by the daily job since HH:MM UTC, until at most HH:MM"; `universe.reloads.held` set; coordinator log event `reload_held` (then `reload_released` when it ends). Normal while `apab daily` runs: the coordinator keeps its universe until the job ends, then ONE reload takes all it changed (workers restart for a move at most once) | while a job runs (`pgrep -f "apab daily"`, or the doctor's `reload_hold` line is OK): nothing, it ends with the job. A job stopped with `kill -TERM` removes its hold at once and writes its record (exit code 3, the interrupted step `stopped`; [`daily.md`](daily.md), "Stopping the job"). Doctor `reload_hold` WARN "a void reload hold file is left" (the job was killed with -9 or crashed): nothing for the hold: it is void, the coordinator already reloaded (log `reload_released` with `"reason": "holder_gone"`: `grep -h '"event": "reload_released"' logs/observe-$(date -u +%Y%m%d).jsonl \| tail -1`) and `observe status` shows no held reload; the file stays until the next job overwrites it. Check that the day's daily record exists (`ls data/observe/daily/$(date -u +%F).json`); if not, run `apab daily` by hand (a second run the same day only does what is left) | never delete `observe/reload_hold.json` by hand (above all while a job runs: the workers would restart for a move in the middle of the job's changes); never change `observe.reload_hold_max_s` mid-run |
| judge on the first window: watcher not running (only with `discovery.judge_open` on) | doctor `judge_open` WARN "watcher not running" (the LaunchAgent not installed / not loaded, or `judge_open.lock` free); `observe status` "judge on open: ...; watcher NOT RUNNING" | `launchctl print gui/$(id -u)/com.apab.judge-open`, `tail -20 logs/judge-open.err.log`. Not installed: install it (section 5) | start a second watcher by hand in a terminal; delete `judge_open.lock` |
| judge on the first window: stale beat | doctor `judge_open` WARN "watcher's beat is stale" (no beat for the watchdog's limit + 60 s, about 18 min) | the watcher's own watchdog ends a hung loop and launchd starts it again: look again after 10 min; still stale: `launchctl print gui/$(id -u)/com.apab.judge-open`, `grep -h '"event": "start"' logs/judge-open-$(date -u +%Y%m%d).jsonl \| tail -3` | `kill -9` it or its tick; delete a lock file |
| judge on the first window: crash loop | doctor `judge_open` WARN "crash loop (sleeps until HH:MM UTC); last error: ..."; state `crash loop` | nothing to start: it sleeps 10, 20, 40, 60 min by itself (no model call meanwhile). The last error line names the cause | bootout / bootstrap it again and again; edit `judge_open.json` |
| judge on the first window: usage-limit back-off | `observe status` "judge on open: backing off (usage limit) until HH:MM UTC"; doctor `judge_open` OK "backing off ...: it resumes by itself" | nothing: it resumes by itself at that time | run `apab discover judge-open run` by hand to "catch up" |
| judge on the first window: login / backend refused | doctor `judge_open` WARN "the model backend refused: auth ..." or "backend ..." | log the Claude CLI in (or fix the backend setting); the judge waits by itself (60 min, then tries once) | - |
| judge on the first window: errors | doctor `judge_open` WARN "N of today's M judgements failed" | `grep -h '"event": "tick"' logs/judge-open-$(date -u +%Y%m%d).jsonl \| tail -5` names them | - |
| judge on the first window: paused | `observe status` "judge on open: paused (until X)"; doctor OK "paused" | nothing if the pause was meant (by hand or for low memory, below); `apab discover judge-open resume` once its reason is gone | resume a low-memory pause while memory is still short |
| judge on the first window: low memory | doctor `memory` FAIL, or memory pressure free under 20% (Activity Monitor / `memory_pressure` on macOS), while the judge is on | `apab --config ~/apab/config.toml discover judge-open pause`, note the time (UTC). It stops starting judgements at once (one in flight ends within about 20 s) | - |
| judge on the first window: large watcher | doctor `judge_open` WARN "watcher memory N MB, above 300 MB: consider tick mode" | read `rss_mb` / `rss_peak_mb` / `tick_peak_mb` from `observe status --json` (`judge_open`); if it stays high, switch to tick mode (section 5) | - |
| the nightly `verify` line is small | `apab daily`'s `verify` step judged few relationships while the judge on the first window is on | expected: the day judge took the fresh `open` requests; the night judges the sample and what was left (the report's `day_judge` line has the day's counts) | - |
| request verifier stalled | `apab discover verify --from-requests --dry-run --once` lists the same open requests day after day | it is a separate process run only when asked; check the Claude CLI works; it stops at its caps (`discovery.verify_max_per_day`) by design. Its table shows per trigger "answered / verified / waiting / allowed": `sample` is served first (its 60% share); hundreds of `near` waiting is normal | turn on `discovery.verify_requests_change_status` |

Logs with workers: the coordinator writes `logs/observe-YYYYMMDD.jsonl` (events `coordinator_started`,
`child_started`, `child_crashed`, `child_killed`, `child_hung`, `workers_move`, `assignment`,
`reload_held`, `reload_released`,
`orphan_worker`, `orphan_worker_killed`, `stop_timeout`, `archive_guard`); worker i writes
`logs/observe-w<i>-YYYYMMDD.jsonl` (`worker_started`, `worker_failed`, `coordinator_gone`,
`job_crashed`, `db_lock_wait`, the feed and evaluation lines). Grep one event in the right file:
`grep -h '"event": "child_crashed"' logs/observe-$(date -u +%Y%m%d).jsonl | tail -3`.

`observe doctor` FAIL lines that stop a start: `settings` (fix config.toml), `keys`
(unset the variable: `unset POLYMARKET_PRIVATE_KEY` and remove it from the LaunchAgent), `catalog`
(nothing to observe: `apab daily`), `observer` "hung" (the supervisor restarts it after
`hang_timeout_s`; else `observe restart`), `memory` (the run would not fit: fewer markets), `worker_procs`
(a worker of an earlier run still alive: see the row above).

## 5. Updating the code during the run

With worker processes (`observe.workers` >= 2) the commands are the same: `observe stop`,
`start`, `restart`, `status`, `doctor`, the LaunchAgent; the coordinator stops and starts its
workers itself. "Stopped" then means: `observe status` says `STOPPED` (`ended: stopped`); no
coordinator and no worker process (`ps -o pid,command -p <pid>` with `process.pid` and every
`workers[].pid` of `observe status --json` prints only its header line; a worker's command line
is `python ... multiprocessing.spawn ...`, not `apab observe`);
doctor `worker_procs` OK "every worker lock free" (every `observe/workers/worker-*.lock` free).
Tested on Linux with a K = 2 run on fakes and SIGTERM to the coordinator (what launchd's
`bootout` and the supervisor send): stopped within 2 s, both locks free, `archive verify` all `ok`.

```sh
cd ~/apab
apab --config ~/apab/config.toml observe stop       # clean stop: windows closed "stopped", session ended
apab --config ~/apab/config.toml observe status     # STOPPED, ended: stopped
git log -1 --format=%H > ~/apab/data/previous_commit   # to go back
git pull
pip install -e ".[dev]"                              # only if pyproject.toml changed
maturin develop --release -m rust/apab_core/Cargo.toml   # the compiled core (core_build.md): when
                                                     # rust/apab_core changed, or once; skip it to stay on Python
apab --config ~/apab/config.toml observe doctor     # must be exit 0
apab --config ~/apab/config.toml observe start
apab --config ~/apab/config.toml observe status     # HEALTHY within a minute
```

The compiled core (`observe.core`, default `"auto"`): the doctor's `core` check says which book
store will run and `observe status` prints a `core:` line. If its build fails, nothing else
changes: with `"auto"` the observer runs on the Python store (set `observe.core = "python"` to make
that explicit; [`core_build.md`](core_build.md), "Go back to the Python store").

The supervisor keeps running across the update and starts the new code at `start`. A schema
migration happens when the new code first opens observe.db: it only adds tables and columns (one
transaction) and records the new `schema_version`; nothing is rewritten. One exception, schema 15:
the first open also drops two indexes of `obs_coverage` and builds a small one, in one
transaction that takes about 10 s on 14 million intervals (measured on Linux; once, at the
`start`, before any worker runs): no row changes, the file does not shrink. Older code started on
such a file builds its index again at its start (**untested**). To go back:
`observe stop`, `git checkout $(cat ~/apab/data/previous_commit)`, doctor, `observe start` (older
code still opens the file: it ignores the new tables and columns and writes its own schema number;
this is from reading the code, **untested**). If the supervisor itself changed, also reload it:
`launchctl bootout gui/$(id -u) ~/Library/LaunchAgents/com.apab.observe.plist` then `bootstrap`
(**macOS**).

### The judge on the first window: install, switch mode, stop

It is off until `discovery.judge_open = true`. To install it **(macOS)**:

```sh
apab --config ~/apab/config.toml discover judge-open install-launchd --print   # look first
apab --config ~/apab/config.toml discover judge-open install-launchd           # watch mode (the default)
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.apab.judge-open.plist
apab --config ~/apab/config.toml discover judge-open status                    # and observe status / doctor
```

Switching to the fallback tick mode (one tick every `judge_open_interval_s`, 120 s) and back:
`launchctl bootout gui/$(id -u)/com.apab.judge-open`, then `install-launchd --mode tick` (or
`--mode watch`), then `launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.apab.judge-open.plist`.
In tick mode the doctor looks at the last tick (WARN "no tick for X min" past 3 x the interval + the
tick's limit), not at a watcher. Stop for good: `launchctl bootout gui/$(id -u)/com.apab.judge-open`
(the watcher ends cleanly, state `stopped`), or `discovery.judge_open = false` (it idles; read again
at its next poll).

## 6. Never during the run

| never | why |
|---|---|
| delete, edit, `VACUUM` or copy over `observe.db` (or its `-wal`), the archive files, `index.jsonl`, `receipts.jsonl` | they are the results; the hashes and receipts prove the archive; a copy of a live WAL database can be inconsistent |
| change `observe.panel_seed`, `observe.panel_rates`, `observe.verify_seed` | the panel and the sample are probability samples: changing them mid-run breaks the inclusion probabilities the estimates rest on (a lowered panel rate is refused anyway) |
| change a sample rate except with `apab observe sample-rate set`, and then only between tests | the command keeps the append-only history the estimates need; an edit by hand loses it |
| set `discovery.verify_requests_change_status = true` | verdicts would change which relationships count during the run |
| change a `discovery.judge_open_*` budget or setting, or `verify_max_per_night`, mid-run | the budgets split one model usage limit between the day judge and the nightly judge; changing them mid-run changes what each judged and makes the days of the run incomparable |
| run `apab discover judge-open run` by hand (with or without `--max-judgements`) while the watcher or the tick LaunchAgent is installed | the watcher (or the tick's LaunchAgent) does it inside its budgets and back-off; a hand tick after a usage limit or a back-off is the retry storm the back-off prevents |
| `apab discover judge-open resume` a low-memory pause while memory is still short | the pause protects the observer's memory |
| delete `judge_open.lock`, `judging.lock`, `judging-night.lock` or edit `observe/judge_open.json` | the locks keep one watcher and one judgement at a time (the night's included); the state file carries the back-off and the attempts |
| change relationship statuses by hand (`apab rel approve/reject/...`) | the study counts by status; a hand change is an unrecorded intervention |
| run two observers (two terminals, or a terminal plus the LaunchAgent) | one data directory has one observer (`monitor.lock` refuses a second); two data directories double the load and the network |
| set `POLYMARKET_PRIVATE_KEY` or another key variable | an observation machine observes only; no key belongs on it |
| `kill -9` the observer, delete `monitor.lock` / `supervisor.lock` | a kill leaves the session without a clean end (it is closed at the next start, but the end is an estimate); a deleted lock lets a second process in |

## 7. Results

Read-only; safe while the observer runs:

```sh
apab --config ~/apab/config.toml study report              # coverage, sessions, windows, landscape
apab --config ~/apab/config.toml study verification        # verifier answers and ground truth
apab --config ~/apab/config.toml study judge               # verdicts x windows: judge on open? (study_judge.md)
apab --config ~/apab/config.toml study estimates           # the statistical estimates (observe_estimators.md)
apab --config ~/apab/config.toml study export ~/apab/export   # one CSV per table + README.txt
apab --config ~/apab/config.toml observe sample-rate list  # the verification sample's rates
apab --config ~/apab/config.toml panel show                # the core panel ("tracked now" is 0 while stopped)
```

`study report` counts only relationships verified or active now; its first lines say what it left
out. A session that ended with "crash (no clean stop; ended at its last sign of life by the next
start)" was killed (SIGKILL, power loss): its end is its last record.
