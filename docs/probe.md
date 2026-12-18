# Capacity probe

How to run `python -m apab.observe.probe` and read what it writes. For anyone sizing a machine for
an observation run before starting one.

The probe measures, on the machine it runs on, how much of the live Polymarket market feed one Python process
(and K processes together) can follow without falling behind, sustained over hours. It uses the
production feed code (`MarketFeed`, `OrderBookStore`), so its cost is the observer's cost. Public
market data only: no key is read, nothing is signed, no order is placed. No raw feed is stored.

## Running it

From the repository root, with the catalog synced recently (`apab catalog sync`; the probe warns loudly if
the newest market update is older than 48 h):

```
# macOS (Apple silicon): keep it awake and plugged in
caffeinate -dimsu python -m apab.observe.probe --plan smoke     # ~5 min: does it work?
caffeinate -dimsu python -m apab.observe.probe --plan ramp      # 1-4 h: ramp, workers, side experiments
caffeinate -dimsu python -m apab.observe.probe --plan hold --hold-hours 24

# Linux PC (or WSL2)
python -m apab.observe.probe --plan smoke
python -m apab.observe.probe --plan hold
```

Without an installed package use `PYTHONPATH=src python -m apab.observe.probe ...`. Output goes to
`data/probe/<UTC time>-<hostname>/` (`--out DIR` to change). The expected duration is printed at the
start and one progress line every minute. Ctrl-C or SIGTERM stops it cleanly: every file is still
written and `REPORT.md` says PARTIAL. No sudo is needed; the open-file limit is raised as far as
the system allows (macOS defaults to 256).

Useful knobs (they override the plan): `--db PATH`, `--seed N` (default fixed, so runs are
comparable), `--shares 2,5,10,...` (percent of the universe), `--stage-minutes 8`,
`--max-workers K` (default: performance cores, else physical cores), `--hold-hours 6`,
`--max-tokens N` (cap the universe), `--per-socket 200`, `--no-workers`, `--no-experiments`,
`--lag-p95-ms 2000`, `--loop-p95-ms 500`.

## What it does

1. **Preflight**: machine facts (CPU model, performance/efficiency cores via `sysctl` on macOS,
   memory, power source via `pmset -g batt`), package versions, clock offset against the exchange
   (CLOB `GET /time`, 24 samples, whole-second answers narrowed by intersecting their bounds), catalog
   age. Tokens: active open markets with an order book; tier = the EVENT's liquidity (`<1k`,
   `1k-10k`, `>=10k` USD).
2. **Ramp** (one worker process): random markets (both tokens), stratified by tier, at 2, 5, 10, 20,
   35, 50, 70, 100% of the universe, 8 min each after a 30 s warm-up. Samples are nested: tokens are
   added live to open sockets (`set_assets`), 10 sockets at a time. A stage that fails ends the ramp.
3. **Workers** (only if one process saturated): K = 2..max processes, tokens split by event (an event
   never spans two processes), starting at about K times what one process sustained.
4. **Side experiments** at low load: mirror check, one token per market, re-add cost,
   `custom_feature_enabled`, parsing cost and zstd, offline solver timing.
5. **Hold** (`--plan hold`): the largest configuration that kept up, minus one share step, for
   `--hold-hours`. Thermal state (`pmset -g therm`; Linux CPU MHz) is sampled every minute.

## The verdict of a stage

Measured every 10 s per process. **Lag** = the local time at which our process got to a frame
(corrected by the clock offset) minus the exchange `timestamp` in that `price_change` frame; it
includes network delay and any backlog in front of our process. A stage is:

- **saturated** if, in any process, lag p95 is above 2,000 ms in two consecutive intervals and
  rising, or the event-loop delay p95 (overshoot of a 100 ms sleep) is above 500 ms, or CPU is above
  95% of a core with lag p50 above 1,000 ms;
- **network_limited** if the lag rule fires while CPU stayed below 60% of a core: the process was
  not the bottleneck (more processes will not help);
- **kept_up** otherwise. `outage` (more than half the sockets down for longer than the limit; shorter
  outages are waited out and recorded), `worker_crashed`, `too_short` are failures, not saturation.

## Output files (all small, under 5 MB together)

- `REPORT.md` - one-page summary: largest share of the market one process sustained, with K
  processes, over the hold (and the change of CPU cost per frame from the first to the last hour:
  a rise means heat throttling), Mbit/s at each, the side experiments, warnings.
- `stages.json` - one row per stage: `phase`, `workers`, `share` (% of the universe),
  `market_share_pct` (% of all catalog tokens), `tokens`, `verdict`, `reason`, mean `frames_s`,
  `entries_s` (price_change entries + books), `mbit_s`, `tier_mbit_s` (by tier), `custom_mbit_s`, lag
  `p50/p95/p99/max/min` over the whole stage, `lag_floor_ms_median` (the median of each interval's
  minimum lag: it should be a few tens of ms; far off means the clock offset is wrong), `loop_p95_ms`,
  `cpu_pct_total` (sum of processes, % of one core), `cpu_pct_max_worker`, `cpu_ms_per_1k_frames`,
  `rss_mb_total`, `usable_pct` (books with a usable snapshot), `reconnects`, `close_reasons`.
- `samples.jsonl` - every interval of every process (`worker` 0..K-1) and their total
  (`worker: "total"`), plus `kind: "therm"` rows. `judged: false` rows were in the warm-up. Long holds
  are thinned (every n-th row) to stay under 3 MB.
- `token_load.json` - messages/s and bytes/s per token while subscribed: per-tier percentiles,
  share of bytes in the heaviest 1% / 10% of tokens, the 2,000 heaviest tokens.
- `experiments.json` - `mirror` (share of time and of updates the YES book equals the mirrored NO
  book, top of book and all levels), `one_side` (per-market frames/entries/bytes with both tokens vs
  one), `readd` (ms and bytes until a fresh book after unsubscribe + subscribe, per tier), `custom`
  (share of bytes/frames of `new_market` etc.; then the flag on one socket only), `parsing` (ms per
  1,000 frames for `json.loads`, `parse_frame`, the full book update, `orjson` if installed; zstd 3
  and 9 ratio and MB/s), `solver` (ms per evaluation, p50/p95, for 2-market implication and
  exclusion, a ladder of 5, partitions of 3, 9 and 37, without and with an opportunity).
- `machine.json` - machine facts, open-file limit, clock offset, catalog, plan, warnings, crashes,
  outages.

## Caveats

- Bytes are characters of the decoded frames (the feed is ASCII JSON). A frame's bytes are split
  evenly over the tokens it touched. PONGs are counted as `pongs_s`, not in frames/s.
- Market activity varies by hour and day; compare stages of one run, and runs at similar times.
- Tokens of markets that closed after the catalog sync never get a book; a low `usable_pct` is
  warned about. Sync the catalog shortly before a run.
- Native Windows is not supported (the observer uses POSIX file locks): on a Windows PC run it inside WSL2.
