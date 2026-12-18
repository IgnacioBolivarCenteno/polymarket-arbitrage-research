"""``observe.db``: the observation study's own SQLite file (never ``apab.db``).

Writes are buffered in memory and written by :meth:`ObservationStore.flush` in one transaction
(the runtime calls it about once a second, on the event loop or from a worker thread: the
buffer is swapped out under a lock, so writers are never blocked by the disk). A failed flush is
logged and its rows are kept for the next one; it never raises. The tables with an ``id``
column get their ids in memory at insert time (one runtime per data directory, monitor.lock),
so a row can be referenced - and updated - before it is written; updates of the same row
coalesce until the next flush.

Size guard: the bytes in use (pages not on the free list, + the WAL) are measured after each
flush. In normal operation the detail roll-off (:mod:`apab.observe.detail`) keeps them under
``max_db_bytes``; past it the least valuable detail is dropped first, in tiers
(:data:`DROP_TIERS`: telemetry, ladders and marks at the limit; window samples 3 % above it), each
tier for as long as it lasts covered by a ``detail_dropped`` gap row saying what is not written
from when (never a silent drop), and an ERROR line every hour. Below 97 % of the limit a tier
ends (its gap is closed). Windows, positions, gaps, coverage, the universe and the landscape are
never dropped. Rows of the sample tables are also dropped (counted) while more than
``max_pending_rows`` rows wait for a flush (a disk that keeps failing must not exhaust memory).

All times are epoch ms; dict / list values are stored as JSON text.
"""

from __future__ import annotations

import json
import logging
import math
import os
import sqlite3
import threading
import time
from collections.abc import Iterable, Mapping
from contextlib import suppress
from pathlib import Path
from typing import Any

from apab.storage.db import DEFAULT_BUSY_TIMEOUT_MS

log = logging.getLogger(__name__)

SCHEMA_VERSION = 15  # 15: obs_coverage_rel dropped, obs_detail_days.summary_ms; 14: closed coverage intervals roll off
# 13: the detail roll-off's ledger (DETAIL_SCHEMA: obs_detail_days, apab.observe.detail)
# 11: worker processes (WORKER_SCHEMA, WORKER_COLUMNS: obs_assignment, `worker` columns);
# 12: obs_worker_stats (WORKER_STATS_SCHEMA: each worker's counters per session)
# 10: obs_eval_timing.skips (EVAL_TIMING_ADDED_COLUMNS)
# 9: recording gaps before the run (R1_SCHEMA, R1_ADDED_COLUMNS)
# 8: obs_eval_timing (apab.observe.eval_timing); 2: obs_vpositions.legs, obs_landscape.n_gap_yes / n_gap_no (ADDED_COLUMNS)
# 3: panel and coverage (PANEL_SCHEMA, PANEL_ADDED_COLUMNS)
# 4: recording (gaps, windows): RECORDING_COLUMNS, obs_landscape_daily, index obs_landscape_hour
# 5: verification requests and ground truth (VERIFY_SCHEMA, VERIFY_ADDED_COLUMNS)
# 6: load controller and sweep: obs_controller, obs_sweep (CONTROLLER_SCHEMA)
# 7: statistics fixes before the run (STATS_SCHEMA, STATS_ADDED_COLUMNS): panel rate history, the
#    verification sample's per-group rates, obs_universe.rel_status, window left-censoring, truth ambiguity

SCHEMA = """
CREATE TABLE IF NOT EXISTS obs_meta (key TEXT PRIMARY KEY, value TEXT);

CREATE TABLE IF NOT EXISTS obs_sessions (
    id INTEGER PRIMARY KEY,
    started_ms INTEGER NOT NULL,
    ended_ms INTEGER,
    end_reason TEXT,
    apab_version TEXT,
    settings TEXT,          -- JSON: observe + strategy + polymarket sections
    universe TEXT,          -- JSON: counts of the latest universe load
    counters TEXT           -- JSON: dropped / skipped / capped ...
);

CREATE TABLE IF NOT EXISTS obs_universe (
    session_id INTEGER NOT NULL,
    relationship_id TEXT NOT NULL,
    kind TEXT,
    stratum TEXT,
    k INTEGER,
    event_id TEXT,
    event_liquidity REAL,
    event_volume REAL,
    loaded_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS obs_universe_session ON obs_universe (session_id, loaded_ms);

CREATE TABLE IF NOT EXISTS obs_windows (
    id INTEGER PRIMARY KEY,
    session_id INTEGER,
    relationship_id TEXT NOT NULL,
    kind TEXT,
    stratum TEXT,
    k INTEGER,
    opened_ms INTEGER NOT NULL,
    last_seen_ms INTEGER NOT NULL,
    closed_ms INTEGER,
    close_reason TEXT,
    observations INTEGER NOT NULL DEFAULT 1,
    basket_sig TEXT,
    basket_changes INTEGER NOT NULL DEFAULT 0,
    settlement TEXT,
    deadline_ms INTEGER,
    open_cost REAL,
    open_payout REAL,
    open_profit REAL,
    open_roi REAL,
    open_edge REAL,
    open_profit_at_limits REAL,
    open_book_age_ms REAL,
    peak_profit REAL,
    peak_roi REAL,
    peak_ms INTEGER,
    gate_failures TEXT,     -- JSON list of gate codes
    strategy_ok INTEGER,
    strategy_reason TEXT,
    fee_checked INTEGER,
    fee_info_age_s REAL,
    vp_id INTEGER,
    traits TEXT             -- JSON
);
CREATE INDEX IF NOT EXISTS obs_windows_rel ON obs_windows (relationship_id, opened_ms);
CREATE INDEX IF NOT EXISTS obs_windows_opened ON obs_windows (opened_ms);

CREATE TABLE IF NOT EXISTS obs_samples (
    window_id INTEGER NOT NULL,
    ts_ms INTEGER NOT NULL,
    cost REAL,
    payout REAL,
    profit REAL,
    roi REAL,
    book_age_ms REAL
);
CREATE INDEX IF NOT EXISTS obs_samples_window ON obs_samples (window_id, ts_ms);

CREATE TABLE IF NOT EXISTS obs_ladders (
    window_id INTEGER NOT NULL,
    ts_ms INTEGER NOT NULL,
    ladder TEXT NOT NULL    -- JSON [{budget, cost, payout, profit, roi, legs}, ...]
);
CREATE INDEX IF NOT EXISTS obs_ladders_window ON obs_ladders (window_id, ts_ms);

CREATE TABLE IF NOT EXISTS obs_vpositions (
    id INTEGER PRIMARY KEY,
    session_id INTEGER,
    relationship_id TEXT NOT NULL,
    basket_sig TEXT,
    opened_ms INTEGER NOT NULL,
    window_id INTEGER,
    holdings TEXT,          -- JSON {token_id: shares}
    entry_cost REAL,
    entry_cost_at_limits REAL,
    guaranteed_payout REAL,
    deadline_ms INTEGER,
    max_exit_value REAL,
    max_exit_ms INTEGER,
    ms_to_breakeven INTEGER,
    ms_to_25 INTEGER,
    ms_to_50 INTEGER,
    ms_to_75 INTEGER,
    ms_to_90 INTEGER,
    ms_to_full INTEGER,
    closed_ms INTEGER,
    close_reason TEXT,
    final_payout REAL,
    resolved_ms INTEGER,
    legs TEXT               -- JSON {token_id: {cid, outcome, fee_rate, fee_exponent, taker_only, end_ms}}
);
CREATE INDEX IF NOT EXISTS obs_vpositions_rel ON obs_vpositions (relationship_id, basket_sig);

CREATE TABLE IF NOT EXISTS obs_vp_marks (
    vp_id INTEGER NOT NULL,
    ts_ms INTEGER NOT NULL,
    exit_value REAL,
    sellable_fraction REAL
);
CREATE INDEX IF NOT EXISTS obs_vp_marks_vp ON obs_vp_marks (vp_id, ts_ms);

CREATE TABLE IF NOT EXISTS obs_landscape (
    id INTEGER PRIMARY KEY,
    relationship_id TEXT NOT NULL,
    hour_ms INTEGER NOT NULL,
    evaluations INTEGER,
    book_updates INTEGER,
    opportunity_ms INTEGER,
    best_profit REAL,
    min_gap_yes REAL,
    med_gap_yes REAL,
    min_gap_no REAL,
    med_gap_no REAL,
    n_gap_yes INTEGER,      -- how many gap values the hour had (min / median are over them)
    n_gap_no INTEGER
);
CREATE INDEX IF NOT EXISTS obs_landscape_rel ON obs_landscape (relationship_id, hour_ms);
CREATE INDEX IF NOT EXISTS obs_landscape_hour ON obs_landscape (hour_ms);

-- the silent hours of each relationship and UTC day (apab.observe.landscape)
CREATE TABLE IF NOT EXISTS obs_landscape_daily (
    id INTEGER PRIMARY KEY,
    relationship_id TEXT NOT NULL,
    day_ms INTEGER NOT NULL,
    hours INTEGER,          -- silent hours folded into this row
    usable_ms INTEGER,
    gap_ms INTEGER,
    nocover_ms INTEGER,
    gap_min REAL,
    gap_mean REAL,          -- time-weighted over gap_ms
    gap_last REAL,
    sessions INTEGER
);
CREATE INDEX IF NOT EXISTS obs_landscape_daily_rel ON obs_landscape_daily (relationship_id, day_ms);
CREATE INDEX IF NOT EXISTS obs_landscape_daily_day ON obs_landscape_daily (day_ms);

CREATE TABLE IF NOT EXISTS obs_gaps (
    id INTEGER PRIMARY KEY,
    session_id INTEGER,
    kind TEXT NOT NULL,     -- feed_down | stale | lag | sleep | overload | startup | ...
    start_ms INTEGER NOT NULL,
    end_ms INTEGER,
    detail TEXT             -- JSON
);

CREATE TABLE IF NOT EXISTS market_info (
    condition_id TEXT PRIMARY KEY,
    fetched_ms INTEGER NOT NULL,
    payload TEXT,           -- JSON of the parsed CLOB record; NULL = the CLOB has none
    error TEXT
);
"""

# Columns added after their table first shipped: an older observe.db gets them when opened.
ADDED_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("obs_vpositions", "legs", "TEXT"),
    ("obs_landscape", "n_gap_yes", "INTEGER"),
    ("obs_landscape", "n_gap_no", "INTEGER"),
)

# -- panel and coverage (apab.observe.panel / apab.observe.coverage) --
# obs_universe became a change log: a row per relationship whose row changed (valid_from_ms =
# loaded_ms), closed by valid_to_ms when it changes again or leaves; rows of older sessions (no
# valid_from_ms) are full snapshots per changed load. Never rewritten.
PANEL_SCHEMA = """
CREATE INDEX IF NOT EXISTS obs_universe_rel ON obs_universe (relationship_id, loaded_ms);

CREATE TABLE IF NOT EXISTS obs_panel (
    relationship_id TEXT PRIMARY KEY,
    stratum TEXT NOT NULL,  -- shape|provenance|tier, fixed when the relationship was first seen
    u REAL NOT NULL,        -- the hash in [0, 1) of panel_seed:panel_key
    panel_key TEXT,         -- event:<id> (partitions) | <kind>:<sorted members>; ids sharing it share a draw
    first_ms INTEGER,
    session_id INTEGER
);

CREATE TABLE IF NOT EXISTS obs_panel_rates (
    stratum TEXT PRIMARY KEY,
    pi REAL NOT NULL,       -- inclusion probability in force (only ever raised, unless forced)
    set_ms INTEGER,
    session_id INTEGER
);

CREATE TABLE IF NOT EXISTS obs_coverage (
    id INTEGER PRIMARY KEY,
    session_id INTEGER,
    relationship_id TEXT NOT NULL,
    start_ms INTEGER NOT NULL,  -- every member book usable from here
    end_ms INTEGER,             -- ... to here (NULL: open)
    last_alive_ms INTEGER,      -- checkpoint of an open interval (a crashed session's ends here)
    blip_ms INTEGER NOT NULL DEFAULT 0,  -- interruptions shorter than observe.coverage_blip_s inside it
    end_reason TEXT             -- feed_down | lag | stale | shed | unloaded | resolved | session_end | crash
);
-- (schema 15, measured) no index on (relationship_id, start_ms): every interval a worker opened
-- cost a page of it in the log and again at the checkpoint, and every interval deleted too; and the
-- index on the end holds the OPEN intervals only (what the running processes ask for: "end_ms IS
-- NULL"): a closed interval has no index entry at all, so the roll-off's delete, in rowid order,
-- rewrites the table's pages once and nothing else. What read through the two reads the table (the
-- dashboard's relationship page, the roll-off's "oldest closed day") or never needed them.
CREATE INDEX IF NOT EXISTS obs_coverage_open ON obs_coverage (end_ms) WHERE end_ms IS NULL;

CREATE TABLE IF NOT EXISTS obs_rel_daily (
    day_ms INTEGER NOT NULL,    -- UTC day
    relationship_id TEXT NOT NULL,
    session_id INTEGER,
    ts_ms INTEGER NOT NULL,
    k INTEGER,
    markets TEXT,               -- JSON [{condition_id, volume, volume_24h, liquidity, event_liquidity, event_volume,
                                --        bid, ask, spread, end_ms, yes_book, no_book}] (books: schema 9)
    event_liquidity_min REAL,
    event_volume_min REAL,
    spread_max REAL,
    days_to_resolution REAL,
    tags TEXT,                  -- JSON: tags of the member events
    gap REAL,                   -- the observer's latest top-of-book gap, when it has one
    gap_age_ms INTEGER,
    PRIMARY KEY (day_ms, relationship_id)
);
"""
PANEL_ADDED_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("obs_panel", "panel_key", "TEXT"),
    ("obs_universe", "panel_key", "TEXT"),
    ("obs_universe", "panel", "INTEGER"),
    ("obs_universe", "pi", "REAL"),
    ("obs_universe", "panel_stratum", "TEXT"),
    ("obs_universe", "provenance", "TEXT"),
    ("obs_universe", "rel_created_ms", "INTEGER"),
    ("obs_universe", "markets_created_first_ms", "INTEGER"),
    ("obs_universe", "markets_created_last_ms", "INTEGER"),
    ("obs_universe", "tracked", "INTEGER"),
    ("obs_universe", "valid_from_ms", "INTEGER"),
    ("obs_universe", "valid_to_ms", "INTEGER"),
)
# obs_universe columns compared to tell a changed row (not the catalog's live liquidity / volume)
UNIVERSE_VOLATILE = frozenset({"event_liquidity", "event_volume", "loaded_ms", "valid_from_ms", "valid_to_ms",
                               "session_id"})
# -- recording (gaps, windows): columns of obs_windows / obs_landscape (apab.observe.recorder, landscape)
RECORDING_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("obs_windows", "open_gap", "REAL"),          # top-of-book gap at the opening evaluation
    ("obs_windows", "p_100ms", "REAL"),           # probe profit re-evaluated at opened + 100 ms (NULL: closed)
    ("obs_windows", "p_1s", "REAL"),
    ("obs_windows", "p_10s", "REAL"),
    ("obs_windows", "gone_by_ms", "INTEGER"),     # first delay (100 / 1000 / 10000) by which it had closed "gone"
    ("obs_windows", "delays", "TEXT"),            # JSON {delay: [ms after opening of the evaluation, state]}
    ("obs_windows", "near_ms", "TEXT"),           # JSON {threshold: ms continuously below it before opening}
    ("obs_windows", "tw_profit", "REAL"),         # time-weighted probe profit over the observed time
    ("obs_windows", "profit_usd_s", "REAL"),      # its integral, USDC-seconds
    ("obs_windows", "observed_ms", "INTEGER"),    # the time tw_profit is weighted over
    ("obs_windows", "open_legs_meta", "TEXT"),    # JSON, columnar per bought leg: book ages, lag, state
    ("obs_windows", "opened_under_lag", "INTEGER"),
    ("obs_windows", "opened_after_reconnect", "INTEGER"),
    ("obs_windows", "close_cause", "TEXT"),       # JSON at a "gone" close: which legs' asks rose / lost size
    ("obs_windows", "interruptions", "INTEGER"),  # suspensions it resumed from
    ("obs_windows", "suspended_ms", "INTEGER"),
    ("obs_landscape", "usable_ms", "INTEGER"),
    ("obs_landscape", "gap_ms", "INTEGER"),
    ("obs_landscape", "nocover_ms", "INTEGER"),
    ("obs_landscape", "gap_min", "REAL"),
    ("obs_landscape", "gap_size_at_min", "REAL"),
    ("obs_landscape", "gap_mean", "REAL"),
    ("obs_landscape", "gap_last", "REAL"),
    ("obs_landscape", "below", "TEXT"),           # JSON {threshold: [ms below, episodes]}
    ("obs_landscape", "sessions", "INTEGER"),
)

# -- verification requests and ground truth (apab.observe.verify_requests, apab.observe.truth) --
VERIFY_SCHEMA = """
-- requests for a stronger model's verdict, answered by another process into apab.db verification_results
CREATE TABLE IF NOT EXISTS obs_verify_requests (
    req_id INTEGER PRIMARY KEY,
    rid TEXT NOT NULL,
    panel_key TEXT,
    trigger TEXT NOT NULL,      -- sample | near | open
    requested_ms INTEGER NOT NULL,
    window_id INTEGER,          -- open: the window (NULL for sample / near)
    gap_at_request REAL,        -- top-of-book gap then (per 1 USDC; negative = profitable)
    size_at_request REAL,       -- shares available for that gap's basket
    stratum TEXT,               -- panel stratum (else the universe stratum)
    pi REAL,                    -- panel inclusion probability (NULL: not a panel member)
    u REAL,                     -- sample: the draw hash of panel_key in [0, 1)
    def_hash TEXT NOT NULL,     -- the relationship's definition (kind, members, constraints)
    provenance TEXT,
    session_id INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS obs_verify_requests_key ON obs_verify_requests (rid, trigger, def_hash);

-- what the resolutions of its markets say about each relationship ever observed (one row each)
CREATE TABLE IF NOT EXISTS obs_rel_truth (
    rid TEXT PRIMARY KEY,
    panel_key TEXT,
    def_hash TEXT,
    members TEXT,               -- JSON {alias: condition id}
    constraints TEXT,           -- JSON [constraint lines]
    state TEXT NOT NULL,        -- consistent_so_far | held | violated | ambiguous
    resolved_members INTEGER NOT NULL DEFAULT 0,
    total_members INTEGER,
    outcomes TEXT,              -- JSON {condition id: {alias, yes, no, learned_ms, closed_ms}}
    violation TEXT,             -- JSON {members, outcomes, constraints} when violated
    first_violation_ms INTEGER,
    learned_ms INTEGER,         -- when the latest outcome was learned (wall clock of this process)
    exchange_ms INTEGER,        -- the latest Gamma closedTime among the resolved members
    first_seen_ms INTEGER,
    last_in_universe_ms INTEGER,
    session_id INTEGER
);
"""
VERIFY_ADDED_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("obs_vpositions", "awaiting_ms", "INTEGER"),  # no longer marked (past vp_max_days), held to resolution
)
# -- load controller and sweep (apab.observe.controller, apab.observe.sweep): add-if-missing tables
CONTROLLER_TABLES = ("obs_controller", "obs_sweep")
CONTROLLER_SCHEMA = """
CREATE TABLE IF NOT EXISTS obs_controller (
    id INTEGER PRIMARY KEY,
    session_id INTEGER,
    ts_ms INTEGER NOT NULL,
    action TEXT NOT NULL,       -- shed | readd | level (a level change: rid NULL)
    rid TEXT,
    panel_key TEXT,
    score REAL,                 -- value / load
    value REAL,
    load REAL,                  -- estimated share of one core
    components TEXT,            -- JSON: how value and load were made
    level TEXT,                 -- the level after this period's decision
    reason TEXT,                -- overload | emergency | probation | cap | recover | promote | swap | <previous level>
    signals TEXT                -- JSON: the period's signals
);
CREATE INDEX IF NOT EXISTS obs_controller_ts ON obs_controller (ts_ms);

CREATE TABLE IF NOT EXISTS obs_sweep (
    id INTEGER PRIMARY KEY,
    session_id INTEGER,
    ts_ms INTEGER NOT NULL,
    rid TEXT NOT NULL,
    gap REAL,                   -- top-of-book gap from REST books (NULL: no buyable cover / books missing)
    size REAL,
    book_age_ms INTEGER         -- now - the oldest exchange timestamp of its books (low resolution, not coverage)
);
CREATE INDEX IF NOT EXISTS obs_sweep_rel ON obs_sweep (rid, ts_ms);
"""

# -- statistics fixes (schema 7): add-if-missing tables and columns (apab.observe.panel,
# apab.observe.verify_requests, apab.observe.recorder, apab.observe.truth, apab.observe.universe)
STATS_TABLES = ("obs_panel_rate_history", "obs_verify_sample_rates")
STATS_SCHEMA = """
-- every change of a panel stratum's rate or of the panel seed (append-only; obs_panel_rates holds the current one)
CREATE TABLE IF NOT EXISTS obs_panel_rate_history (
    id INTEGER PRIMARY KEY,
    set_ms INTEGER NOT NULL,    -- in force from here
    session_id INTEGER,         -- NULL: set by a command (apab panel rates)
    stratum TEXT,               -- NULL: a seed change
    pi REAL,                    -- the new rate (NULL for a seed change)
    prev_pi REAL,               -- the rate before (NULL: the stratum was first seen)
    seed TEXT,                  -- the panel seed in force from set_ms
    prev_seed TEXT,             -- the seed before (a seed change; NULL: the first one recorded)
    change TEXT NOT NULL        -- new | raised | lowered | seed
);
CREATE INDEX IF NOT EXISTS obs_panel_rate_history_stratum ON obs_panel_rate_history (stratum, set_ms);

-- the verification sample's rate q per provenance group (append-only: the latest row is in force)
CREATE TABLE IF NOT EXISTS obs_verify_sample_rates (
    id INTEGER PRIMARY KEY,
    grp TEXT NOT NULL,          -- provenance group (the middle part of the panel stratum)
    q REAL NOT NULL,            -- a panel key of the group is sampled iff u(verify_seed, key) < q
    set_ms INTEGER NOT NULL,    -- in force from here
    session_id INTEGER,
    keys INTEGER,               -- eligible panel keys of the group when q was set
    target REAL,                -- the expected sample size q was chosen for
    reason TEXT                 -- first_seen | command
);
CREATE INDEX IF NOT EXISTS obs_verify_sample_rates_grp ON obs_verify_sample_rates (grp, set_ms);
"""
STATS_ADDED_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("obs_universe", "rel_status", "TEXT"),            # the relationship's catalog status at that load
    ("obs_windows", "tracking_since_ms", "INTEGER"),   # start of the coverage interval in force at the opening
    ("obs_windows", "left_censored", "INTEGER"),       # 1: profitable at its first usable evaluation (start unknown)
    ("obs_verify_requests", "q", "REAL"),              # sample: the group's rate in force (inclusion = pi * q)
    ("obs_verify_requests", "sample_group", "TEXT"),   # sample: the provenance group it was drawn in
    ("obs_rel_truth", "ambiguous", "TEXT"),            # JSON [aliases resolved at a non-0/1 price]
)

# A session found without an end at the next start (killed) is ended with this reason, at its
# last known alive time: the latest of these per-session marks (table, SQL expression).
UNCLEAN_END = "crash (no clean stop; ended at its last sign of life by the next start)"
_ALIVE_MARKS: tuple[tuple[str, str], ...] = (
    ("obs_coverage", "MAX(COALESCE(end_ms, last_alive_ms, start_ms))"),
    ("obs_windows", "MAX(COALESCE(closed_ms, last_seen_ms))"),
    ("obs_gaps", "MAX(COALESCE(end_ms, start_ms))"),
    ("obs_universe", "MAX(loaded_ms)"),
    ("obs_controller", "MAX(ts_ms)"),
    ("obs_sweep", "MAX(ts_ms)"),
)

# -- the time resolution of the observation (schema 8, apab.observe.eval_timing): one row per minute
EVAL_TIMING_SCHEMA = """
CREATE TABLE IF NOT EXISTS obs_eval_timing (
    id INTEGER PRIMARY KEY,
    session_id INTEGER,
    minute_ms INTEGER NOT NULL,   -- the UTC minute
    evaluations INTEGER NOT NULL,
    first_evaluations INTEGER,    -- of a relationship not evaluated before in the session (no interval)
    deferred INTEGER,             -- evaluations postponed by observe.eval_min_interval_ms (run later)
    skips INTEGER,                -- evaluations skipped: result known (observe.eval_on_top_change_only)
    marks INTEGER,                -- book changes of the relationships' tokens folded into them
    merged_p50 REAL,              -- book changes per evaluation (1: every change seen on its own)
    merged_p95 REAL,
    merged_max INTEGER,
    interval_p50_ms REAL,         -- since the previous evaluation of the same relationship
    interval_p95_ms REAL,
    interval_max_ms REAL,
    eval_min_interval_ms REAL     -- the setting in force
);
CREATE INDEX IF NOT EXISTS obs_eval_timing_minute ON obs_eval_timing (minute_ms);
"""
EVAL_TIMING_ADDED_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("obs_eval_timing", "skips", "INTEGER"),  # schema 10 (NULL in older rows: no skipping then)
)

# -- recording gaps closed before the run (schema 9): add-if-missing (apab.observe.recorder, truth, runtime)
R1_TABLES = ("obs_window_suspensions",)
R1_SCHEMA = """
-- every suspension of a window (its basket's books unusable), whatever became of it
CREATE TABLE IF NOT EXISTS obs_window_suspensions (
    id INTEGER PRIMARY KEY,
    window_id INTEGER NOT NULL,
    session_id INTEGER,
    start_ms INTEGER NOT NULL,  -- the window's last usable sighting before the books became unusable
    detected_ms INTEGER,        -- the evaluation that found them unusable
    end_ms INTEGER,             -- books usable again (NULL: not seen back before the close / still suspended)
    reason TEXT,                -- stale | feed_down | lag
    outcome TEXT NOT NULL       -- open | resumed | gone | replaced | lost
);
CREATE INDEX IF NOT EXISTS obs_window_suspensions_window ON obs_window_suspensions (window_id, start_ms);
"""
R1_ADDED_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("obs_windows", "end_unseen", "INTEGER"),       # 1: closed after a suspension with outcome "gone"
    ("obs_windows", "end_bound_ms", "INTEGER"),     # books back then: the end lies in [last_seen_ms, this]
    ("obs_windows", "last_clear_ms", "INTEGER"),    # last usable evaluation without an opportunity before opening
    ("obs_windows", "delay_ladders", "TEXT"),       # JSON {delay: ladder entries} at the delay re-evaluations
    ("obs_rel_truth", "first_covered_ms", "INTEGER"),  # first start of a coverage interval (usable books)
    ("obs_rel_truth", "resolution_ms", "INTEGER"),  # latest Gamma umaEndDate among the resolved members
)

# -- worker processes (schema 11, apab.observe.workers): add-if-missing. ``obs_assignment`` is the
# history of which worker followed which relationship when (the open rows are the assignment in
# force, read by the workers at each reload); ``worker`` (NULL = one process, or the coordinator)
# says which process wrote a row of a process-wide fact (gaps, timing, controller, sweep) or of a
# row a dead worker can leave open (coverage, windows, universe rows).
WORKER_TABLES = ("obs_assignment",)
WORKER_SCHEMA = """
CREATE TABLE IF NOT EXISTS obs_assignment (
    id INTEGER PRIMARY KEY,
    session_id INTEGER NOT NULL,
    relationship_id TEXT NOT NULL,
    worker INTEGER NOT NULL,     -- 0 .. observe.workers - 1
    component TEXT,              -- the connected component of the token graph (its smallest token)
    stratum TEXT,                -- the relationship's stratum in the coordinator's universe
    load REAL,                   -- the load estimate of its component when assigned
    since_ms INTEGER NOT NULL,
    until_ms INTEGER,            -- NULL: in force
    reason TEXT,                 -- start | new | moved (the row it replaces ended "moved")
    end_reason TEXT              -- left (not in the universe) | moved | session_end
);
CREATE INDEX IF NOT EXISTS obs_assignment_open ON obs_assignment (session_id, until_ms, worker);
CREATE INDEX IF NOT EXISTS obs_assignment_rel ON obs_assignment (relationship_id, since_ms);
"""
# Each worker's counters per session (schema 12), written by the coordinator from the workers' status files
# every minute and at the end (a crash keeps the last values); summed over the worker's processes in the session.
WORKER_STATS_SCHEMA = """
CREATE TABLE IF NOT EXISTS obs_worker_stats (
    session_id INTEGER NOT NULL,
    worker INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    processes INTEGER,           -- worker processes of this index in the session (1 + restarts seen)
    restarts INTEGER,
    frames INTEGER,              -- feed frames handled
    evaluations INTEGER,
    cpu_s REAL,
    peak_rss_mb REAL,            -- the largest peak of its processes
    transactions INTEGER,        -- observe.db transactions, and the waits for another process's lock
    lock_wait_ms_total REAL,
    lock_wait_ms_max REAL,
    lock_waits_over_100ms INTEGER,
    PRIMARY KEY (session_id, worker)
);
"""
# The detail roll-off's ledger (schema 13, apab.observe.detail): one row per UTC day whose detail rows
# (DETAIL_TABLES there) were written to a file beside the raw archive; the rows leave observe.db only
# once that file was shipped and verified (deleted_ms), and an import puts them back (imported_ms).
DETAIL_SCHEMA = """
CREATE TABLE IF NOT EXISTS obs_detail_days (
    id INTEGER PRIMARY KEY,
    day_ms INTEGER NOT NULL,     -- the UTC day (a day can have a second file: rows that came after the first)
    file TEXT NOT NULL UNIQUE,   -- path relative to the archive directory (detail/YYYY/MM/DD[.n].detail.jsonl.zst)
    sha256 TEXT NOT NULL,
    file_bytes INTEGER NOT NULL,
    rows TEXT NOT NULL,          -- JSON {table: rows exported}
    max_rowid TEXT NOT NULL,     -- JSON {table: the largest rowid exported}: a delete never goes past it
    exported_ms INTEGER NOT NULL,
    deleted_ms INTEGER,          -- every exported row deleted from observe.db (after a matching receipt)
    deleted_rows INTEGER,
    imported_ms INTEGER          -- rows put back from the file (apab observe detail import)
);
CREATE INDEX IF NOT EXISTS obs_detail_days_day ON obs_detail_days (day_ms);

-- (schema 14) what stays of the closed coverage intervals a detail file took away: per relationship
-- and UTC day, written in the transaction that deletes the intervals (apab.observe.detail)
CREATE TABLE IF NOT EXISTS obs_coverage_days (
    relationship_id TEXT NOT NULL,
    day_ms INTEGER NOT NULL,     -- the UTC day the time lies in (an interval over midnight: a row per day)
    file_id INTEGER NOT NULL,    -- obs_detail_days.id of the file that holds the intervals (an import removes its rows)
    covered_ms REAL NOT NULL,    -- their covered time inside the day, blips taken out pro rata (as coverage_bulk)
    blip_ms REAL NOT NULL,       -- their blips inside the day (pro rata)
    intervals INTEGER NOT NULL,  -- the intervals that ENDED in the day
    ends TEXT,                   -- JSON {end_reason: intervals}
    first_ms INTEGER,            -- the earliest instant of the day inside one of them
    last_ms INTEGER,             -- the latest (an interval's end; the day's end when it went on)
    PRIMARY KEY (relationship_id, day_ms, file_id)
) WITHOUT ROWID;
"""
# obs_detail_days.hold: JSON {table: [rowids]} of the intervals OPEN when the file was written (rowid up to
# its largest): closed later with an end in the file's day, they are not in the file and its delete skips them
# obs_detail_days.summary_ms (schema 15): when the file's coverage summary (obs_coverage_days) was put in
# force, in one transaction with deleted_rows ("its delete began"): from then on a reader counts the
# file's intervals through the summary and not the ones still in obs_coverage (apab.observe.detail)
DETAIL_ADDED_COLUMNS: tuple[tuple[str, str, str], ...] = (("obs_detail_days", "hold", "TEXT"),
                                                          ("obs_detail_days", "summary_ms", "INTEGER"))
WORKER_STATS_COLUMNS = ("session_id", "worker", "updated_ms", "processes", "restarts", "frames", "evaluations", "cpu_s",
                        "peak_rss_mb", "transactions", "lock_wait_ms_total", "lock_wait_ms_max",
                        "lock_waits_over_100ms")
WORKER_COLUMNS: tuple[tuple[str, str, str], ...] = tuple(
    (t, "worker", "INTEGER") for t in ("obs_gaps", "obs_eval_timing", "obs_controller", "obs_sweep", "obs_coverage",
                                       "obs_windows", "obs_universe"))
STAMPED_TABLES = frozenset(t for t, _c, _d in WORKER_COLUMNS)  # a worker's store fills their `worker`
LOCK_WAIT_LOG_S = 1.0  # a transaction that waited this long for another process's lock is logged

# Tables whose rows the size guard drops (with the counter it increments), and in which tier:
# (share of max_db_bytes from which the tier drops, its tables). The least valuable first.
GUARDED_TABLES = {"obs_samples": "dropped_samples", "obs_ladders": "dropped_ladders", "obs_vp_marks": "dropped_marks",
                  "obs_controller": "dropped_telemetry", "obs_sweep": "dropped_telemetry",
                  "obs_eval_timing": "dropped_telemetry"}
DROP_TIERS: tuple[tuple[float, frozenset[str]], ...] = (
    (1.0, frozenset({"obs_controller", "obs_sweep", "obs_eval_timing", "obs_ladders", "obs_vp_marks"})),
    (1.03, frozenset({"obs_samples"})),
)
LIMIT_CLEAR_SHARE = 0.97  # a tier ends below this share of max_db_bytes
LIMIT_GAP_KIND = "detail_dropped"  # the gap of a tier (apab.observe.analysis: detail only, not observation time)
LIMIT_LOG_EVERY_S = 3600.0
# ... and the ones also dropped while too many rows wait for a flush.
_SHEDDABLE_TABLES = frozenset({"obs_samples", "obs_vp_marks", "obs_ladders"})
_LOG_EVERY_S = 60.0
# Errors that mean "SQLite refuses this row" (constraint, binding): the other rows are written.
# Any other error (locked, I/O, disk full ...) keeps the whole batch for the next flush.
_ROW_ERRORS = (sqlite3.IntegrityError, sqlite3.InterfaceError, sqlite3.DataError, sqlite3.ProgrammingError)


def _json_default(obj: Any) -> Any:
    item = getattr(obj, "item", None)  # numpy scalars
    if callable(item):
        return item()
    if isinstance(obj, set | frozenset):
        return sorted(obj, key=str)
    return str(obj)


def to_json(obj: Any) -> str:
    return json.dumps(obj, separators=(",", ":"), default=_json_default)


def _sql_value(value: Any) -> Any:
    """A value sqlite3 can always bind: dict / list / tuple -> JSON text, numpy scalar -> Python,
    str subclass (StrEnum) -> str, anything else unknown -> str."""
    if value is None or type(value) in (int, float, str, bytes):
        return value
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, str):
        return str(value)
    if isinstance(value, int | float):
        return value
    if isinstance(value, dict | list | tuple):
        return to_json(value)
    item = getattr(value, "item", None)
    if callable(item):
        return _sql_value(item())
    return str(value)


class _Buffer:
    """Rows waiting for a flush."""

    __slots__ = ("inserts", "rows_by_id", "updates", "upserts", "statements", "n")

    def __init__(self) -> None:
        self.inserts: dict[str, list[dict[str, Any]]] = {}
        self.rows_by_id: dict[tuple[str, int], dict[str, Any]] = {}
        self.updates: dict[tuple[str, int], dict[str, Any]] = {}
        self.upserts: dict[str, dict[Any, dict[str, Any]]] = {}
        self.statements: list[tuple[str, tuple[Any, ...]]] = []  # run last, in order (e.g. obs_universe valid_to_ms)
        self.n = 0

    def add_insert(self, table: str, row: dict[str, Any], row_id: int | None) -> None:
        self.inserts.setdefault(table, []).append(row)
        if row_id is not None:
            self.rows_by_id[(table, row_id)] = row
        self.n += 1

    def add_update(self, table: str, row_id: int, fields: Mapping[str, Any]) -> None:
        row = self.rows_by_id.get((table, row_id))
        if row is not None:  # not written yet: write it with the new values
            row.update(fields)
            return
        pending = self.updates.get((table, row_id))
        if pending is None:
            self.updates[(table, row_id)] = dict(fields)
            self.n += 1
        else:
            pending.update(fields)

    def add_upsert(self, table: str, key: Any, row: dict[str, Any]) -> None:
        per = self.upserts.setdefault(table, {})
        if key not in per:
            self.n += 1
        per[key] = row

    def absorb(self, newer: _Buffer, id_tables: frozenset[str]) -> None:
        """Append ``newer`` (buffered after this one) to this buffer, in order."""
        for table, rows in newer.inserts.items():
            for row in rows:
                self.add_insert(table, row, row.get("id") if table in id_tables else None)
        for (table, row_id), fields in newer.updates.items():
            self.add_update(table, row_id, fields)
        for table, per in newer.upserts.items():
            for key, row in per.items():
                self.add_upsert(table, key, row)
        self.statements.extend(newer.statements)
        self.n += len(newer.statements)


class ObservationStore:
    """Buffered writer (and reader) of ``observe.db``. Thread-safe."""

    def __init__(
        self,
        path: str | Path,
        *,
        max_db_bytes: int | None = None,
        busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
        max_pending_rows: int = 200_000,
        worker: int | None = None,
        id_slot: int = 0,
        id_stride: int = 1,
        migrate: bool = True,
    ):
        """``worker`` / ``id_slot`` / ``id_stride`` / ``migrate``: one of several processes writing
        the same file (apab.observe.workers). Ids are still given in memory, but each process only
        gives ids ``= id_slot (mod id_stride)``: two processes can never give the same id, whatever
        either has not written yet. With ``worker`` set, rows of :data:`STAMPED_TABLES` carry it and
        the statements that act on "everything left open" act on this worker's rows only. Without
        ``migrate`` the schema is not touched (the coordinator migrated it before starting the
        workers) and must be :data:`SCHEMA_VERSION` already."""
        if not (isinstance(id_stride, int) and id_stride >= 1 and 0 <= id_slot < id_stride):
            raise ValueError(f"bad id slot {id_slot!r} / stride {id_stride!r}")
        self.worker = None if worker is None else int(worker)
        self.id_slot, self.id_stride = int(id_slot), int(id_stride)
        self._stamp = STAMPED_TABLES if self.worker is not None else None
        self.owns: Any = None  # rid -> bool: the relationships whose saved state this process restores (None: all)
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.max_db_bytes = int(max_db_bytes) if max_db_bytes else None
        self.max_pending_rows = max(1, int(max_pending_rows))
        self._lock = threading.Lock()  # the buffer, ids and counters
        self._db_lock = threading.RLock()  # the connection (one statement / transaction at a time)
        timeout_ms = max(0, int(busy_timeout_ms))
        self.conn = sqlite3.connect(
            self.path, timeout=timeout_ms / 1000.0, check_same_thread=False, isolation_level=None
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute(f"PRAGMA busy_timeout = {timeout_ms}")
        if self.path != ":memory:":
            self.conn.execute("PRAGMA journal_mode = WAL")
            self.conn.execute("PRAGMA synchronous = NORMAL")
        if migrate:
            self._migrate()
        else:
            row = self.conn.execute("SELECT value FROM obs_meta WHERE key = 'schema_version'").fetchone()
            if row is None or str(row[0]) != str(SCHEMA_VERSION):
                raise RuntimeError(f"observe.db schema is {row[0] if row else None}, not {SCHEMA_VERSION}: "
                                   "it must be migrated (by the coordinator) first")
        self._init_tables()

    def _migrate(self) -> None:
        self.conn.executescript("BEGIN;\n" + SCHEMA + "\nCOMMIT;")  # one transaction: a small WAL
        missing = []
        for table, column, decl in ADDED_COLUMNS + RECORDING_COLUMNS:  # "add if missing", idempotent
            have = {r["name"] for r in self.conn.execute(f"PRAGMA table_info({table})")}
            if column not in have:
                missing.append(f"ALTER TABLE {table} ADD COLUMN {column} {decl}")
        if missing:  # one transaction: all or nothing, and a small WAL
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                for sql in missing:
                    self.conn.execute(sql)
                self.conn.execute("COMMIT")
            except BaseException:
                with suppress(sqlite3.Error):
                    self.conn.execute("ROLLBACK")
                raise
        self._migrate_panel()
        self._migrate_coverage_indexes()
        self._migrate_verify()
        self._migrate_controller()
        self._migrate_stats()
        self.conn.executescript("BEGIN;\n" + EVAL_TIMING_SCHEMA + "COMMIT;")  # idempotent (IF NOT EXISTS)
        have = {r["name"] for r in self.conn.execute("PRAGMA table_info(obs_eval_timing)")}
        alters = "".join(f"ALTER TABLE {t} ADD COLUMN {c} {d};\n" for t, c, d in EVAL_TIMING_ADDED_COLUMNS
                         if c not in have)
        if alters:
            self.conn.executescript("BEGIN;\n" + alters + "COMMIT;")
        self._migrate_r1()
        self._migrate_workers()
        self.conn.executescript("BEGIN;\n" + WORKER_STATS_SCHEMA + "COMMIT;")  # idempotent (IF NOT EXISTS)
        self.conn.executescript("BEGIN;\n" + DETAIL_SCHEMA + "COMMIT;")  # idempotent (IF NOT EXISTS)
        for table, column, decl in DETAIL_ADDED_COLUMNS:
            if column not in {r["name"] for r in self.conn.execute(f"PRAGMA table_info({table})")}:
                self.conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {decl}")
        self.conn.execute(
            "INSERT OR REPLACE INTO obs_meta (key, value) VALUES ('schema_version', ?)", (str(SCHEMA_VERSION),)
        )

    def _init_tables(self) -> None:
        self.columns: dict[str, frozenset[str]] = {}
        self._required: dict[str, frozenset[str]] = {}
        self._keys: dict[str, tuple[str, ...]] = {}  # primary key columns
        tables = [r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")]
        for table in tables:
            if table.startswith("sqlite_"):
                continue
            info = self.conn.execute(f"PRAGMA table_info({table})").fetchall()
            self.columns[table] = frozenset(r["name"] for r in info)
            self._required[table] = frozenset(
                r["name"] for r in info if r["notnull"] and r["dflt_value"] is None and not r["pk"]
            )
            self._keys[table] = tuple(r["name"] for r in sorted(info, key=lambda r: r["pk"]) if r["pk"])
        self.id_tables = frozenset(t for t, k in self._keys.items() if k == ("id",))
        self._next_id = {
            t: self._aligned(int(self.conn.execute(f"SELECT COALESCE(MAX(id), 0) FROM {t}").fetchone()[0]) + 1)
            for t in self.id_tables
        }
        self._buf = _Buffer()
        self._flush_lock = threading.Lock()
        self._tier = 0  # size guard: how many DROP_TIERS are dropping
        self._dropping: frozenset[str] = frozenset()
        self._tier_gaps: dict[int, int] = {}  # tier -> its open detail_dropped gap
        self._limit_log_at = -1e18
        self.gap_session_id: int | None = None  # the session the size guard's gaps belong to
        self._shedding = False
        self._last_fail_log = -1e18
        self._universe_sig: dict[int, dict[str, int]] = {}  # session -> relationship -> hash of its last row
        self._n: dict[str, float] = {
            "flushes": 0, "flush_errors": 0, "rows_written": 0, "dropped_samples": 0, "dropped_ladders": 0,
            "dropped_marks": 0, "dropped_telemetry": 0,
            "dropped_unflushed": 0, "dropped_bad_rows": 0,
            # waits for the write lock (another process's transaction), in the flush thread
            "transactions": 0, "lock_wait_ms_total": 0.0, "lock_wait_ms_max": 0.0, "lock_waits_over_100ms": 0,
            # ... and how long this process held it (from the lock to the commit)
            "lock_hold_ms_max": 0.0, "lock_holds_over_100ms": 0,
        }
        self._held_at = 0.0
        self._closed = False
        self._check_size()

    def _aligned(self, n: int) -> int:
        """The smallest id >= ``n`` this process may give (``n`` itself with one process)."""
        return n + (self.id_slot - n) % self.id_stride

    def _begin(self, conn: sqlite3.Connection) -> None:
        """``BEGIN IMMEDIATE`` (the write lock), timing how long another process held it. The wait
        includes SQLite's busy handler, which sleeps and retries (1, 2, 5, 10 ... 100 ms steps), not a
        queue: with K + 1 writers a waiter can lose the lock to others several times in a row."""
        t0 = time.perf_counter()
        conn.execute("BEGIN IMMEDIATE")
        self._held_at = time.perf_counter()
        waited_ms = (self._held_at - t0) * 1000.0
        with self._lock:
            n = self._n
            n["transactions"] += 1
            n["lock_wait_ms_total"] += waited_ms
            if waited_ms > n["lock_wait_ms_max"]:
                n["lock_wait_ms_max"] = waited_ms
            if waited_ms >= 100.0:
                n["lock_waits_over_100ms"] += 1
        if waited_ms >= LOCK_WAIT_LOG_S * 1000.0:
            log.warning("observe.db: waited %.0f ms for the write lock (another process's transaction)", waited_ms,
                        extra={"event": "db_lock_wait", "wait_ms": round(waited_ms, 1)})

    def _commit(self, conn: sqlite3.Connection, what: str) -> None:
        """``COMMIT``, timing how long THIS process held the write lock (what the others wait for)."""
        conn.execute("COMMIT")
        held_ms = (time.perf_counter() - self._held_at) * 1000.0
        with self._lock:
            n = self._n
            if held_ms > n["lock_hold_ms_max"]:
                n["lock_hold_ms_max"] = held_ms
            if held_ms >= 100.0:
                n["lock_holds_over_100ms"] += 1
        if held_ms >= LOCK_WAIT_LOG_S * 1000.0:
            log.warning("observe.db: held the write lock %.0f ms (%s)", held_ms, what,
                        extra={"event": "db_lock_held", "held_ms": round(held_ms, 1), "what": what})

    # ------------------------------------------------------------------ generic helpers
    def insert(self, table: str, row: Mapping[str, Any]) -> int | None:
        """Buffer one row of ``table``. Tables with an ``id`` column (obs_sessions, obs_windows,
        obs_vpositions, obs_landscape, obs_gaps) get one now unless ``row`` has it: it is
        returned, and usable at once (e.g. by :meth:`update`). Returns None for the others, and
        for a row the size guard drops. Raises ValueError for an unknown table or column or a
        missing required column (a programming error)."""
        cols = self.columns.get(table)
        if cols is None:
            raise ValueError(f"unknown observe.db table {table!r}")
        if not row.keys() <= cols:
            raise ValueError(f"unknown column(s) of {table}: {sorted(set(row) - cols)}")
        missing = [c for c in self._required[table] if c not in row]
        if missing:
            raise ValueError(f"missing required column(s) of {table}: {sorted(missing)}")
        values = {k: _sql_value(v) for k, v in row.items()}
        if self._stamp is not None and table in self._stamp and values.get("worker") is None:
            values["worker"] = self.worker
        with self._lock:
            if table in self._dropping:
                self._n[GUARDED_TABLES[table]] += 1
                return None
            if table in _SHEDDABLE_TABLES and self._buf.n >= self.max_pending_rows:
                self._n["dropped_unflushed"] += 1
                if not self._shedding:
                    self._shedding = True
                    log.error("observe.db: %d rows wait for a flush; dropping new samples, ladders and marks "
                              "until it succeeds (counted as dropped_unflushed)", self._buf.n)
                return None
            row_id: int | None = None
            if table in self.id_tables:
                row_id = values.get("id")
                if row_id is None:
                    row_id = self._next_id[table]
                    values["id"] = row_id
                self._next_id[table] = max(self._next_id[table], self._aligned(int(row_id) + 1))
            self._buf.add_insert(table, values, row_id)
            return row_id

    def update(self, table: str, row_id: int, fields: Mapping[str, Any]) -> None:
        """Buffer an update of row ``row_id`` of an id table (merged with the row itself while it
        is not written, and with other pending updates of it). Raises ValueError for an unknown
        table or column."""
        if table not in self.id_tables:
            raise ValueError(f"{table!r} is not an observe.db table with an id")
        if not fields:
            return
        cols = self.columns[table]
        if "id" in fields or not fields.keys() <= cols:
            raise ValueError(f"cannot update column(s) {sorted(set(fields) - (cols - {'id'}))} of {table}")
        values = {k: _sql_value(v) for k, v in fields.items()}
        with self._lock:
            self._buf.add_update(table, int(row_id), values)

    def upsert(self, table: str, row: Mapping[str, Any]) -> None:
        """Buffer an INSERT OR REPLACE of a table keyed by other columns than ``id`` (e.g.
        market_info): the last row buffered for a key wins."""
        keys = self._keys.get(table)
        if not keys or table in self.id_tables:
            raise ValueError(f"{table!r} is not an observe.db table with a natural key")
        cols = self.columns[table]
        if not row.keys() <= cols or not set(keys) <= row.keys():
            raise ValueError(f"bad columns for {table}: {sorted(row)}")
        missing = [c for c in self._required[table] if c not in row]
        if missing:
            raise ValueError(f"missing required column(s) of {table}: {sorted(missing)}")
        values = {k: _sql_value(v) for k, v in row.items()}
        with self._lock:
            self._buf.add_upsert(table, tuple(values[k] for k in keys), values)

    def query(self, sql: str, params: Iterable[Any] = ()) -> list[sqlite3.Row]:
        """Read committed rows (buffered rows are not visible until flushed). May raise
        sqlite3.Error."""
        with self._db_lock:
            return self.conn.execute(sql, tuple(params)).fetchall()

    def pending_rows(self) -> int:
        with self._lock:
            return self._buf.n

    @property
    def over_limit(self) -> bool:
        """The size guard drops detail now (at least its first tier)."""
        return self._tier > 0

    @property
    def drop_tier(self) -> int:
        return self._tier

    def counters(self) -> dict[str, float]:
        """flushes, flush_errors, rows_written, pending_rows, dropped_samples, dropped_ladders, dropped_marks,
        dropped_unflushed, dropped_bad_rows, db_over_limit (0/1)."""
        with self._lock:
            out: dict[str, float] = dict(self._n)
            out["pending_rows"] = self._buf.n
        out["db_over_limit"] = int(self._tier > 0)
        out["db_drop_tier"] = self._tier
        return out

    # ------------------------------------------------------------------ flush
    def flush(self) -> None:
        """Write every buffered row in one transaction. Never raises: on failure the rows stay
        buffered for the next flush (logged at most once a minute, counted as flush_errors). A
        row SQLite refuses (a constraint) is dropped alone, counted as dropped_bad_rows."""
        with self._flush_lock:
            if self._closed:
                return
            with self._lock:
                batch, self._buf = self._buf, _Buffer()
            if batch.n == 0:
                self._check_size()
                return
            try:
                try:
                    written, bad = self._write(batch, salvage=False), 0
                except _ROW_ERRORS as exc:  # a row SQLite refuses: write the others
                    log.warning("observe.db: flush refused (%s); writing row by row", exc)
                    written, bad = self._write(batch, salvage=True)
            except Exception as exc:
                with self._lock:
                    batch.absorb(self._buf, self.id_tables)
                    self._buf = batch
                    self._n["flush_errors"] += 1
                    pending = batch.n
                now = time.monotonic()
                if now - self._last_fail_log >= _LOG_EVERY_S:
                    self._last_fail_log = now
                    log.warning("observe.db: flush failed (%s: %s); %d rows kept for the next attempt",
                                type(exc).__name__, exc, pending)
                return
            with self._lock:
                self._n["flushes"] += 1
                self._n["rows_written"] += written
                self._n["dropped_bad_rows"] += bad
                if self._shedding and self._buf.n < self.max_pending_rows:
                    self._shedding = False
                    log.warning("observe.db: flushes work again (%d rows dropped meanwhile)",
                                self._n["dropped_unflushed"])
            if bad:
                log.error("observe.db: %d row(s) refused by SQLite and dropped (dropped_bad_rows)", bad)
            self._check_size()

    def _write(self, batch: _Buffer, *, salvage: bool) -> Any:
        """Execute ``batch`` in one transaction: the number of rows written, or with ``salvage``
        (row by row, each in a savepoint) ``(written, refused)``."""
        statements: list[tuple[str, list[tuple[Any, ...]]]] = []
        for table, rows in batch.inserts.items():
            # consecutive rows with the same columns share one executemany (insertion order kept)
            groups: list[tuple[tuple[str, ...], list[tuple[Any, ...]]]] = []
            for row in rows:
                cols = tuple(sorted(row))
                if not groups or groups[-1][0] != cols:
                    groups.append((cols, []))
                groups[-1][1].append(tuple(row[c] for c in cols))
            for cols, params in groups:
                sql = f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})"
                statements.append((sql, params))
        for table, per in batch.upserts.items():
            for row in per.values():
                cols = tuple(sorted(row))
                sql = f"INSERT OR REPLACE INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})"
                statements.append((sql, [tuple(row[c] for c in cols)]))
        for (table, row_id), fields in batch.updates.items():
            cols = tuple(sorted(fields))
            sql = f"UPDATE {table} SET {', '.join(f'{c} = ?' for c in cols)} WHERE id = ?"
            statements.append((sql, [(*(fields[c] for c in cols), row_id)]))
        statements.extend((sql, [params]) for sql, params in batch.statements)
        written = refused = 0
        with self._db_lock:
            conn = self.conn
            self._begin(conn)
            try:
                for sql, params in statements:
                    if not salvage:
                        conn.executemany(sql, params)
                        written += len(params)
                        continue
                    for p in params:
                        conn.execute("SAVEPOINT obs_row")
                        try:
                            conn.execute(sql, p)
                        except _ROW_ERRORS as exc:
                            conn.execute("ROLLBACK TO obs_row")
                            refused += 1
                            log.debug("observe.db refused %s %r: %s", sql, p, exc)
                        else:
                            written += 1
                        conn.execute("RELEASE obs_row")
                self._commit(conn, "flush")
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise
        return (written, refused) if salvage else written

    def size_bytes(self) -> int:
        """observe.db plus its write-ahead log, on disk (0 in memory)."""
        if self.path == ":memory:":
            return 0
        total = 0
        for suffix in ("", "-wal"):
            with suppress(OSError):
                total += os.path.getsize(self.path + suffix)
        return total

    def used_bytes(self) -> int:
        """observe.db's pages in use (not on the free list: the pages a delete freed are reused) plus
        its write-ahead log (0 in memory). What the size guard compares with ``max_db_bytes``."""
        if self.path == ":memory:":
            return 0
        try:
            with self._db_lock:
                page = self.conn.execute("PRAGMA page_size").fetchone()[0]
                used = self.conn.execute("PRAGMA page_count").fetchone()[0] - \
                    self.conn.execute("PRAGMA freelist_count").fetchone()[0]
        except sqlite3.Error:
            return self.size_bytes()
        wal = 0
        with suppress(OSError):
            wal = os.path.getsize(self.path + "-wal")
        return int(page) * int(used) + wal

    def _check_size(self, now_ms: int | None = None) -> None:
        """The size guard's tiers (module docstring): each tier that starts opens its gap and logs;
        each that ends closes its gap; an ERROR line every hour while any drops."""
        if self.max_db_bytes is None:
            return
        size = self.used_bytes()
        now = int(time.time() * 1000) if now_ms is None else int(now_ms)
        tier = self._tier
        while tier < len(DROP_TIERS) and size > DROP_TIERS[tier][0] * self.max_db_bytes:
            tier += 1
        while tier > 0 and size < LIMIT_CLEAR_SHARE * DROP_TIERS[tier - 1][0] * self.max_db_bytes:
            tier -= 1
        if tier != self._tier:
            for t in range(self._tier, tier):  # tiers that start
                tables = sorted(DROP_TIERS[t][1])
                self._tier_gaps[t] = self._insert_gap(now, {
                    "tier": t + 1, "tables": tables, "used_gb": round(size / 1e9, 3),
                    "max_db_gb": round(self.max_db_bytes / 1e9, 3),
                    "why": "observe.db reached observe.max_db_gb: these tables are not written"})
                log.error("observe.db uses %.2f GB, over observe.max_db_gb (%.2f GB) x %g: NOT WRITING %s from now "
                          "(a detail_dropped gap says so; windows, positions, gaps and coverage go on). The detail "
                          "roll-off has not kept up: is the share reachable? (apab observe detail status)",
                          size / 1e9, self.max_db_bytes / 1e9, DROP_TIERS[t][0], ", ".join(tables),
                          extra={"event": "db_limit", "tier": t + 1, "tables": tables})
            for t in range(tier, self._tier):  # tiers that end
                gid = self._tier_gaps.pop(t, None)
                if gid is not None:
                    self.update("obs_gaps", gid, {"end_ms": now})
                log.warning("observe.db uses %.2f GB: writing %s again", size / 1e9, ", ".join(sorted(DROP_TIERS[t][1])),
                            extra={"event": "db_limit_end", "tier": t + 1})
            self._tier = tier
            self._dropping = frozenset().union(*(DROP_TIERS[t][1] for t in range(tier)))
            self._limit_log_at = time.monotonic()
        elif tier and time.monotonic() - self._limit_log_at >= LIMIT_LOG_EVERY_S:
            self._limit_log_at = time.monotonic()
            log.error("observe.db uses %.2f GB, over observe.max_db_gb (%.2f GB): still NOT WRITING %s (dropped so far: "
                      "%s)", size / 1e9, self.max_db_bytes / 1e9, ", ".join(sorted(self._dropping)),
                      {k: self._n[k] for k in sorted(set(GUARDED_TABLES.values()))},
                      extra={"event": "db_limit", "tier": tier})

    def _insert_gap(self, now_ms: int, detail: Mapping[str, Any]) -> int:
        gid = self.insert("obs_gaps", {"session_id": self.gap_session_id, "kind": LIMIT_GAP_KIND,
                                       "start_ms": int(now_ms), "detail": dict(detail)})
        assert gid is not None
        return gid

    def close_limit_gaps(self, now_ms: int) -> None:
        """Close the size guard's open gaps (a clean stop: nothing more is recorded or dropped)."""
        for _t, gid in sorted(self._tier_gaps.items()):
            self.update("obs_gaps", gid, {"end_ms": int(now_ms)})
        self._tier_gaps.clear()

    def close(self) -> None:
        """Flush (twice if the first attempt fails) and close. Never raises."""
        if self._closed:
            return
        if self._tier_gaps:
            self.close_limit_gaps(int(time.time() * 1000))
        self.flush()
        if self.pending_rows():
            self.flush()
        left = self.pending_rows()
        if left:
            log.error("observe.db: %d buffered rows could not be written before closing", left)
        with self._flush_lock, self._db_lock:
            self._closed = True
            with suppress(sqlite3.Error):
                self.conn.close()

    # ------------------------------------------------------------------ sessions, universe, gaps
    def start_session(self, *, apab_version: str, settings: Mapping[str, Any], started_ms: int) -> int:
        """Write a new session row at once and return its id (raises sqlite3.Error if the file
        cannot be written: the run should not start)."""
        with self._lock:
            session_id = self._next_id["obs_sessions"]
            self._next_id["obs_sessions"] = self._aligned(session_id + 1)
        with self._db_lock:
            self.conn.execute(
                "INSERT INTO obs_sessions (id, started_ms, apab_version, settings) VALUES (?, ?, ?, ?)",
                (session_id, int(started_ms), str(apab_version), to_json(dict(settings))),
            )
        self.gap_session_id = session_id
        return session_id

    def close_unfinished_sessions(self) -> list[tuple[int, int]]:
        """Sessions left without an end (the process was killed: SIGKILL, a power loss) are ended
        at their last known alive time - the latest coverage checkpoint, window sighting, gap,
        universe load, controller or sweep row of the session, at least its start and at most
        the next session's start - with reason :data:`UNCLEAN_END`. Call it before a new session
        starts. Runs at once (pending rows are flushed first); returns (session id, ended_ms) of
        each; never raises (logged)."""
        self.flush()
        try:
            with self._db_lock:
                conn = self.conn
                sessions = conn.execute("SELECT id, started_ms, ended_ms FROM obs_sessions "
                                        "ORDER BY started_ms, id").fetchall()
                open_ids = [int(r[0]) for r in sessions if r[2] is None]
                if not open_ids:
                    return []
                tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
                last: dict[int, int] = {}
                marks = ",".join("?" * len(open_ids))
                for table, expr in _ALIVE_MARKS:
                    if table not in tables:
                        continue
                    cols = {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}
                    if "session_id" not in cols:
                        continue
                    for sid, ts in conn.execute(f"SELECT session_id, {expr} FROM {table} WHERE session_id IN "
                                                f"({marks}) GROUP BY session_id", open_ids):
                        if isinstance(ts, int | float):
                            last[int(sid)] = max(last.get(int(sid), 0), int(ts))
                starts = [(int(r[0]), int(r[1])) for r in sessions]
                closed: list[tuple[int, int]] = []
                for n, (sid, started) in enumerate(starts):
                    if sid not in open_ids:
                        continue
                    end = max(started, last.get(sid, 0))
                    if n + 1 < len(starts):
                        end = max(started, min(end, starts[n + 1][1]))
                    closed.append((sid, end))
                conn.execute("BEGIN IMMEDIATE")
                try:
                    conn.executemany("UPDATE obs_sessions SET ended_ms = ?, end_reason = ? WHERE id = ? AND "
                                     "ended_ms IS NULL", [(end, UNCLEAN_END, sid) for sid, end in closed])
                    if "obs_assignment" in tables:  # with workers: no assignment of a dead session stays in force
                        conn.executemany("UPDATE obs_assignment SET until_ms = ?, end_reason = 'crash' WHERE "
                                         "session_id = ? AND until_ms IS NULL", [(end, sid) for sid, end in closed])
                    conn.execute("COMMIT")
                except BaseException:
                    with suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                    raise
        except sqlite3.Error as exc:
            log.warning("observe.db: could not close the sessions left without an end (%s)", exc)
            return []
        waiting, self._crash_ends = getattr(self, "_crash_ends", []), []  # coverage closed before (one process)
        if waiting:
            self._crash_gaps(waiting, dict(closed))
        return closed

    def end_session(self, session_id: int, *, ended_ms: int, reason: str, counters: Mapping[str, Any]) -> None:
        """Record the end of a session and flush."""
        self.update("obs_sessions", session_id,
                    {"ended_ms": int(ended_ms), "end_reason": str(reason), "counters": dict(counters)})
        self.flush()

    def record_universe(
        self, session_id: int, rows: list[dict], loaded_ms: int, *, extra: Mapping[str, Any] | None = None,
        count_rows: list[dict] | None = None, partial: bool = False,
    ) -> int:
        """Record a universe (re)load as a change log: one ``obs_universe`` row (keys = its
        columns; session_id, loaded_ms = valid_from_ms are filled in) per relationship that is
        new or whose row changed since the last one recorded for the session (any column but the
        catalog's live liquidity / volume), the previous row of it closed (``valid_to_ms``), and
        the rows of relationships no longer in ``rows`` closed too. The session's ``universe``
        counts (+ ``extra``) every time, over the rows with ``tracked`` (default true). Returns
        the number of rows buffered. ``count_rows`` (the coordinator of worker processes: its whole
        universe, while it records only the rows no worker records) are counted instead of ``rows``.
        ``partial`` (a worker process, after a controller action): ``rows`` are only the rows that
        may have changed; the others stay as recorded (nothing is closed as gone, no counts)."""
        if partial:
            if self.worker is None:
                raise ValueError("record_universe(partial=True) is for a worker process (the counts)")
            return self._universe_rows(session_id, rows, int(loaded_ms), partial=True)
        by_stratum: dict[str, int] = {}
        markets_by_stratum: dict[str, int] = {}
        by_kind: dict[str, int] = {}
        n = 0
        for r in (rows if count_rows is None else count_rows):
            if r.get("tracked", 1) in (0, False):
                continue
            n += 1
            stratum, kind, k = str(r.get("stratum")), str(r.get("kind")), int(r.get("k") or 0)
            by_stratum[stratum] = by_stratum.get(stratum, 0) + 1
            markets_by_stratum[stratum] = markets_by_stratum.get(stratum, 0) + k
            by_kind[kind] = by_kind.get(kind, 0) + 1
        counts: dict[str, Any] = {
            "relationships": n, "markets": sum(markets_by_stratum.values()), "by_stratum": by_stratum,
            "markets_by_stratum": markets_by_stratum, "by_kind": by_kind, "loaded_ms": int(loaded_ms),
        }
        if extra:
            counts.update(extra)
        if self.worker is None:  # a worker's rows are part of the universe: the coordinator writes its counts
            self.update("obs_sessions", session_id, {"universe": counts})
        return self._universe_rows(session_id, rows, int(loaded_ms))

    def _universe_rows(self, session_id: int, rows: list[dict], loaded: int, *, partial: bool = False) -> int:
        last = self._universe_sig.setdefault(session_id, {})
        seen: set[str] = set()
        written = 0
        closes: list[str] = []
        for r in rows:
            rid = str(r.get("relationship_id"))
            seen.add(rid)
            key = hash(tuple(sorted((c, str(v)) for c, v in r.items() if c not in UNIVERSE_VOLATILE)))
            prev = last.get(rid)
            if prev == key:
                continue
            if prev is not None:
                closes.append(rid)
            last[rid] = key
            self.insert("obs_universe", {**r, "session_id": session_id, "loaded_ms": loaded, "valid_from_ms": loaded})
            written += 1
        gone = [] if partial else [rid for rid in last if rid not in seen]
        for rid in gone:
            del last[rid]
        self._close_universe_rows(session_id, closes + gone, loaded)
        return written

    def _close_universe_rows(self, session_id: int, rids: list[str], valid_to_ms: int) -> None:
        """Set ``valid_to_ms`` of the open rows (before ``valid_to_ms``) of these relationships."""
        if not rids:
            return
        with self._lock:
            for i in range(0, len(rids), 500):
                chunk = rids[i:i + 500]
                self._buf.statements.append((
                    "UPDATE obs_universe SET valid_to_ms = ? WHERE session_id = ? AND valid_to_ms IS NULL "
                    f"AND valid_from_ms < ? AND relationship_id IN ({','.join('?' * len(chunk))})",
                    (int(valid_to_ms), int(session_id), int(valid_to_ms), *chunk)))
                self._buf.n += 1

    def close_universe(self, session_id: int, ended_ms: int) -> None:
        """Session end: close every open ``obs_universe`` row of the session at ``ended_ms`` (a
        worker's: its own rows)."""
        self._universe_sig.pop(session_id, None)
        with self._lock:
            if self.worker is None:
                self._buf.statements.append((
                    "UPDATE obs_universe SET valid_to_ms = ? WHERE session_id = ? AND valid_to_ms IS NULL "
                    "AND valid_from_ms IS NOT NULL", (int(ended_ms), int(session_id))))
            else:
                self._buf.statements.append((
                    "UPDATE obs_universe SET valid_to_ms = ? WHERE session_id = ? AND valid_to_ms IS NULL "
                    "AND valid_from_ms IS NOT NULL AND worker = ?", (int(ended_ms), int(session_id), self.worker)))
            self._buf.n += 1

    # ------------------------------------------------------------------ panel and coverage
    def _migrate_panel(self) -> None:
        """Idempotent: the panel and coverage tables, and the columns obs_universe gained (one
        transaction: a single commit to the write-ahead log)."""
        have = {t: {r["name"] for r in self.conn.execute(f"PRAGMA table_info({t})")}
                for t in {t for t, _c, _d in PANEL_ADDED_COLUMNS}}
        missing = [(t, c, d) for t, c, d in PANEL_ADDED_COLUMNS if have[t] and c not in have[t]]
        tables = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master")}
        if not missing and {"obs_panel", "obs_panel_rates", "obs_coverage", "obs_rel_daily", "obs_universe_rel",
                            "obs_coverage_open"} <= tables:
            return
        alters = "".join(f"ALTER TABLE {t} ADD COLUMN {c} {d};\n" for t, c, d in missing)
        self.conn.executescript("BEGIN;\n" + PANEL_SCHEMA + alters + "COMMIT;")
        if self.path != ":memory:":  # the schema's log frames: into the file now (best effort)
            with suppress(sqlite3.Error):
                self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def _migrate_coverage_indexes(self) -> None:
        """Schema 15, idempotent: ``obs_coverage_rel`` goes, and ``obs_coverage_open`` of an older
        file (every interval) is replaced by the index on the open ones only. One transaction; on
        a table of 14 million intervals it holds the write lock for about 10 s (measured with a
        cold cache: 6.9 s + 2.6 s for the two drops, which walk the indexes' pages, 1.2 s to read
        the table for the new one), at the start, before any worker runs; it writes about 3 MB.
        The file does not shrink: the pages are reused."""
        have = {r[0]: r[1] or "" for r in self.conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'index' AND tbl_name = 'obs_coverage'")}
        full = "obs_coverage_open" in have and " WHERE " not in have["obs_coverage_open"].upper()
        if "obs_coverage_rel" not in have and not full:
            return
        t0 = time.perf_counter()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.conn.execute("DROP INDEX IF EXISTS obs_coverage_rel")
            if full:
                self.conn.execute("DROP INDEX obs_coverage_open")
                self.conn.execute("CREATE INDEX obs_coverage_open ON obs_coverage (end_ms) WHERE end_ms IS NULL")
            self.conn.execute("COMMIT")
        except BaseException:
            with suppress(sqlite3.Error):
                self.conn.execute("ROLLBACK")
            raise
        log.info("observe.db: schema 15: the coverage indexes replaced in %.1f s (obs_coverage_rel dropped, "
                 "obs_coverage_open on the open intervals only)", time.perf_counter() - t0,
                 extra={"event": "db_migrate_coverage_indexes", "seconds": round(time.perf_counter() - t0, 2)})
        if self.path != ":memory:":
            with suppress(sqlite3.Error):
                self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def _migrate_verify(self) -> None:
        """Idempotent, add if missing: the verification request and truth tables, and
        obs_vpositions.awaiting_ms (one transaction)."""
        have = {r["name"] for r in self.conn.execute("PRAGMA table_info(obs_vpositions)")}
        alters = "".join(f"ALTER TABLE {t} ADD COLUMN {c} {d};\n" for t, c, d in VERIFY_ADDED_COLUMNS
                         if t == "obs_vpositions" and c not in have)
        tables = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master")}
        if not alters and {"obs_verify_requests", "obs_rel_truth", "obs_verify_requests_key"} <= tables:
            return
        self.conn.executescript("BEGIN;\n" + VERIFY_SCHEMA + alters + "COMMIT;")
    def _migrate_controller(self) -> None:
        """Idempotent: the controller's decision log and the sweep's table (add if missing)."""
        have = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if not set(CONTROLLER_TABLES) <= have:
            self.conn.executescript("BEGIN;\n" + CONTROLLER_SCHEMA + "COMMIT;")

    def _migrate_stats(self) -> None:
        """Idempotent, add if missing: the schema-7 tables and columns (one transaction)."""
        have = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        cols = {t: {r["name"] for r in self.conn.execute(f"PRAGMA table_info({t})")}
                for t in {t for t, _c, _d in STATS_ADDED_COLUMNS}}
        alters = "".join(f"ALTER TABLE {t} ADD COLUMN {c} {d};\n" for t, c, d in STATS_ADDED_COLUMNS
                         if cols[t] and c not in cols[t])
        if alters or not set(STATS_TABLES) <= have:
            self.conn.executescript("BEGIN;\n" + STATS_SCHEMA + alters + "COMMIT;")

    def _migrate_r1(self) -> None:
        """Idempotent, add if missing: the schema-9 table and columns (one transaction). Rows of
        older files read NULL in the new columns: unknown."""
        have = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        cols = {t: {r["name"] for r in self.conn.execute(f"PRAGMA table_info({t})")}
                for t in {t for t, _c, _d in R1_ADDED_COLUMNS}}
        alters = "".join(f"ALTER TABLE {t} ADD COLUMN {c} {d};\n" for t, c, d in R1_ADDED_COLUMNS
                         if cols[t] and c not in cols[t])
        if alters or not set(R1_TABLES) <= have:
            self.conn.executescript("BEGIN;\n" + R1_SCHEMA + alters + "COMMIT;")

    def _migrate_workers(self) -> None:
        """Idempotent, add if missing: the schema-11 table and ``worker`` columns (one transaction).
        Rows of older files read NULL: written by one process."""
        have = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        cols = {t: {r["name"] for r in self.conn.execute(f"PRAGMA table_info({t})")}
                for t in {t for t, _c, _d in WORKER_COLUMNS}}
        alters = "".join(f"ALTER TABLE {t} ADD COLUMN {c} {d};\n" for t, c, d in WORKER_COLUMNS
                         if cols[t] and c not in cols[t])
        if alters or not set(WORKER_TABLES) <= have:
            self.conn.executescript("BEGIN;\n" + WORKER_SCHEMA + alters + "COMMIT;")
            if self.path != ":memory:":  # the schema's log frames: into the file now (best effort)
                with suppress(sqlite3.Error):
                    self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    # ------------------------------------------------------------------ worker processes (apab.observe.workers)
    def record_worker_stats(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Each worker's counters of the session (``obs_worker_stats``), replaced at once in one
        transaction. Never raises (logged); returns the rows written."""
        data = [tuple(r.get(c) for c in WORKER_STATS_COLUMNS) for r in rows]
        if not data:
            return 0
        marks = ",".join("?" * len(WORKER_STATS_COLUMNS))
        try:
            with self._db_lock:
                conn = self.conn
                self._begin(conn)
                try:
                    conn.executemany(f"INSERT OR REPLACE INTO obs_worker_stats ({','.join(WORKER_STATS_COLUMNS)}) "
                                     f"VALUES ({marks})", data)
                    self._commit(conn, "worker stats")
                except BaseException:
                    with suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                    raise
        except sqlite3.Error as exc:
            log.warning("observe.db: could not write the workers' counters (%s)", exc)
            return 0
        return len(data)

    def record_assignment(self, session_id: int, now_ms: int, opened: Iterable[Mapping[str, Any]],
                          ended: Mapping[str, str], *, end_all: str | None = None) -> None:
        """An assignment change, written at once in one transaction (pending rows - the panel
        decisions it relies on - are flushed first): the open rows of the relationships in
        ``ended`` (rid -> end_reason) end at ``now_ms``, then one row per ``opened`` mapping
        (relationship_id, worker, component, stratum, load, reason) starts; ``end_all``: every open
        row of the session ends with this reason (the session's end). Raises sqlite3.Error
        when it cannot be written (nothing of it is then)."""
        self.flush()
        cols = ("id", "session_id", "relationship_id", "worker", "component", "stratum", "load", "since_ms", "reason")
        rows = []
        with self._lock:
            for r in opened:
                rid = self._next_id["obs_assignment"]
                self._next_id["obs_assignment"] = self._aligned(rid + 1)
                rows.append((rid, int(session_id), str(r["relationship_id"]), int(r["worker"]), r.get("component"),
                             r.get("stratum"), r.get("load"), int(now_ms), r.get("reason")))
        rids = list(ended)
        with self._db_lock:
            conn = self.conn
            self._begin(conn)
            try:
                if end_all is not None:
                    conn.execute("UPDATE obs_assignment SET until_ms = ?, end_reason = ? WHERE session_id = ? AND "
                                 "until_ms IS NULL", (int(now_ms), str(end_all), int(session_id)))
                for i in range(0, len(rids), 500):
                    chunk = rids[i:i + 500]
                    conn.executemany("UPDATE obs_assignment SET until_ms = ?, end_reason = ? WHERE session_id = ? AND "
                                     "relationship_id = ? AND until_ms IS NULL",
                                     [(int(now_ms), str(ended[r]), int(session_id), r) for r in chunk])
                conn.executemany(f"INSERT INTO obs_assignment ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                                 rows)
                self._commit(conn, "assignment")
            except BaseException:
                with suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                raise

    def read_assignment(self, session_id: int, worker: int | None = None) -> dict[str, tuple[int, str | None]]:
        """The assignment in force (committed rows): rid -> (worker, stratum), of one worker or all."""
        sql = "SELECT relationship_id, worker, stratum FROM obs_assignment WHERE session_id = ? AND until_ms IS NULL"
        params: tuple[Any, ...] = (int(session_id),)
        if worker is not None:
            sql += " AND worker = ?"
            params += (int(worker),)
        return {str(r[0]): (int(r[1]), r[2]) for r in self.query(sql, params)}

    def last_followers(self, session_id: int) -> dict[str, int]:
        """rid -> the worker that followed it last in the session (the row in force, or the last
        one that ended: a relationship that left the universe stays with the process that holds
        its state - open positions, ground truth, the landscape's hour - until another takes it)."""
        rows = self.query("SELECT relationship_id, worker FROM obs_assignment WHERE session_id = ? "
                          "ORDER BY since_ms, id", (int(session_id),))
        return {str(r[0]): int(r[1]) for r in rows}

    def saved_state_rids(self) -> set[str]:
        """The relationships with state a worker restores at its start (a ground-truth row, an open
        virtual position): when no worker of the session followed them yet, worker 0 holds it."""
        out: set[str] = set()
        tables = {r[0] for r in self.query("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if "obs_rel_truth" in tables:
            out.update(str(r[0]) for r in self.query("SELECT rid FROM obs_rel_truth"))
        if "obs_vpositions" in tables:
            out.update(str(r[0]) for r in self.query("SELECT DISTINCT relationship_id FROM obs_vpositions "
                                                     "WHERE closed_ms IS NULL"))
        return out

    def close_worker_leftovers(self, session_id: int, worker: int, end_ms: int) -> dict[str, Any]:
        """What a worker process that died left open, closed now (by the coordinator when it sees
        the death, by the worker's next instance at its start): coverage at its last checkpoint
        (``crash``: a dead worker's time is never coverage), its universe rows and open gaps at
        ``end_ms`` (its last heartbeat), its windows at their last sighting (``restart``, as
        after a crash of one process) with their open suspensions ``lost``. Runs at once (pending
        rows are flushed first); never raises (logged); returns the rows closed per table and
        ``coverage_end_min_ms``, the earliest end given to its coverage (None: none was open)."""
        self.flush()
        w, sid, end = int(worker), int(session_id), int(end_ms)
        out: dict[str, Any] = {"coverage": 0, "windows": 0, "gaps": 0, "universe": 0, "coverage_end_min_ms": None}
        try:
            with self._db_lock:
                conn = self.conn
                self._begin(conn)
                try:  # (the earliest coverage end: the worker's down gap must start no later)
                    row = conn.execute("SELECT MIN(COALESCE(last_alive_ms, start_ms)) FROM obs_coverage WHERE "
                                       "end_ms IS NULL AND worker = ?", (w,)).fetchone()
                    out["coverage_end_min_ms"] = int(row[0]) if row and row[0] is not None else None
                    out["coverage"] = max(0, conn.execute(
                        "UPDATE obs_coverage SET end_ms = COALESCE(last_alive_ms, start_ms), end_reason = 'crash', "
                        "blip_ms = MIN(blip_ms, MAX(0, COALESCE(last_alive_ms, start_ms) - start_ms)) "
                        "WHERE end_ms IS NULL AND worker = ?", (w,)).rowcount)
                    conn.execute("UPDATE obs_window_suspensions SET outcome = 'lost' WHERE outcome = 'open' AND "
                                 "window_id IN (SELECT id FROM obs_windows WHERE closed_ms IS NULL AND worker = ?)", (w,))
                    out["windows"] = max(0, conn.execute(
                        "UPDATE obs_windows SET closed_ms = last_seen_ms, close_reason = 'restart', end_unseen = COALESCE(end_unseen, 0) "
                        "WHERE closed_ms IS NULL AND worker = ?", (w,)).rowcount)
                    out["gaps"] = max(0, conn.execute(
                        "UPDATE obs_gaps SET end_ms = MAX(start_ms, ?) WHERE end_ms IS NULL AND worker = ? AND "
                        "session_id = ?", (end, w, sid)).rowcount)
                    out["universe"] = max(0, conn.execute(
                        "UPDATE obs_universe SET valid_to_ms = MAX(valid_from_ms, ?) WHERE valid_to_ms IS NULL AND "
                        "valid_from_ms IS NOT NULL AND worker = ?", (end, w)).rowcount)
                    self._commit(conn, "worker leftovers")
                except BaseException:
                    with suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                    raise
        except sqlite3.Error as exc:
            log.warning("observe.db: could not close what worker %d left open (%s)", w, exc)
        return out

    def record_controller(self, session_id: int | None, rows: Iterable[Mapping[str, Any]]) -> int:
        """Buffer ``obs_controller`` rows (:func:`apab.observe.controller.decision_rows`); JSON
        columns may be given as mappings. Returns how many were buffered."""
        n = 0
        for row in rows:
            r = dict(row)
            for col in ("components", "signals"):
                if r.get(col) is not None and not isinstance(r[col], str):
                    r[col] = to_json(r[col])
            r["session_id"] = session_id
            self.insert("obs_controller", r)
            n += 1
        return n

    def record_eval_timing(self, row: Mapping[str, Any]) -> None:
        """Buffer one ``obs_eval_timing`` row (apab.observe.eval_timing)."""
        self.insert("obs_eval_timing", dict(row))

    def record_sweep(self, session_id: int | None, ts_ms: int, rid: str, gap: float | None, size: float | None,
                     book_age_ms: float | None) -> None:
        """Buffer one ``obs_sweep`` row (a non-finite gap is stored as NULL)."""
        g = float(gap) if gap is not None and math.isfinite(gap) else None
        self.insert("obs_sweep", {"session_id": session_id, "ts_ms": int(ts_ms), "rid": str(rid), "gap": g,
                                  "size": None if size is None else float(size),
                                  "book_age_ms": None if book_age_ms is None else int(book_age_ms)})

    def load_panel(self) -> dict[str, Any]:
        """The recorded panel: ``{"seed", "rates": {stratum: pi}, "decisions": {rid: (stratum, u, first_ms)}}``
        (buffered rows included)."""
        seed_rows = self.query("SELECT value FROM obs_meta WHERE key = 'panel_seed'")
        rates = {r["stratum"]: float(r["pi"]) for r in self.query("SELECT stratum, pi FROM obs_panel_rates")}
        decisions = {r["relationship_id"]: (r["stratum"], float(r["u"]), r["first_ms"], r["panel_key"])
                     for r in self.query("SELECT relationship_id, stratum, u, first_ms, panel_key FROM obs_panel")}
        seed = seed_rows[0]["value"] if seed_rows else None
        with self._lock:
            for r in self._buf.upserts.get("obs_panel_rates", {}).values():
                rates[r["stratum"]] = float(r["pi"])
            for r in self._buf.upserts.get("obs_panel", {}).values():
                decisions[r["relationship_id"]] = (r["stratum"], float(r["u"]), r.get("first_ms"), r.get("panel_key"))
            meta = self._buf.upserts.get("obs_meta", {}).get(("panel_seed",))
        if meta is not None:
            seed = meta["value"]
        return {"seed": seed, "rates": rates, "decisions": decisions}

    def save_panel(self, *, seed: str | None, rates: Mapping[str, float], decisions: Mapping[str, Any],
                   session_id: int | None, now_ms: int) -> None:
        """Buffer the panel's seed, rates (stratum -> pi) and decisions (rid -> Decision or
        (stratum, u, first_ms)). ``obs_panel_rates`` keeps the rate in force; every change of a
        rate or of the seed is also appended to ``obs_panel_rate_history`` (forced ones included)."""
        old_rates, old_seed = self._panel_rates_seed()
        if seed is not None and str(seed) != old_seed:
            self.upsert("obs_meta", {"key": "panel_seed", "value": str(seed)})
            self.insert("obs_panel_rate_history", {"set_ms": int(now_ms), "session_id": session_id, "stratum": None,
                                                   "pi": None, "prev_pi": None, "seed": str(seed),
                                                   "prev_seed": old_seed, "change": "seed"})
        current_seed = str(seed) if seed is not None else old_seed
        for stratum, pi in rates.items():
            prev = old_rates.get(str(stratum))
            self.upsert("obs_panel_rates", {"stratum": str(stratum), "pi": float(pi), "set_ms": int(now_ms),
                                            "session_id": session_id})
            if prev is None or float(pi) != prev:
                change = "new" if prev is None else ("raised" if float(pi) > prev else "lowered")
                self.insert("obs_panel_rate_history", {"set_ms": int(now_ms), "session_id": session_id,
                                                       "stratum": str(stratum), "pi": float(pi), "prev_pi": prev,
                                                       "seed": current_seed, "prev_seed": None, "change": change})
        for rid, d in decisions.items():
            stratum, u, first_ms, key = ((d.stratum, d.u, d.first_ms, d.key) if hasattr(d, "stratum")
                                         else (*tuple(d)[:3], tuple(d)[3] if len(d) > 3 else None))
            self.upsert("obs_panel", {"relationship_id": str(rid), "stratum": str(stratum), "u": float(u),
                                      "first_ms": first_ms, "session_id": session_id, "panel_key": key or None})

    def _panel_rates_seed(self) -> tuple[dict[str, float], str | None]:
        """The recorded rates (stratum -> pi) and seed, buffered rows included."""
        rates = {r["stratum"]: float(r["pi"]) for r in self.query("SELECT stratum, pi FROM obs_panel_rates")}
        seed_rows = self.query("SELECT value FROM obs_meta WHERE key = 'panel_seed'")
        seed = seed_rows[0]["value"] if seed_rows else None
        with self._lock:
            for r in self._buf.upserts.get("obs_panel_rates", {}).values():
                rates[r["stratum"]] = float(r["pi"])
            meta = self._buf.upserts.get("obs_meta", {}).get(("panel_seed",))
        return rates, (meta["value"] if meta is not None else seed)

    def close_crashed_coverage(self, *, exclude_session: int | None = None) -> int:
        """Close the coverage intervals a dead session left open at their ``last_alive_ms``
        (reason ``crash``; blips capped at the interval), and that session's open universe rows
        at the same time. Runs at once (pending rows are flushed first); returns the intervals
        closed (0 on failure, logged)."""
        if self.worker is not None:  # a worker: only what its own previous instance left open
            return 0  # (close_worker_leftovers, called by the runtime with the session and time)
        self.flush()
        skip = -1 if exclude_session is None else int(exclude_session)
        try:
            with self._db_lock:
                conn = self.conn
                conn.execute("BEGIN IMMEDIATE")
                try:
                    ends = conn.execute(
                        "SELECT session_id, worker, MIN(COALESCE(last_alive_ms, start_ms)), COUNT(*) FROM obs_coverage "
                        "WHERE end_ms IS NULL AND COALESCE(session_id, -2) != ? GROUP BY session_id, worker",
                        (skip,)).fetchall()
                    cur = conn.execute(
                        "UPDATE obs_coverage SET end_ms = COALESCE(last_alive_ms, start_ms), end_reason = 'crash', "
                        "blip_ms = MIN(blip_ms, MAX(0, COALESCE(last_alive_ms, start_ms) - start_ms)) "
                        "WHERE end_ms IS NULL AND COALESCE(session_id, -2) != ?", (skip,))
                    closed = max(0, cur.rowcount)
                    # each dead session's universe rows end at its latest coverage end. The intervals of
                    # a session dead for longer than the keep days can have rolled off (apab.observe.detail):
                    # then the latest covered instant their daily summary holds (obs_coverage_days.last_ms)
                    # inside the session's time says it
                    for sid, end in self._dead_universe_ends(conn, skip):
                        conn.execute("UPDATE obs_universe SET valid_to_ms = COALESCE(?, valid_from_ms) WHERE "
                                     "valid_to_ms IS NULL AND valid_from_ms IS NOT NULL AND session_id = ?", (end, sid))
                    conn.execute("COMMIT")
                except BaseException:
                    with suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                    raise
                ended = {int(r[0]): r[1] for r in conn.execute("SELECT id, ended_ms FROM obs_sessions")}
        except sqlite3.Error as exc:
            log.warning("observe.db: could not close the coverage intervals left open (%s)", exc)
            return 0
        waiting = [e for e in ends if not isinstance(ended.get(int(e[0]) if e[0] is not None else -1), int | float)]
        self._crash_ends = [*getattr(self, "_crash_ends", []), *waiting]  # their session ends next (one process)
        self._crash_gaps([e for e in ends if e not in waiting], ended)
        return closed

    @staticmethod
    def _dead_universe_ends(conn: sqlite3.Connection, skip: int) -> list[tuple[int, int | None]]:
        """(session, the end its open ``obs_universe`` rows get) for every session but ``skip`` that
        has such rows: the session's latest coverage end - among the intervals still in
        ``obs_coverage`` and, for those the detail roll-off moved to a file, the latest covered
        instant of ``obs_coverage_days`` after the session's start and not after the next
        session's (sessions do not overlap: such an instant is this session's) - else its start
        (None: no session row; the caller takes the row's own ``valid_from_ms``)."""
        sids = [int(r[0]) for r in conn.execute(
            "SELECT DISTINCT session_id FROM obs_universe WHERE valid_to_ms IS NULL AND valid_from_ms IS NOT NULL "
            "AND session_id != ?", (skip,))]
        if not sids:
            return []
        marks = ",".join("?" * len(sids))
        last = {int(sid): int(end) for sid, end in conn.execute(
            f"SELECT session_id, MAX(end_ms) FROM obs_coverage WHERE session_id IN ({marks}) GROUP BY session_id", sids)
            if end is not None}
        starts = [(int(i), int(t)) for i, t in conn.execute("SELECT id, started_ms FROM obs_sessions ORDER BY started_ms, id")
                  if t is not None]
        out: list[tuple[int, int | None]] = []
        for sid in sids:
            n = next((k for k, (i, _t) in enumerate(starts) if i == sid), None)
            if n is None:
                out.append((sid, last.get(sid)))
                continue
            started = starts[n][1]
            until = starts[n + 1][1] if n + 1 < len(starts) else None
            try:
                (rolled,) = conn.execute(
                    "SELECT MAX(last_ms) FROM obs_coverage_days WHERE last_ms > ? AND (? IS NULL OR last_ms <= ?)",
                    (started, until, until)).fetchone()
            except sqlite3.OperationalError:  # a file without the summary table
                rolled = None
            ends = [v for v in (last.get(sid), rolled) if v is not None]
            out.append((sid, max(ends) if ends else started))
        return out

    def _crash_gaps(self, ends: Iterable[Any], ended: Mapping[int, Any]) -> None:
        """One rule for every death (docs/observe_operations.md): the time between the end given to
        a dead process's coverage (its last checkpoint) and the end of its session is in a gap - a
        ``crash`` gap for the one process (or the coordinator's session as a whole), a
        ``worker_down`` gap with the worker's number for a worker process - so that it is neither
        covered nor unaccounted for."""
        n = 0
        for sid, worker, start, count in ends:
            end = ended.get(int(sid)) if sid is not None else None
            if start is None or not isinstance(end, int | float) or int(end) <= int(start):
                continue
            row: dict[str, Any] = {"session_id": int(sid), "kind": "crash" if worker is None else "worker_down",
                                   "start_ms": int(start), "end_ms": int(end),
                                   "detail": {"why": "session ended without a stop", "intervals": int(count)}}
            if worker is not None:
                row["worker"] = int(worker)
            self.insert("obs_gaps", row)
            n += 1
        if n:
            self.flush()

    def checkpoint_coverage(self, session_id: int, alive_ms: int,
                            overrides: Iterable[tuple[int, int, int]] = ()) -> None:
        """Every open interval of the session was alive at ``alive_ms`` (one statement), except
        ``overrides`` (id, last_alive_ms, blip_ms): intervals interrupted right now, or whose blips
        grew. Pending rows are flushed first. Never raises (logged)."""
        self.flush()
        rows = [(int(a), int(b), int(i)) for i, a, b in overrides]
        try:
            with self._db_lock:
                conn = self.conn
                self._begin(conn)
                try:
                    if self.worker is None:
                        conn.execute("UPDATE obs_coverage SET last_alive_ms = ? WHERE session_id = ? AND end_ms IS NULL",
                                     (int(alive_ms), int(session_id)))
                    else:  # never another worker's intervals: a dead worker's must not look alive
                        conn.execute("UPDATE obs_coverage SET last_alive_ms = ? WHERE session_id = ? AND end_ms IS NULL "
                                     "AND worker = ?", (int(alive_ms), int(session_id), self.worker))
                    conn.executemany("UPDATE obs_coverage SET last_alive_ms = ?, blip_ms = ? WHERE id = ? "
                                     "AND end_ms IS NULL", rows)
                    self._commit(conn, "coverage checkpoint")
                except BaseException:
                    with suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                    raise
        except sqlite3.Error as exc:
            log.warning("observe.db: coverage checkpoint failed (%s)", exc)

    def daily_done(self, day_ms: int) -> set[str]:
        """Relationships that already have their ``obs_rel_daily`` row for this UTC day (not one
        written with books never usable: a later session completes it)."""
        done = {r[0] for r in self.query("SELECT relationship_id FROM obs_rel_daily WHERE day_ms = ? AND "
                                         "COALESCE(json_extract(markets, '$[0].books_usable'), 1)", (int(day_ms),))}
        with self._lock:
            done.update(k[1] for k, row in self._buf.upserts.get("obs_rel_daily", {}).items() if k[0] == int(day_ms)
                        and '"books_usable":false' not in str(row.get("markets") or ""))
        return done

    def open_gap(self, session_id: int, kind: str, start_ms: int, detail: Mapping[str, Any]) -> int:
        gap_id = self.insert("obs_gaps", {"session_id": session_id, "kind": str(kind), "start_ms": int(start_ms),
                                          "detail": dict(detail)})
        assert gap_id is not None
        return gap_id

    def close_gap(self, gap_id: int, end_ms: int, detail: Mapping[str, Any] | None = None) -> None:
        fields: dict[str, Any] = {"end_ms": int(end_ms)}
        if detail is not None:
            fields["detail"] = dict(detail)
        self.update("obs_gaps", gap_id, fields)

    # ------------------------------------------------------------------ CLOB market-info cache
    def load_market_infos(self, condition_ids: Iterable[str] | None = None) -> dict[str, tuple[int, dict | None, str | None]]:
        """Every cached record (or those of ``condition_ids``): condition id -> (fetched_ms,
        payload or None, error or None), buffered ones included. An unreadable payload reads as
        None with an error."""
        out: dict[str, tuple[int, dict | None, str | None]] = {}
        sql = "SELECT condition_id, fetched_ms, payload, error FROM market_info"
        wanted = None if condition_ids is None else list(dict.fromkeys(condition_ids))
        chunks = [()] if wanted is None else [wanted[i:i + 500] for i in range(0, len(wanted), 500)]
        for chunk in chunks:
            where = f" WHERE condition_id IN ({','.join('?' * len(chunk))})" if wanted is not None else ""
            for r in self.query(sql + where, chunk):
                out[r["condition_id"]] = self._market_info(r["fetched_ms"], r["payload"], r["error"])
        with self._lock:
            pending = list(self._buf.upserts.get("market_info", {}).values())
        if wanted is not None:
            keep = set(wanted)
            pending = [r for r in pending if r["condition_id"] in keep]
        for r in pending:
            out[r["condition_id"]] = self._market_info(r["fetched_ms"], r.get("payload"), r.get("error"))
        return out

    @staticmethod
    def _market_info(fetched_ms: Any, payload: Any, error: Any) -> tuple[int, dict | None, str | None]:
        data: dict | None = None
        if payload is not None:
            try:
                parsed = json.loads(payload)
            except (TypeError, ValueError):
                parsed = None
            if isinstance(parsed, dict):
                data = parsed
            else:
                error = error or "unreadable cached payload"
        return int(fetched_ms), data, (str(error) if error is not None else None)

    def save_market_info(
        self, condition_id: str, fetched_ms: int, payload: Mapping[str, Any] | None, error: str | None
    ) -> None:
        self.upsert("market_info", {
            "condition_id": str(condition_id), "fetched_ms": int(fetched_ms),
            "payload": dict(payload) if payload is not None else None, "error": error,
        })

    # ------------------------------------------------------------------ windows
    def close_open_windows(self, reason: str) -> int:
        """Close every window still open in the file at its last_seen_ms (e.g. reason "restart":
        a previous run stopped without closing them). Pending rows are flushed first; runs at
        once. Never raises: returns the number closed (0 on failure, logged)."""
        self.flush()
        try:
            with self._db_lock:
                if self.worker is not None:  # a worker: its own windows only (the others' are alive)
                    self.conn.execute("UPDATE obs_window_suspensions SET outcome = 'lost' WHERE outcome = 'open' AND "
                                      "window_id IN (SELECT id FROM obs_windows WHERE closed_ms IS NULL AND worker = ?)",
                                      (self.worker,))
                    cur = self.conn.execute("UPDATE obs_windows SET closed_ms = last_seen_ms, close_reason = ?, end_unseen = COALESCE(end_unseen, 0) "
                                            "WHERE closed_ms IS NULL AND worker = ?", (str(reason), self.worker))
                    return max(0, cur.rowcount)
                cur = self.conn.execute(
                    "UPDATE obs_windows SET closed_ms = last_seen_ms, close_reason = ?, end_unseen = COALESCE(end_unseen, 0) WHERE closed_ms IS NULL",
                    (str(reason),),
                )
                n = max(0, cur.rowcount)
                # a suspension still open when the process stopped: the books never came back
                self.conn.execute("UPDATE obs_window_suspensions SET outcome = 'lost' WHERE outcome = 'open'")
                return n
        except sqlite3.Error as exc:
            log.warning("observe.db: could not close the windows left open (%s)", exc)
            return 0
