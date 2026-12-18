"""A synthetic day of ``observe.db`` at a chosen size: the composition of the results
database without a real one.

Rows go through :class:`~apab.observe.store.ObservationStore` (the encoding the observer uses:
JSON columns, ids, indexes) with the shapes of the real writers' rows (recorder, landscape,
coverage, universe change log, controller, virtual positions, daily traits, sweep, timing) and
the dry run's rates (41 h, 14,000 relationships, 4 workers; from the dry run's export) scaled by ``relationships / 14,000``. What it cannot know is marked in
:data:`RATES` (``guess``); ``apab observe db-size`` on the observation machine replaces the guesses.

CLI: ``python -m apab.observe.dbday_bench OUT.db [--relationships 33200] [--hours 24]
[--position-age-days 0] [--json]``; prints ``apab observe db-size``'s table of the result.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
from pathlib import Path
from typing import Any

from apab.observe.dbsize import render, table_sizes
from apab.observe.store import ObservationStore

DRY_RUN_RELATIONSHIPS = 14_000
HOUR_MS = 3_600_000
DAY_MS = 24 * HOUR_MS

# Per day at the dry run's 14,000 relationships (scaled linearly with the relationships), and where
# each number comes from. "guess": not in the dry run's export; measure on the observation machine.
RATES: dict[str, tuple[float, str]] = {
    "windows": (113.6, "194 windows in 41 h"),
    "open_windows": (11.6, "4 workers x 2.9 open windows (dry run status)"),
    "sample_s": (1.0, "observe.sample_interval_s = 1 while the window's numbers move (upper bound)"),
    "ladder_change": (0.5, "guess: share of 30 s ladder ticks whose ladder changed (unchanged ones are not written)"),
    "flips": (62_700, "107,072 shed / re-add actions in 41 h (controller export)"),
    "levels": (3_000, "5,160 level rows in 41 h"),
    "gaps": (4_200, "7,177 gaps in 41 h (export)"),
    "landscape_share": (0.85, "guess: share of relationship-hours with an evaluation or a book move"),
    "silent_daily_share": (0.6, "guess: share of relationships with at least one silent hour a day"),
    "sweep_rows": (43_200, "guess: 0.5 sweep rows a second while relationships are out"),
    "eval_timing": (7_200, "one row a minute per process (5 processes)"),
}


def _hex(rng: random.Random, n: int) -> str:
    return "".join(rng.choice("0123456789abcdef") for _ in range(n))


def _token(rng: random.Random) -> str:
    return str(rng.randrange(10**76, 10**77))


def _signals(rng: random.Random, ts: int) -> dict[str, Any]:
    return {"ts_ms": ts, "lag_ms": rng.uniform(80, 400), "wait_ms": rng.uniform(0, 20),
            "loop_delay_p95_ms": round(rng.uniform(1, 40), 2), "backlog_age_ms": rng.uniform(5, 90),
            "cpu_pct": None, "frames_s": rng.uniform(5, 40)}


def build_day(path: str | Path, *, relationships: int = 33_200, hours: float = 24.0, start_ms: int = 1_795_574_400_000,
              position_age_days: float = 0.0, seed: int = 1, flush_every: int = 50_000) -> dict[str, Any]:
    """Write ``hours`` of synthetic recording into a NEW ``path``; returns the counts written."""
    p = Path(path)
    if p.exists():
        raise FileExistsError(p)
    rng = random.Random(seed)
    scale = relationships / DRY_RUN_RELATIONSHIPS
    days = hours / 24.0
    end_ms = start_ms + int(hours * HOUR_MS)
    store = ObservationStore(p)
    counts: dict[str, int] = {}

    def put(table: str, row: dict[str, Any]) -> int | None:
        counts[table] = counts.get(table, 0) + 1
        rid = store.insert(table, row)
        if sum(counts.values()) % flush_every == 0:
            store.flush()
        return rid

    sid = store.start_session(apab_version="0.0", settings={"observe": {"workers": 4}}, started_ms=start_ms)
    rids = [f"llm-{_hex(rng, 16)}" for _ in range(relationships)]
    conds = {r: [f"0x{_hex(rng, 64)}" for _ in range(rng.choice((2, 2, 2, 3, 4, 6)))] for r in rids}
    worker_of = {r: i % 4 for i, r in enumerate(rids)}

    def urow(rid: str, tracked: int) -> dict[str, Any]:
        cs = conds[rid]
        return {"relationship_id": rid, "kind": "implies", "stratum": "pair|llm:implies|t2", "k": len(cs),
                "event_id": str(rng.randrange(10**5, 10**6)), "event_liquidity": rng.uniform(1e3, 1e6),
                "event_volume": rng.uniform(1e3, 1e7), "panel": 1, "pi": 0.25, "panel_stratum": "pair|llm|t2",
                "panel_key": "implies:" + ",".join(sorted(cs)), "provenance": "llm:implies",
                "rel_created_ms": start_ms - 9 * DAY_MS, "markets_created_first_ms": start_ms - 40 * DAY_MS,
                "markets_created_last_ms": start_ms - 30 * DAY_MS, "tracked": tracked, "rel_status": "verified",
                "worker": worker_of[rid]}

    # the start: one universe row and one coverage interval per relationship
    for rid in rids:
        put("obs_universe", {**urow(rid, 1), "session_id": sid, "loaded_ms": start_ms, "valid_from_ms": start_ms})
        put("obs_coverage", {"session_id": sid, "relationship_id": rid, "start_ms": start_ms, "worker": worker_of[rid]})
        store.upsert("obs_panel", {"relationship_id": rid, "stratum": "pair|llm|t2", "u": rng.random(),
                                   "panel_key": "implies:" + ",".join(sorted(conds[rid])), "first_ms": start_ms,
                                   "session_id": sid})
    # windows, their samples, ladders, positions and marks
    n_windows = round(RATES["windows"][0] * scale * days)
    duration_ms = RATES["open_windows"][0] * DAY_MS / RATES["windows"][0]
    budgets = (10, 25, 50, 100, 250, 500, 1000, 2500, 5000)
    for _ in range(n_windows):
        rid = rng.choice(rids)
        opened = rng.randrange(start_ms, end_ms)
        closed = min(end_ms, opened + int(rng.expovariate(1 / duration_ms)))
        legs = {_token(rng): {"ask_age_ms": [rng.randrange(0, 900)], "lag_ms": 120, "state": "ok"} for _ in range(2)}
        wid = put("obs_windows", {
            "session_id": sid, "relationship_id": rid, "kind": "implies", "stratum": "pair|llm|t2", "k": 2,
            "opened_ms": opened, "last_seen_ms": closed, "closed_ms": closed, "close_reason": "gone",
            "observations": rng.randrange(1, 5000), "basket_sig": _hex(rng, 40), "open_cost": 97.1, "open_payout": 100.0,
            "open_profit": 2.9, "open_roi": 0.0299, "open_edge": 0.03, "open_profit_at_limits": 2.7,
            "open_book_age_ms": 310.0, "peak_profit": 3.4, "peak_roi": 0.035, "peak_ms": opened + 5000,
            "gate_failures": ["min_liquidity"], "strategy_ok": 0, "strategy_reason": "gate", "fee_checked": 1,
            "fee_info_age_s": 400.0, "traits": {"volume_24h": 12345.6, "liquidity": 4567.8, "tags": ["Politics"]},
            "open_gap": -0.029, "p_100ms": 2.9, "p_1s": 2.8, "p_10s": 2.1, "delays": {"100": [101, "open"]},
            "near_ms": {"0.01": 120000, "0.02": 40000}, "tw_profit": 2.5, "profit_usd_s": 2500.0,
            "observed_ms": closed - opened, "open_legs_meta": legs, "worker": worker_of[rid],
            "delay_ladders": {"100": [{"budget": b, "cost": 9.71, "payout": 10.0, "profit": 0.29, "roi": 0.0298,
                                       "legs": 2} for b in budgets]}})
        ts = opened
        while ts < closed:
            put("obs_samples", {"window_id": wid, "ts_ms": ts, "cost": round(rng.uniform(90, 99), 6), "payout": 100.0,
                                "profit": round(rng.uniform(1, 9), 6), "roi": rng.uniform(0.01, 0.1),
                                "book_age_ms": rng.uniform(0, 2000)})
            ts += int(1000 / RATES["sample_s"][0])
        ts = opened
        while ts < closed:
            if rng.random() < RATES["ladder_change"][0]:
                put("obs_ladders", {"window_id": wid, "ts_ms": ts, "ladder": [
                    {"budget": b, "cost": round(b * rng.uniform(0.95, 0.99), 6), "payout": round(b * 1.0, 6),
                     "profit": round(b * rng.uniform(0.01, 0.05), 6), "roi": round(rng.uniform(0.01, 0.05), 6),
                     "legs": 2} for b in budgets]})
            ts += 30_000
        vid = put("obs_vpositions", {"session_id": sid, "relationship_id": rid, "basket_sig": _hex(rng, 40),
                                     "opened_ms": opened, "window_id": wid,
                                     "holdings": {_token(rng): 103.2, _token(rng): 103.2}, "entry_cost": 97.1,
                                     "deadline_ms": opened + 20 * DAY_MS,
                                     "legs": {_token(rng): {"cid": conds[rid][0], "outcome": "YES", "fee_rate": 0.0}}})
        ts, age = opened, 0
        while ts < end_ms:  # 1 s for 5 min, then a minute for a day, then 15 min
            put("obs_vp_marks", {"vp_id": vid, "ts_ms": ts, "exit_value": rng.uniform(90, 99),
                                 "sellable_fraction": 1.0})
            step = 1000 if age < 300_000 else 60_000 if age < DAY_MS else 900_000
            ts, age = ts + step, age + step
    # older positions (a run some days old): marked every 15 min
    old = round(RATES["windows"][0] * scale * position_age_days)
    for _ in range(old):
        vid = put("obs_vpositions", {"session_id": sid, "relationship_id": rng.choice(rids), "opened_ms": start_ms - DAY_MS,
                                     "entry_cost": 97.1})
        for ts in range(start_ms, end_ms, 900_000):
            put("obs_vp_marks", {"vp_id": vid, "ts_ms": ts, "exit_value": rng.uniform(90, 99), "sellable_fraction": 1.0})
    # shed / re-add flips: a controller row, a universe row, a coverage row each
    open_cov: dict[str, int] = {}
    for _ in range(round(RATES["flips"][0] * scale * days)):
        ts = rng.randrange(start_ms, end_ms)
        rid = rng.choice(rids)
        shed = rng.random() < 0.53
        put("obs_controller", {"session_id": sid, "ts_ms": ts, "action": "shed" if shed else "readd", "rid": rid,
                               "panel_key": "implies:" + ",".join(sorted(conds[rid])), "score": rng.random(),
                               "value": rng.random(), "load": rng.random() / 100,
                               "components": {"value": {"gap": 0.04, "prior": 0.2}, "load": {"tokens": 4, "rate": 1.2}},
                               "level": "shed", "reason": "overload", "signals": _signals(rng, ts),
                               "worker": worker_of[rid]})
        put("obs_universe", {**urow(rid, 0 if shed else 1), "session_id": sid, "loaded_ms": ts, "valid_from_ms": ts})
        if shed:
            put("obs_coverage", {"session_id": sid, "relationship_id": rid, "start_ms": ts - 60_000, "end_ms": ts,
                                 "end_reason": "shed", "worker": worker_of[rid]})
        else:
            open_cov[rid] = ts
            put("obs_coverage", {"session_id": sid, "relationship_id": rid, "start_ms": ts, "last_alive_ms": ts,
                                 "worker": worker_of[rid]})
    for _ in range(round(RATES["levels"][0] * days)):
        ts = rng.randrange(start_ms, end_ms)
        put("obs_controller", {"session_id": sid, "ts_ms": ts, "action": "level", "level": "hold", "reason": "ok",
                               "signals": _signals(rng, ts), "worker": rng.randrange(4)})
    for _ in range(round(RATES["gaps"][0] * scale * days)):
        ts = rng.randrange(start_ms, end_ms)
        put("obs_gaps", {"session_id": sid, "kind": rng.choice(("lag", "lag", "socket_down", "feed_down")),
                         "start_ms": ts, "end_ms": ts + rng.randrange(1000, 60_000),
                         "detail": {"connections": 34, "down": 1, "max_down": 1, "lag_ms": 2400}, "worker": rng.randrange(4)})
    for _ in range(round(RATES["sweep_rows"][0] * scale * days)):
        put("obs_sweep", {"session_id": sid, "ts_ms": rng.randrange(start_ms, end_ms), "rid": rng.choice(rids),
                          "gap": rng.uniform(0, 0.1), "size": rng.uniform(1, 500), "book_age_ms": rng.randrange(0, 10**6)})
    for minute in range(start_ms, end_ms, 60_000):
        for w in range(round(RATES["eval_timing"][0] / 1440)):
            put("obs_eval_timing", {"session_id": sid, "minute_ms": minute, "evaluations": 93220, "first_evaluations": 3,
                                    "deferred": 0, "skips": 14825, "marks": 395424, "merged_p50": 2.0, "merged_p95": 16.0,
                                    "merged_max": 158, "interval_p50_ms": 266.5, "interval_p95_ms": 3552.1,
                                    "interval_max_ms": 24113.4, "eval_min_interval_ms": 0.0, "worker": w})
    # the landscape: a row per relationship-hour with activity; one daily row of silent hours
    for hour in range(start_ms, end_ms, HOUR_MS):
        for rid in rids:
            if rng.random() >= RATES["landscape_share"][0]:
                continue
            put("obs_landscape", {"relationship_id": rid, "hour_ms": hour, "evaluations": rng.randrange(1, 9000),
                                  "book_updates": rng.randrange(1, 20000), "opportunity_ms": 0,
                                  "best_profit": None, "usable_ms": 3_600_000, "gap_ms": 3_600_000, "nocover_ms": 0,
                                  "gap_min": round(rng.uniform(0, 0.3), 6), "gap_size_at_min": round(rng.uniform(1, 900), 4),
                                  "gap_mean": rng.uniform(0, 0.3), "gap_last": rng.uniform(0, 0.3),
                                  "below": {"0.05": [rng.randrange(0, 3_600_000), rng.randrange(1, 9)]}, "sessions": 1})
    day0 = start_ms - start_ms % DAY_MS
    for day in range(day0, end_ms, DAY_MS):
        for rid in rids:
            if rng.random() < RATES["silent_daily_share"][0]:
                put("obs_landscape_daily", {"relationship_id": rid, "day_ms": day, "hours": rng.randrange(1, 24),
                                            "usable_ms": 3_600_000, "gap_ms": 3_600_000, "nocover_ms": 0, "gap_min": 0.1,
                                            "gap_mean": 0.12, "gap_last": 0.11, "sessions": 1})
            markets = [{"condition_id": c, "volume": rng.uniform(1e3, 1e7), "volume_24h": rng.uniform(0, 1e5),
                        "liquidity": rng.uniform(1e2, 1e6), "event_liquidity": rng.uniform(1e3, 1e6),
                        "event_volume": rng.uniform(1e3, 1e7), "bid": 0.41, "ask": 0.43, "spread": 0.02,
                        "end_ms": start_ms + 30 * DAY_MS, "books_usable": True,
                        "yes_book": {"bids": [[0.41, 120.5], [0.4, 300.0], [0.39, 1000.0]],
                                     "asks": [[0.43, 80.0], [0.44, 210.0], [0.45, 900.0]], "age_ms": 1200},
                        "no_book": {"bids": [[0.57, 80.0], [0.56, 210.0]], "asks": [[0.59, 120.5], [0.6, 300.0]],
                                    "age_ms": 1200}} for c in conds[rid]]
            counts["obs_rel_daily"] = counts.get("obs_rel_daily", 0) + 1
            store.upsert("obs_rel_daily", {"day_ms": day, "relationship_id": rid, "session_id": sid, "ts_ms": day + 600_000,
                                           "k": len(markets), "markets": markets, "event_liquidity_min": 1000.0,
                                           "event_volume_min": 5000.0, "spread_max": 0.02, "days_to_resolution": 30.0,
                                           "tags": ["Politics", "Elections"], "gap": 0.05, "gap_age_ms": 1000})
        store.flush()
    store.end_session(sid, ended_ms=end_ms, reason="bench", counters={})
    store.flush()
    store.close()
    return counts


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m apab.observe.dbday_bench", description=__doc__.splitlines()[0])
    ap.add_argument("out")
    ap.add_argument("--relationships", type=int, default=33_200)
    ap.add_argument("--hours", type=float, default=24.0)
    ap.add_argument("--position-age-days", type=float, default=0.0,
                    help="older positions still open (days of openings), marked every 15 min")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    counts = build_day(a.out, relationships=a.relationships, hours=a.hours, position_age_days=a.position_age_days)
    rep = table_sizes(a.out)
    rep["rows_written"] = counts
    if a.json:
        print(json.dumps(rep, indent=1))
    else:
        for line in render(rep):
            print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())
