"""Capacity probe: how much of the live market feed one process, and K processes, can follow on
this machine without falling behind, sustained over hours.

Run ``python -m apab.observe.probe --plan smoke`` (3 minutes) to check it works, then the
default ``--plan ramp`` or ``--plan hold``. How to read the output: ``docs/probe.md``.

Phases: preflight (open-file limit, machine facts, clock offset, catalog age) -> RAMP (one
worker process, nested stratified samples at growing shares, live adds) -> WORKERS (K = 2..max
processes, disjoint shards by event; only if one process saturated) -> side EXPERIMENTS
(mirror, one token per market, re-add cost, custom features, parsing, solver) -> HOLD (the
largest configuration that kept up, minus one step, for hours). Public market data only; it
reads no key, signs nothing and places no order. It stores no raw feed: only small result files.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import dataclasses
import json
import logging
import random
import signal
import sys
import time
import traceback
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from apab.observe import probe_experiments as px
from apab.observe.probe_catalog import (
    TIERS,
    capped_universe,
    load_catalog,
    ordered_by_tier,
    take_share,
    tier_counts,
)
from apab.observe.probe_machine import (
    default_label,
    machine_facts,
    measure_offset,
    raise_open_file_limit,
    thermal_sample,
)
from apab.observe.probe_plan import (
    PLANS,
    Plan,
    default_max_workers,
    estimate_seconds,
    fmt_duration,
    hold_config,
    judge,
    worker_start_share,
)
from apab.observe.probe_report import (
    hold_summary,
    merge_load_rows,
    stage_row,
    thin_jsonl,
    token_load_summary,
    total_sample,
    write_json,
    write_report,
)
from apab.observe.probe_worker import WorkerPool

log = logging.getLogger("apab.probe")

SAMPLES_CAP_BYTES = 3_000_000
CATALOG_MAX_AGE_H = 48.0


class Interrupted(KeyboardInterrupt):
    """SIGTERM: stop like Ctrl-C (write everything, mark the report partial)."""


def _utc_now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _say(msg: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m apab.observe.probe", description=__doc__.split("\n\n")[0])
    p.add_argument("--db", help="catalog database (default: general.db_path of config.toml, i.e. data/apab.db)")
    p.add_argument("--out", help="output folder (default: data/probe/<UTC time>-<label>/)")
    p.add_argument("--label", help="the machine's name in the results (default: mac on macOS, else pc; never the "
                                   "host name)")
    p.add_argument("--plan", choices=sorted(PLANS), default="ramp")
    p.add_argument("--seed", type=int, default=20261121)
    p.add_argument("--shares", help="comma-separated percentages of the universe, e.g. 2,5,10,20")
    p.add_argument("--stage-minutes", type=float)
    p.add_argument("--warmup-seconds", type=float)
    p.add_argument("--interval-seconds", type=float)
    p.add_argument("--max-tokens", type=int, help="cap the universe at a stratified sample of this many tokens")
    p.add_argument("--max-workers", type=int)
    p.add_argument("--hold-hours", type=float)
    p.add_argument("--experiment-seconds", type=float)
    p.add_argument("--per-socket", type=int, help="tokens per WebSocket (default 200, as production)")
    p.add_argument("--no-experiments", action="store_true")
    p.add_argument("--no-workers", action="store_true")
    p.add_argument("--lag-p95-ms", type=float)
    p.add_argument("--loop-p95-ms", type=float)
    p.add_argument("--log-level", default="WARNING")
    return p.parse_args(argv)


def probe_label(args: argparse.Namespace) -> str:
    """``--label`` made safe for a folder name, else :func:`default_label`."""
    raw = str(getattr(args, "label", None) or "").strip()
    safe = "".join(ch if ch.isalnum() or ch in "-_." else "-" for ch in raw).strip("-.")
    return safe or default_label()


def build_plan(args: argparse.Namespace) -> Plan:
    base = PLANS[args.plan]
    plan = dataclasses.replace(base, rule=dataclasses.replace(base.rule))
    if args.shares:
        plan.shares = tuple(sorted({float(x) for x in args.shares.split(",") if x.strip()}))
    for attr, val in (("stage_minutes", args.stage_minutes), ("warmup_s", args.warmup_seconds),
                      ("interval_s", args.interval_seconds), ("max_tokens", args.max_tokens),
                      ("max_workers", args.max_workers), ("hold_hours", args.hold_hours),
                      ("experiment_s", args.experiment_seconds), ("per_socket", args.per_socket)):
        if val is not None:
            setattr(plan, attr, val)
    if args.no_experiments:
        plan.experiments = False
    if args.no_workers:
        plan.workers = False
    if args.lag_p95_ms is not None:
        plan.rule.lag_p95_ms = args.lag_p95_ms
    if args.loop_p95_ms is not None:
        plan.rule.loop_p95_ms = args.loop_p95_ms
    return plan


class Probe:
    def __init__(self, args: argparse.Namespace, plan: Plan, db: str, out: Path):
        self.args, self.plan, self.db, self.out = args, plan, db, out
        self.seed = args.seed
        self.t0 = time.monotonic()
        self.result: dict[str, Any] = {"plan": plan.to_dict(), "seed": self.seed, "started_utc": _utc_now(),
                                       "partial": True, "warnings": [], "crashes": [], "outages": [],
                                       "stages": [], "experiments": {}}
        self.samples_fh = None
        self.pool: WorkerPool | None = None
        self.loads: list[list] = []
        self.offset_ms = 0.0
        self.universe: list = []
        self.catalog_tokens = 0
        self.phase = "preflight"
        self.last_total: dict[str, Any] | None = None
        self.stage_info = ""
        self._next_tick = 0.0
        self.expected_s = 0.0

    # ------------------------------------------------------------------ plumbing
    def warn(self, msg: str) -> None:
        self.result["warnings"].append(msg)
        _say(f"WARNING: {msg}")

    def row(self, data: dict[str, Any]) -> None:
        if self.samples_fh is not None:
            self.samples_fh.write(json.dumps(data, separators=(",", ":"), default=str) + "\n")
            self.samples_fh.flush()

    def tick(self) -> None:
        """Once a minute: a progress line and a thermal sample."""
        now = time.monotonic()
        if now < self._next_tick:
            return
        self._next_tick = now + 60
        th = thermal_sample()
        self.row({"kind": "therm", "t": _utc_now(), "phase": self.phase, **th})
        t = self.last_total or {}
        lag = (t.get("lag_ms") or {}).get("p95")
        _say(f"{self.phase} {self.stage_info} | {t.get('tokens', 0):,} tokens, {t.get('frames_s', 0):,.0f} frames/s, "
             f"{t.get('mbit_s', 0):.2f} Mbit/s, lag p95 {lag if lag is not None else 'n/a'} ms, "
             f"CPU {t.get('cpu_pct', 0):.0f}% | run {fmt_duration(now - self.t0)} of at most "
             f"{fmt_duration(self.expected_s)}" + (f" | therm {th}" if th else ""))

    # ------------------------------------------------------------------ main
    def run(self) -> int:
        self.out.mkdir(parents=True, exist_ok=True)
        self.samples_fh = (self.out / "samples.jsonl").open("a")
        try:
            self.preflight()
            self.ramp_and_workers()
            if self.plan.experiments:
                self.experiments()
            if self.plan.hold_hours > 0:
                self.hold()
            self.result["partial"] = False
        except KeyboardInterrupt:
            _say("stopped: writing what was gathered so far (the report is marked partial)")
        except Exception:
            self.warn("the probe failed: " + traceback.format_exc()[-1500:])
        finally:
            self.finish()
        return 0 if not self.result["partial"] else 1

    def preflight(self) -> None:
        self.phase = "preflight"
        self.result["open_files"] = raise_open_file_limit()
        machine = machine_facts(probe_label(self.args))
        self.result["machine"] = machine
        if machine.get("power", {}).get("on_battery"):
            self.warn("running on BATTERY: results may be throttled; plug the machine in")
        if self.plan.max_workers is None:
            self.plan.max_workers = default_max_workers(machine)
        cat = load_catalog(self.db)
        self.catalog_tokens = cat.token_count()
        age_h = None
        if cat.newest_update:
            try:
                ts = datetime.fromisoformat(cat.newest_update.replace("Z", "+00:00"))
                age_h = round((datetime.now(UTC) - ts).total_seconds() / 3600, 1)
            except ValueError:
                pass
        self.result["catalog"] = {"db": str(self.db), "markets": len(cat.markets), "tokens": self.catalog_tokens,
                                  "tier_tokens": tier_counts(cat.markets), "tiers": list(TIERS),
                                  "newest_update": cat.newest_update, "age_h": age_h}
        if age_h is None or age_h > CATALOG_MAX_AGE_H:
            self.warn(f"THE CATALOG IS OLD: newest market update {cat.newest_update} ({age_h} h ago, limit "
                      f"{CATALOG_MAX_AGE_H:g} h). Closed markets are still in it and new ones are missing: "
                      "run `apab catalog sync` first for numbers that match today's market")
        if not cat.markets:
            raise RuntimeError(f"no active open markets in {self.db}")
        self.universe = capped_universe(cat.markets, self.plan.max_tokens, self.seed)
        self.result["universe_tokens"] = 2 * len(self.universe)
        off = measure_offset()
        self.result["offset"] = off
        if off.get("offset_ms") is None:
            self.warn("clock offset against the exchange unknown (no reply from the CLOB /time endpoint): "
                      "lags are uncorrected")
        else:
            self.offset_ms = float(off["offset_ms"])
            if abs(self.offset_ms) > 1000:
                self.warn(f"this machine's clock is {self.offset_ms / 1000:+.1f} s off the exchange (corrected)")
        est = estimate_seconds(self.plan, self.plan.max_workers)
        self.expected_s = sum(est.values()) + 30
        _say(f"universe {2 * len(self.universe):,} of {self.catalog_tokens:,} tokens; clock offset "
             f"{self.result['offset'].get('offset_ms')} ms; expected duration at most {fmt_duration(self.expected_s)} "
             f"({', '.join(f'{k} {fmt_duration(v)}' for k, v in est.items() if v)}); output {self.out}")
        write_json(self.out / "machine.json", self._machine_doc())

    def _machine_doc(self) -> dict[str, Any]:
        r = self.result
        return {"machine": r.get("machine"), "open_files": r.get("open_files"), "offset": r.get("offset"),
                "catalog": r.get("catalog"), "universe_tokens": r.get("universe_tokens"), "plan": r.get("plan"),
                "seed": self.seed, "started_utc": r.get("started_utc"), "argv": sys.argv[1:]}

    # ------------------------------------------------------------------ pools and stages
    def _rows(self) -> list[tuple]:
        return [(m.condition_id, m.event_id, m.tier, m.yes, m.no) for m in self.universe]

    def _start_pool(self, k: int) -> WorkerPool:
        cfg = {"per_socket": self.plan.per_socket, "interval_s": self.plan.interval_s, "offset_ms": self.offset_ms,
               "log_level": self.args.log_level.upper()}
        pool = WorkerPool(k, self._rows(), self.seed, cfg)
        self.pool = pool
        ready: set[int] = set()
        deadline = time.monotonic() + 120
        while len(ready) < len(pool.alive()) and time.monotonic() < deadline:
            msg = pool.get(1.0)
            if msg is not None and msg[0] == "ready":
                ready.add(msg[1])
        self._record_crashes(pool, "start")
        return pool

    def _stop_pool(self) -> None:
        pool, self.pool = self.pool, None
        if pool is None:
            return
        loads = pool.stop()
        self.loads.extend(loads.values())

    def _record_crashes(self, pool: WorkerPool, stage: str) -> bool:
        new = False
        for w, why in pool.check().items():
            key = (pool.k, w, why)
            if key not in {(c["workers"], c["worker"], c["error"]) for c in self.result["crashes"]}:
                self.result["crashes"].append({"phase": self.phase, "stage": stage, "workers": pool.k, "worker": w,
                                               "error": why, "t": _utc_now()})
                self.warn(f"worker {w} of {pool.k} crashed during {stage}: {why.strip().splitlines()[-1][:200]}")
                new = True
        return new

    def run_stage(self, pool: WorkerPool, share: float, minutes: float, *, hold: bool = False) -> dict[str, Any]:
        plan = self.plan
        label = f"{self.phase}-k{pool.k}-{share:g}"
        pool.send(("stage", label, share / 100.0))
        staged: dict[int, dict] = {}
        hist: dict[int, list[dict]] = {}
        totals: list[dict] = []
        pending: dict[int, dict[int, dict]] = {}
        stage_t0: float | None = None
        outage_s = 0.0
        outage_since: float | None = None
        verdict, reason = None, ""
        first_bad: float | None = None
        hold_verdict, hold_reason = "kept_up", ""
        started = time.monotonic()
        length = plan.warmup_s + minutes * 60.0
        while verdict is None:
            msg = pool.get(1.0)
            if self._record_crashes(pool, label):
                verdict, reason = "worker_crashed", "see crashes"
                break
            now = time.monotonic()
            pct = f"{share:g}%"
            if stage_t0 is not None:
                self.stage_info = (f"k={pool.k} share {pct} | stage {fmt_duration(now - stage_t0)} of "
                                   f"{fmt_duration(length)}")
            else:
                self.stage_info = f"k={pool.k} share {pct} | subscribing"
            self.tick()
            if msg is not None and msg[0] == "staged":
                staged[msg[1]] = msg[2]
                if len(staged) >= len(pool.alive()) and stage_t0 is None:
                    stage_t0 = time.monotonic()
            elif msg is not None and msg[0] == "sample":
                _, wid, seq, st_label, since, s = msg
                in_stage = st_label == label and since is not None
                judged = in_stage and since - s["dt_s"] >= plan.warmup_s - 0.5
                self.row({"kind": "interval", "t": _utc_now(), "phase": self.phase, "stage": st_label,
                          "worker": wid, "seq": seq, "judged": judged,
                          **{k: v for k, v in s.items() if k != "lag_hist"}})
                if in_stage:
                    group = pending.setdefault(seq, {})
                    group[wid] = (s, judged)
                    if len(group) >= len(pool.alive()):
                        del pending[seq]
                        tot = total_sample({w: g[0] for w, g in group.items()})
                        self.last_total = tot
                        down = tot["sockets"] > 0 and tot["connected"] < 0.5 * tot["sockets"]
                        if down:
                            outage_s += plan.interval_s
                            if outage_since is None:
                                outage_since = now
                                self.result["outages"].append({"start": _utc_now(), "stage": label,
                                                               "connected": tot["connected"],
                                                               "sockets": tot["sockets"]})
                                self.warn(f"network outage? only {tot['connected']} of {tot['sockets']} sockets up; "
                                          "waiting it out")
                        elif outage_since is not None:
                            self.result["outages"][-1].update({"end": _utc_now(),
                                                               "seconds": round(now - outage_since)})
                            outage_since = None
                        is_judged = all(g[1] for g in group.values()) and not down
                        self.row({"kind": "interval", "t": _utc_now(), "phase": self.phase, "stage": label,
                                  "worker": "total", "seq": seq, "judged": is_judged,
                                  **{k: v for k, v in tot.items() if k != "lag_hist"}})
                        if is_judged:
                            totals.append(tot)
                if judged and not (self.last_total and self.last_total.get("connected", 1) <
                                   0.5 * self.last_total.get("sockets", 0)):
                    hist.setdefault(wid, []).append(s)
                    v, why = judge(hist[wid][-2:], plan.rule)
                    if v != "ok":
                        if hold:
                            if first_bad is None:
                                first_bad = (time.monotonic() - (stage_t0 or started)) / 3600
                                hold_verdict, hold_reason = v, f"worker {wid}: {why}"
                                self.warn(f"hold: {v} after {first_bad:.2f} h ({why}); the hold goes on")
                        else:
                            verdict, reason = v, f"worker {wid}: {why}"
            if outage_since is not None and now - outage_since > plan.max_outage_minutes * 60:
                verdict, reason = "outage", f"network down for more than {plan.max_outage_minutes:g} min"
            if verdict is None and stage_t0 is not None and now - stage_t0 >= length + outage_s:
                verdict = "kept_up" if totals else "too_short"
                if hold:
                    verdict, reason = (hold_verdict, hold_reason) if totals else ("too_short", "")
            if verdict is None and stage_t0 is None and now - started > 1800:
                verdict, reason = "too_short", "subscribing took more than 30 min"
        meta = {"phase": self.phase, "label": label, "workers": pool.k, "share": share,
                "tokens": sum(v.get("tokens", 0) for v in staged.values()),
                "subscribe_s": max((v.get("subscribe_s", 0) for v in staged.values()), default=None),
                "verdict": verdict, "reason": reason, "seconds": round(time.monotonic() - started)}
        row = stage_row(meta, totals, hist, self.catalog_tokens)
        if hold:
            row["_totals"] = totals
            row["first_trouble_after_h"] = None if first_bad is None else round(first_bad, 3)
        _say(f"stage {label}: {verdict}{' - ' + reason if reason else ''} ({row.get('tokens', 0):,} tokens, "
             f"{row.get('frames_s')} frames/s, {row.get('mbit_s')} Mbit/s, lag p95 {row.get('lag_p95_ms')} ms, "
             f"CPU {row.get('cpu_pct_total')}%)")
        return row

    def _add_stage(self, row: dict[str, Any]) -> None:
        self.result["stages"].append({k: v for k, v in row.items() if not k.startswith("_")})
        write_json(self.out / "stages.json", self.result["stages"])

    def ramp(self, k: int, shares: list[float], minutes: float, *, step_down_once: bool = False) -> float | None:
        """One pool of ``k`` workers through ``shares`` (ascending) until a stage fails; returns
        the largest share that kept up."""
        pool = self._start_pool(k)
        best = None
        tried_lower = False
        try:
            i = 0
            while i < len(shares):
                if not pool.alive():
                    break
                row = self.run_stage(pool, shares[i], minutes)
                self._add_stage(row)
                if row["verdict"] == "kept_up":
                    best = shares[i]
                    i += 1
                    continue
                lower = [s for s in self.plan.shares if s < shares[i]]
                if step_down_once and best is None and not tried_lower and lower and row["verdict"] == "saturated":
                    tried_lower = True
                    shares = [max(lower)]
                    i = 0
                    continue
                break
        finally:
            self._stop_pool()
        return best

    def ramp_and_workers(self) -> None:
        plan = self.plan
        shares = sorted(plan.shares)
        self.phase = "ramp"
        best1 = self.ramp(1, shares, plan.stage_minutes)
        self.result["single_best_share"] = best1
        last = next((s for s in reversed(self.result["stages"]) if s["phase"] == "ramp"), None)
        if not plan.workers or last is None:
            return
        if last["verdict"] == "kept_up" and last["share"] >= max(shares):
            _say("one process kept up with the whole universe: no worker phase needed")
            return
        if last["verdict"] == "network_limited":
            self.warn("the ramp stopped on the NETWORK, not on the CPU: more processes would not help, "
                      "so the worker phase is skipped")
            return
        if last["verdict"] != "saturated":
            self.warn(f"the ramp stopped with '{last['verdict']}' (not saturation): worker phase skipped")
            return
        self.phase = "workers"
        for k in range(2, max(2, plan.max_workers or 2) + 1):
            start = worker_start_share(shares, best1, k)
            todo = [s for s in shares if s >= start]
            bestk = self.ramp(k, todo, plan.stage_minutes, step_down_once=True)
            stages_k = [s for s in self.result["stages"] if s["phase"] == "workers" and s["workers"] == k]
            if bestk is not None and bestk >= max(shares):
                _say(f"{k} processes kept up with the whole universe: stopping the worker phase")
                break
            if stages_k and stages_k[-1]["verdict"] == "network_limited":
                self.warn(f"with {k} processes the NETWORK became the limit: stopping the worker phase")
                break

    # ------------------------------------------------------------------ experiments
    def experiments(self) -> None:
        self.phase = "experiments"
        self.last_total = None
        plan = self.plan
        rng = random.Random(f"{self.seed}:experiments")
        exp = self.result["experiments"]
        top = [m for m in self.universe if m.tier == 2]
        best1 = self.result.get("single_best_share") or min(plan.shares)
        mid = take_share(ordered_by_tier(self.universe, self.seed), best1 / 200.0)[:15_000]

        def run(name: str, fn) -> None:
            self.stage_info = name
            self.tick()
            _say(f"experiment {name} ...")
            t0 = time.monotonic()
            try:
                exp[name] = fn()
            except KeyboardInterrupt:
                exp[name] = {"error": "interrupted"}
                raise
            except Exception as exc:
                exp[name] = {"error": f"{type(exc).__name__}: {exc}"[:500],
                             "traceback": traceback.format_exc()[-1500:]}
            exp[name]["_seconds"] = round(time.monotonic() - t0, 1)
            write_json(self.out / "experiments.json", exp)

        es, off, ps = plan.experiment_s, self.offset_ms, plan.per_socket
        run("solver", lambda: px.run_solver(plan.solver_evals, self.seed))
        run("mirror", lambda: asyncio.run(px.run_mirror(rng.sample(top, min(plan.mirror_markets, len(top))), es,
                                                        off, ps)))
        run("one_side", lambda: asyncio.run(px.run_one_side(self.universe, plan.oneside_markets, es, rng, off, ps)))
        run("readd", lambda: asyncio.run(px.run_readd(self.universe, plan.oneside_markets, plan.readd_batches,
                                                      plan.readd_batch_tokens, rng, off, ps)))
        run("custom", lambda: asyncio.run(px.run_custom(self.universe, plan.custom_tokens, es, rng, off, ps)))
        run("parsing", lambda: asyncio.run(px.run_parsing(mid, plan.parse_capture_s, off, ps)))

    # ------------------------------------------------------------------ hold
    def hold(self) -> None:
        self.phase = "hold"
        cfg = hold_config(self.result["stages"], sorted(self.plan.shares))
        if cfg is None:
            self.warn("no stage kept up, so there is no configuration to hold")
            return
        k, share = cfg
        hours = self.plan.hold_hours
        _say(f"hold: {k} process(es) at {share:g}% for {hours:g} h")
        pool = self._start_pool(k)
        try:
            row = self.run_stage(pool, share, hours * 60.0, hold=True)
        finally:
            self._stop_pool()
        totals = row.pop("_totals", [])
        first_bad = row.pop("first_trouble_after_h", None)
        self._add_stage(row)
        hold_s = hours * 3600
        block_s = max(self.plan.interval_s, min(3600.0, hold_s / 4))
        per_block = max(1, round(block_s / self.plan.interval_s))
        blocks = []
        for i in range(0, len(totals), per_block):
            chunk = totals[i:i + per_block]
            b = stage_row({"block": len(blocks), "from_h": round(i * self.plan.interval_s / 3600, 2),
                           "tokens": chunk[0]["tokens"]}, chunk, {}, self.catalog_tokens)
            blocks.append({key: b.get(key) for key in ("block", "from_h", "judged_intervals", "frames_s", "mbit_s",
                                                       "lag_p50_ms", "lag_p95_ms", "lag_max_ms", "loop_p95_ms",
                                                       "cpu_pct_total", "cpu_ms_per_1k_frames", "usable_pct")})
        summary = hold_summary(blocks, row["verdict"], row.get("reason", ""), first_bad)
        summary.update({"hours": hours, "workers": k, "share": share, "tokens": row.get("tokens"),
                        "market_share_pct": row.get("market_share_pct"), "mbit_s": row.get("mbit_s")})
        self.result["hold"] = summary

    # ------------------------------------------------------------------ output
    def finish(self) -> None:
        try:
            self._stop_pool()
        except Exception:
            self.warn("stopping the workers failed: " + traceback.format_exc()[-500:])
        r = self.result
        low = [s for s in r["stages"] if s.get("usable_pct") is not None and s["usable_pct"] < 90]
        if low:
            self.warn(f"only {min(s['usable_pct'] for s in low):.0f}% of subscribed tokens had a usable book in some "
                      "stages: tokens of markets that closed since the catalog sync never get one (an old "
                      "catalog?), so the real load per tracked token is higher than the shares suggest")
        r["finished_utc"] = _utc_now()
        r["elapsed_s"] = round(time.monotonic() - self.t0)
        rows = merge_load_rows(self.loads)
        tl = token_load_summary(rows)
        tl["note"] = ("per token while it was subscribed, over the ramp, worker and hold phases; bytes of a "
                      "frame are split evenly over the tokens it touched")
        write_json(self.out / "token_load.json", tl)
        r["token_load"] = {k: v for k, v in tl.items() if k != "heaviest"}
        write_json(self.out / "stages.json", r["stages"])
        write_json(self.out / "experiments.json", r["experiments"])
        if self.samples_fh is not None:
            self.samples_fh.close()
            self.samples_fh = None
        r["samples_thinning"] = thin_jsonl(self.out / "samples.jsonl", SAMPLES_CAP_BYTES)
        doc = self._machine_doc()
        doc.update({"finished_utc": r["finished_utc"], "elapsed_s": r["elapsed_s"], "partial": r["partial"],
                    "warnings": r["warnings"], "crashes": r["crashes"], "outages": r["outages"],
                    "single_best_share": r.get("single_best_share"), "hold": r.get("hold"),
                    "samples_thinning": r["samples_thinning"]})
        write_json(self.out / "machine.json", doc)
        (self.out / "REPORT.md").write_text(write_report(r))
        total = sum(p.stat().st_size for p in self.out.iterdir() if p.is_file())
        _say(f"done{' (PARTIAL)' if r['partial'] else ''}: {self.out}/REPORT.md ({total / 1e6:.2f} MB in total)")


def _default_db() -> str:
    try:
        from apab.config import load_settings

        return load_settings().general.db_path
    except Exception:
        return "data/apab.db"


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=args.log_level.upper(), format="%(name)s: %(message)s")
    plan = build_plan(args)
    db = args.db or _default_db()
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    out = Path(args.out) if args.out else Path("data") / "probe" / f"{stamp}-{probe_label(args)}"

    def on_term(signum, frame):
        raise Interrupted()

    with contextlib.suppress(ValueError, AttributeError):  # not the main thread / no SIGTERM
        signal.signal(signal.SIGTERM, on_term)
    return Probe(args, plan, db, out).run()


if __name__ == "__main__":
    sys.exit(main())
