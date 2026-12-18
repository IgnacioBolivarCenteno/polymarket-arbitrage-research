"""Capacity probe (``apab.observe.probe*``): no network, fake feeds and canned results."""

from __future__ import annotations

import asyncio
import json
import random
import time
from pathlib import Path

import pytest

from apab.observe import probe
from apab.observe.probe_catalog import (
    CatMarket,
    assign_events,
    capped_universe,
    ordered_by_tier,
    take_share,
    tier_counts,
    tier_of,
)
from apab.observe.probe_experiments import mirror_compare, replay_cost, time_parsers
from apab.observe.probe_machine import offset_from_samples, parse_pmset_therm
from apab.observe.probe_metrics import FrameMeter, LagHistogram, close_reason_key
from apab.observe.probe_plan import (
    PLANS,
    Plan,
    Rule,
    estimate_seconds,
    hold_config,
    judge,
    worker_start_share,
)
from apab.observe.probe_report import (
    merge_load_rows,
    stage_row,
    thin_jsonl,
    token_load_summary,
    total_sample,
    write_report,
)
from apab.observe.probe_worker import FeedRunner

# ------------------------------------------------------------------------------ fakes


class FakeConn:
    def __init__(self) -> None:
        self.queue: asyncio.Queue = asyncio.Queue()
        self.sent: list[str] = []

    async def send(self, text: str) -> None:
        self.sent.append(text)

    async def close(self) -> None:
        pass

    def __aiter__(self):
        return self

    async def __anext__(self) -> str:
        return await self.queue.get()


def book(asset: str, ts: int, bids=(("0.40", "10"),), asks=(("0.42", "10"),)) -> dict:
    return {"event_type": "book", "asset_id": asset, "market": "m", "timestamp": str(ts), "hash": "h",
            "bids": [{"price": p, "size": s} for p, s in bids], "asks": [{"price": p, "size": s} for p, s in asks]}


def price_change(asset: str, ts: int, price: str = "0.41", size: str = "5", side: str = "BUY",
                 best_bid: str = "0.41", best_ask: str = "0.42") -> dict:
    return {"event_type": "price_change", "market": "m", "timestamp": str(ts),
            "price_changes": [{"asset_id": asset, "price": price, "size": size, "side": side,
                               "best_bid": best_bid, "best_ask": best_ask}]}


async def drain(runner: FeedRunner, conn: FakeConn, frames: int) -> None:
    for _ in range(200):
        if conn.queue.empty() and runner.feed.stats()["frames"] >= frames:
            return
        await asyncio.sleep(0)
    raise AssertionError("frames not processed")


def markets(n_per_tier=(40, 30, 30), events_of=3) -> list[CatMarket]:
    out = []
    k = 0
    for tier, n in enumerate(n_per_tier):
        for i in range(n):
            out.append(CatMarket(f"c{k:04d}", f"e{tier}-{i // events_of}", tier, f"y{k}", f"n{k}"))
            k += 1
    return out


# ------------------------------------------------------------------------------ lag and the meter


async def test_fake_feed_lag_percentiles_with_offset_correction():
    conn = FakeConn()

    async def connect(url):
        return conn

    runner = FeedRunner({"A": 2, "B": 0}, connect=connect, open_pause_s=0)
    wall = {"t": 1_000_000.0}
    runner.meter._wall_ms = lambda: wall["t"]
    runner.meter.offset_ms = 250.0  # the exchange clock runs 250 ms ahead of ours
    await runner.start()
    try:
        await runner.set_tokens(["A", "B"])
        conn.queue.put_nowait(json.dumps([book("A", 999_000), book("B", 999_000)]))
        await drain(runner, conn, 1)
        runner.sample()  # drop the dump interval
        # lags as received: 100, 200, ..., 1000 ms (local), exchange ts = local + offset - lag
        for i in range(1, 11):
            ts = int(wall["t"] + 250 - 100 * i)
            conn.queue.put_nowait(json.dumps(price_change("A", ts, size=str(5 + i))))
        await drain(runner, conn, 11)
        s = runner.sample()
    finally:
        await runner.stop()
    lag = s["lag_ms"]
    assert lag["n"] == 10
    assert lag["min"] == pytest.approx(100.0) and lag["max"] == pytest.approx(1000.0)
    assert 470 <= lag["p50"] <= 530  # 5% buckets
    assert 900 <= lag["p95"] <= 1000
    assert s["tokens"] == 2 and s["usable"] == 2
    assert s["tier_entries_s"][2] > 0 and s["tier_entries_s"][0] == 0  # all entries on A (tier 2)


def test_lag_histogram_quantiles_match_exact_within_bucket_width():
    rng = random.Random(1)
    values = [rng.lognormvariate(5, 1.5) - 30 for _ in range(5000)]
    h = LagHistogram()
    for v in values:
        h.add(v)
    s = sorted(values)
    for q in (0.5, 0.95, 0.99):
        exact = s[int(q * len(s)) - 1]
        assert abs(h.quantile(q) - exact) <= 0.06 * abs(exact) + 1.5
    h2 = LagHistogram.from_dict(json.loads(json.dumps(h.to_dict())))
    assert h2.summary() == h.summary()
    merged = LagHistogram()
    merged.merge(h)
    merged.merge(h2)
    assert merged.n == 10000 and merged.quantile(0.5) == h.quantile(0.5)


def test_meter_attributes_bytes_to_tokens_and_classifies_frames():
    clock = {"t": 0.0}
    m = FrameMeter({"A": 0, "B": 2}, wall_ms=lambda: 5000.0, mono=lambda: clock["t"])
    m.tee("ws", 0, "x" * 100)
    m.entry("A", 4000)
    m.entry("B", 4000)  # same timestamp: one lag sample per frame
    m.tee("ws", 0, '{"event_type":"new_market","id":"1"}')  # a duplicate broadcast (not forwarded)
    m.tee("ws", 1, "y" * 60)
    m.on_event({"event_type": "new_market"})  # the first copy, forwarded
    m.book_watch["B"] = -0.25
    m.tee("ws", 1, "z" * 40)
    m.book("B", 3000)
    m.tee("close", 1, {"reason": "no frame/PONG for more than 30s"})
    c = m.take()
    assert c["frames"] == 4 and c["bytes"] == 100 + 36 + 60 + 40
    assert m.load["A"][:2] == [1, 50.0] and m.load["B"][:2] == [2, 90.0]
    assert c["tier_bytes"] == [50, 0, 90]
    assert c["kind_bytes"]["custom"] == 96 and c["kind_frames"]["custom"] == 2 and c["kind_bytes"]["book"] == 40
    assert c["lag"].n == 1 and c["lag"].hi == 1000.0
    assert c["book_lag"].n == 1
    assert m.book_seen == [("B", 250.0, 40.0)] and not m.book_watch
    assert c["close_reasons"] == {"silent (pong timeout)": 1}
    assert close_reason_key("lost: boom; more") == "lost: boom"


# ------------------------------------------------------------------------------ saturation rule


def s(lag50=50.0, lag95=100.0, loop95=5.0, cpu=40.0):
    return {"lag_ms": {"p50": lag50, "p95": lag95}, "loop_ms": {"p95": loop95}, "cpu_pct": cpu}


def test_saturation_rule():
    rule = Rule()
    assert judge([s(), s(), s()], rule) == ("ok", "")
    # lag above 2 s twice and rising, CPU busy: saturated
    v, why = judge([s(lag95=2500, cpu=90), s(lag95=3000, cpu=92)], rule)
    assert v == "saturated" and "rising" in why
    # above the limit but falling: not (yet) saturated
    assert judge([s(lag95=3000, cpu=90), s(lag95=2500, cpu=90)], rule)[0] == "ok"
    # one interval above the limit only
    assert judge([s(lag95=100, cpu=90), s(lag95=3000, cpu=90)], rule)[0] == "ok"
    # event-loop delay alone
    assert judge([s(loop95=600)], rule)[0] == "saturated"
    # CPU above 95% with lag p50 above 1 s
    assert judge([s(cpu=97, lag50=1500, lag95=1800)], rule)[0] == "saturated"
    assert judge([s(cpu=97, lag50=200)], rule)[0] == "ok"
    # lag rising while CPU stays low: the network is the limit
    v, why = judge([s(lag95=2500, cpu=20), s(lag95=4000, cpu=25)], rule)
    assert v == "network_limited" and "CPU" in why
    # configurable
    assert judge([s(lag95=600, cpu=90), s(lag95=700, cpu=90)], Rule(lag_p95_ms=500))[0] == "saturated"
    # missing lag (no price changes) never triggers the lag rule
    assert judge([{"lag_ms": {"n": 0}, "loop_ms": {"p95": 1}, "cpu_pct": 99}] * 3, rule)[0] == "ok"


# ------------------------------------------------------------------------------ sampling and shards


def test_nested_stratified_sampling_is_deterministic_and_proportional():
    ms = markets((400, 300, 300))
    a = ordered_by_tier(ms, seed=7)
    b = ordered_by_tier(list(reversed(ms)), seed=7)
    assert a == b  # input order does not matter
    assert ordered_by_tier(ms, seed=8) != a
    prev: set[str] = set()
    for share in (0.02, 0.05, 0.1, 0.35, 0.7, 1.0):
        sample = take_share(a, share)
        ids = {m.condition_id for m in sample}
        assert prev <= ids  # nested
        prev = ids
        counts = tier_counts(sample)
        assert counts == [2 * round(share * 400), 2 * round(share * 300), 2 * round(share * 300)]
    first = take_share(a, 0.5)[:100]  # a prefix stays roughly stratified (interleaved tiers)
    assert all(abs(c - e) <= 4 for c, e in zip(tier_counts(first), (80, 60, 60), strict=True))
    assert len(take_share(a, 1.0)) == 1000
    capped = capped_universe(ms, 300, seed=7)
    assert len(capped) == 150 and tier_counts(capped) == [120, 90, 90]
    from apab.observe.probe_catalog import stratified_markets

    rng = random.Random(2)
    one = stratified_markets(ms, 50, rng)
    two = stratified_markets(ms, 50, rng, exclude={m.condition_id for m in one})
    assert len(one) == len(two) == 50 and tier_counts(one) == tier_counts(two) == [40, 30, 30]
    assert not {m.condition_id for m in one} & {m.condition_id for m in two}
    assert tier_of(None) == 0 and tier_of(999.99) == 0 and tier_of(1000) == 1 and tier_of(10_000) == 2


def test_events_are_never_split_across_workers_and_shards_are_balanced():
    ms = markets((400, 300, 300), events_of=5) + [CatMarket(f"big{i}", "BIG", 2, f"by{i}", f"bn{i}") for i in range(37)]
    for k in (2, 3, 4):
        owner = assign_events(ms, k, seed=3)
        assert owner == assign_events(list(reversed(ms)), k, seed=3)
        per_worker = [0] * k
        for m in ms:
            per_worker[owner[m.event_id]] += 2
        assert max(per_worker) - min(per_worker) <= 74  # at most one big event of imbalance
        sample = take_share(ordered_by_tier(ms, 3), 0.5)
        shards = [[m for m in sample if owner[m.event_id] == w] for w in range(k)]
        events = [{m.event_id for m in sh} for sh in shards]
        for i in range(k):
            for j in range(i + 1, k):
                assert not events[i] & events[j]
        assert sum(len(sh) for sh in shards) == len(sample)


# ------------------------------------------------------------------------------ mirror


def test_mirror_comparison_on_hand_made_books():
    yes_bids, yes_asks = [(0.40, 10), (0.39, 5)], [(0.42, 7), (0.45, 3)]
    no_bids = [(0.58, 7), (0.55, 3)]  # mirror of the YES asks
    no_asks = [(0.60, 10), (0.61, 5)]  # mirror of the YES bids
    r = mirror_compare(yes_bids, yes_asks, no_bids, no_asks)
    assert r == {"top": True, "top_price": True, "full": True}
    # a deeper level differs: top agrees, full does not
    r = mirror_compare(yes_bids, yes_asks, no_bids, [(0.60, 10), (0.62, 5)])
    assert r["top"] and not r["full"]
    # top size differs
    r = mirror_compare(yes_bids, yes_asks, [(0.58, 8), (0.55, 3)], no_asks)
    assert r["top_price"] and not r["top"]
    # top price differs by 0.01
    r = mirror_compare(yes_bids, yes_asks, [(0.57, 7), (0.55, 3)], no_asks)
    assert not r["top_price"] and r["top_diff"] == pytest.approx(0.01)
    # empty sides mirror each other; one-sided emptiness disagrees
    assert mirror_compare([], [], [], [])["full"]
    assert mirror_compare(yes_bids, [], [], no_asks)["full"]  # no asks on YES == no bids on NO
    r = mirror_compare(yes_bids, yes_asks, [], no_asks)
    assert not r["top_price"] and r["top_diff"] is None


# ------------------------------------------------------------------------------ planner


def test_stage_planner():
    shares = (2, 5, 10, 20, 35, 50, 70, 100)
    assert worker_start_share(shares, 10, 2) == 20
    assert worker_start_share(shares, 10, 3) == 20  # 30 -> the largest planned share not above it
    assert worker_start_share(shares, 20, 4) == 70
    assert worker_start_share(shares, 70, 2) == 100
    assert worker_start_share(shares, None, 2) == 2
    assert worker_start_share(shares, 5, 2) == 10  # at least the next step
    stages = [
        {"phase": "ramp", "workers": 1, "share": 10, "verdict": "kept_up"},
        {"phase": "ramp", "workers": 1, "share": 20, "verdict": "saturated"},
        {"phase": "workers", "workers": 2, "share": 20, "verdict": "kept_up"},
        {"phase": "workers", "workers": 2, "share": 35, "verdict": "kept_up"},
        {"phase": "workers", "workers": 3, "share": 35, "verdict": "kept_up"},
        {"phase": "workers", "workers": 3, "share": 50, "verdict": "saturated"},
    ]
    assert hold_config(stages, shares) == (2, 20)  # 2 processes at 35%, minus one step
    assert hold_config(stages[:1], shares) == (1, 5)
    assert hold_config([{"phase": "ramp", "workers": 1, "share": 2, "verdict": "kept_up"}], shares) == (1, 2)
    assert hold_config([{"phase": "ramp", "workers": 1, "share": 2, "verdict": "saturated"}], shares) is None
    est = estimate_seconds(PLANS["ramp"], 4)
    assert est["ramp"] >= 8 * 8 * 60 and est["workers"] > est["ramp"] and est["hold"] == 0
    assert estimate_seconds(PLANS["hold"], 4)["hold"] == 6 * 3600
    smoke = estimate_seconds(PLANS["smoke"], 2)
    assert sum(smoke.values()) < 8 * 60 and smoke["workers"] == 0


def test_plan_knobs_override_the_plan():
    args = probe.parse_args(["--plan", "smoke", "--shares", "50,10", "--stage-minutes", "2", "--hold-hours", "1",
                             "--no-experiments", "--lag-p95-ms", "900"])
    plan = probe.build_plan(args)
    assert plan.shares == (10.0, 50.0) and plan.stage_minutes == 2 and plan.hold_hours == 1
    assert not plan.experiments and plan.rule.lag_p95_ms == 900 and plan.max_tokens == 1000
    assert PLANS["smoke"].rule.lag_p95_ms == 2000  # the plan template is untouched
    assert probe.build_plan(probe.parse_args([])).name == "ramp"


# ------------------------------------------------------------------------------ the stage loop


class FakePool:
    """Answers a stage command with an ack, then one scripted sample per get()."""

    def __init__(self, k: int, script: list[dict], interval_s: float = 1.0):
        self.k = k
        self.script = list(script)
        self.out: list[tuple] = []
        self.interval_s = interval_s
        self.seq = 0

    def send(self, cmd):
        if cmd[0] == "stage":
            self.label = cmd[1]
            for w in range(self.k):
                self.out.append(("staged", w, {"stage": cmd[1], "tokens": 100, "subscribe_s": 0.1}))

    def get(self, timeout):
        if self.out:
            return self.out.pop(0)
        if not self.script:
            time.sleep(0.01)
            return None
        sample = self.script.pop(0)
        self.seq += 1
        for w in range(self.k):
            self.out.append(("sample", w, self.seq, self.label, 100.0, sample))
        return self.out.pop(0)

    def check(self):
        return {}

    def alive(self):
        return list(range(self.k))


def full_sample(lag95=100.0, cpu=50.0, frames=1000.0):
    h = LagHistogram()
    for v in (lag95 * 0.5, lag95 * 0.9, lag95):
        h.add(v)
    return {"frames_s": frames, "entries_s": 2 * frames, "books_s": 0.0, "bytes_s": 600 * frames,
            "mbit_s": 600 * frames * 8 / 1e6, "tier_bytes_s": [0, 0, 600 * frames], "tier_entries_s": [0, 0, frames],
            "kind_bytes_s": {"custom": 10}, "lag_ms": {"p50": lag95 * 0.5, "p95": lag95}, "book_lag_ms": {"n": 0},
            "dt_s": 1.0, "cpu_pct": cpu, "rss_mb": 100.0, "loop_ms": {"p50": 1.0, "p95": 2.0, "max": 3.0},
            "tokens": 100, "usable": 99, "sockets": 1, "connected": 1, "reconnects_total": 0, "opens": 0,
            "closes": 0, "close_reasons": {}, "pongs_s": 1.0, "lag_hist": h.to_dict()}


def _probe(tmp_path: Path, plan: Plan) -> probe.Probe:
    args = probe.parse_args(["--plan", "smoke"])
    p = probe.Probe(args, plan, "unused.db", tmp_path)
    p.catalog_tokens = 1000
    p.samples_fh = (tmp_path / "samples.jsonl").open("a")
    p._next_tick = float("inf")
    return p


def test_stage_ends_early_when_a_worker_saturates(tmp_path):
    plan = Plan("t", warmup_s=0.0, interval_s=1.0, stage_minutes=10.0)
    p = _probe(tmp_path, plan)
    p.phase = "ramp"
    script = [full_sample(), full_sample(lag95=2500, cpu=90), full_sample(lag95=4000, cpu=90)] + [full_sample()] * 50
    row = p.run_stage(FakePool(2, script), 20, plan.stage_minutes)
    assert row["verdict"] == "saturated" and "rising" in row["reason"]
    assert row["tokens"] == 200 and row["workers"] == 2 and row["market_share_pct"] == 20.0
    p.samples_fh.close()
    rows = [json.loads(x) for x in (tmp_path / "samples.jsonl").read_text().splitlines()]
    assert any(r["worker"] == "total" for r in rows) and all("lag_hist" not in r for r in rows)


def test_stage_keeps_up_and_is_aggregated(tmp_path):
    plan = Plan("t", warmup_s=0.0, interval_s=1.0, stage_minutes=0.004)
    p = _probe(tmp_path, plan)
    p.phase = "ramp"
    row = p.run_stage(FakePool(1, [full_sample()] * 3), 10, plan.stage_minutes)
    assert row["verdict"] == "kept_up" and row["judged_intervals"] == 3
    assert row["frames_s"] == 1000 and row["mbit_s"] == pytest.approx(4.8)
    assert row["usable_pct"] == 99.0 and row["lag_p95_ms"] == pytest.approx(100.0, rel=0.06)
    assert row["cpu_ms_per_1k_frames"] == pytest.approx(500.0)  # 50% of a core at 1,000 frames/s


def test_network_limited_stage(tmp_path):
    plan = Plan("t", warmup_s=0.0, interval_s=1.0, stage_minutes=10.0)
    p = _probe(tmp_path, plan)
    p.phase = "ramp"
    script = [full_sample(lag95=2500, cpu=20), full_sample(lag95=5000, cpu=22)] + [full_sample()] * 20
    row = p.run_stage(FakePool(1, script), 10, plan.stage_minutes)
    assert row["verdict"] == "network_limited"


# ------------------------------------------------------------------------------ aggregation and files


def test_total_sample_sums_workers_and_merges_lag():
    a, b = full_sample(lag95=100, cpu=40), full_sample(lag95=1000, cpu=80)
    t = total_sample({0: a, 1: b})
    assert t["frames_s"] == 2000 and t["cpu_pct"] == 120 and t["cpu_pct_max_worker"] == 80
    assert t["lag_ms"]["n"] == 6 and t["lag_ms"]["max"] == 1000
    assert t["tier_bytes_s"][2] == 1_200_000 and t["kind_bytes_s"]["custom"] == 20
    row = stage_row({"tokens": 50}, [], {}, 1000)
    assert row["judged_intervals"] == 0 and row["market_share_pct"] == 5.0


def test_token_load_summary_and_merge():
    rows = [(f"t{i}", i, 100.0 * i, 10.0, i % 3) for i in range(100)]
    merged = merge_load_rows([rows[:60], rows[50:]])
    assert len(merged) == 100
    assert dict((r[0], r[1]) for r in merged)["t55"] == 110
    tl = token_load_summary(rows, top_rows=5)
    assert tl["tokens"] == 100 and len(tl["heaviest"]) == 5 and tl["heaviest"][0]["token"] == "t99"
    assert 0 < tl["top_10pct_share_of_bytes"] < 1 and tl["top_1pct_share_of_bytes"] < tl["top_10pct_share_of_bytes"]
    assert sum(v["share_of_bytes"] for v in tl["tiers"].values()) == pytest.approx(1.0, abs=0.01)
    assert tl["tiers"]["<1k"]["silent_share"] == pytest.approx(1 / 34, abs=0.001)


def test_samples_are_thinned_under_the_cap(tmp_path):
    path = tmp_path / "samples.jsonl"
    lines = [json.dumps({"kind": "therm", "phase": "ramp"})]
    lines += [json.dumps({"kind": "interval", "phase": "ramp", "worker": 0, "pad": "x" * 100})] * 100
    lines += [json.dumps({"kind": "interval", "phase": "hold", "worker": 0, "pad": "x" * 100})] * 2000
    path.write_text("\n".join(lines) + "\n")
    info = thin_jsonl(path, 60_000)
    assert info["thinned"] and path.stat().st_size <= 60_000
    kept = [json.loads(x) for x in path.read_text().splitlines()]
    assert sum(1 for r in kept if r["phase"] == "ramp" and r["kind"] == "interval") == 100  # ramp rows all kept
    assert any(r["kind"] == "therm" for r in kept)
    assert thin_jsonl(path, 10_000_000) == {"thinned": False}


def canned_result(partial=False) -> dict:
    stage = {"phase": "ramp", "workers": 1, "share": 10, "tokens": 17000, "market_share_pct": 9.8,
             "verdict": "kept_up", "frames_s": 2500.0, "mbit_s": 12.5, "lag_p50_ms": 40, "lag_p95_ms": 120,
             "lag_max_ms": 900, "loop_p95_ms": 4, "cpu_pct_total": 55.0, "cpu_pct_max_worker": 55.0, "usable_pct": 99.1}
    return {
        "partial": partial, "seed": 1, "plan": {"name": "ramp"}, "started_utc": "2026-11-23T00:00:00Z",
        "finished_utc": "2026-11-23T02:00:00Z", "elapsed_s": 7200,
        "machine": {"hostname": "mac", "platform": "macOS-15", "python": "3.12.1", "memory_gb": 16.0,
                    "cpu": {"model": "Apple M4", "performance_cores": 4, "efficiency_cores": 6},
                    "power": {"source": "ac"}},
        "catalog": {"tokens": 172000, "markets": 86000, "tier_tokens": [29000, 65000, 78000]},
        "universe_tokens": 172000, "offset": {"offset_ms": 12.5, "uncertainty_ms": 40, "method": "bounds intersection"},
        "warnings": ["THE CATALOG IS OLD"],
        "stages": [stage, {**stage, "share": 20, "market_share_pct": 19.6, "verdict": "saturated",
                           "reason": "worker 0: lag p95 2500 -> 4000 ms (rising, above 2000 ms)"},
                   {**stage, "phase": "workers", "workers": 2, "share": 35, "market_share_pct": 34.3, "mbit_s": 40.1}],
        "hold": {"hours": 6, "workers": 2, "market_share_pct": 19.6, "verdict": "kept_up", "cpu_cost_change": 0.12},
        "experiments": {
            "mirror": {"markets": 300, "by_time": {"top_agree": 0.995, "full_agree": 0.97},
                       "by_update": {"top_agree": 0.99}, "markets_mostly_disagreeing": 2, "verdict": "mirror holds"},
            "one_side": {"saving": {"bytes": 0.41, "frames": 0.3, "entries": 0.5}, "paired_no_token_byte_share": 0.45,
                         "both_tokens": {"markets": 300}},
            "readd": {"ms_p50": 180, "ms_p95": 900, "bytes_p50": 3000, "missing": 0, "re_added": 500,
                      "no_book_within_s": 15},
            "custom": {"seconds": 180, "all_sockets_on": {"custom_bytes_s": 900, "custom_byte_share": 0.2, "custom_frame_share": 0.05, "sockets": 10},
                       "byte_saving": 0.18},
            "parsing": {"frames": 60000, "json_loads_ms_per_1k": 9.0, "parse_frame_ms_per_1k": 10.0,
                        "full_update_ms_per_1k": 40.0, "orjson_ms_per_1k": None,
                        "zstd": {"level_3": {"ratio": 8.0, "mb_s": 300}, "level_9": {"ratio": 9.5, "mb_s": 60}}},
            "solver": {"implication_2": {"none": {"ms_p50": 2.0}, "opportunity": {"ms_p50": 3.0}}},
            "broken": {"error": "boom"},
        },
        "token_load": {"tokens": 172000, "top_1pct_share_of_bytes": 0.3, "top_10pct_share_of_bytes": 0.8,
                       "tiers": {"<1k": {"share_of_bytes": 0.05, "tokens": 29000, "silent_share": 0.7}}},
        "crashes": [{"worker": 1, "error": "exited with code -9"}],
    }


def test_report_writer_on_a_canned_result():
    text = write_report(canned_result())
    assert text.startswith("# Capacity probe report\n")
    assert "PARTIAL" not in text
    assert "One process kept up with **9.8% of the market**" in text
    assert "At 19.6% it stopped: SATURATED" in text
    assert "With 2 processes: **34.3%**" in text
    assert "Hold of 6 h" in text and "12.0%" in text
    assert "THE CATALOG IS OLD" in text
    assert "top of book agrees 99.5% of the time" in text
    assert "saves 41.0% of bytes" in text
    assert "fresh book after 180 ms" in text
    assert "20.0% of bytes" in text and "changed by -18.0%" in text and "NO tokens carried 45.0%" in text
    assert "parse_frame 10.0 ms" in text and "zstd-9 9.5x" in text
    assert "implication_2 2.0 / 3.0" in text
    assert "broken: FAILED - boom" in text
    assert "Worker crashes" in text
    assert text.count("\n| ramp |") == 2
    partial = write_report(canned_result(partial=True))
    assert "PARTIAL" in partial.splitlines()[0]
    assert write_report({"partial": True}).startswith("# Capacity probe report (PARTIAL")  # nearly empty result


# ------------------------------------------------------------------------------ machine and parsing helpers


def test_clock_offset_from_whole_second_server_times():
    rng = random.Random(5)
    true_offset = 12_345.6  # exchange minus local, ms
    samples = []
    t = 1_700_000_000_000.0
    for _ in range(24):
        rtt = rng.uniform(20, 60)
        server_ms = t + rng.uniform(0, rtt) + true_offset
        samples.append((t, t + rtt, int(server_ms // 1000)))
        t += 137 + rtt
    est = offset_from_samples(samples)
    assert est["method"] == "bounds intersection"
    assert abs(est["offset_ms"] - true_offset) <= est["uncertainty_ms"] + 1e-6
    assert est["uncertainty_ms"] < 100
    bad = offset_from_samples([(0, 10, 5), (0, 10, 9)])  # contradictory
    assert bad["method"].startswith("min round trip")
    assert offset_from_samples([])["offset_ms"] is None


def test_pmset_therm_parsing():
    text = "Note: No thermal warning level has been recorded\n CPU_Scheduler_Limit \t= 100\n CPU_Speed_Limit \t= 72\n"
    assert parse_pmset_therm(text) == {"CPU_Scheduler_Limit": 100, "CPU_Speed_Limit": 72,
                                       "thermal_warning": "none recorded"}


async def test_parse_timing_and_replay_of_captured_frames():
    texts = [json.dumps(book("A", 1)), json.dumps(price_change("A", 2)), "PONG",
             json.dumps({"event_type": "new_market", "id": "x"})]
    out = time_parsers(texts * 10)
    assert out["frames"] == 40 and out["parse_frame_ms_per_1k"] >= 0
    assert out["zstd"] is None or out["zstd"]["level_9"]["ratio"] > 1
    secs = await asyncio.wait_for(replay_cost(texts * 10, ["A"]), 10)
    assert secs >= 0


def test_probe_files_on_interrupt(tmp_path, monkeypatch):
    """Ctrl-C during the run still writes every file, with the report marked partial."""
    db = tmp_path / "apab.db"
    import sqlite3

    conn = sqlite3.connect(db)
    conn.executescript("""
        CREATE TABLE events (event_id TEXT PRIMARY KEY, liquidity REAL);
        CREATE TABLE markets (condition_id TEXT PRIMARY KEY, data TEXT, event_id TEXT, yes_token_id TEXT,
                              no_token_id TEXT, active INTEGER, closed INTEGER, updated_at TEXT);
        INSERT INTO events VALUES ('e1', 50000), ('e2', 10);
        INSERT INTO markets VALUES ('c1', '{}', 'e1', 'y1', 'n1', 1, 0, '2026-01-01T00:00:00Z'),
                                   ('c2', '{"enable_order_book": false}', 'e2', 'y2', 'n2', 1, 0, '2026-01-01'),
                                   ('c3', '{}', 'e2', 'y3', 'n3', 1, 0, '2026-01-01T00:00:00Z'),
                                   ('c4', '{}', 'e2', 'y4', 'n4', 0, 1, '2026-01-01T00:00:00Z');
    """)
    conn.commit()
    conn.close()
    monkeypatch.setattr(probe, "measure_offset", lambda: {"offset_ms": None, "method": "test"})

    def interrupted(self):
        raise KeyboardInterrupt

    monkeypatch.setattr(probe.Probe, "ramp_and_workers", interrupted)
    out = tmp_path / "out"
    code = probe.main(["--plan", "smoke", "--db", str(db), "--out", str(out)])
    assert code == 1
    for name in ("machine.json", "samples.jsonl", "stages.json", "token_load.json", "experiments.json", "REPORT.md"):
        assert (out / name).exists(), name
    report = (out / "REPORT.md").read_text()
    assert "PARTIAL" in report and "THE CATALOG IS OLD" in report and "clock offset" in report
    machine = json.loads((out / "machine.json").read_text())
    assert machine["catalog"]["markets"] == 2 and machine["catalog"]["tier_tokens"] == [2, 0, 2]
    assert machine["partial"] is True


def test_the_probe_names_the_machine_neutrally_never_by_its_host_name():
    """The result folder and the report's "Machine:" line never use the host name (it can carry a
    person's name): ``mac`` / ``pc`` or ``--label``."""
    import socket

    from apab.observe.probe import parse_args, probe_label
    from apab.observe.probe_machine import default_label, machine_facts
    from apab.observe.probe_report import _machine_label

    assert default_label("darwin") == "mac" and default_label("linux") == "pc" and default_label("win32") == "pc"
    assert probe_label(parse_args([])) == default_label()
    assert probe_label(parse_args(["--label", "office box/2"])) == "office-box-2"
    facts = machine_facts("mac")
    assert facts["label"] == "mac" and "hostname" not in facts
    assert socket.gethostname() not in json.dumps({k: v for k, v in facts.items() if k == "label"})
    assert _machine_label({"label": "lab"}) == "lab"
    assert _machine_label({"hostname": "someones-laptop", "platform": "macOS-15"}) == "mac"  # older results
    assert _machine_label({"hostname": "someones-pc", "platform": "Linux-6"}) == "pc"
