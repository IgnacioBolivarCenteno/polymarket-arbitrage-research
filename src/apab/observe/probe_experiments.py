"""Side experiments of the capacity probe, each a few minutes at a load far below saturation.

Live ones (public market channel only) run in the coordinator process with their own
``FeedRunner``; the solver timing is offline on synthetic books.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import statistics
import time
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from apab.observe.probe_catalog import TIERS, CatMarket, stratified_markets, tokens_of
from apab.observe.probe_metrics import percentile, rate_summary
from apab.observe.probe_worker import FeedRunner
from apab.polymarket.books import OrderBookStore
from apab.polymarket.ws import MarketFeed, parse_frame

log = logging.getLogger(__name__)

_EPS = 1e-6


def _tier_map(markets: Sequence[CatMarket]) -> dict[str, int]:
    return {t: m.tier for m in markets for t in m.tokens}


def _q(values: list[float], q: float, nd: int = 1) -> float | None:
    v = percentile(values, q)
    return None if v is None else round(v, nd)


async def _settle(runner: FeedRunner, timeout_s: float, want: float = 0.95, stable_s: float = 4.0) -> float:
    """Wait until ``want`` of the subscribed books are usable, or their number stopped growing
    for ``stable_s`` (tokens of markets that closed since the catalog was synced never get a
    book), or the timeout; returns seconds."""
    t0 = time.monotonic()
    last, since = -1, t0
    while time.monotonic() - t0 < timeout_s:
        n = len(runner.tokens)
        usable = sum(1 for t in runner.tokens if not runner.store.is_dirty(t))
        now = time.monotonic()
        if n and usable >= want * n:
            break
        if usable != last:
            last, since = usable, now
        elif usable > 0 and now - since >= stable_s:
            break
        await asyncio.sleep(0.5)
    return time.monotonic() - t0


# ------------------------------------------------------------------------------ a. mirror


def mirror_compare(yes_bids: Sequence[tuple[float, float]], yes_asks: Sequence[tuple[float, float]],
                   no_bids: Sequence[tuple[float, float]], no_asks: Sequence[tuple[float, float]]) -> dict[str, Any]:
    """Compare a YES book with the mirror of its NO book (a NO bid p, size s is a YES ask 1-p,
    size s; a NO ask p is a YES bid 1-p). Levels are (price, size), any order.

    Returns ``top`` (best bid and best ask equal in price and size, empty sides equal),
    ``top_price`` (prices only), ``full`` (every level equal) and, when the top prices differ,
    ``top_diff`` (the larger of the two sides' price differences)."""
    def norm(levels, flip: bool) -> dict[float, float]:
        out: dict[float, float] = {}
        for p, s in levels:
            if s > 0:
                k = round(1.0 - p if flip else p, 6)
                out[k] = out.get(k, 0.0) + s
        return out

    yb, ya = norm(yes_bids, False), norm(yes_asks, False)
    mb, ma = norm(no_asks, True), norm(no_bids, True)

    def best(d: dict[float, float], bid: bool) -> tuple[float, float] | None:
        if not d:
            return None
        p = max(d) if bid else min(d)
        return p, d[p]

    tops = [(best(yb, True), best(mb, True)), (best(ya, False), best(ma, False))]
    top_price = all((a is None) == (b is None) and (a is None or abs(a[0] - b[0]) < _EPS) for a, b in tops)
    top = top_price and all(a is None or abs(a[1] - b[1]) <= _EPS * max(1.0, a[1]) for a, b in tops)

    def same(x: dict[float, float], y: dict[float, float]) -> bool:
        return x.keys() == y.keys() and all(abs(x[k] - y[k]) <= _EPS * max(1.0, x[k]) for k in x)

    out: dict[str, Any] = {"top": top, "top_price": top_price, "full": same(yb, mb) and same(ya, ma)}
    if not top_price:
        one_empty = any((a is None) != (b is None) for a, b in tops)  # no price difference to give
        diffs = [abs(a[0] - b[0]) for a, b in tops if a is not None and b is not None]
        out["top_diff"] = None if one_empty or not diffs else round(max(diffs), 6)
    return out


def _levels(snap) -> list[tuple[float, float]]:
    return [(lv.price, lv.size) for lv in snap]


async def run_mirror(markets: Sequence[CatMarket], seconds: float, offset_ms: float,
                     per_socket: int = 200) -> dict[str, Any]:
    runner = FeedRunner(_tier_map(markets), per_socket=per_socket, custom=False)
    runner.meter.offset_ms = offset_ms
    store = runner.store
    pair_of: dict[str, CatMarket] = {t: m for m in markets for t in m.tokens}
    upd = {"n": 0, "top": 0, "top_price": 0, "full": 0}
    tim = {"n": 0, "top": 0, "top_price": 0, "full": 0}
    diffs: list[float] = []
    per_market: dict[str, list[int]] = {m.condition_id: [0, 0] for m in markets}  # [time samples, top agree]
    active = {"on": False}

    def compare(m: CatMarket) -> dict[str, Any] | None:
        if store.is_dirty(m.yes) or store.is_dirty(m.no):
            return None
        y, n = store.get(m.yes), store.get(m.no)
        if y is None or n is None:
            return None
        return mirror_compare(_levels(y.bids), _levels(y.asks), _levels(n.bids), _levels(n.asks))

    def on_frame_end(touched: set[str]) -> None:
        if not active["on"]:
            return
        seen = set()
        for t in touched:
            m = pair_of.get(t)
            if m is None or m.condition_id in seen:
                continue
            seen.add(m.condition_id)
            r = compare(m)
            if r is None:
                continue
            upd["n"] += 1
            for k in ("top", "top_price", "full"):
                upd[k] += r[k]

    runner.meter.on_frame_end = on_frame_end
    await runner.start()
    try:
        await runner.set_tokens(tokens_of(markets))
        settle = await _settle(runner, 60)
        active["on"] = True
        t_end = time.monotonic() + seconds
        while time.monotonic() < t_end:
            await asyncio.sleep(1.0)
            for m in markets:
                r = compare(m)
                if r is None:
                    continue
                tim["n"] += 1
                pm = per_market[m.condition_id]
                pm[0] += 1
                for k in ("top", "top_price", "full"):
                    tim[k] += r[k]
                pm[1] += r["top"]
                if r.get("top_diff") is not None:
                    diffs.append(r["top_diff"])
    finally:
        await runner.stop()

    def shares(d: dict[str, int]) -> dict[str, Any]:
        n = d["n"]
        return {"samples": n, **{f"{k}_agree": (round(d[k] / n, 4) if n else None) for k in ("top", "top_price", "full")}}

    persistent = sum(1 for a, b in per_market.values() if a >= 5 and b / a < 0.5)
    by_time, by_upd = shares(tim), shares(upd)
    top = by_time.get("top_agree")
    verdict = ("unknown (no settled pairs)" if top is None else
               "mirror holds: one token per market is enough" if top >= 0.99 and (by_upd.get("top_agree") or 0) >= 0.98
               else "mirror mostly holds: check the disagreements" if top >= 0.95 else
               "mirror does NOT hold well enough to drop the second token")
    return {"markets": len(markets), "seconds": seconds, "settle_s": round(settle, 1),
            "by_time": by_time, "by_update": by_upd,
            "top_price_diff_when_differing": {"p50": _q(diffs, 0.5, 4), "p95": _q(diffs, 0.95, 4), "n": len(diffs)},
            "markets_mostly_disagreeing": persistent, "verdict": verdict}


# ------------------------------------------------------------------------------ b. one-side traffic


async def run_one_side(universe: Sequence[CatMarket], n_markets: int, seconds: float, rng: random.Random,
                       offset_ms: float, per_socket: int = 200) -> dict[str, Any]:
    both = stratified_markets(universe, n_markets, rng)
    one = stratified_markets(universe, len(both), rng, exclude={m.condition_id for m in both})
    tiers = _tier_map(both) | _tier_map(one)
    ra = FeedRunner(tiers, per_socket=per_socket, custom=False)
    rb = FeedRunner(tiers, per_socket=per_socket, custom=False)
    for r in (ra, rb):
        r.meter.offset_ms = offset_ms
    await ra.start()
    await rb.start()
    try:
        await ra.set_tokens(tokens_of(both))
        await rb.set_tokens([m.yes for m in one])
        await asyncio.gather(_settle(ra, 60), _settle(rb, 60))
        ra.meter.take()
        rb.meter.take()
        before = {t: rec[1] for t, rec in ra.meter.load.items()}
        t0 = time.monotonic()
        await asyncio.sleep(seconds)
        dt = time.monotonic() - t0
        ca, cb = ra.meter.take(), rb.meter.take()
        no_tokens = {m.no for m in both}
        grown = {t: rec[1] - before.get(t, 0.0) for t, rec in ra.meter.load.items()}
    finally:
        await ra.stop()
        await rb.stop()

    def per_market(c: dict[str, Any], n: int) -> dict[str, Any]:
        s = rate_summary(c, dt)
        n = max(1, n)
        return {"markets": n, "frames_s_per_market": round(s["frames_s"] / n, 4),
                "entries_s_per_market": round(s["entries_s"] / n, 4), "bytes_s_per_market": round(s["bytes_s"] / n, 1),
                "total_bytes_s": s["bytes_s"]}

    a, b = per_market(ca, len(both)), per_market(cb, len(one))

    def saving(key: str) -> float | None:
        return round(1 - b[key] / a[key], 3) if a[key] else None

    total_a = sum(grown.values())
    paired = round(sum(v for t, v in grown.items() if t in no_tokens) / total_a, 3) if total_a else None
    return {"seconds": round(dt, 1), "both_tokens": a, "one_token": b,
            "paired_no_token_byte_share": paired,
            "tier_mix_markets": [sum(1 for m in both if m.tier == t) for t in range(len(TIERS))],
            "saving": {"frames": saving("frames_s_per_market"), "entries": saving("entries_s_per_market"),
                       "bytes": saving("bytes_s_per_market")},
            "note": "two random market sets of the same tier mix, measured at the same time, custom features "
                    "off on both; per-market load is heavy-tailed, so with a few hundred markets the two sets "
                    "differ by chance. paired_no_token_byte_share: within the two-token set, the share of "
                    "bytes attributed to the NO tokens (an estimate of the saving from the same markets)"}


# ------------------------------------------------------------------------------ c. re-add cost


async def run_readd(universe: Sequence[CatMarket], n_markets: int, batches: int, batch_tokens: int,
                    rng: random.Random, offset_ms: float, per_socket: int = 200,
                    wait_s: float = 15.0) -> dict[str, Any]:
    markets = stratified_markets(universe, n_markets, rng)
    runner = FeedRunner(_tier_map(markets), per_socket=per_socket, custom=False)
    runner.meter.offset_ms = offset_ms
    tokens = tokens_of(markets)
    tier = _tier_map(markets)
    missing = 0
    await runner.start()
    try:
        await runner.set_tokens(tokens)
        await _settle(runner, 60)
        for _ in range(batches):
            live = [t for t in tokens if not runner.store.is_dirty(t)]  # a dead token never re-dumps
            batch = rng.sample(live, min(batch_tokens, len(live)))
            bset = set(batch)
            await runner.set_tokens([t for t in tokens if t not in bset])
            await asyncio.sleep(2.0)
            now = time.monotonic()
            for t in batch:
                runner.meter.book_watch[t] = now
            await runner.set_tokens(tokens)
            t0 = time.monotonic()
            while runner.meter.book_watch and time.monotonic() - t0 < wait_s:
                await asyncio.sleep(0.1)
                runner.meter.take()  # closes the current frame, so its books are counted
            missing += len(runner.meter.book_watch)
            runner.meter.book_watch.clear()
    finally:
        await runner.stop()
    rows = runner.meter.book_seen
    per_tier = {}
    for t_idx, name in enumerate(TIERS):
        ms = [r[1] for r in rows if tier.get(r[0]) == t_idx]
        by = [r[2] for r in rows if tier.get(r[0]) == t_idx]
        per_tier[name] = {"n": len(ms), "ms_p50": _q(ms, 0.5), "ms_p95": _q(ms, 0.95),
                          "bytes_p50": _q(by, 0.5, 0), "bytes_p95": _q(by, 0.95, 0)}
    all_ms = [r[1] for r in rows]
    all_b = [r[2] for r in rows]
    return {"re_added": len(rows) + missing, "got_fresh_book": len(rows), "no_book_within_s": wait_s,
            "missing": missing, "ms_p50": _q(all_ms, 0.5), "ms_p95": _q(all_ms, 0.95),
            "bytes_p50": _q(all_b, 0.5, 0), "bytes_p95": _q(all_b, 0.95, 0),
            "bytes_mean": round(statistics.fmean(all_b)) if all_b else None, "per_tier": per_tier,
            "note": "unsubscribe a batch, wait 2 s, subscribe it again on the open sockets; time and bytes "
                    "until each token's fresh book dump (book bytes split evenly over the books of a frame)"}


# ------------------------------------------------------------------------------ d. custom features


async def run_custom(universe: Sequence[CatMarket], n_tokens: int, seconds: float, rng: random.Random,
                     offset_ms: float, per_socket: int = 200) -> dict[str, Any]:
    markets = stratified_markets(universe, max(1, n_tokens // 2), rng)
    tokens = tokens_of(markets)
    tiers = _tier_map(markets)
    per_socket = max(2, per_socket // 2 * 2)

    async def measure(groups: list[tuple[list[str], bool]]) -> dict[str, Any]:
        runners = [FeedRunner(tiers, per_socket=per_socket, custom=custom) for _, custom in groups]
        for r in runners:
            r.meter.offset_ms = offset_ms
            await r.start()
        try:
            for r, (toks, _) in zip(runners, groups, strict=True):
                await r.set_tokens(toks)
            await asyncio.gather(*(_settle(r, 60) for r in runners))
            for r in runners:
                r.meter.take()
            t0 = time.monotonic()
            await asyncio.sleep(seconds)
            dt = time.monotonic() - t0
            cs = [r.meter.take() for r in runners]
        finally:
            for r in runners:
                await r.stop()
        total_b = sum(c["bytes"] for c in cs)
        total_f = sum(c["frames"] for c in cs)
        cb = sum(c["kind_bytes"]["custom"] for c in cs)
        cf = sum(c["kind_frames"]["custom"] for c in cs)
        return {"sockets": sum(len(r.feed.health()["shards"]) for r in runners), "bytes_s": round(total_b / dt),
                "frames_s": round(total_f / dt, 1), "custom_bytes_s": round(cb / dt),
                "custom_frames_s": round(cf / dt, 2),
                "custom_byte_share": round(cb / total_b, 4) if total_b else None,
                "custom_frame_share": round(cf / total_f, 4) if total_f else None}

    all_on = await measure([(tokens, True)])
    one_on = await measure([(tokens[:per_socket], True), (tokens[per_socket:], False)]) if len(tokens) > per_socket \
        else None
    saving = None
    if one_on and all_on["bytes_s"]:
        saving = round(1 - one_on["bytes_s"] / all_on["bytes_s"], 3)
    return {"tokens": len(tokens), "seconds": seconds, "all_sockets_on": all_on, "one_socket_on": one_on,
            "byte_saving": saving,
            "note": "the two halves run one after the other, so market activity differs between them; "
                    "the custom share of the first half is the cleaner number"}


# ------------------------------------------------------------------------------ e. parsing


class _ReplayConn:
    def __init__(self, texts: list[str]):
        self._it = iter(texts)
        self.done = asyncio.Event()

    async def send(self, text: str) -> None:
        pass

    async def close(self) -> None:
        pass

    def __aiter__(self):
        return self

    async def __anext__(self) -> str:
        try:
            return next(self._it)
        except StopIteration:
            self.done.set()
            await asyncio.Event().wait()
            raise StopAsyncIteration from None


async def replay_cost(texts: list[str], tokens: list[str]) -> float:
    """Seconds the production feed takes to apply ``texts`` (one socket carrying all tokens)."""
    conn = _ReplayConn(texts)

    async def connect(url):
        return conn

    async def no_sleep(_s):
        await asyncio.Event().wait()

    feed = MarketFeed("wss://replay", OrderBookStore(), max_assets_per_connection=max(1, len(tokens)),
                      connect=connect, sleep=no_sleep, pong_timeout_s=1e9, ping_interval_s=1e6)
    await feed.set_assets(tokens)
    t0 = time.perf_counter()
    task = asyncio.create_task(feed.run())
    try:
        await conn.done.wait()
        return time.perf_counter() - t0
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def time_parsers(texts: list[str]) -> dict[str, Any]:
    """ms per 1,000 frames for ``json.loads``, ``parse_frame`` and (if importable) ``orjson``;
    zstd ratio and MB/s at levels 3 and 9."""
    n = max(1, len(texts))
    out: dict[str, Any] = {"frames": len(texts), "mb": round(sum(len(t) for t in texts) / 1e6, 2)}

    def per_k(fn) -> float:
        t0 = time.perf_counter()
        for t in texts:
            with contextlib.suppress(ValueError):
                fn(t)
        return round((time.perf_counter() - t0) * 1000.0 * 1000 / n, 2)

    out["json_loads_ms_per_1k"] = per_k(json.loads)
    out["parse_frame_ms_per_1k"] = per_k(parse_frame)
    try:
        import orjson  # optional: timed only when present
    except ImportError:
        out["orjson_ms_per_1k"] = None
    else:
        out["orjson_ms_per_1k"] = per_k(orjson.loads)
    try:
        import zstandard
    except ImportError:
        out["zstd"] = None
    else:
        raw = "\n".join(texts).encode()
        z: dict[str, Any] = {}
        for level in (3, 9):
            t0 = time.perf_counter()
            comp = zstandard.ZstdCompressor(level=level).compress(raw)
            dt = time.perf_counter() - t0
            z[f"level_{level}"] = {"ratio": round(len(raw) / max(1, len(comp)), 2),
                                   "mb_s": round(len(raw) / 1e6 / max(dt, 1e-9), 1)}
        out["zstd"] = z
    return out


async def run_parsing(markets: Sequence[CatMarket], capture_s: float, offset_ms: float,
                      per_socket: int = 200, max_frames: int = 300_000) -> dict[str, Any]:
    runner = FeedRunner(_tier_map(markets), per_socket=per_socket, custom=True)
    runner.meter.offset_ms = offset_ms
    runner.meter.capture = []
    runner.meter.capture_limit = max_frames
    tokens = tokens_of(markets)
    await runner.start()
    try:
        await runner.set_tokens(tokens)
        await asyncio.sleep(capture_s)
    finally:
        await runner.stop()
    texts = [t for _, t in runner.meter.capture or []]
    runner.meter.capture = None
    out = time_parsers(texts)
    out["tokens"] = len(tokens)
    out["capture_s"] = capture_s
    if texts:
        secs = await replay_cost(texts, tokens)
        out["full_update_ms_per_1k"] = round(secs * 1000.0 * 1000 / len(texts), 2)
        out["note"] = ("full_update = the production feed applying the captured frames (book dumps "
                       "included) to a fresh store, replayed as fast as possible on one socket")
    return out


# ------------------------------------------------------------------------------ f. solver


def _ladder(mid: float, tick: float, depth: int, rng: random.Random) -> tuple[list, list]:
    bids = [(round(mid - tick * (i + 1), 6), float(rng.choice((50, 100, 200, 500)))) for i in range(depth)]
    asks = [(round(mid + tick * (i + 1), 6), float(rng.choice((50, 100, 200, 500)))) for i in range(depth)]
    return [b for b in bids if 0 < b[0] < 1], [a for a in asks if 0 < a[0] < 1]


def solver_cases() -> dict[str, tuple[str, list[str], dict[str, list[float]]]]:
    """name -> (kind, constraints, {"none": YES mids, "opportunity": YES mids})."""
    p9, p37 = 9, 37
    return {
        "implication_2": ("cross_event", ["implies(A0, A1)"], {"none": [0.3, 0.6], "opportunity": [0.6, 0.4]}),
        "exclusion_2": ("cross_event", ["at_most_one(A0, A1)"], {"none": [0.3, 0.4], "opportunity": [0.6, 0.6]}),
        "ladder_5": ("intra_event", [f"implies(A{i}, A{i + 1})" for i in range(4)],
                     {"none": [0.1, 0.2, 0.3, 0.4, 0.5], "opportunity": [0.1, 0.2, 0.45, 0.3, 0.5]}),
        "partition_3": ("negrisk_partition", ["exactly_one(A0, A1, A2)"],
                        {"none": [1 / 3] * 3, "opportunity": [0.9 / 3] * 3}),
        "partition_9": ("negrisk_partition", [f"exactly_one({', '.join(f'A{i}' for i in range(p9))})"],
                        {"none": [1 / p9] * p9, "opportunity": [0.9 / p9] * p9}),
        "partition_37": ("negrisk_partition", [f"exactly_one({', '.join(f'A{i}' for i in range(p37))})"],
                         {"none": [1 / p37] * p37, "opportunity": [0.9 / p37] * p37}),
    }


def run_solver(evals: int, seed: int = 0) -> dict[str, Any]:
    """Offline timing of the production evaluator (book reading, gates and solver) per
    relationship kind; one book level changes between evaluations so nothing is cached."""
    from apab.arb.detector import RelationshipEvaluator
    from apab.config import Settings
    from apab.models import Market, Relationship, RelationshipKind, RelationshipMarket, Side

    rng = random.Random(seed)
    settings = Settings()
    end = (datetime.now(UTC) + timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    out: dict[str, Any] = {}
    for name, (kind, constraints, cases) in solver_cases().items():
        n = len(next(iter(cases.values())))
        neg = kind == "negrisk_partition"
        markets = {f"A{i}": Market(condition_id=f"A{i}", question=f"A{i}?", yes_token_id=f"A{i}-Y",
                                   no_token_id=f"A{i}-N", neg_risk=neg, event_id="E" if neg else f"E{i}",
                                   end_date=end, tick_size=0.001, min_order_size=5.0) for i in range(n)}
        rel = Relationship(id=name, kind=RelationshipKind(kind), title=name,
                           markets=[RelationshipMarket(alias=c, condition_id=c) for c in markets],
                           constraints=constraints)
        res: dict[str, Any] = {"markets": n}
        for case, mids in cases.items():
            store = OrderBookStore()
            for i, mid in enumerate(mids):
                bids, asks = _ladder(round(mid, 4), 0.001, 10, rng)
                store.apply_snapshot(f"A{i}-Y", bids, asks, min_order_size=5)
                store.apply_snapshot(f"A{i}-N", [(round(1 - p, 6), s) for p, s in asks],
                                     [(round(1 - p, 6), s) for p, s in bids], min_order_size=5)
            store.mark_feed_alive(store.tokens())
            ev = RelationshipEvaluator(rel, markets, settings)
            times: list[float] = []
            found = 0
            reason = ""
            for k in range(evals):
                tok = f"A{k % n}-Y"
                snap = store.get(tok)
                if snap and snap.bids:  # a change at the far end of the book: same prices, new state
                    far = snap.bids[-1]
                    store.apply_level(tok, Side.BUY, far.price, far.size + (1 if k % 2 else -1))
                store.mark_feed_alive(store.tokens())
                now_ms = int(time.time() * 1000)
                t0 = time.perf_counter()
                r = ev.evaluate(store, budget=100.0, now_mono=time.monotonic(), now_ms=now_ms)
                times.append((time.perf_counter() - t0) * 1000.0)
                found += r.opportunity is not None
                reason = r.reason
            res[case] = {"ms_p50": _q(times, 0.5, 3), "ms_p95": _q(times, 0.95, 3), "found": found,
                         "evals": evals, "last_reason": reason[:120]}
        out[name] = res
    return out
