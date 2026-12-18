"""Stall benchmark of ``apab observe``: what blocks a worker's event loop, at worker size and
as the run grows, without a recording and without the network.

A synthetic catalog (negRisk partitions of realistic sizes over ``--markets`` markets: 2 tokens
each), the REAL pipeline of :class:`apab.observe.replay_bench.Replay` (feed frame parsing, book
store, evaluation passes, tick, flush, window and delay rechecks, health, status file, load
controller) on a virtual clock, fed with synthetic ``book`` and ``price_change`` frames
(consistent ``best_bid`` / ``best_ask``) on sockets of ``polymarket.ws_max_assets_per_connection``
tokens. Every scheduled job and every evaluation pass is timed one by one (wall clock), every
garbage collection too (``gc.callbacks``: generation, pause, the job it fell into), and once per
virtual ``--sample-every`` minutes the state sizes are written (tracked objects, open windows,
the stores' sizes) with a timed ``gc.collect()`` of each generation. What grows with the run is
SHOWN by the report's rows, not guessed.

    python -m apab.observe.stall_bench WORK [--markets 15000] [--minutes 60] [--frames-per-s 300]
           [--set SECTION.KEY=JSON] [--freeze] [--json out.json]

The virtual frame rate is lower than a live worker's (5,000 frames a second) so that hours pass in
minutes; the allocation rate per real second, which decides how often the collector runs, is
the replay's own (as fast as it goes) and is reported as frames per full collection.
"""

from __future__ import annotations

import argparse
import gc
import json
import logging
import os
import random
import sys
import time
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from apab.observe.replay_bench import Replay, rss_mb

log = logging.getLogger(__name__)

END = "2030-01-01T00:00:00Z"
START_MS = 1_800_000_000_000  # virtual start (a fixed instant: the same run gives the same rows)


def synthetic_catalog(path: str | os.PathLike[str], markets: int, *, seed: int = 1, copies: float = 1.0
                      ) -> dict[str, int]:
    """A catalog of negRisk events (one partition each) with ``markets`` markets in total, sizes
    2..40 (mean about 4.7, as a live worker's 15,300 markets over 3,200 relationships).
    ``copies`` > 1: about that many relationships per event over the same markets (ids ``-c<k>``),
    so relationships share tokens as the real catalog's do (8,500 on 34,000 tokens: about 2.4)."""
    from apab.models import (  # noqa: PLC0415
        Event,
        Market,
        Relationship,
        RelationshipKind,
        RelationshipMarket,
        RelationshipStatus,
    )
    from apab.storage.db import Database  # noqa: PLC0415

    rng = random.Random(seed)
    db = Database(path)
    evs, mks, rels = [], [], []
    e = n = 0
    while n < markets:
        eid = f"E{e:05d}"
        k = min(markets - n, max(2, min(40, int(rng.expovariate(1 / 2.7)) + 2)))
        if k < 2:
            break
        evs.append(Event(event_id=eid, slug=eid.lower(), title=f"synthetic event {e}", neg_risk=True,
                         liquidity=1000.0 + rng.random() * 1e5, volume=rng.random() * 1e6, closed=False,
                         tags=("Politics",)))
        cids = []
        for j in range(k):
            cid = f"0x{e:05d}{j:02d}"
            cids.append(cid)
            mks.append(Market(condition_id=cid, question=f"Will outcome {j} of event {e} happen?",
                              yes_token_id=f"{e:05d}{j:02d}1{e * 7919 + j:012d}",
                              no_token_id=f"{e:05d}{j:02d}2{e * 7919 + j:012d}", event_id=eid, neg_risk=True,
                              end_date=END, accepting_orders=True, created_at="2026-01-01T00:00:00Z",
                              description="synthetic rules " * 20))
        extra = 0 if copies <= 1.0 else int(copies - 1.0) + (rng.random() < (copies - 1.0) % 1.0)
        for copy_i in range(1 + extra):
            rels.append(Relationship(id=f"part-{eid}" + (f"-c{copy_i}" if copy_i else ""),
                                     kind=RelationshipKind.NEGRISK_PARTITION, title=eid,
                                     markets=[RelationshipMarket(f"m{i}", c) for i, c in enumerate(cids)],
                                     constraints=[f"exactly_one({', '.join(f'm{i}' for i in range(len(cids)))})"],
                                     status=RelationshipStatus.VERIFIED, verification={"event_id": eid}))
        n += k
        e += 1
    db.upsert_events(evs)
    db.upsert_markets(mks)
    for r in rels:
        db.save_relationship(r)
    db.close()
    return {"events": len(evs), "markets": len(mks), "relationships": len(rels)}


class _Book:
    """One market's synthetic YES book (price cents -> size; the NO book is its mirror), for
    consistent frames: its top is about the market's probability, one cent each side."""

    __slots__ = ("bids", "asks")

    def __init__(self, rng: random.Random, depth: int, mid: int):
        mid = max(2, min(98, mid))
        self.bids = {mid - 1 - i: float(rng.randint(5, 5000)) for i in range(depth) if mid - 1 - i > 0}
        self.asks = {mid + 1 + i: float(rng.randint(5, 5000)) for i in range(depth) if mid + 1 + i < 100}


def _mirror(side: Mapping[int, float]) -> dict[int, float]:
    """The NO side of a YES side (price p -> 100 - p)."""
    return {100 - p: q for p, q in side.items()}


def _levels(side: Mapping[int, float]) -> list[dict[str, str]]:
    return [{"price": f"{p / 100:.2f}", "size": f"{s:g}"} for p, s in side.items()]


class StallBench(Replay):
    """:class:`Replay` on synthetic frames, every job and collection timed one by one."""

    def __init__(self, work_dir: str | os.PathLike[str], *, minutes: float, frames_per_s: float,
                 overrides: Mapping[str, Mapping[str, Any]] | None = None, depth: int = 12, seed: int = 0,
                 sample_every_min: float = 10.0, changes_per_frame: int = 3,
                 reload_s: float = 300.0):
        work = Path(work_dir)
        super().__init__(work / "no-archive", work / "apab.db", work, seconds=minutes * 60.0, overrides=overrides)
        self.frames_per_s = float(frames_per_s)
        self.depth = depth
        self.rng = random.Random(seed)
        self.sample_every_ms = int(sample_every_min * 60_000)
        self.changes_per_frame = changes_per_frame
        self.calls: dict[str, list[tuple[int, float]]] = {}  # job -> (virtual ms, wall s) per call
        self.gcs: list[dict[str, Any]] = []
        self.samples: list[dict[str, Any]] = []
        self._job: str | None = None
        self._gc_t0: float | None = None
        self._gc_s = 0.0  # every collection's pause so far (a call's own work = its time less this)
        self.reload_s = float(reload_s)

    # -------------------------------------------------------------- setup (no archive)
    def _meta(self) -> tuple[int, dict[str, Any]]:
        return START_MS, {"settings": {}, "market_info": {}, "universe": {}, "markets": {}}

    def _build(self) -> None:
        super()._build()
        rt = self.rt
        tokens = sorted(rt.subscribed)
        feed, store, now = self.feed, rt.store, self.vc.mono()
        size = max(1, int(self.settings.polymarket.tokens_per_socket))
        self.token_shard: dict[str, int] = {}
        order = list(rt._feed_tokens(tokens))
        for n, i in enumerate(range(0, len(order), size)):
            shard = self._shard(n)
            assets = order[i:i + size]
            for tok in assets:
                shard.assets[tok] = None
                feed._shard_of[tok] = shard
                self.token_shard[tok] = n
            store.join_feed_group(assets, shard)
            shard.last_frame_mono = now
            feed._reset_lag(shard)
            shard.connected = True
            shard.connected_at = now
            store.set_group_up(shard, True)
        mine = set(order)
        self.pairs = {cid: (m.yes_token_id, m.no_token_id) for cid, m in sorted(rt.universe.markets.items())
                      if m.yes_token_id in mine and m.no_token_id in mine} if rt.universe is not None else {}
        self.cids = list(self.pairs)
        self.books: dict[str, _Book] = {}
        for ev in rt.evaluators.values():  # a partition's YES prices about sum to 1 (no free money)
            cids = [m.condition_id for m in ev.markets.values() if m.condition_id in self.pairs]
            w = [self.rng.expovariate(1.0) for _ in cids]
            for cid, x in zip(cids, w, strict=True):
                self.books.setdefault(cid, _Book(self.rng, self.depth, round(100 * x / sum(w))))
        for cid in self.cids:
            self.books.setdefault(cid, _Book(self.rng, self.depth, 50))
        self.order = order
        from apab.observe.replay_bench import _Job  # noqa: PLC0415

        for j in self.jobs:
            j.run = self._timed(j.name, j.run)
        # the parts of the tick and of the status job, each by itself
        for attr, name in (("_coverage_tick", "tick.coverage"), ("_check_startup", "tick.startup"),
                           ("_check_overload", "tick.overload"), ("_fan_out_usability", "tick.usability"),
                           ("_check_feed", "tick.feed"), ("_check_archive", "tick.archive")):
            self._wrap(rt, attr, name)
        self._wrap(rt.gc_freeze, "maybe", "tick.gc")
        if rt.observer is not None:
            self._wrap(rt.observer, "tick", "tick.observer")
            for hook, name in ((getattr(rt.observer, "landscape", None), "tick.landscape"),
                               (getattr(rt.observer, "vp", None), "tick.vpositions")):
                if hook is not None:
                    self._wrap(hook, "tick", name)
        if rt.eval_timing is not None:
            self._wrap(rt.eval_timing, "tick", "tick.eval_timing")
        self._wrap(rt.status_publisher, "snapshot", "status.loop_part")
        self._wrap(rt.status_publisher, "_complete_and_write", "status.thread_part")
        if self.reload_s > 0:
            self.jobs.append(_Job("reload", self.reload_s, self.vc.mono() + self.reload_s, self._reload))
        line_every = float(rt.status_interval_s)  # the 60 s status line (not a Replay job)

        self.jobs.append(_Job("status_line", line_every, self.vc.mono() + line_every,
                              self._timed("status_line", lambda: self._sync(rt._log_status()))))

    def _timed(self, name: str, fn: Any) -> Any:
        perf = time.perf_counter

        def run(*args: Any, **kw: Any) -> Any:
            outer = self._job
            self._job = outer or name
            t, g = perf(), self._gc_s
            try:
                return fn(*args, **kw)
            finally:
                self.calls.setdefault(name, []).append((self.vc.now_ms, perf() - t, self._gc_s - g))
                self._job = outer
        return run

    def _wrap(self, obj: Any, attr: str, name: str) -> None:
        """Time one method of the pipeline by itself (a part of a job)."""
        fn = getattr(obj, attr, None)
        if callable(fn):
            setattr(obj, attr, self._timed(name, fn))

    def _eval_pass(self) -> None:
        self._timed("evaluate", super()._eval_pass)()

    def _reload(self) -> None:
        """What the 5-minute universe reload does: ``_prepare`` (a worker thread live) and
        ``_install`` (on the event loop live), each timed."""
        rt = self.rt
        prepared = self._timed("reload_prepare", rt._prepare)(rt._wall_ms(), rt.market_info.records(),
                                                              frozenset(rt._resolved))
        self._timed("reload_install", rt._install)(prepared, rt._wall_ms())

    def _gc_cb(self, phase: str, info: Mapping[str, Any]) -> None:
        if phase == "start":
            self._gc_t0 = time.perf_counter()
            return
        if self._gc_t0 is None:
            return
        vc = getattr(self, "vc", None)
        self._gc_s += time.perf_counter() - self._gc_t0
        self.gcs.append({"t_ms": vc.now_ms if vc is not None else None, "gen": int(info.get("generation", -1)),
                         "ms": round((time.perf_counter() - self._gc_t0) * 1000.0, 2),
                         "collected": info.get("collected"), "job": self._job or "feed"})
        self._gc_t0 = None

    # -------------------------------------------------------------- synthetic records
    def _records(self) -> Iterator[dict[str, Any]]:
        t0 = self.vc.start_ms
        for cid, (yes, no) in self.pairs.items():  # the first dump: YES and its mirror NO
            b = self.books[cid]
            for tok, bids, asks in ((yes, b.bids, b.asks), (no, _mirror(b.asks), _mirror(b.bids))):
                yield {"t": t0, "k": "ws", "c": self.token_shard[tok], "d": json.dumps({
                    "event_type": "book", "asset_id": tok, "market": cid, "bids": _levels(bids),
                    "asks": _levels(asks), "timestamp": str(t0), "hash": "h"})}
        end = t0 + int((self.seconds or 0.0) * 1000)
        step = 1000.0 / self.frames_per_s
        t = float(t0)
        rng, books, cids = self.rng, self.books, self.cids
        next_sample = t0
        while t < end:
            t += step
            ts = int(t)
            if ts >= next_sample:
                self._sample(ts)
                next_sample += self.sample_every_ms
            cid = cids[rng.randrange(len(cids))]
            yes, no = self.pairs[cid]
            b = books[cid]
            by_shard: dict[int, list[dict[str, str]]] = {}
            for _ in range(self.changes_per_frame):  # a few changes of one market, both tokens
                bid = rng.random() < 0.5
                side, other = (b.bids, b.asks) if bid else (b.asks, b.bids)
                u = rng.random()
                if side and u < 0.8:  # an existing level
                    p = rng.choice(list(side))
                elif side and u < 0.98:  # a new level behind the top
                    top = max(side) if bid else min(side)
                    p = top - rng.randint(1, self.depth) if bid else top + rng.randint(1, self.depth)
                else:  # rarely one cent better (never crossing)
                    top = (max(side) if bid else min(side)) if side else (49 if bid else 51)
                    p = top + 1 if bid else top - 1
                if not 0 < p < 100 or (bid and other and p >= min(other)) or (not bid and other and p <= max(other)):
                    continue
                q = 0.0 if (rng.random() < 0.15 and len(side) > 1 and p in side) else float(rng.randint(5, 5000))
                if q == 0.0:
                    side.pop(p, None)
                else:
                    side[p] = q
                bb, ba = (max(b.bids) if b.bids else None), (min(b.asks) if b.asks else None)
                for tok, price, sign, best_bid, best_ask in (
                        (yes, p, "BUY" if bid else "SELL", bb, ba),
                        (no, 100 - p, "SELL" if bid else "BUY", None if ba is None else 100 - ba,
                         None if bb is None else 100 - bb)):
                    by_shard.setdefault(self.token_shard[tok], []).append({
                        "asset_id": tok, "price": f"{price / 100:.2f}", "size": f"{q:g}", "side": sign, "hash": "h",
                        "best_bid": f"{best_bid / 100:.2f}" if best_bid is not None else "0",
                        "best_ask": f"{best_ask / 100:.2f}" if best_ask is not None else "1"})
            for shard, changes in by_shard.items():
                yield {"t": ts, "k": "ws", "c": shard, "d": json.dumps(
                    {"event_type": "price_change", "market": cid, "price_changes": changes, "timestamp": str(ts)})}

    def _sample(self, t_ms: int) -> None:
        """The state sizes now, and a timed collection of each generation (outside the jobs)."""
        obs = self.rt.observer
        row: dict[str, Any] = {"t_min": round((t_ms - self.vc.start_ms) / 60_000, 1), "rss_mb": rss_mb(),
                               "tracked": len(gc.get_objects()), "gc_count": list(gc.get_count())}
        sizes = getattr(obs, "state_sizes", None)
        if callable(sizes):
            row.update(sizes())
        for g in (0, 1, 2):
            t = time.perf_counter()
            gc.collect(g)
            row[f"collect{g}_ms"] = round((time.perf_counter() - t) * 1000.0, 1)
        row["frozen"] = gc.get_freeze_count()
        self.samples.append(row)
        log.info("stall_bench sample %s", row)

    # -------------------------------------------------------------- report
    def run_bench(self, freeze: bool = False) -> dict[str, Any]:
        gc.callbacks.append(self._gc_cb)
        self._freeze = freeze
        t = time.perf_counter()
        try:
            res = self.run()
        finally:
            gc.callbacks.remove(self._gc_cb)
        wall = time.perf_counter() - t
        frozen = gc.get_freeze_count()
        gc.unfreeze()  # what the freezes kept that a full collection would have reclaimed (the leak)
        leaked = gc.collect()
        jobs = {}
        for name, xs in sorted(self.calls.items()):
            d = sorted(w for _t, w, _g in xs)
            work = sorted(max(0.0, w - g) for _t, w, g in xs)
            n = len(d)
            jobs[name] = {"n": n, "p50_ms": round(1000 * d[n // 2], 2),
                          "p99_ms": round(1000 * d[min(n - 1, int(n * .99))], 2), "max_ms": round(1000 * d[-1], 2),
                          "over_100ms": sum(1 for x in d if x > 0.1),
                          "work_max_ms": round(1000 * work[-1], 2),  # the call less the collections inside it
                          "work_over_100ms": sum(1 for x in work if x > 0.1)}
        full = [g for g in self.gcs if g["gen"] == 2]
        slow = {name: [(round((t - self.vc.start_ms) / 1000, 1), round(1000 * w, 1), round(1000 * g, 1))
                       for t, w, g in xs if w > 0.1][:60] for name, xs in self.calls.items()}
        return {"slow_calls": slow, "frozen_at_end": frozen, "leaked": leaked,
                "gc_freeze": self.rt.gc_freeze.status(), "frames": res.frames, "virtual_s": res.virtual_s, "wall_s": round(wall, 1),
                "frames_per_full_gc": round(res.frames / len(full)) if full else None,
                "gc": {f"gen{g}": {"n": len(x), "max_ms": max((y["ms"] for y in x), default=None),
                                   "total_ms": round(sum(y["ms"] for y in x), 1)}
                       for g in (0, 1, 2) for x in [[y for y in self.gcs if y["gen"] == g]]},
                "full_gcs": full[:200], "jobs": jobs, "samples": self.samples,
                "universe": res.universe, "counts": res.counts, "digest": res.digest}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m apab.observe.stall_bench", description=__doc__.split("\n\n")[0])
    ap.add_argument("work_dir")
    ap.add_argument("--markets", type=int, default=15_000)
    ap.add_argument("--minutes", type=float, default=60.0, help="virtual minutes to run")
    ap.add_argument("--frames-per-s", type=float, default=300.0, help="virtual frames per second")
    ap.add_argument("--sample-every", type=float, default=10.0, help="virtual minutes between state samples")
    ap.add_argument("--reload-s", type=float, default=300.0, help="virtual seconds between universe reloads (0: none)")
    ap.add_argument("--set", action="append", default=[], metavar="SECTION.KEY=JSON")
    ap.add_argument("--json", default=None)
    a = ap.parse_args(argv)
    work = Path(a.work_dir)
    work.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, filename=str(work / "stall_bench.log"), filemode="w",
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if not (work / "apab.db").exists():
        print(json.dumps(synthetic_catalog(work / "apab.db", a.markets)), file=sys.stderr)
    overrides: dict[str, dict[str, Any]] = {"observe": {"max_markets": 10_000_000}}
    for item in a.set:
        key, _, value = item.partition("=")
        section, _, name = key.partition(".")
        overrides.setdefault(section, {})[name] = json.loads(value)
    bench = StallBench(work, minutes=a.minutes, frames_per_s=a.frames_per_s, overrides=overrides,
                       sample_every_min=a.sample_every, reload_s=a.reload_s)
    rep = bench.run_bench()
    text = json.dumps(rep, indent=1, default=str)
    if a.json:
        Path(a.json).write_text(text + "\n")
    print(json.dumps({k: v for k, v in rep.items() if k not in ("full_gcs",)}, indent=1, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
