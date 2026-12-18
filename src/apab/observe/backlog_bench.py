"""Backlog benchmark of ``apab observe``: how long a worker takes to clear its evaluation
backlog after a stall of the event loop, in REAL time, and where the time goes.

The worker-sized state of :class:`apab.observe.stall_bench.StallBench` (synthetic catalog, the real
runtime, feed, book store, observer), but on the wall clock: a real asyncio loop runs the real
evaluation loop (``RuntimeCore._eval_loop`` without slicing, ``ObserveRuntime._eval_loop`` with the sliced
scheduling of :mod:`apab.observe.eval_sched`) against a reader that hands the feed its frames at ``--frames-per-s`` (each batch of
frames due is processed without a yield, as a websocket reader does with what its socket
buffered, then the reader yields). The frames are generated before each segment (their cost is
not on the loop). A flush of the store runs every second in a thread, as live. Not run: the
tick, the status file, the rechecks, the controller (the stall benchmark measures their cost; the controller's
actions are measured by ``--actions``).

Per segment: steady state, then a stall of ``--stall`` seconds (``time.sleep`` on the loop: what a
garbage collection or a long job does), then the recovery. Measured from the loop every 20 ms:
the backlog age (the oldest first unevaluated book change, ``_dirty_since``: what the controller
samples), the dirty count; per frame: its wait (handled minus arrived). Reported: time from the
end of the stall until the backlog is under 200 ms (and stays under it 2 s), the frame wait
p95 / max during the recovery, evaluations and yields during it.

    python -m apab.observe.backlog_bench WORK [--markets 15000] [--copies 1.0] [--frames-per-s 5000]
           [--modes before,after:5] [--stall 1,3] [--json out.json]

``--actions``: also time ``ControllerWiring.apply`` on the loop for a shed of 10% / 50% of the
relationships, an emergency (all but the panel) and a re-add of what was shed.
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import json
import logging
import sys
import threading
import time
from pathlib import Path
from typing import Any

from apab.observe.replay_bench import VirtualClock
from apab.observe.stall_bench import StallBench, synthetic_catalog

log = logging.getLogger(__name__)

LOW_MS = 200.0  # the controller's low backlog mark
SAMPLE_S = 0.02


class RealClock(VirtualClock):
    """The replay's clock interface on the wall clock (monotonic since construction)."""

    def __init__(self, start_ms: int):
        self._m0 = time.monotonic()
        super().__init__(start_ms)

    @property  # type: ignore[override]
    def now_ms(self) -> int:
        return self.start_ms + int((time.monotonic() - self._m0) * 1000.0)

    @now_ms.setter
    def now_ms(self, _value: int) -> None:  # (the replay advances virtual time: ignored)
        return

    def wall_float_ms(self) -> float:
        return self.start_ms + (time.monotonic() - self._m0) * 1000.0

    def mono(self) -> float:
        return 1000.0 + (time.monotonic() - self._m0)


class BacklogBench(StallBench):
    clock_class = RealClock

    def __init__(self, work_dir: str | Path, *, frames_per_s: float, segment_s: float, segments: int,
                 overrides: dict[str, dict[str, Any]] | None = None):
        super().__init__(work_dir, minutes=(segment_s * segments + 60.0) / 60.0, frames_per_s=frames_per_s,
                         overrides=overrides, sample_every_min=1e9, reload_s=0.0)
        self.segment_s = segment_s

    def setup(self) -> dict[str, Any]:
        """Build the worker, apply every book, one full evaluation pass, freeze the heap (the observer's gc policy, :mod:`apab.observe.stall`)."""
        t = time.perf_counter()
        self._build()
        rt = self.rt
        self._it = self._records()
        process = self.feed._process_frame
        books = 0
        while True:  # the first dump (t = start): one book frame per token
            rec = next(self._it)
            if rec["t"] != self.vc.start_ms:
                self._first = rec
                break
            process(self.shards.get(int(rec["c"])) or self._shard(int(rec["c"])), rec["d"])
            books += 1
        for rid in sorted(rt._dirty):
            self._sync(rt.process_relationship(rid))
        rt._dirty.clear()
        rt._dirty_since.clear()
        self._flush()
        gc.collect()
        gc.freeze()
        self._thresholds = gc.get_threshold()
        gc.set_threshold(700, 10, 10**9)
        return {"relationships": len(rt.evaluators), "tokens": len(rt.subscribed), "books": books,
                "build_s": round(time.perf_counter() - t, 1)}

    def _frames(self, seconds: float) -> list[tuple[float, Any, str]]:
        """The next ``seconds`` of frames: (offset s from the segment start, shard, text)."""
        out: list[tuple[float, Any, str]] = []
        rec = self._first
        t0 = rec["t"]
        end = t0 + seconds * 1000.0
        while rec is not None and rec["t"] < end:
            c = int(rec["c"])
            out.append(((rec["t"] - t0) / 1000.0, self.shards.get(c) or self._shard(c), rec["d"]))
            rec = next(self._it, None)
        self._first = rec
        return out

    def segment(self, mode: str, stall_s: float, stall_at: float = 6.0) -> dict[str, Any]:
        """One segment: ``segment_s`` of frames, a stall of ``stall_s`` at ``stall_at``."""
        from apab.runtime.core import RuntimeCore  # noqa: PLC0415

        rt = self.rt
        frames = self._frames(self.segment_s)
        if mode == "before":
            loop_fn = lambda: RuntimeCore._eval_loop(rt)  # noqa: E731 - sorted by id, a yield per relationship
        else:
            rt._eval_slice_s = float(mode.split(":", 1)[1]) / 1000.0
            loop_fn = rt._eval_loop
        loop = self.loop
        samples: list[tuple[float, float, int]] = []
        waits: list[tuple[float, float]] = []
        process = self.feed._process_frame
        clock = time.monotonic
        stop = threading.Event()
        flushes: list[float] = []
        ev0 = rt.stats.evaluations
        st0 = (rt.eval_sched.yields, rt.eval_sched.evaluated)
        marks: dict[str, Any] = {}

        async def reader(t_run: float) -> None:
            i, n = 0, len(frames)
            while i < n:
                now = clock() - t_run
                due = frames[i][0]
                if due > now:
                    await asyncio.sleep(due - now)
                    continue
                while i < n and frames[i][0] <= now:
                    off, shard, text = frames[i]
                    process(shard, text)
                    waits.append((off, clock() - t_run - off))
                    i += 1
                await asyncio.sleep(0)

        async def sampler(t_run: float) -> None:
            since, mono = rt._dirty_since, rt._clock  # (the runtime's clock: _dirty_since is in it)
            while not stop.is_set():
                now = clock()
                age = (mono() - min(since.values())) * 1000.0 if since else 0.0
                samples.append((now - t_run, age, len(since)))
                await asyncio.sleep(SAMPLE_S)

        def flusher() -> None:
            while not stop.wait(1.0):
                t = time.perf_counter()
                self._flush()
                flushes.append(time.perf_counter() - t)

        def stall() -> None:
            marks["stall_start"] = clock()
            marks["ev_at_stall"] = rt.stats.evaluations
            time.sleep(stall_s)
            marks["stall_end"] = clock()

        async def main() -> None:
            t_run = clock()
            ev_task = asyncio.ensure_future(loop_fn())
            s_task = asyncio.ensure_future(sampler(t_run))
            loop.call_later(stall_at, stall)
            await reader(t_run)
            await asyncio.sleep(0.5)
            stop.set()
            ev_task.cancel()
            await asyncio.gather(ev_task, s_task, return_exceptions=True)
            marks["t_run"] = t_run

        th = threading.Thread(target=flusher, daemon=True)
        th.start()
        loop.run_until_complete(main())
        th.join()
        t_run = marks["t_run"]
        s0, s1 = marks["stall_start"] - t_run, marks["stall_end"] - t_run
        steady = [a for t, a, _n in samples if 1.0 <= t < s0]
        after = [(t, a, n) for t, a, n in samples if t >= s1]
        clear = next((t for t, a, _n in after if a < LOW_MS), None)
        stays = None
        for k, (t, a, _n) in enumerate(after):
            if a < LOW_MS and all(x < LOW_MS for tt, x, _ in after[k:] if tt < t + 2.0):
                stays = t
                break
        rec_end = (stays if stays is not None else s1 + 5.0) + 1.0
        w_rec = sorted(w for off, w in waits if s0 <= off <= rec_end)
        w_steady = sorted(w for off, w in waits if 1.0 <= off < s0)
        pct = lambda xs, q: round(1000 * xs[min(len(xs) - 1, int(q * len(xs)))], 1) if xs else None  # noqa: E731
        peak = max((a for _t, a, _n in after), default=None)
        return {"mode": mode, "stall_s": stall_s, "frames": len(frames),
                "steady_backlog_p95_ms": pct(sorted(x / 1000 for x in steady), 0.95),
                "steady_wait_p95_ms": pct(w_steady, 0.95),
                "clear_s": None if clear is None else round(clear - s1, 3),
                "clear_and_stay_s": None if stays is None else round(stays - s1, 3),
                "peak_backlog_ms": None if peak is None else round(peak),
                "peak_dirty": max((n for _t, _a, n in after), default=None),
                "recovery_wait_p95_ms": pct(w_rec, 0.95), "recovery_wait_max_ms": pct(w_rec, 1.0),
                "evaluations": rt.stats.evaluations - ev0,
                "yields": rt.eval_sched.yields - st0[0] if mode != "before" else None,
                "flush_max_ms": round(1000 * max(flushes), 1) if flushes else None}

    def close(self) -> None:
        gc.unfreeze()
        gc.set_threshold(*self._thresholds)


def time_actions(bench: BacklogBench) -> dict[str, Any]:
    """``ControllerWiring.apply`` on the loop (wall ms) for sheds of 10% / 50% of the
    relationships, an emergency (all but the panel), then the re-add of everything shed."""
    from apab.observe.controller import Action, Decision, _Out  # noqa: PLC0415

    rt = bench.rt
    w = rt._ctl
    if w is None:
        return {"error": "controller off"}
    out: dict[str, Any] = {}

    def run(kind: str, rids: list[str], reason: str) -> dict[str, Any]:
        d = Decision(rt._wall_ms(), "overloaded", "ok",
                     tuple(Action(kind, rid, 0.0, 0.0, 0.0, reason) for rid in rids))
        for rid in rids:  # what the decision core did (the controller's own state)
            if kind == "shed":
                w.ctl.out[rid] = _Out(0, reason)
            else:
                w.ctl.out.pop(rid, None)
        holds: list[float] = []
        loop = bench.loop

        async def go() -> None:  # the longest stretch apply holds the loop = the longest gap between beats
            stop = False

            async def beat() -> None:
                last = time.perf_counter()
                while not stop:
                    await asyncio.sleep(0)
                    now = time.perf_counter()
                    holds.append(now - last)
                    last = now

            b = asyncio.ensure_future(beat())
            await asyncio.sleep(0)
            await w.apply(d, rt._wall_ms())
            stop = True
            await b

        t = time.perf_counter()
        loop.run_until_complete(go())
        return {"total_ms": round((time.perf_counter() - t) * 1000.0, 1),
                "longest_hold_ms": round(1000 * max(holds, default=0.0), 1), "steps_ms": dict(w.last_apply)}

    if w.sweep is None:  # (the replay has no CLOB: a sweep over a client that is never called)
        from apab.observe.sweep import Sweep  # noqa: PLC0415

        class _Books:
            async def get_books(self, tokens: Any) -> list[Any]:
                return []

        w.sweep = Sweep.from_settings(rt.settings, _Books(), wall_ms=rt._wall_ms, clock=rt._clock, sleep=rt._sleep)
    store = rt.obs_store  # as in a worker process (the real run): the universe rows of the changed only
    from apab.observe.store import STAMPED_TABLES  # noqa: PLC0415

    store.worker, store._stamp = 0, STAMPED_TABLES
    panel = {rid for rid, e in w.entries.items() if e.panel}
    live = sorted(rid for rid in rt.evaluators if rid not in panel)
    n = len(live)
    shed10 = live[: n // 10]
    out["shed_10pct"] = {"n": len(shed10), **run("shed", shed10, "overload")}
    out["readd_10pct"] = {"n": len(shed10), **run("readd", shed10, "recover")}
    shed50 = live[: n // 2]
    out["shed_50pct"] = {"n": len(shed50), **run("shed", shed50, "overload")}
    out["readd_50pct"] = {"n": len(shed50), **run("readd", shed50, "recover")}
    out["emergency"] = {"n": len(live), **run("shed", live, "emergency")}
    step = live[: max(1, n // 20)]
    out["readd_5pct_after_emergency"] = {"n": len(step), **run("readd", step, "recover")}
    rest = [rid for rid in live if rid not in set(step)]
    out["readd_rest"] = {"n": len(rest), **run("readd", rest, "recover")}
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m apab.observe.backlog_bench", description=__doc__.split("\n\n")[0])
    ap.add_argument("work_dir")
    ap.add_argument("--markets", type=int, default=15_000)
    ap.add_argument("--copies", type=float, default=1.0, help="relationships per event (shared tokens)")
    ap.add_argument("--frames-per-s", type=float, default=5000.0)
    ap.add_argument("--segment-s", type=float, default=16.0)
    ap.add_argument("--modes", default="before,after:5")
    ap.add_argument("--stall", default="1,3")
    ap.add_argument("--actions", action="store_true")
    ap.add_argument("--set", action="append", default=[], metavar="SECTION.KEY=JSON")
    ap.add_argument("--json", default=None)
    a = ap.parse_args(argv)
    work = Path(a.work_dir)
    work.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.WARNING, filename=str(work / "backlog_bench.log"), filemode="w",
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if not (work / "apab.db").exists():
        print(json.dumps(synthetic_catalog(work / "apab.db", a.markets, copies=a.copies)), file=sys.stderr)
    overrides: dict[str, dict[str, Any]] = {"observe": {"max_markets": 10_000_000}}
    for item in a.set:
        key, _, value = item.partition("=")
        section, _, name = key.partition(".")
        overrides.setdefault(section, {})[name] = json.loads(value)
    modes = [m for m in a.modes.split(",") if m]
    stalls = [float(x) for x in a.stall.split(",") if x]
    bench = BacklogBench(work, frames_per_s=a.frames_per_s, segment_s=a.segment_s,
                         segments=len(modes) * len(stalls), overrides=overrides)
    rep: dict[str, Any] = {"setup": bench.setup(), "segments": []}
    print(json.dumps(rep["setup"]), file=sys.stderr)
    try:
        for stall in stalls:
            for mode in modes:
                row = bench.segment(mode, stall)
                rep["segments"].append(row)
                print(json.dumps(row), file=sys.stderr)
        if a.actions:
            rep["actions"] = time_actions(bench)
            print(json.dumps(rep["actions"]), file=sys.stderr)
    finally:
        bench.close()
    text = json.dumps(rep, indent=1, default=str)
    if a.json:
        Path(a.json).write_text(text + "\n")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
