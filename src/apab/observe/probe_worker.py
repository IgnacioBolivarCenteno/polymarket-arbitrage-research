"""The measured unit of the capacity probe: one production ``MarketFeed`` + ``OrderBookStore``
in its own process (``FeedRunner``), driven by the coordinator through queues.

Every stage, including the single-process ramp, runs in spawned worker processes, so what is
measured is the feed alone; the coordinator's own work (aggregation, files, side checks) never
loads the measured loop. A worker computes its own tokens from the universe, the seed and its
index (``("stage", label, share)``), so a command is a few bytes whatever the share.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import multiprocessing as mp
import queue
import signal
import time
import traceback
from collections.abc import Callable, Sequence
from typing import Any

from apab.observe.probe_catalog import CatMarket, assign_events, ordered_by_tier, take_share
from apab.observe.probe_metrics import (
    FrameMeter,
    LoopMonitor,
    ProbeStore,
    rate_summary,
    rss_mb,
    token_load_rows,
)
from apab.polymarket.ws import MarketFeed

log = logging.getLogger(__name__)

DEFAULT_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"


class FeedRunner:
    """A production feed with the probe's meters, its subscriptions paced."""

    def __init__(self, token_tier: dict[str, int], *, url: str = DEFAULT_WS_URL, per_socket: int = 200,
                 custom: bool = True, connect: Callable[..., Any] | None = None, open_burst: int = 10,
                 open_pause_s: float = 0.5):
        self.meter = FrameMeter(token_tier)
        self.store = ProbeStore(self.meter)
        self.per_socket = max(2, int(per_socket) // 2 * 2)  # even: both tokens of a market share a socket
        self.feed = MarketFeed(url, self.store, max_assets_per_connection=self.per_socket,
                               on_event=self.meter.on_event, custom_feature_enabled=custom, connect=connect)
        self.feed.set_tee(self.meter.tee)
        self.loop = LoopMonitor()
        self.open_burst = max(1, int(open_burst))
        self.open_pause_s = float(open_pause_s)
        self.tokens: list[str] = []
        self.sub_since: dict[str, float] = {}
        self.sub_secs: dict[str, float] = {}
        self._tasks: list[asyncio.Task] = []
        self._t_last = time.monotonic()
        self._cpu_last = time.process_time()
        self._frames_last = 0

    async def start(self) -> None:
        self._tasks = [asyncio.create_task(self.feed.run()), asyncio.create_task(self.loop.run())]
        self._t_last = time.monotonic()
        self._cpu_last = time.process_time()

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []
        now = time.monotonic()
        for t, since in self.sub_since.items():
            self.sub_secs[t] = self.sub_secs.get(t, 0.0) + now - since
        self.sub_since.clear()

    async def set_tokens(self, tokens: Sequence[str]) -> float:
        """Subscribe exactly ``tokens``; new sockets open ``open_burst`` at a time with a pause in
        between. Returns the seconds it took."""
        t0 = time.monotonic()
        desired = list(dict.fromkeys(tokens))
        dset = set(desired)
        have = set(self.tokens)
        kept = [t for t in self.tokens if t in dset]
        added = [t for t in desired if t not in have]
        now = time.monotonic()
        for t in self.tokens:
            if t not in dset:
                since = self.sub_since.pop(t, None)
                if since is not None:
                    self.sub_secs[t] = self.sub_secs.get(t, 0.0) + now - since
        if len(kept) != len(self.tokens):
            await self.feed.set_assets(kept)
        step = self.per_socket * self.open_burst
        for i in range(0, len(added), step):
            chunk = added[i:i + step]
            await self.feed.set_assets(kept + added[:i + step])
            now = time.monotonic()
            for t in chunk:
                self.sub_since[t] = now
            if i + step < len(added):
                await asyncio.sleep(self.open_pause_s)
        self.tokens = kept + added
        return time.monotonic() - t0

    def sample(self) -> dict[str, Any]:
        """This interval's measurements (rates per second; ``lag_hist`` for merging)."""
        now, cpu = time.monotonic(), time.process_time()
        dt = max(1e-6, now - self._t_last)
        counters = self.meter.take()
        out = rate_summary(counters, dt)
        st = self.feed.stats()
        out.update({
            "dt_s": round(dt, 2),
            "cpu_pct": round(100.0 * (cpu - self._cpu_last) / dt, 1),
            "rss_mb": round(rss_mb() or 0.0, 1),
            "loop_ms": self.loop.take(),
            "tokens": len(self.tokens),
            "usable": st["assets"] - st["dirty"],
            "sockets": st["connections"],
            "connected": st["connected"],
            "reconnects_total": st["reconnects"],
            "opens": counters["opens"],
            "closes": counters["closes"],
            "close_reasons": counters["close_reasons"],
            "pongs_s": round(max(0, st["frames"] - self._frames_last - counters["frames"]) / dt, 1),
            "lag_hist": counters["lag"].to_dict(),
        })
        self._frames_last = st["frames"]
        self._t_last, self._cpu_last = now, cpu
        return out

    def load_rows(self) -> list[tuple[str, int, float, float, int]]:
        secs = dict(self.sub_secs)
        now = time.monotonic()
        for t, since in self.sub_since.items():
            secs[t] = secs.get(t, 0.0) + now - since
        return list(token_load_rows(self.meter.load, secs, self.meter.token_tier))


# ------------------------------------------------------------------------------ worker process


def worker_main(wid: int, k: int, rows: list[tuple], seed: int, cfg: dict, cmd_q: Any, out_q: Any) -> None:
    """Entry point of a spawned worker (Ctrl-C is the coordinator's business: ignored here)."""
    with contextlib.suppress(ValueError, AttributeError):
        signal.signal(signal.SIGINT, signal.SIG_IGN)
    logging.basicConfig(level=cfg.get("log_level", "WARNING"), format=f"worker {wid}: %(name)s: %(message)s")
    try:
        asyncio.run(_worker(wid, k, rows, seed, cfg, cmd_q, out_q))
    except Exception:
        out_q.put(("error", wid, traceback.format_exc()[-4000:]))
        raise


async def _worker(wid: int, k: int, rows: list[tuple], seed: int, cfg: dict, cmd_q: Any, out_q: Any) -> None:
    markets = [CatMarket(*r) for r in rows]
    ordered = ordered_by_tier(markets, seed)
    owner = assign_events(markets, k, seed)
    token_tier = {t: m.tier for m in markets for t in m.tokens}
    runner = FeedRunner(token_tier, url=cfg.get("url", DEFAULT_WS_URL), per_socket=cfg.get("per_socket", 200),
                        custom=cfg.get("custom", True), open_burst=cfg.get("open_burst", 10),
                        open_pause_s=cfg.get("open_pause_s", 0.5))
    runner.meter.offset_ms = float(cfg.get("offset_ms", 0.0))
    await runner.start()
    interval = float(cfg.get("interval_s", 10.0))
    state: dict[str, Any] = {"stage": None, "since": None, "seq": 0}

    async def sampler() -> None:
        while True:
            await asyncio.sleep(interval)
            s = runner.sample()
            state["seq"] += 1
            since = None if state["since"] is None else round(time.monotonic() - state["since"], 1)
            out_q.put(("sample", wid, state["seq"], state["stage"], since, s))

    samp = asyncio.create_task(sampler())
    out_q.put(("ready", wid, None))
    try:
        while True:
            try:
                cmd = await asyncio.to_thread(cmd_q.get, True, 0.5)
            except queue.Empty:
                if samp.done():
                    samp.result()  # raises the sampler's error
                continue
            if cmd[0] == "stage":
                _, label, share = cmd
                mine = [m for m in take_share(ordered, share) if owner[m.event_id] == wid]
                tokens = [t for m in mine for t in m.tokens]
                state["stage"], state["since"] = label, None
                secs = await runner.set_tokens(tokens)
                state["since"] = time.monotonic()
                out_q.put(("staged", wid, {"stage": label, "tokens": len(tokens), "subscribe_s": round(secs, 1)}))
            elif cmd[0] == "offset":
                runner.meter.offset_ms = float(cmd[1])
            elif cmd[0] == "stop":
                break
    finally:
        samp.cancel()
        await asyncio.gather(samp, return_exceptions=True)
        await runner.stop()
        out_q.put(("load", wid, runner.load_rows()))


class WorkerPool:
    """K spawned workers sharing one result queue."""

    def __init__(self, k: int, rows: list[tuple], seed: int, cfg: dict):
        ctx = mp.get_context("spawn")
        self.k = k
        self.out_q = ctx.Queue()
        self.cmd_qs = [ctx.Queue() for _ in range(k)]
        self.procs = [ctx.Process(target=worker_main, args=(w, k, rows, seed, cfg, self.cmd_qs[w], self.out_q),
                                  name=f"apab-probe-worker-{w}", daemon=True) for w in range(k)]
        self.crashed: dict[int, str] = {}
        self.loads: dict[int, list] = {}
        for p in self.procs:
            p.start()

    def send(self, cmd: tuple) -> None:
        for w, q in enumerate(self.cmd_qs):
            if w not in self.crashed:
                q.put(cmd)

    def get(self, timeout: float) -> tuple | None:
        try:
            msg = self.out_q.get(timeout=timeout)
        except queue.Empty:
            msg = None
        if msg is not None and msg[0] == "error":
            self.crashed[msg[1]] = msg[2]
        if msg is not None and msg[0] == "load":
            self.loads[msg[1]] = msg[2]
        self.check()
        return msg

    def check(self) -> dict[int, str]:
        """Workers that died since the start (exit code recorded)."""
        for w, p in enumerate(self.procs):
            if w not in self.crashed and not p.is_alive() and w not in self.loads:
                self.crashed[w] = f"exited with code {p.exitcode}"
        return self.crashed

    def alive(self) -> list[int]:
        return [w for w in range(self.k) if w not in self.crashed]

    def stop(self, timeout_s: float = 20.0) -> dict[int, list]:
        """Ask every worker to stop, collect its per-token load, then make sure it is gone."""
        self.send(("stop",))
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline and any(w not in self.loads for w in self.alive()):
            self.get(0.5)
        for p in self.procs:
            p.join(timeout=2)
            if p.is_alive():
                p.terminate()
                p.join(timeout=2)
        return self.loads
