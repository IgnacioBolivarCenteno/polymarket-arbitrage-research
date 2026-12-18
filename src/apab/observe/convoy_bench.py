"""Convoy benchmark of ``apab observe``: what a CPU-bound thread of a worker does to its event
loop while the loop reads frames from sockets, offline.

The event loop of a worker spends most of its time in socket reads, where CPython RELEASES the
interpreter lock (``ssl.read``, ``_read_ready__get_buffer``). When another thread of the process is
computing Python code, it takes the lock at each such release, and the loop gets it back only when
that thread is asked to drop it: one switch interval (``sys.getswitchinterval()``, 5 ms) per read.
At thousands of reads a second the loop then crawls for as long as the thread computes - the
"convoy". This bench shows it with the REAL work of a worker on a synthetic catalog
(:func:`apab.observe.stall_bench.synthetic_catalog`, :class:`~apab.observe.stall_bench.StallBench`
for the state):

* a writer PROCESS sends ``price_change``-sized frames on ``--sockets`` socket pairs at
  ``--frames-per-s`` in total (a live worker: 5,000 a second);
* the loop reads them (each read releases the lock), parses each frame (``json.loads``) and spends
  ``--frame-us`` of CPU on it (the feed pipeline's own cost; 60 us is about 30% of a core at 5,000
  frames a second, as a live worker's);
* the stall recorder (:class:`apab.observe.stall.StallRecorder`) watches the loop, as in a worker;
* each case runs between quiet phases: ``none`` (nothing), ``prepare`` (the universe reload's
  ``_prepare`` in a thread, the full rebuild), ``install`` (the reload's ``_install`` on the loop),
  ``stamp`` (the reload check: the inputs' stamp in a thread; nothing rebuilt when unchanged),
  ``release`` (``release_free_memory`` in a thread: ``malloc_trim`` / macOS's pressure relief),
  ``reload`` (the whole reload as a worker runs it: ``_load_universe``),
  ``subscription_order`` (the controller's sort in a thread), ``hog`` (pure Python for as long as
  ``prepare`` took: the mechanism without the observer's code).

Per case: the loop's worst heartbeat gap (10 ms beats), the frames' lag (sent -> parsed) p99 / max,
frames parsed, how long the work itself took, and the recorder's lines (state, cause, thread).

    python -m apab.observe.convoy_bench WORK [--markets 16500] [--copies 1.0] [--cases none,prepare,...]
           [--frames-per-s 5000] [--sockets 34] [--frame-us 60] [--switch-ms 5] [--json out.json]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from apab.observe.stall import StallRecorder, in_thread

log = logging.getLogger(__name__)

CASES = ("none", "stamp", "prepare", "hog", "install", "release", "reload", "subscription_order")
FRAME = json.dumps({"event_type": "price_change", "market": "0x" + "a" * 64, "timestamp": "1800000000000",
                    "price_changes": [{"asset_id": "1" * 77, "price": "0.51", "size": "120.5", "side": "BUY",
                                       "hash": "h" * 40, "best_bid": "0.50", "best_ask": "0.52"}] * 3})

WRITER = r"""
import socket, sys, time
rate, secs, frame = float(sys.argv[1]), float(sys.argv[2]), sys.argv[3]
ss = [socket.socket(fileno=int(f)) for f in sys.argv[4:]]
t0 = time.perf_counter(); n = 0
while True:
    el = time.perf_counter() - t0
    if el >= secs:
        break
    due = int(el * rate)
    while n < due:
        s = ss[n % len(ss)]
        try:
            s.sendall(('%.6f ' % time.time() + frame + '\n').encode())
        except OSError:
            sys.exit(0)
        n += 1
    time.sleep(0.0005)
"""


class _Reader(asyncio.Protocol):
    def __init__(self, bench: ConvoyBench):
        self.bench = bench
        self.buf = b""

    def data_received(self, data: bytes) -> None:
        self.buf += data
        *lines, self.buf = self.buf.split(b"\n")
        b = self.bench
        for line in lines:
            ts, _, body = line.partition(b" ")
            json.loads(body)
            end = time.perf_counter() + b.frame_s
            while time.perf_counter() < end:
                pass
            b.frames += 1
            if b.phase is not None:
                b.lags.append(time.time() - float(ts))


class ConvoyBench:
    """The loop, the writer process, the recorder; :meth:`run` runs each case once."""

    def __init__(self, rt: Any | None, *, frames_per_s: float = 5000.0, sockets: int = 34, frame_us: float = 60.0,
                 quiet_s: float = 1.5, hog_s: float | None = None):
        self.rt = rt
        self.rate = float(frames_per_s)
        self.nsock = max(1, int(sockets))
        self.frame_s = max(0.0, float(frame_us)) / 1e6
        self.quiet_s = float(quiet_s)
        self.hog_s = hog_s
        self.frames = 0
        self.lags: list[float] = []
        self.phase: str | None = None
        self.gaps: list[tuple[float, float]] = []
        self.lines: list[dict[str, Any]] = []

    # ------------------------------------------------------------------ the work of each case
    def _prepare(self) -> Any:
        rt = self.rt
        return rt._prepare(rt._wall_ms(), rt.market_info.records(), frozenset(rt._resolved))

    async def _case(self, name: str) -> float:
        rt = self.rt
        t = time.perf_counter()
        if name == "none":
            await asyncio.sleep(1.0)
        elif name == "prepare":
            self._prepared = await in_thread("reload", self._prepare)
            self.hog_s = self.hog_s or (time.perf_counter() - t)
        elif name == "hog":
            await in_thread("hog", _hog, self.hog_s or 1.0)
        elif name == "install":
            prepared = getattr(self, "_prepared", None) or await in_thread("reload", self._prepare)
            t = time.perf_counter()  # (the gaps of this case include the prepare when it ran here)
            rt._install(prepared, rt._wall_ms())
            self._prepared = None
        elif name == "release":  # the C heap's free pages back to the system (after a reload, in a thread)
            from apab.observe.runtime import release_free_memory  # noqa: PLC0415

            await in_thread("release-memory", release_free_memory)
        elif name == "reload":  # the whole reload as the worker runs it
            await rt._load_universe()
        elif name == "stamp":
            stamp = getattr(rt, "_reload_stamp", None)
            if callable(stamp):
                await in_thread("reload", stamp)
        elif name == "subscription_order":
            await in_thread("subscription-order", rt._subscription_order, set(rt.subscribed))
        else:
            raise ValueError(name)
        return time.perf_counter() - t

    # ------------------------------------------------------------------ the run
    async def _main(self, cases: list[str]) -> list[dict[str, Any]]:
        loop = asyncio.get_running_loop()
        pairs = [socket.socketpair() for _ in range(self.nsock)]
        total_s = self.quiet_s * (len(cases) + 1) + 30.0 * len(cases) + 5.0
        fds = [b.fileno() for _a, b in pairs]
        proc = subprocess.Popen([sys.executable, "-c", WRITER, str(self.rate), str(total_s), FRAME, *map(str, fds)],
                                pass_fds=fds)
        for _a, b in pairs:
            b.close()
        transports = []
        for a, _b in pairs:
            tr, _pr = await loop.connect_accepted_socket(lambda: _Reader(self), a)
            transports.append(tr)
        last = [time.perf_counter()]

        def beat() -> None:
            now = time.perf_counter()
            self.gaps.append((now, now - last[0] - 0.01))
            last[0] = now
            loop.call_later(0.01, beat)

        loop.call_later(0.01, beat)
        rec = StallRecorder(100.0, poll_s=0.02, logger=_Capture(self.lines))
        rec.start()
        out = []
        try:
            await asyncio.sleep(self.quiet_s)
            for name in cases:
                self.lags.clear()
                self.phase = name
                f0, n0 = self.frames, len(self.lines)
                t0 = time.perf_counter()
                work_s = await self._case(name)
                await asyncio.sleep(0.3)  # the frames queued meanwhile are read now
                t1 = time.perf_counter()
                self.phase = None
                gaps = [g for w, g in self.gaps if t0 <= w <= t1]
                lags = sorted(self.lags)
                out.append({"case": name, "work_ms": round(work_s * 1000.0, 1),
                            "loop_gap_max_ms": round(max(gaps, default=0.0) * 1000.0, 1),
                            "loop_gaps_over_100ms": sum(1 for g in gaps if g > 0.1),
                            "lag_p99_ms": round(lags[int(0.99 * (len(lags) - 1))] * 1000.0, 1) if lags else None,
                            "lag_max_ms": round(lags[-1] * 1000.0, 1) if lags else None,
                            "frames": self.frames - f0, "frames_per_s": round((self.frames - f0) / (t1 - t0)),
                            "stalls": [{k: ln.get(k) for k in ("stall_ms", "state", "cause", "cpu_ms", "proc_cpu_ms",
                                                              "waiting_for")} for ln in self.lines[n0:]]})
                log.info("convoy_bench %s", out[-1])
                await asyncio.sleep(self.quiet_s)
        finally:
            rec.stop()
            for tr in transports:
                tr.close()
            proc.kill()
            proc.wait(timeout=10)
        return out

    def run(self, cases: list[str]) -> list[dict[str, Any]]:
        return asyncio.run(self._main(cases))


class _Capture(logging.Logger):
    """The recorder's logger: keeps each ``loop_stall`` line's fields."""

    def __init__(self, sink: list[dict[str, Any]]):
        super().__init__("apab.observe.convoy_bench.capture", logging.INFO)
        self.sink = sink

    def handle(self, record: logging.LogRecord) -> None:
        if getattr(record, "event", None) == "loop_stall":
            self.sink.append(dict(record.__dict__))


def _hog(seconds: float) -> None:
    end = time.perf_counter() + seconds
    x = 0
    while time.perf_counter() < end:
        x += 1


def build_state(work: Path, markets: int, copies: float, *, worker: bool = True) -> Any:
    """A worker's state on the synthetic catalog: worker 0 of 1 (``worker``: the coordinator's
    session, panel and assignment written first, as :class:`~apab.observe.replay_bench.Replay`
    does; the whole catalog is its share), else the one process."""
    from apab.observe.stall_bench import StallBench, synthetic_catalog  # noqa: PLC0415

    if not (work / "apab.db").exists():
        print(json.dumps(synthetic_catalog(work / "apab.db", markets, copies=copies)), file=sys.stderr)
    bench = StallBench(work, minutes=0.1, frames_per_s=100.0, overrides={"observe": {"max_markets": 10_000_000}},
                       reload_s=0.0)
    if worker:
        bench.worker = (0, 1)
    bench._build()
    return bench.rt


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m apab.observe.convoy_bench", description=__doc__.split("\n\n")[0])
    ap.add_argument("work_dir")
    ap.add_argument("--markets", type=int, default=16_500)
    ap.add_argument("--copies", type=float, default=1.0, help="relationships per event (8,500 per worker: 2.4)")
    ap.add_argument("--cases", default="none,stamp,prepare,hog,install,subscription_order")
    ap.add_argument("--frames-per-s", type=float, default=5000.0)
    ap.add_argument("--sockets", type=int, default=34)
    ap.add_argument("--frame-us", type=float, default=60.0)
    ap.add_argument("--switch-ms", type=float, default=None, help="sys.setswitchinterval in ms (default: CPython's 5)")
    ap.add_argument("--one-process", action="store_true", help="the one process instead of worker 0 of 1")
    ap.add_argument("--json", default=None)
    a = ap.parse_args(argv)
    work = Path(a.work_dir)
    work.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, filename=str(work / "convoy_bench.log"), filemode="w",
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    t = time.perf_counter()
    rt = build_state(work, a.markets, a.copies, worker=not a.one_process)
    info = {"relationships": len(rt.evaluators), "tokens": len(rt.subscribed), "worker": rt.role is not None, "build_s": round(time.perf_counter() - t, 1),
            "python": sys.version.split()[0], "cpus": os.cpu_count()}
    if a.switch_ms is not None:
        sys.setswitchinterval(a.switch_ms / 1000.0)
    info["switch_interval_ms"] = sys.getswitchinterval() * 1000.0
    cases = [c for c in a.cases.split(",") if c]
    bad = [c for c in cases if c not in CASES]
    if bad:
        ap.error(f"unknown case(s) {bad}; known: {', '.join(CASES)}")
    rows = ConvoyBench(rt, frames_per_s=a.frames_per_s, sockets=a.sockets, frame_us=a.frame_us).run(cases)
    rep = {"state": info, "cases": rows}
    text = json.dumps(rep, indent=1, default=str)
    if a.json:
        Path(a.json).write_text(text + "\n")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
