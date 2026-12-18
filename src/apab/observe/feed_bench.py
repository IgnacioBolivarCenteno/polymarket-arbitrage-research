"""Live-like feed benchmark of a worker: where the CPU per frame and the memory go when the
frames come through REAL sockets.

The worker-sized state of :class:`apab.observe.backlog_bench.BacklogBench` (synthetic catalog,
the real runtime, feed, book store, observer, evaluation loop, a store flush every second in a
thread) on the wall clock; but the frames are not handed to the feed: a server in ANOTHER
process (its CPU is not this process's) listens on the loopback with TLS (a throwaway
self-signed certificate made with ``openssl``; ``--no-tls`` without) and streams each socket's
frames at their due time, ``--frames-per-s`` in all, over one WebSocket connection per feed
socket (``polymarket.tokens_per_socket`` tokens each). The worker reads them with the real
``websockets`` client (the options of :data:`apab.polymarket.ws.WS_CONNECT_OPTIONS`), the
receipt stamps of :func:`apab.polymarket.ws._stamp_receipts` and the real
``MarketFeed._read_loop``: socket + TLS + WebSocket protocol + asyncio + frame handling + store +
listeners + evaluations, as live. Every price_change frame is followed, with probability
``--bba-share``, by a ``best_bid_ask`` frame of one of its tokens (live: 28% of the frames).

Measured: CPU seconds of the process and of the event-loop thread (``time.thread_time``) per
million frames; a sampling profiler of the loop thread (:class:`apab.observe.replay_bench.StackSampler`)
whose samples are put into components by the functions on the stack; the longest hold of the
loop (gap between two beats of a 1 ms ticker); with ``--convoy`` a CPU-bound Python thread runs
beside the loop (the frame wait and the frames handled show what it costs the feed); with
``--memory`` the resident memory and ``tracemalloc`` by source file after the setup.

    python -m apab.observe.feed_bench WORK [--markets 17000] [--copies 1.0] [--frames-per-s 5000]
           [--seconds 30] [--convoy] [--memory] [--no-tls] [--set SECTION.KEY=JSON] [--json out.json]

What the method cannot see: C time is counted for its Python caller (TLS decryption shows as
asyncio's ``sslproto`` / ``ssl`` frames); the sampler thread itself perturbs the loop a little
(it shortens the switch interval to get in); work that releases the interpreter lock (a
compiled core) is in the loop thread's CPU but not in a Python frame of it; the server's
pacing is approximate (frames due in the same millisecond go out together).
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import json
import logging
import multiprocessing as mp
import os
import random
import shutil
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

# (component, functions: any of them on the loop thread's stack puts the sample there; first match wins)
COMPONENTS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("listeners: runtime dirty marks + observer hooks", ("runtime.py:_on_book_change", "runtime.py:_on_book_changes",
                                                         "recorder.py:on_book_change")),
    ("evaluation: skip path", ("runtime.py:_skipped",)),
    ("evaluation: run", ("runtime.py:process_relationship", "eval_sched.py:run_pass")),
    ("json decode", ("ws.py:parse_frame",)),
    ("store apply (book store)", ("books.py:apply_level", "books.py:apply_snapshot", "books.py:mark_pending",
                                  "books.py:clear_pending", "books.py:top", "books.py:has_snapshot",
                                  "books.py:set_tick_size", "books.py:mark_dirty", "books_core.py:process")),
    ("feed frame handling (ws.py, rest)", ("ws.py:_process_frame",)),
    ("feed lag check / roll", ("ws.py:_check_lag", "ws.py:_roll")),
    ("tick / usability / coverage", ("runtime.py:tick",)),
    ("bench ticker (not live)", ("feed_bench.py:ticker", "feed_bench.py:jobs")),
    ("websocket protocol (websockets)", ("websockets/",)),
    ("TLS (ssl)", ("sslproto.py", "ssl.py")),
    ("socket read (asyncio transport)", ("selector_events.py",)),
    ("asyncio loop (scheduling, callbacks)", ("base_events.py", "events.py", "tasks.py", "futures.py",
                                             "locks.py", "queues.py")),
)


def _component(stack: tuple[str, ...]) -> str:
    """The component of one sample (``stack``: innermost first)."""
    for name, keys in COMPONENTS:
        for f in stack:
            for k in keys:
                if k in f:
                    return name
    return "other"


class ComponentSampler:
    """:class:`StackSampler`'s method (read the loop thread's Python stack every ``interval_s``),
    each sample put into one component; samples whose innermost frame waits in ``select`` are
    idle (not CPU)."""

    def __init__(self, ident: int, interval_s: float = 0.001):
        self.ident = ident
        self.interval_s = interval_s
        self.counts: dict[str, int] = {}
        self.leaf: dict[str, int] = {}
        self.idle = 0
        self.samples = 0
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._switch = sys.getswitchinterval()

    def start(self) -> None:
        sys.setswitchinterval(self.interval_s / 2)
        self._thread = threading.Thread(target=self._run, name="feed-bench-sampler", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        sys.setswitchinterval(self._switch)

    def _run(self) -> None:
        from apab.observe.replay_bench import _short  # noqa: PLC0415

        while not self._stop.wait(self.interval_s):
            frame = sys._current_frames().get(self.ident)
            if frame is None:
                continue
            stack: list[str] = []
            while frame is not None:
                stack.append(f"{_short(frame.f_code.co_filename)}:{frame.f_code.co_name}")
                frame = frame.f_back
            self.samples += 1
            if stack and ("selectors.py:select" in stack[0] or stack[0].endswith(":select")):
                self.idle += 1
                continue
            c = _component(tuple(stack))
            self.counts[c] = self.counts.get(c, 0) + 1
            if c == "other":
                self.leaf[stack[0]] = self.leaf.get(stack[0], 0) + 1


class SpySampler:
    """The same components from ``py-spy`` (an external sampler: it reads the stacks without the
    interpreter lock, so it is not drawn to the moments the lock is released, as an in-process
    sampler is; idle stacks are left out by py-spy). Only the main (event-loop) thread counts."""

    def __init__(self, exe: str, seconds: float, out: Path, rate: int = 400):
        self.exe, self.seconds, self.out, self.rate = exe, seconds, out, rate
        self.proc: subprocess.Popen[bytes] | None = None
        self.counts: dict[str, int] = {}
        self.leaf: dict[str, int] = {}
        self.samples = 0
        self.idle = 0

    def start(self) -> None:
        self.proc = subprocess.Popen([self.exe, "record", "--pid", str(os.getpid()), "--rate", str(self.rate),
                                      "--format", "raw", "--nonblocking", "--threads", "--duration",
                                      str(int(self.seconds)), "--output", str(self.out)],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def stop(self) -> None:
        if self.proc is None:
            return
        try:
            self.proc.wait(timeout=self.seconds + 30)
        except subprocess.TimeoutExpired:
            self.proc.terminate()
        if not self.out.exists():
            return
        from apab.observe.replay_bench import _short  # noqa: PLC0415

        ident = threading.main_thread().ident or 0
        marks = (f"{ident:#x}", f"{ident:#X}".replace("0X", "0x"), "MainThread", str(threading.main_thread().native_id))
        for line in self.out.read_text().splitlines():
            stack_s, _, n_s = line.rpartition(" ")
            try:
                n = int(n_s)
            except ValueError:
                continue
            frames = stack_s.split(";")
            head = ";".join(frames[:2]).lower()
            if not any(m.lower() in head for m in marks):
                continue
            stack = []
            for fr in reversed(frames[1:]):  # innermost first
                name, _, where = fr.partition(" (")
                path = where.rsplit(":", 1)[0].rstrip(")")
                stack.append(f"{_short(path)}:{name.rsplit('.', 1)[-1]}")  # (py-spy names Class.method)
            self.samples += n
            c = _component(tuple(stack))
            self.counts[c] = self.counts.get(c, 0) + n
            if c == "other" and stack:
                self.leaf[stack[0]] = self.leaf.get(stack[0], 0) + n


# --------------------------------------------------------------------------------------- server
def make_cert(directory: Path) -> tuple[Path, Path]:
    """A throwaway self-signed certificate for 127.0.0.1 (openssl)."""
    key, cert = directory / "key.pem", directory / "cert.pem"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", str(key), "-out",
                    str(cert), "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"],
                   check=True, capture_output=True)
    return cert, key


def make_ca_cert(directory: Path) -> tuple[Path, Path, Path]:
    """A throwaway CA and a certificate it signed for 127.0.0.1 (openssl, EC P-256): (CA, cert,
    key). The core's TLS (webpki) refuses a self-signed CA certificate as the server's own, so
    the bench and the tests trust this CA (an extra root: never read from a real run's config)."""
    ca_key, ca = directory / "ca.key", directory / "ca.pem"
    key, csr, cert, ext = directory / "key.pem", directory / "leaf.csr", directory / "cert.pem", directory / "leaf.ext"
    ec = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]
    subprocess.run(["openssl", "req", "-x509", *ec, "-keyout", str(ca_key), "-out", str(ca), "-days", "2",
                    "-subj", "/CN=apab loopback test CA", "-addext", "keyUsage=critical,keyCertSign,cRLSign"], check=True, capture_output=True)
    subprocess.run(["openssl", "req", *ec, "-keyout", str(key), "-out", str(csr), "-subj", "/CN=127.0.0.1"],
                   check=True, capture_output=True)
    ext.write_text("subjectAltName=IP:127.0.0.1\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature\n"
                   "extendedKeyUsage=serverAuth\nsubjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid,issuer\n")
    subprocess.run(["openssl", "x509", "-req", "-in", str(csr), "-CA", str(ca), "-CAkey", str(ca_key),
                    "-CAcreateserial", "-out", str(cert), "-days", "2", "-extfile", str(ext)],
                   check=True, capture_output=True)
    return ca, cert, key


def pem_to_der(path: Path) -> bytes:
    return ssl.PEM_cert_to_DER_cert(Path(path).read_text())


def _orphan_watch(parent: int) -> None:
    """Exit this (server) process as soon as its parent is gone (killed, crashed): no server is
    left behind."""
    def watch() -> None:
        while True:
            time.sleep(0.5)
            if os.getppid() != parent:
                os._exit(0)

    threading.Thread(target=watch, daemon=True, name="feedbench-orphan-watch").start()


def _serve(frames_path: str, cert: str | None, key: str | None, port_q: Any, go: Any, parent: int = 0) -> None:
    """The server process: one connection per socket index (its first message names it), each
    streamed its frames at their offsets from the start signal."""
    import pickle  # noqa: PLC0415

    if parent:
        _orphan_watch(parent)

    from websockets.asyncio.server import serve  # noqa: PLC0415

    with open(frames_path, "rb") as fh:
        by_shard: dict[int, list[tuple[float, str]]] = pickle.load(fh)
    ctx = None
    if cert:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(cert, key)
    t0_box: dict[str, float] = {}

    async def handler(ws: Any) -> None:
        first = await ws.recv()
        n = int(json.loads(first)["shard"])
        frames = by_shard.get(n, [])
        while "t0" not in t0_box:
            await asyncio.sleep(0.01)
        t0 = t0_box["t0"]
        i = 0
        while i < len(frames):
            now = time.monotonic() - t0
            due = frames[i][0]
            if due > now:
                await asyncio.sleep(due - now)
                continue
            while i < len(frames) and frames[i][0] <= now:
                await ws.send(frames[i][1])
                i += 1
        await ws.wait_closed()

    async def main() -> None:
        async with serve(handler, "127.0.0.1", 0, ssl=ctx, max_size=None, compression=None, ping_interval=None,
                         max_queue=None) as server:
            port_q.put(server.sockets[0].getsockname()[1])
            await asyncio.get_running_loop().run_in_executor(None, go.wait)
            t0_box["t0"] = time.monotonic()
            await asyncio.Future()

    asyncio.run(main())


# --------------------------------------------------------------------------------------- bench
def _bench_class() -> Any:
    from apab.observe.backlog_bench import BacklogBench  # noqa: PLC0415

    class FeedBench(BacklogBench):
        def __init__(self, work: Path, *, frames_per_s: float, seconds: float, bba_share: float,
                     overrides: dict[str, dict[str, Any]]):
            # frames_per_s counts every frame: price_change frames come at frames_per_s / (1 + bba_share)
            super().__init__(work, frames_per_s=frames_per_s / (1.0 + max(0.0, bba_share)), segment_s=seconds + 10.0,
                             segments=1, overrides=overrides)
            self.bba_share = bba_share
            self._bba_rng = random.Random(7)

        def _records(self) -> Any:
            rng = self._bba_rng
            for rec in super()._records():
                yield rec
                if rec["t"] == self.vc.start_ms or self.bba_share <= 0 or rng.random() >= self.bba_share:
                    continue
                ev = json.loads(rec["d"])
                ch = ev.get("price_changes") or []
                if not ch:
                    continue
                c = ch[rng.randrange(len(ch))]
                yield {"t": rec["t"], "k": "ws", "c": rec["c"], "d": json.dumps({
                    "market": ev.get("market"), "asset_id": c["asset_id"], "best_bid": c["best_bid"],
                    "best_ask": c["best_ask"], "spread": "0.02", "timestamp": ev["timestamp"],
                    "event_type": "best_bid_ask"})}

    return FeedBench


def run(work: Path, *, frames_per_s: float, seconds: float, tls: bool, convoy: bool, memory: bool,
        bba_share: float, overrides: dict[str, dict[str, Any]], sample: str | bool = "spy",
        sockets: str = "python", io_threads: int = 1, stall_s: float = 0.0) -> dict[str, Any]:
    import pickle  # noqa: PLC0415

    from websockets.asyncio.client import connect  # noqa: PLC0415

    from apab.observe.cpu_ledger import LEDGER, diff  # noqa: PLC0415
    from apab.observe.replay_bench import rss_mb  # noqa: PLC0415
    from apab.polymarket.ws import WS_CONNECT_OPTIONS, _stamp_receipts  # noqa: PLC0415

    if memory:
        import tracemalloc  # noqa: PLC0415

        tracemalloc.start(1)
    bench = _bench_class()(work, frames_per_s=frames_per_s, seconds=seconds, bba_share=bba_share,
                           overrides=overrides)
    setup = bench.setup()
    rt, feed = bench.rt, bench.feed
    setup["store"] = type(rt.store).__module__ + "." + type(rt.store).__name__
    setup["rss_mb_after_setup"] = rss_mb()
    mem: dict[str, Any] = {}
    if memory:
        snap = tracemalloc.take_snapshot()
        tracemalloc.stop()
        by_file: dict[str, int] = {}
        for st in snap.statistics("filename"):
            f = st.traceback[0].filename
            key = f.split("/src/apab/")[-1] if "/src/apab/" in f else ("<python stdlib/site>" if "python3" in f else f)
            by_file[key] = by_file.get(key, 0) + st.size
        mem["tracemalloc_mb_by_file"] = {k: round(v / 1e6, 1) for k, v in
                                         sorted(by_file.items(), key=lambda kv: -kv[1])[:30]}
        mem["tracemalloc_mb_total"] = round(sum(by_file.values()) / 1e6, 1)
        from apab.observe import memlog  # noqa: PLC0415

        roots = {"store": rt.store, "universe": rt.universe, "evaluators": rt.evaluators, "observer": rt.observer,
                 "markets_by_token": rt.markets_by_token, "feed": feed, "runtime": rt}
        mem["structures"] = memlog.snapshot(roots, top=25)
        mem["rss_mb"] = rss_mb()
    # frames by socket (the server streams them)
    frames = bench._frames(seconds)
    by_shard: dict[int, list[tuple[float, str]]] = {}
    for off, shard, text in frames:
        by_shard.setdefault(shard.index, []).append((off, text))
    tmp = Path(tempfile.mkdtemp(prefix="feedbench-", dir=str(work)))
    fpath = tmp / "frames.pkl"
    with open(fpath, "wb") as fh:
        pickle.dump(by_shard, fh)
    del frames
    ca = cert = key = None
    if tls:
        ca, cert, key = make_ca_cert(tmp)
    ctxm = mp.get_context("spawn")
    port_q, go = ctxm.Queue(), ctxm.Event()
    server = ctxm.Process(target=_serve, args=(str(fpath), str(cert) if cert else None, str(key) if key else None,
                                               port_q, go, os.getpid()), daemon=True)
    server.start()
    port = port_q.get(timeout=120)
    client_ctx = None
    if tls:
        client_ctx = ssl.create_default_context(cafile=str(ca))
    core_sockets: Any = None
    if sockets == "rust":  # the compiled core's actors: the bench trusts its throwaway CA
        from apab.polymarket.core_sockets import DRAIN_COALESCE_MS, CoreSockets  # noqa: PLC0415

        core_sockets = CoreSockets(io_threads=io_threads, extra_root_der=pem_to_der(ca) if ca else None,
                                   coalesce_ms=float(os.environ.get("APAB_BENCH_COALESCE_MS", "") or DRAIN_COALESCE_MS))
    url = f"{'wss' if tls else 'ws'}://127.0.0.1:{port}/"
    opts = {k: v for k, v in WS_CONNECT_OPTIONS.items() if k != "proxy"}
    loop = bench.loop
    stop = threading.Event()
    flushes: list[float] = []
    holds: list[float] = []
    out: dict[str, Any] = {}
    waits: list[float] = []  # every frame wait (ms) of the measured span
    lags: list[float] = []  # every applied lag sample (ms): exchange time -> handled
    measuring = [False]
    roll0 = feed._roll

    def roll(force: bool = False) -> None:  # (the frame waits, before a roll folds them)
        if measuring[0] and (force or feed._clock() - feed._rolled_at >= 1.0):
            waits.extend(feed._wait_cur)
        roll0(force)

    feed._roll = roll  # type: ignore[method-assign]

    def flusher() -> None:
        t_cpu = 0.0
        while not stop.wait(1.0):
            c = time.thread_time()
            bench._flush()
            t_cpu += time.thread_time() - c
            flushes.append(t_cpu)

    convoy_ops = [0]

    def burner() -> None:  # a CPU-bound Python thread (what a reload's _prepare or a status build does)
        x = 0
        while not stop.is_set():
            for i in range(10_000):
                x += i * i
            convoy_ops[0] += 1

    async def main() -> None:
        conns = []
        for n, shard in sorted(bench.shards.items()):
            conn = (await core_sockets.connect(url) if core_sockets is not None
                    else await connect(url, ssl=client_ctx, **opts))
            shard.conn = conn
            shard.rx = _stamp_receipts(conn, feed._wall_fn)
            await conn.send(json.dumps({"shard": n}))
            conns.append((shard, conn))
        ev_task = asyncio.ensure_future(rt._eval_loop())

        async def ticker() -> None:
            last = time.perf_counter()
            while not stop.is_set():
                await asyncio.sleep(0.001)
                now = time.perf_counter()
                holds.append(now - last)
                last = now

        async def jobs() -> None:
            while not stop.is_set():
                await asyncio.sleep(1.0)
                if measuring[0]:
                    for s in bench.shards.values():
                        lags.extend(s.lag_cur)
                bench._lag_check()
                rt.tick()

        async def stall() -> None:  # one loop stall of stall_s, 10 s into the measured span
            await asyncio.sleep(10.0)
            q0 = core_sockets.info() if core_sockets is not None else {}
            out["stall"] = {"s": stall_s, "rss_mb_before": rss_mb(), "queued_frames_before": q0.get("queued_frames")}
            time.sleep(stall_s)  # (on the loop: nothing is handled meanwhile)
            q1 = core_sockets._net.stats() if core_sockets is not None else {}
            out["stall"].update(rss_mb_after=rss_mb(), queued_frames_after=q1.get("queued_frames"),
                                queued_bytes_after=q1.get("queued_bytes"), queue_high_frames=q1.get("queue_high_frames"),
                                queue_high_bytes=q1.get("queue_high_bytes"))

        tick_task = asyncio.ensure_future(ticker())
        job_task = asyncio.ensure_future(jobs())
        readers = [asyncio.ensure_future(feed._read_loop(s, c)) for s, c in conns]
        frames0 = sum(s.frames for s in bench.shards.values())
        go.set()
        await asyncio.sleep(3.0)  # warm-up (connections streaming, caches filled)
        f1 = sum(s.frames for s in bench.shards.values())
        w0 = len(feed._wait_cur) + sum(h[3] for h in feed._wait_hist)
        wait_from = len(feed._wait_hist)
        spy = shutil.which("py-spy") or str(Path(sys.executable).with_name("py-spy"))
        sampler: Any = (SpySampler(spy, seconds - 5.0, tmp / "spy.txt") if sample == "spy" and Path(spy).exists()
                        else ComponentSampler(threading.get_ident()))
        out["sampler"] = type(sampler).__name__
        holds.clear()
        measuring[0] = True
        led0 = LEDGER.snapshot()  # (the CPU ledger: the measured span's difference is printed)
        cpu0, th0, t0 = time.process_time(), time.thread_time(), time.perf_counter()
        ev0, sk0 = rt.stats.evaluations, rt.eval_skips
        ch0 = rt.load.book_changes
        if sample:
            sampler.start()
        burn = None
        if convoy:
            burn = threading.Thread(target=burner, daemon=True)
            burn.start()
        out["threads_start"], out["fds_start"], out["rss_mb_start"] = _threads(), _fds(), rss_mb()
        stall_task = asyncio.ensure_future(stall()) if stall_s > 0 else None
        await asyncio.sleep(seconds - 4.0)
        cpu1, th1, t1 = time.process_time(), time.thread_time(), time.perf_counter()
        out["cpu_ledger"] = diff(LEDGER.snapshot(), led0)
        measuring[0] = False
        if sample:
            sampler.stop()
        f2 = sum(s.frames for s in bench.shards.values())
        out.update({"frames_measured": f2 - f1, "wall_s": round(t1 - t0, 2), "cpu_s": round(cpu1 - cpu0, 2),
                    "loop_thread_cpu_s": round(th1 - th0, 2),
                    "cpu_s_per_million_frames": round((cpu1 - cpu0) / max(1, f2 - f1) * 1e6, 1),
                    "loop_cpu_s_per_million_frames": round((th1 - th0) / max(1, f2 - f1) * 1e6, 1),
                    "us_cpu_per_frame": round((cpu1 - cpu0) / max(1, f2 - f1) * 1e6, 1),
                    "frames_per_s_handled": round((f2 - f1) / (t1 - t0)),
                    "evaluations": rt.stats.evaluations - ev0, "skips": rt.eval_skips - sk0,
                    "book_changes": rt.load.book_changes - ch0,
                    "frames_before_warmup": f1 - frames0, "convoy_ops": convoy_ops[0]})
        n = max(1, sampler.samples - sampler.idle)
        busy_share = n / max(1, sampler.samples)
        out["loop_busy_share_sampled"] = round(busy_share, 3)
        loop_us = (th1 - th0) / max(1, f2 - f1) * 1e6
        comp = {}
        for name, c in sorted(sampler.counts.items(), key=lambda kv: -kv[1]):
            comp[name] = {"share_pct": round(100.0 * c / n, 1), "us_per_frame": round(loop_us * c / n, 2)}
        out["loop_components"] = comp
        out["other_leaf_top"] = dict(sorted(sampler.leaf.items(), key=lambda kv: -kv[1])[:12])
        hs = sorted(holds)
        out["loop_hold_ms"] = {"p50": round(1000 * hs[len(hs) // 2], 2) if hs else None,
                               "p99": round(1000 * hs[int(0.99 * (len(hs) - 1))], 2) if hs else None,
                               "max": round(1000 * hs[-1], 2) if hs else None}
        hist = list(feed._wait_hist)[wait_from:]
        out["frame_wait_p95_ms_median_of_seconds"] = (sorted(h[1] for h in hist)[len(hist) // 2]
                                                      if hist else None)
        out["frame_wait_max_ms"] = max((h[2] for h in hist), default=None)
        ws_, ls_ = sorted(waits), sorted(lags)

        def pct(v: list[float], p: float) -> float | None:
            return round(v[min(len(v) - 1, int(p * (len(v) - 1)))], 2) if v else None

        out["frame_wait_ms"] = {"p50": pct(ws_, 0.5), "p95": pct(ws_, 0.95), "p99": pct(ws_, 0.99),
                                "max": pct(ws_, 1.0), "n": len(ws_)}
        out["applied_lag_ms"] = {"p50": pct(ls_, 0.5), "p95": pct(ls_, 0.95), "p99": pct(ls_, 0.99),
                                 "max": pct(ls_, 1.0), "n": len(ls_)}
        if core_sockets is not None:
            out["core_sockets"] = core_sockets.info()
        out["threads_end"], out["fds_end"] = _threads(), _fds()
        out["log_warnings"] = dict(_LOG_COUNTS)
        if stall_task is not None:
            await stall_task
        del w0
        stop.set()
        for r in readers:
            r.cancel()
        for t in (ev_task, tick_task, job_task):
            t.cancel()
        await asyncio.wait_for(asyncio.gather(*readers, ev_task, tick_task, job_task, return_exceptions=True), 30.0)
        await asyncio.wait_for(asyncio.gather(*(c.close() for _s, c in conns), return_exceptions=True), 15.0)
        if core_sockets is not None:
            await core_sockets.aclose()

    th = threading.Thread(target=flusher, daemon=True)
    th.start()
    try:
        try:
            loop.run_until_complete(asyncio.wait_for(main(), seconds + 120.0))
        except TimeoutError:  # (the teardown: the measurement is in ``out`` already)
            if "frames_measured" not in out:
                raise
            out["teardown_timeout"] = True
    finally:
        stop.set()
        th.join()
        server.terminate()
        server.join(5)
        bench.close()
    out["flush_thread_cpu_s"] = round(flushes[-1], 2) if flushes else 0.0
    if memory:  # the structures again after the run (what the evaluations and the feed added)
        from apab.observe import memlog  # noqa: PLC0415

        mem["structures_end"] = memlog.snapshot({"store": rt.store, "universe": rt.universe, "evaluators": rt.evaluators,
                                                 "observer": rt.observer, "markets_by_token": rt.markets_by_token,
                                                 "feed": feed, "runtime": rt}, top=25)
    out["rss_mb_end"] = rss_mb()
    out["peak_rss_mb"] = _peak_mb()
    core = getattr(rt.store, "core_version", None)
    return {"setup": setup, "run": out, "memory": mem, "tls": tls, "convoy": convoy,
            "frames_per_s": frames_per_s, "core": core, "sockets": sockets, "io_threads": io_threads}


_LOG_COUNTS: dict[str, int] = {}


class _CountingHandler(logging.Handler):
    """Counts the WARNING and higher records of the run (the soak: no error line)."""

    def emit(self, record: logging.LogRecord) -> None:
        _LOG_COUNTS[record.levelname] = _LOG_COUNTS.get(record.levelname, 0) + 1


def _threads() -> int:
    return len(os.listdir("/proc/self/task")) if os.path.isdir("/proc/self/task") else threading.active_count()


def _fds() -> int | None:
    for d in ("/proc/self/fd", "/dev/fd"):
        if os.path.isdir(d):
            return len(os.listdir(d))
    return None


def _peak_mb() -> float | None:
    try:
        import resource  # noqa: PLC0415

        r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return round(r / 1024.0 if sys.platform != "darwin" else r / 1e6, 1)
    except Exception:
        return None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m apab.observe.feed_bench", description=__doc__.split("\n\n")[0])
    ap.add_argument("work_dir")
    ap.add_argument("--markets", type=int, default=17_000)
    ap.add_argument("--copies", type=float, default=1.0)
    ap.add_argument("--frames-per-s", type=float, default=5000.0)
    ap.add_argument("--seconds", type=float, default=30.0)
    ap.add_argument("--bba-share", type=float, default=0.38, help="best_bid_ask frames per price_change frame")
    ap.add_argument("--no-tls", action="store_true")
    ap.add_argument("--sockets", choices=("python", "rust"), default="python",
                    help="the feed's sockets: websockets on the loop, or the compiled core's actors")
    ap.add_argument("--io-threads", type=int, default=1, help="the core's I/O threads (with --sockets rust)")
    ap.add_argument("--stall-s", type=float, default=0.0, help="block the loop this long, 10 s into the run")
    ap.add_argument("--convoy", action="store_true")
    ap.add_argument("--memory", action="store_true")
    ap.add_argument("--sampler", choices=("spy", "inproc", "none"), default="spy",
                    help="py-spy (default, unbiased), the in-process sampler, or none (no profiler at all)")
    ap.add_argument("--set", action="append", default=[], metavar="SECTION.KEY=JSON")
    ap.add_argument("--json", default=None)
    a = ap.parse_args(argv)
    work = Path(a.work_dir)
    work.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.WARNING, filename=str(work / "feed_bench.log"), filemode="w",
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    h = _CountingHandler(level=logging.WARNING)
    logging.getLogger().addHandler(h)
    from apab.observe.stall_bench import synthetic_catalog  # noqa: PLC0415

    if not (work / "apab.db").exists():
        print(json.dumps(synthetic_catalog(work / "apab.db", a.markets, copies=a.copies)), file=sys.stderr)
    overrides: dict[str, dict[str, Any]] = {"observe": {"max_markets": 10_000_000}}
    for item in a.set:
        k, _, value = item.partition("=")
        section, _, name = k.partition(".")
        overrides.setdefault(section, {})[name] = json.loads(value)
    gc.collect()
    rep = run(work, frames_per_s=a.frames_per_s, seconds=a.seconds, tls=not a.no_tls, convoy=a.convoy,
              memory=a.memory, bba_share=a.bba_share, overrides=overrides,
              sample=False if a.sampler == "none" else a.sampler, sockets=a.sockets, io_threads=a.io_threads,
              stall_s=a.stall_s)
    text = json.dumps(rep, indent=1, default=str)
    if a.json:
        Path(a.json).write_text(text + "\n")
    print(text)
    os._exit(0)  # (the server process and the loop's leftovers: nothing to clean up)


if __name__ == "__main__":
    raise SystemExit(main())
