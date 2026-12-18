"""Small helpers of the market feed that are not about books: the clock offset estimator, the
connection-open pacing, the event-loop delay monitor and the open-files limit.

Clock offset (local wall clock minus exchange clock, ms). Lag = receive ms - exchange timestamp -
offset, so the offset must be known to well under the lag limit (1.5 s). Two estimates:

* HTTP: CLOB ``GET /time`` returns whole seconds S (VERIFY-LIVE: truncated, not rounded). A
  request sent at local t0 and answered at t1 was served at some local t in [t0, t1] while the
  server clock read [S, S + 1000), so offset is in (t0 - S - 1000, t1 - S]. The intersection of
  several such intervals, taken at different phases of the second (samples spaced 1.125 s),
  narrows it to about the round trip; its midpoint is the estimate and its half width the error.
  An empty intersection (a clock step mid-batch, rounding instead of truncation) falls back to
  the median of the midpoints with an error of 500 ms + half the longest round trip.
* Feed: the minimum of raw (receive - exchange ts) over all sockets per 10 s bucket, median over
  the last 30 buckets (5 min). raw = offset + network latency + backlog >= offset, so this is
  the offset plus the minimal one-way latency (tens of ms): it reads lag as the delay ABOVE the
  fastest frames. Its risk: a backlog on every socket for minutes would be absorbed into it.

Applied: the feed estimate clamped into the HTTP interval (so neither a slow HTTP round trip nor
a market-wide backlog can move it by more than the interval's width), the HTTP midpoint without
a feed estimate, the feed estimate (or, in the first seconds, the minimum raw seen so far) without
HTTP, else 0. Error: at most the HTTP interval's width when both exist; without HTTP, unknown in
the absorbing direction (a market-wide backlog at start reads as lag 0) - logged.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import statistics
import time
from collections import deque
from collections.abc import Awaitable, Callable
from typing import Any

log = logging.getLogger(__name__)

HTTP_SAMPLES = 8
HTTP_SPACING_S = 1.125  # 1 s + 1/8 s: the 8 samples fall at 8 different phases of the server's second
FEED_BUCKET_S = 10.0
FEED_BUCKETS = 30  # 5 minutes
OFFSET_WARN_MS = 1000.0
SECONDS_BELOW = 1e11  # a server time below this is unix seconds (ms timestamps passed 1e12 in 2001)


class ClockOffset:
    """Local-minus-exchange clock offset estimator (see the module docstring)."""

    def __init__(self, *, buckets: int = FEED_BUCKETS, min_buckets: int = 3):
        self._minima: deque[float] = deque(maxlen=max(1, int(buckets)))
        self.min_buckets = max(1, int(min_buckets))
        self.provisional: float | None = None  # lowest raw seen while no bucket is complete
        self.http_lo: float | None = None
        self.http_hi: float | None = None
        self.http_ms: float | None = None
        self.http_error_ms: float | None = None
        self.http_samples = 0
        self.http_at_ms: float | None = None
        self._warned = False

    # ---------------------------------------------------------------- feed side
    def add_bucket_min(self, raw_min: float) -> None:
        if math.isfinite(raw_min):
            self._minima.append(float(raw_min))

    def see_raw(self, raw: float) -> None:
        if self.provisional is None or raw < self.provisional:
            self.provisional = float(raw)

    @property
    def feed_ms(self) -> float | None:
        if len(self._minima) >= self.min_buckets:
            return float(statistics.median(self._minima))
        return None

    # ---------------------------------------------------------------- HTTP side
    def add_http_batch(self, samples: list[tuple[float, float, float]], *, at_ms: float | None = None) -> None:
        """``samples``: (local ms sent, local ms answered, server ms = whole seconds * 1000)."""
        good = [(t0, t1, s) for t0, t1, s in samples if t1 >= t0]
        if not good:
            return
        lo = max(t0 - s - 1000.0 for t0, _t1, s in good)
        hi = min(t1 - s for _t0, t1, s in good)
        if lo <= hi:
            self.http_lo, self.http_hi = lo, hi
            self.http_ms = (lo + hi) / 2.0
            self.http_error_ms = (hi - lo) / 2.0
        else:
            mids = [(t0 + t1) / 2.0 - s - 500.0 for t0, t1, s in good]
            rtt = max(t1 - t0 for t0, t1, _s in good)
            mid = float(statistics.median(mids))
            err = 500.0 + rtt / 2.0
            self.http_ms, self.http_error_ms = mid, err
            self.http_lo, self.http_hi = mid - err, mid + err
        self.http_samples = len(good)
        self.http_at_ms = at_ms

    # ---------------------------------------------------------------- applied
    @property
    def offset_ms(self) -> float:
        feed = self.feed_ms
        if feed is None:
            feed = self.provisional
        if self.http_ms is not None:
            if feed is None:
                return self.http_ms
            lo = self.http_lo if self.http_lo is not None else self.http_ms
            hi = self.http_hi if self.http_hi is not None else self.http_ms
            return min(max(feed, lo), hi)
        return 0.0 if feed is None else feed

    @property
    def source(self) -> str:
        feed = self.feed_ms is not None or self.provisional is not None
        if self.http_ms is not None:
            return "http+feed" if feed else "http"
        if self.feed_ms is not None:
            return "feed"
        return "provisional" if self.provisional is not None else "none"

    def check_warning(self) -> None:
        """Log once when |offset| exceeds 1 s (and once when it is back under)."""
        off = self.offset_ms
        big = abs(off) > OFFSET_WARN_MS and self.source not in ("none", "provisional")
        if big and not self._warned:
            log.warning("feed: the local clock is %+.0f ms off the exchange clock (%s estimate); lag is corrected"
                        " for it - fix the machine's time sync if this persists", off, self.source)
        elif not big and self._warned:
            log.info("feed: clock offset back under 1 s (%+.0f ms)", off)
        self._warned = big

    def stats(self) -> dict[str, Any]:
        def r(v: float | None) -> float | None:
            return None if v is None else round(v, 1)

        return {"offset_ms": r(self.offset_ms), "source": self.source, "http_offset_ms": r(self.http_ms),
                "http_error_ms": r(self.http_error_ms), "http_samples": self.http_samples,
                "feed_offset_ms": r(self.feed_ms), "feed_buckets": len(self._minima),
                "provisional_ms": r(self.provisional)}


async def sample_server_clock(server_time: Callable[[], Awaitable[int]], wall_ms: Callable[[], float],
                              sleep: Callable[[float], Awaitable[None]], *, n: int = HTTP_SAMPLES,
                              spacing_s: float = HTTP_SPACING_S) -> list[tuple[float, float, float]]:
    """``n`` (sent, answered, server ms) samples of ``server_time`` (failures skipped)."""
    out: list[tuple[float, float, float]] = []
    for i in range(n):
        if i:
            await sleep(spacing_s)
        t0 = float(wall_ms())
        try:
            server = await server_time()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.debug("feed: server time sample failed: %s", exc)
            continue
        t1 = float(wall_ms())
        if isinstance(server, int | float) and not isinstance(server, bool):
            server = float(server)
            if 0 < server < SECONDS_BELOW:  # ClobClient.server_time gives unix seconds; the estimator wants ms
                server *= 1000.0
            out.append((t0, t1, server))
    return out


class TokenBucket:
    """At most ``rate`` acquisitions per second on average, bursts of ``burst``; callers queue
    in order (connection opens: a mass reconnect is spread out instead of hitting the server at
    once)."""

    def __init__(self, rate: float, *, burst: float | None = None, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep, slot: tuple[int, int] | None = None):
        """``slot`` = (i, K): one of K processes sharing one pace (``rate`` is its 1/K share): it
        acquires only at times n * K / (K x rate) + i / (K x rate) of the monotonic clock (shared by
        the processes of one machine), one per slot, no burst - the K together never exceed K x
        ``rate`` per second, even when all of them want to open at once (after an outage)."""
        self.rate = float(rate)
        self.slot = (int(slot[0]), max(1, int(slot[1]))) if slot else None
        self._last_slot = -1
        self.burst = float(burst if burst is not None else max(1.0, rate))
        self._tokens = self.burst
        self._clock = clock
        self._sleep = sleep
        self._at = clock()
        self._lock: asyncio.Lock | None = None
        self.waited_s = 0.0

    def _refill(self) -> None:
        now = self._clock()
        if now > self._at:
            self._tokens = min(self.burst, self._tokens + (now - self._at) * self.rate)
        self._at = now

    async def acquire(self) -> None:
        if not (self.rate > 0 and math.isfinite(self.rate)):
            return
        if self._lock is None:
            self._lock = asyncio.Lock()
        if self.slot is not None:
            await self._acquire_slot()
            return
        async with self._lock:
            self._refill()
            while self._tokens < 1.0 - 1e-9:  # (float rounding of the refill must not spin)
                wait = (1.0 - self._tokens) / self.rate
                self.waited_s += wait
                await self._sleep(wait)
                self._refill()
            self._tokens = max(0.0, self._tokens - 1.0)

    def set_rate(self, rate: float) -> None:
        """A new pace (the exchange refused connections, or the pace recovers): the burst shrinks
        with it (no catching up at the old pace's burst) and the slots start from now."""
        self._refill()
        slower = float(rate) < self.rate
        self.rate = float(rate)
        self.burst = max(1.0, self.rate) if math.isfinite(self.rate) else self.burst
        self._tokens = min(self._tokens, 1.0 if slower else self.burst)
        self._last_slot = -1  # (slot numbers of the old period mean nothing in the new one)

    async def _acquire_slot(self) -> None:
        index, k = self.slot  # type: ignore[misc]
        period = 1.0 / self.rate  # this process's slots: every K-th slot of the whole pace (K x rate)
        phase = index * period / k
        assert self._lock is not None
        async with self._lock:
            now = self._clock()
            n = max(math.ceil((now - phase) / period - 1e-9), self._last_slot + 1)
            wait = n * period + phase - now
            if wait > 0:
                self.waited_s += wait
                await self._sleep(wait)
            self._last_slot = n


class MinuteStats:
    """p50 / p95 / max (and count) of values per minute: the last full minute, or the minute so
    far before the first one ends."""

    def __init__(self, minute_s: float = 60.0, clock: Callable[[], float] = time.monotonic):
        self.minute_s = float(minute_s)
        self._clock = clock
        self._values: list[float] = []
        self._start = clock()
        self.last_minute: dict[str, float | None] | None = None

    def add(self, value: float) -> None:
        self._values.append(float(value))
        now = self._clock()
        if now - self._start >= self.minute_s:
            self.last_minute = _summary(self._values)
            self._values = []
            self._start = now

    def stats(self) -> dict[str, float | None]:
        return self.last_minute if self.last_minute is not None else _summary(self._values)


class LoopMonitor(MinuteStats):
    """Event-loop delay: how much a short sleep overshoots (ms), as p50 / p95 / max per minute."""

    def __init__(self, period_s: float = 0.1, minute_s: float = 60.0, clock: Callable[[], float] = time.monotonic):
        super().__init__(minute_s, clock)
        self.period_s = float(period_s)

    async def run(self) -> None:
        mono = time.monotonic
        while True:
            t0 = mono()
            await asyncio.sleep(self.period_s)
            self.add(max(0.0, (mono() - t0 - self.period_s) * 1000.0))


def _summary(values: list[float]) -> dict[str, float | None]:
    if not values:
        return {"p50": None, "p95": None, "max": None, "n": 0}
    v = sorted(values)
    return {"p50": round(_pct(v, 0.5), 2), "p95": round(_pct(v, 0.95), 2), "max": round(v[-1], 2), "n": len(v)}


def _pct(sorted_values: list[float], q: float) -> float:
    i = min(len(sorted_values) - 1, max(0, int(math.ceil(q * len(sorted_values))) - 1))
    return sorted_values[i]


def raise_nofile_limit(target: int = 65536) -> tuple[int, int] | None:
    """Raise the soft open-files limit toward ``target`` (never above the hard limit; macOS also
    refuses more than its per-process maximum, so smaller values are tried). Returns (old, new)
    soft limits, None where ``resource`` does not exist. Never raises."""
    try:
        import resource  # noqa: PLC0415 - not on Windows
    except ImportError:
        return None
    with contextlib.suppress(Exception):
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft == resource.RLIM_INFINITY or soft >= target:
            return soft, soft
        cap = target if hard == resource.RLIM_INFINITY else min(target, hard)
        for want in (cap, 24576, 10240, 8192, 4096):
            if want <= soft or want > cap:
                continue
            try:
                resource.setrlimit(resource.RLIMIT_NOFILE, (want, hard))
                return soft, want
            except (ValueError, OSError):
                continue
        return soft, soft
    return None
