"""Measurement hooks of the capacity probe, attached to the production feed without changing it.

* ``FrameMeter.tee`` is the feed's raw-feed tee (``MarketFeed.set_tee``): it sees every text
  frame (PONG excepted) with its connection, right before the feed parses and applies it, and
  the open/close records of each connection. Its call time is the RECEIVE time that matters:
  when our process gets to the frame, i.e. including any backlog in front of it.
* ``ProbeStore`` is the production ``OrderBookStore`` with two counting overrides: each
  ``price_change`` entry (``apply_level``) and each ``book`` (``apply_snapshot``) is attributed
  to its token and, through the frame's exchange ``timestamp``, gives the LAG
  (receive time + clock offset - exchange time) of the frame.
* ``FrameMeter.on_event`` (the feed's ``on_event``) attributes ``best_bid_ask`` /
  ``last_trade_price`` frames to their token and marks ``new_market`` / ``market_resolved``.

Everything is processed inline by the feed (no await between the tee call and the frame's last
entry), so "the current frame" is well defined; it is closed when the next frame arrives or
when the sampler reads the counters. Bytes are characters of the decoded text (the feed is
ASCII JSON, so the same). A frame's bytes are split evenly over the tokens it touched.
"""

from __future__ import annotations

import asyncio
import bisect
import contextlib
import math
import os
import subprocess
import sys
import time
from collections.abc import Callable, Iterable
from typing import Any

from apab.polymarket.books import OrderBookStore

KINDS = ("book", "custom", "other")  # bytes not tied to a subscribed token


def _lag_edges() -> list[float]:
    pos = [0.0]
    v = 1.0
    while v < 7_200_000:  # 2 h
        pos.append(round(v, 3))
        v *= 1.05
    return sorted({-x for x in pos} | set(pos))


_EDGES = _lag_edges()


class LagHistogram:
    """Log-bucketed histogram of lags in ms (5% resolution, negative values allowed) with the
    exact count, min, max and mean; O(1) memory per interval whatever the frame rate."""

    __slots__ = ("counts", "n", "lo", "hi", "total")

    def __init__(self) -> None:
        self.counts = [0] * (len(_EDGES) + 1)
        self.n = 0
        self.lo = math.inf
        self.hi = -math.inf
        self.total = 0.0

    def add(self, v: float) -> None:
        self.counts[bisect.bisect_left(_EDGES, v)] += 1
        self.n += 1
        self.total += v
        if v < self.lo:
            self.lo = v
        if v > self.hi:
            self.hi = v

    def merge(self, other: LagHistogram) -> None:
        for i, c in enumerate(other.counts):
            if c:
                self.counts[i] += c
        self.n += other.n
        self.total += other.total
        self.lo = min(self.lo, other.lo)
        self.hi = max(self.hi, other.hi)

    def quantile(self, q: float) -> float | None:
        """Upper edge of the bucket holding the q-quantile, clamped to [min, max]."""
        if self.n == 0:
            return None
        rank = q * self.n
        acc = 0
        for i, c in enumerate(self.counts):
            acc += c
            if acc >= rank and c:
                edge = _EDGES[i] if i < len(_EDGES) else self.hi
                return min(self.hi, max(self.lo, edge))
        return self.hi

    def summary(self) -> dict[str, Any]:
        if self.n == 0:
            return {"n": 0}
        return {
            "n": self.n,
            "p50": _r(self.quantile(0.50)), "p95": _r(self.quantile(0.95)), "p99": _r(self.quantile(0.99)),
            "max": _r(self.hi), "min": _r(self.lo), "mean": _r(self.total / self.n),
        }

    def to_dict(self) -> dict[str, Any]:
        """Sparse form for passing between processes."""
        return {"c": {i: c for i, c in enumerate(self.counts) if c}, "n": self.n, "lo": self.lo,
                "hi": self.hi, "t": self.total}

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> LagHistogram:
        h = cls()
        for i, c in d.get("c", {}).items():
            h.counts[int(i)] = c
        h.n, h.lo, h.hi, h.total = d.get("n", 0), d.get("lo", math.inf), d.get("hi", -math.inf), d.get("t", 0.0)
        return h


def _r(v: float | None, nd: int = 1) -> float | None:
    if v is None or not math.isfinite(v):
        return None
    return round(v, nd)


def percentile(values: list[float], q: float) -> float | None:
    """Nearest-rank percentile of a small list (None if empty)."""
    if not values:
        return None
    s = sorted(values)
    k = min(len(s) - 1, max(0, math.ceil(q * len(s)) - 1))
    return s[k]


def close_reason_key(reason: str) -> str:
    """A short, countable form of the feed's close reason."""
    r = str(reason)
    if r.startswith("no frame/PONG"):
        return "silent (pong timeout)"
    if r.startswith("lost:"):
        return "lost: " + r[5:].strip().split(";")[0][:60]
    if r.startswith("ping failed"):
        return "ping failed"
    if r.startswith("error:"):
        return "error: " + r[6:].strip()[:60]
    return r[:60]


class FrameMeter:
    """Per-interval and cumulative traffic counters of one feed (see the module docstring)."""

    def __init__(self, token_tier: dict[str, int], *, wall_ms: Callable[[], float] | None = None,
                 mono: Callable[[], float] = time.monotonic, n_tiers: int = 3):
        self._wall_ms = wall_ms or (lambda: time.time() * 1000.0)
        self._mono = mono
        self.n_tiers = n_tiers
        self.token_tier = token_tier
        self.offset_ms = 0.0  # exchange clock minus local clock
        # per token: [messages, bytes, tier]
        self.load: dict[str, list] = {}
        self.capture: list[tuple[float, str]] | None = None  # raw frames, only while capturing
        self.capture_limit = 0
        self.book_watch: dict[str, float] = {}  # token -> mono time of its re-subscribe
        self.book_seen: list[tuple[str, float, float]] = []  # (token, ms to its book, bytes)
        self.on_frame_end: Callable[[set[str]], None] | None = None
        self.opens = 0
        self.closes = 0
        self.close_reasons: dict[str, int] = {}
        self._cur_bytes = 0
        self._cur_recv = 0.0
        self._cur_ts: int | None = None
        self._cur_tokens: list[str] = []
        self._cur_kind: str | None = None
        self._cur_text: str | None = None
        self._cur_books: list[str] = []
        self._cur_seen: list[tuple[str, float]] = []
        self.reset_interval()

    # ------------------------------------------------------------------ interval counters
    def reset_interval(self) -> None:
        self.frames = 0
        self.bytes = 0
        self.entries = 0
        self.books = 0
        self.tier_bytes = [0.0] * self.n_tiers
        self.tier_entries = [0] * self.n_tiers
        self.kind_bytes = dict.fromkeys(KINDS, 0)
        self.kind_frames = dict.fromkeys(KINDS, 0)
        self.lag = LagHistogram()
        self.book_lag = LagHistogram()

    def take(self) -> dict[str, Any]:
        """Close the current frame and return (and reset) this interval's counters."""
        self._finish()
        out = {
            "frames": self.frames, "bytes": self.bytes, "entries": self.entries, "books": self.books,
            "tier_bytes": [round(b) for b in self.tier_bytes], "tier_entries": list(self.tier_entries),
            "kind_bytes": dict(self.kind_bytes), "kind_frames": dict(self.kind_frames),
            "lag": self.lag, "book_lag": self.book_lag,
            "opens": self.opens, "closes": self.closes, "close_reasons": dict(self.close_reasons),
        }
        self.opens = self.closes = 0
        self.close_reasons = {}
        self.reset_interval()
        return out

    # ------------------------------------------------------------------ feed hooks
    def tee(self, kind: str, conn: int, payload: Any) -> None:
        if kind == "ws":
            self._finish()
            self._cur_recv = self._wall_ms()
            self._cur_bytes = len(payload)
            self._cur_text = payload
            if self.capture is not None and len(self.capture) < self.capture_limit:
                self.capture.append((self._cur_recv, payload))
        elif kind == "open":
            self.opens += 1
        elif kind == "close":
            self.closes += 1
            key = close_reason_key(payload.get("reason", "") if isinstance(payload, dict) else payload)
            self.close_reasons[key] = self.close_reasons.get(key, 0) + 1

    def on_event(self, ev: dict) -> None:
        etype = ev.get("event_type")
        if etype in ("new_market", "market_resolved"):
            self._cur_kind = "custom"
            return
        token = ev.get("asset_id")
        if token is not None:
            self._cur_tokens.append(str(token))

    def entry(self, token: str, ts: int | None) -> None:
        self.entries += 1
        self._cur_tokens.append(token)
        if ts is not None and ts != self._cur_ts:
            self._cur_ts = ts
            self.lag.add(self._cur_recv + self.offset_ms - ts)

    def book(self, token: str, ts: int | None) -> None:
        self.books += 1
        self.entries += 1
        self._cur_tokens.append(token)
        self._cur_books.append(token)
        if self.book_watch:
            t0 = self.book_watch.pop(token, None)
            if t0 is not None:  # time at receipt; bytes when the frame closes
                self._cur_seen.append((token, (self._mono() - t0) * 1000.0))
        if ts is not None:
            self.book_lag.add(self._cur_recv + self.offset_ms - ts)

    def _finish(self) -> None:
        nbytes = self._cur_bytes
        if not nbytes and self._cur_text is None:
            return
        self.frames += 1
        self.bytes += nbytes
        tokens = self._cur_tokens
        if tokens:
            share = nbytes / len(tokens)
            load, tier_of, tb, te = self.load, self.token_tier, self.tier_bytes, self.tier_entries
            for t in tokens:
                rec = load.get(t)
                if rec is None:
                    rec = load[t] = [0, 0.0, tier_of.get(t, 0)]
                rec[0] += 1
                rec[1] += share
                tb[rec[2]] += share
                te[rec[2]] += 1
            if self._cur_books:
                kind = "book"
                self.kind_bytes[kind] += nbytes
                self.kind_frames[kind] += 1
                for t, ms in self._cur_seen:
                    self.book_seen.append((t, ms, share))
            touched = set(tokens)
        else:
            kind = self._cur_kind
            if kind is None:
                text = self._cur_text or ""
                kind = "custom" if ("new_market" in text or "market_resolved" in text) else "other"
            self.kind_bytes[kind] += nbytes
            self.kind_frames[kind] += 1
            touched = set()
        self._cur_bytes = 0
        self._cur_text = None
        self._cur_ts = None
        self._cur_kind = None
        self._cur_tokens = []
        self._cur_books = []
        self._cur_seen = []
        if touched and self.on_frame_end is not None:
            self.on_frame_end(touched)


class ProbeStore(OrderBookStore):
    """The production store, counting each applied entry for a ``FrameMeter``."""

    def __init__(self, meter: FrameMeter, clock: Callable[[], float] = time.monotonic):
        super().__init__(clock=clock)
        self.meter = meter

    def apply_snapshot(self, token_id, bids, asks, exchange_ts_ms=None, tick_size=None,
                       min_order_size=None, book_hash=None, mark_alive=True) -> None:
        if mark_alive:
            self.meter.book(token_id, exchange_ts_ms)
        super().apply_snapshot(token_id, bids, asks, exchange_ts_ms=exchange_ts_ms, tick_size=tick_size,
                               min_order_size=min_order_size, book_hash=book_hash, mark_alive=mark_alive)

    def apply_level(self, token_id, side, price, size, exchange_ts_ms=None) -> None:
        self.meter.entry(token_id, exchange_ts_ms)
        super().apply_level(token_id, side, price, size, exchange_ts_ms)


class LoopMonitor:
    """Event-loop delay: how much a 100 ms sleep overshoots (ms), collected per interval."""

    def __init__(self, period_s: float = 0.1):
        self.period_s = period_s
        self.values: list[float] = []

    async def run(self) -> None:
        mono = time.monotonic
        while True:
            t0 = mono()
            await asyncio.sleep(self.period_s)
            self.values.append(max(0.0, (mono() - t0 - self.period_s) * 1000.0))

    def take(self) -> dict[str, Any]:
        v, self.values = self.values, []
        return {"p50": _r(percentile(v, 0.5)), "p95": _r(percentile(v, 0.95)), "max": _r(max(v) if v else None)}


# ------------------------------------------------------------------------------ process / system


def rss_mb() -> float | None:
    """Current resident memory of this process in MB (Linux /proc, else ``ps``, else peak)."""
    try:
        with open("/proc/self/statm") as fh:
            return int(fh.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") / 1e6
    except (OSError, ValueError, IndexError, AttributeError):
        pass
    with contextlib.suppress(Exception):
        out = subprocess.run(["ps", "-o", "rss=", "-p", str(os.getpid())], capture_output=True, text=True,
                             timeout=5).stdout.strip()
        if out:
            return int(out) * 1024 / 1e6
    with contextlib.suppress(Exception):
        import resource

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return peak / 1e6 if sys.platform == "darwin" else peak * 1024 / 1e6
    return None


class SystemCpu:
    """System-wide CPU busy percent between calls (Linux /proc/stat; elsewhere the load average
    only)."""

    def __init__(self) -> None:
        self._last = self._read()

    @staticmethod
    def _read() -> tuple[int, int] | None:
        try:
            with open("/proc/stat") as fh:
                parts = [int(x) for x in fh.readline().split()[1:]]
            idle = parts[3] + (parts[4] if len(parts) > 4 else 0)
            return sum(parts), idle
        except (OSError, ValueError, IndexError):
            return None

    def take(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        with contextlib.suppress(OSError, AttributeError):
            out["load1"] = round(os.getloadavg()[0], 2)
        now = self._read()
        if now is not None and self._last is not None and now[0] > self._last[0]:
            dt, di = now[0] - self._last[0], now[1] - self._last[1]
            out["busy_pct"] = round(100.0 * (dt - di) / dt, 1)
        self._last = now
        return out


def rate_summary(counters: dict[str, Any], seconds: float) -> dict[str, Any]:
    """Per-second rates of one interval's ``FrameMeter.take`` counters (lag histograms
    summarised)."""
    s = max(seconds, 1e-9)
    return {
        "frames_s": round(counters["frames"] / s, 1),
        "entries_s": round(counters["entries"] / s, 1),
        "books_s": round(counters["books"] / s, 2),
        "bytes_s": round(counters["bytes"] / s),
        "mbit_s": round(counters["bytes"] * 8 / s / 1e6, 3),
        "tier_bytes_s": [round(b / s) for b in counters["tier_bytes"]],
        "tier_entries_s": [round(e / s, 1) for e in counters["tier_entries"]],
        "kind_bytes_s": {k: round(v / s) for k, v in counters["kind_bytes"].items()},
        "lag_ms": counters["lag"].summary(),
        "book_lag_ms": counters["book_lag"].summary(),
    }


def token_load_rows(load: dict[str, list], seconds: dict[str, float],
                    token_tier: dict[str, int]) -> Iterable[tuple[str, int, float, float, int]]:
    """(token, messages, bytes, seconds subscribed, tier) for every token that was subscribed."""
    for t, secs in seconds.items():
        rec = load.get(t)
        if rec is None:
            yield t, 0, 0.0, secs, token_tier.get(t, 0)
        else:
            yield t, rec[0], rec[1], secs, rec[2]
