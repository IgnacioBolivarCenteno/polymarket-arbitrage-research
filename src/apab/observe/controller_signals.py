"""The load controller's signals, gathered cheaply once per period from the feed and the runtime.

Every period at up to ~150,000 tokens, so nothing here walks the tokens (``MarketFeed.stats()``
counts dirty books over every token: it is NOT called):

* ``wait_ms``: how long frames waited in this process between their receipt and their handling
  (``MarketFeed.frame_wait_ms``: median of the per-second p95 over 5 s). The load signal of the
  feed: the network's lateness is not in it.
* ``lag_ms`` (recorded, decides nothing: see :mod:`apab.observe.controller`): per connected socket, the median of its recent per-check lag maxima (the feed keeps
  one maximum per ping interval over its lag window), at least its last PONG round trip; the
  worst socket's. Fallback: the worst ``lag_ms`` of ``MarketFeed.health()`` (a window maximum).
* ``loop_delay_p95_ms``: the feed's ``LoopMonitor`` (p95 of the last minute).
* ``backlog_age_ms``: age of the oldest relationship waiting for evaluation (the runtime's
  ``_dirty_since``; 0 when nothing waits).
* ``cpu_pct``: CPU time over wall time since the previous period, % of one core: the event loop
  thread's (``ControllerWiring`` passes ``time.thread_time``), not the worker threads' (reload, archive).
* ``frames_s``: the sockets' decayed frames/s.

A missing piece gives None (the controller ignores an unknown signal).
"""

from __future__ import annotations

import math
import statistics
import time
from collections.abc import Callable, Mapping
from typing import Any

from apab.observe.controller import Signals


def _finite(x: Any) -> float | None:
    if isinstance(x, bool) or not isinstance(x, int | float) or not math.isfinite(x):
        return None
    return float(x)


def feed_lag_ms(feed: Any) -> float | None:
    """The worst connected socket's recent lag (see the module docstring); None when unknown."""
    shards = getattr(feed, "_shards", None)
    if isinstance(shards, list | tuple):
        worst: float | None = None
        for s in shards:
            if not getattr(s, "connected", False):
                continue
            hist = getattr(s, "lag_hist", None) or ()
            vals = [m for _t, m, _v in hist]
            cur = getattr(s, "lag_cur", None)
            if cur:
                vals.append(max(cur))
            lag = float(statistics.median(vals)) if vals else _finite(getattr(s, "lag_ms", None))
            rtt = _finite(getattr(s, "pong_rtt_ms", None))
            if rtt is not None and (lag is None or rtt > lag):
                lag = rtt
            if lag is not None and (worst is None or lag > worst):
                worst = lag
        return worst
    health = getattr(feed, "health", None)
    if callable(health):
        try:
            lags = [v for sh in health().get("shards", ()) if sh.get("connected")
                    and (v := _finite(sh.get("lag_ms"))) is not None]
        except Exception:
            return None
        return max(lags) if lags else None
    return None


def frame_wait_ms(feed: Any) -> float | None:
    fn = getattr(feed, "frame_wait_ms", None)
    if not callable(fn):
        return None
    try:
        return _finite(fn())
    except Exception:
        return None


def loop_delay_p95_ms(feed: Any) -> float | None:
    monitor = getattr(feed, "loop_monitor", None)
    stats = getattr(monitor, "stats", None)
    if not callable(stats):
        return None
    try:
        return _finite(stats().get("p95"))
    except Exception:
        return None


def frames_per_s(feed: Any) -> float | None:
    shards = getattr(feed, "_shards", None)
    if not isinstance(shards, list | tuple):
        return None
    rates = [_finite(getattr(s, "frames_rate", None)) for s in shards]
    known = [r for r in rates if r is not None]
    return sum(known) if known else None


class SignalsAdapter:
    """One :class:`Signals` per call (:meth:`gather`); keeps the CPU baseline between calls."""

    def __init__(self, *, clock: Callable[[], float] = time.monotonic,
                 process_time: Callable[[], float] = time.process_time):
        self.clock = clock
        self.process_time = process_time
        self._base: tuple[float, float] | None = None

    def cpu_pct(self) -> float | None:
        now, pt = self.clock(), self.process_time()
        base, self._base = self._base, (now, pt)
        if base is None or now <= base[0]:
            return None
        return max(0.0, (pt - base[1]) / (now - base[0]) * 100.0)

    def gather(self, feed: Any, dirty_since: Mapping[str, float], now_ms: int) -> Signals:
        now = self.clock()
        backlog = (now - min(dirty_since.values())) * 1000.0 if dirty_since else 0.0
        return Signals(ts_ms=int(now_ms), lag_ms=feed_lag_ms(feed) if feed is not None else None,
                       loop_delay_p95_ms=loop_delay_p95_ms(feed) if feed is not None else None,
                       backlog_age_ms=max(0.0, backlog), cpu_pct=self.cpu_pct(),
                       frames_s=frames_per_s(feed) if feed is not None else None,
                       wait_ms=frame_wait_ms(feed) if feed is not None else None)
