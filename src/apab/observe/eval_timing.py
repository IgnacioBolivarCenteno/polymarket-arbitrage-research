"""The time resolution of the observation (``obs_eval_timing``): per minute, how many evaluations
ran, how many book changes of a relationship's tokens each one folded in ("merged": the frames it
coalesced; 1 = it saw every change on its own) and how long after the previous evaluation of the
same relationship it ran ("interval"). An analysis reads it to know the shortest window the
observer could have seen in that minute: a window shorter than the interval between two
evaluations of its relationship (and the debounce) can be missed.

Percentiles come from a uniform reservoir of :data:`RESERVOIR` samples per minute (deterministic
seed), the maxima and counts are exact. ``eval_min_interval_ms`` is the setting in force
(``observe.eval_min_interval_ms``) and ``deferred`` how many evaluations it postponed.

``skips``: evaluations not run because their result was known (``observe.eval_on_top_change_only``:
only changes below the top of the book since the last one). A skip confirms the relationship's
inputs at that moment, so the interval of the next evaluation counts from the latest evaluation OR
skip (how stale the observed state could be), and its "merged" from then on; skips are not in
``evaluations``.
"""

from __future__ import annotations

import math
import random
from collections.abc import Callable
from typing import Any

RESERVOIR = 4096
MINUTE_MS = 60_000


def _pct(sorted_values: list[float], q: float) -> float | None:
    if not sorted_values:
        return None
    return sorted_values[min(len(sorted_values) - 1, int(q * len(sorted_values)))]


class EvalTiming:
    """Per-minute counters of the evaluation passes, written as one row per minute."""

    def __init__(self, write: Callable[[dict[str, Any]], None] | None, *, session_id: int | None,
                 min_interval_ms: float, seed: int = 0):
        self._write = write
        self.session_id = session_id
        self.min_interval_ms = float(min_interval_ms)
        self._rng = random.Random(seed)
        self._minute: int | None = None
        self.rows = 0
        self._reset()

    def _reset(self) -> None:
        self.evaluations = 0
        self.first = 0  # first evaluations of a relationship this session (no interval)
        self.deferred = 0
        self.skips = 0
        self.marks = 0
        self.merged_max = 0
        self.interval_max: float | None = None
        self._merged: list[float] = []
        self._intervals: list[float] = []

    def evaluated(self, now_ms: int, merged: int, interval_ms: float | None) -> None:
        self._roll(now_ms)
        self.evaluations += 1
        self.marks += merged
        if merged > self.merged_max:
            self.merged_max = merged
        self._sample(self._merged, float(merged), self.evaluations)
        if interval_ms is None:
            self.first += 1
            return
        if self.interval_max is None or interval_ms > self.interval_max:
            self.interval_max = interval_ms
        self._sample(self._intervals, interval_ms, self.evaluations - self.first)

    def skipped(self, now_ms: int) -> None:
        """An evaluation skipped because its result was known (``observe.eval_on_top_change_only``)."""
        self._roll(now_ms)
        self.skips += 1

    def postponed(self, now_ms: int) -> None:
        self._roll(now_ms)
        self.deferred += 1

    def _sample(self, buf: list[float], value: float, n: int) -> None:
        if len(buf) < RESERVOIR:
            buf.append(value)
        else:
            k = self._rng.randrange(n)
            if k < RESERVOIR:
                buf[k] = value

    def _roll(self, now_ms: int) -> None:
        minute = int(now_ms) // MINUTE_MS * MINUTE_MS
        if self._minute is None:
            self._minute = minute
        elif minute > self._minute:
            self.flush()
            self._minute = minute

    def tick(self, now_ms: int) -> None:
        """Write the minute just finished (the tick calls this about every second)."""
        self._roll(now_ms)

    def flush(self) -> None:
        """Write the current minute (also at shutdown) and start a new one."""
        if self._minute is None or (self.evaluations == 0 and self.deferred == 0 and self.skips == 0):
            self._reset()
            return
        merged, intervals = sorted(self._merged), sorted(self._intervals)
        row = {
            "session_id": self.session_id, "minute_ms": self._minute, "evaluations": self.evaluations,
            "first_evaluations": self.first, "deferred": self.deferred, "skips": self.skips, "marks": self.marks,
            "merged_p50": _pct(merged, 0.5), "merged_p95": _pct(merged, 0.95), "merged_max": self.merged_max,
            "interval_p50_ms": _round(_pct(intervals, 0.5)), "interval_p95_ms": _round(_pct(intervals, 0.95)),
            "interval_max_ms": _round(self.interval_max), "eval_min_interval_ms": self.min_interval_ms,
        }
        if self._write is not None:
            self._write(row)
            self.rows += 1
        self._reset()


def _round(x: float | None) -> float | None:
    return None if x is None or not math.isfinite(x) else round(x, 1)
