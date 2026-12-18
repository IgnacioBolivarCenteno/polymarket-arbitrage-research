"""The hourly landscape (``obs_landscape``) and its daily remainder (``obs_landscape_daily``): per
relationship and UTC hour, how often it was evaluated, how often its books moved, how long it had
an open window, its best probe-budget profit, and how far it was from an arbitrage.

Distance to profit, every kind (:mod:`apab.observe.gap`): the Observer reports the gap of every
evaluation (:meth:`Landscape.on_gap`). The gap is a step function of time - it can only change
when a book changes, and every book change is evaluated - so each value holds from its evaluation
to the next one, and the statistics are TIME-WEIGHTED over the hour:

* ``usable_ms``: ms with usable books (a gap known); ``gap_ms`` of them with a finite gap and
  ``nocover_ms`` with an infinite one (no buyable basket covers every world);
* ``gap_min`` (with ``gap_size_at_min``, the payout size at that minimum), ``gap_mean`` (weighted by
  time over ``gap_ms``) and ``gap_last`` (the value holding at the end of what the row covers);
* ``below``: JSON ``{threshold: [ms below it, episodes]}`` for each ``observe.gap_thresholds`` entry
  with any time or episode (strictly below: ``gap < threshold``); an episode is counted in the hour
  it starts, i.e. when the gap goes below the threshold from at or above it or from an unknown
  state (start of tracking, unusable books, a sleep), so an episode interrupted that way counts again.

Time with unusable books (a needed book missing, dirty, stale) or after a detected sleep until the
next evaluation counts nowhere. Quantiles are not recorded: a time-weighted quantile cannot be kept
exactly in bounded memory nor merged across a restart; ``below`` gives the time-weighted
distribution at the thresholds.

negRisk partitions keep their quick-filter columns: ``gap_yes`` = sum of the members'
cheapest YES cost (ask + taker fee per share) - 1, ``gap_no`` = 1 - sum max(0, 1 - NO cost), per
EVALUATION (not time-weighted): count, minimum, median (exact up to :data:`RESERVOIR` values, else
over a uniform reservoir sample).

Rows: an hour gets an ``obs_landscape`` row when the relationship had an evaluation, a book update,
open-window time or any time with its gap below the largest threshold (or already has a row for
that hour); the other ("silent") hours of a day go to ONE ``obs_landscape_daily`` row (``hours``
silent hours: usable / gap / nocover ms, gap min / mean / last). Rows are checkpointed every
``flush_s`` (``observe.landscape_flush_s``) by updating the same row, and finished when the hour
(day) is over and at shutdown. A run that starts within an hour (day) that already has rows for a
relationship continues them: counters add up, minima / maxima combine, ``gap_mean`` is re-weighted,
the partition medians become the count-weighted mean of the two medians (as the study report
merges them) and ``sessions`` counts the runs merged into the row. Book updates carry no time: they
count in the hour of the tick that follows them.
"""

from __future__ import annotations

import json
import logging
import math
import random
import statistics
from array import array
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from apab.observe.hooks import LandscapeHook

if TYPE_CHECKING:
    from apab.observe.store import ObservationStore

log = logging.getLogger(__name__)

TABLE = "obs_landscape"
DAILY_TABLE = "obs_landscape_daily"
HOUR_MS = 3_600_000
DAY_MS = 86_400_000
RESERVOIR = 256  # gap values kept per relationship, hour and side for the median
DEFAULT_THRESHOLDS = (0.0, 0.005, 0.01, 0.02, 0.05)
INF = math.inf


def hour_of(ts_ms: int) -> int:
    """Start (epoch ms) of the UTC hour holding ``ts_ms``."""
    return int(ts_ms) - int(ts_ms) % HOUR_MS


def day_of(ts_ms: int) -> int:
    return int(ts_ms) - int(ts_ms) % DAY_MS


def threshold_key(t: float) -> str:
    return f"{float(t):g}"


class GapStats:
    """Count, minimum and (reservoir) median of one side's gaps in one hour."""

    __slots__ = ("n", "min", "sample")

    def __init__(self) -> None:
        self.n = 0
        self.min = math.inf
        self.sample = array("d")

    def add(self, value: float, rng: random.Random, size: int = RESERVOIR) -> None:
        self.n += 1
        if value < self.min:
            self.min = value
        if len(self.sample) < size:
            self.sample.append(value)
        else:
            j = rng.randrange(self.n)
            if j < size:
                self.sample[j] = value

    def median(self) -> float | None:
        return float(statistics.median(self.sample)) if self.sample else None


@dataclass(slots=True)
class _TW:
    """Time-weighted gap statistics of one relationship over a stretch of time."""

    usable_ms: int = 0
    gap_ms: int = 0
    nocover_ms: int = 0
    tw_sum: float = 0.0  # sum of gap * ms over gap_ms
    min: float = INF
    size_at_min: float | None = None
    last: float | None = None  # the last value held (None: unusable / unknown / infinite)
    seen: bool = False  # a gap was reported in this stretch (or time accrued)
    below_ms: list[int] = field(default_factory=list)
    episodes: list[int] = field(default_factory=list)

    def point(self, value: float | None, size: float | None) -> None:
        self.seen = True
        self.last = value if value is not None and value < INF else None
        if value is not None and value < self.min:
            self.min, self.size_at_min = value, size

    def accrue(self, value: float | None, size: float | None, below: Sequence[bool] | None, ms: int) -> None:
        if ms <= 0 or value is None:
            return
        self.point(value, size)  # the value held over this stretch (it may have started earlier)
        self.usable_ms += ms
        if value < INF:
            self.gap_ms += ms
            self.tw_sum += value * ms
        else:
            self.nocover_ms += ms
        if below is not None:
            n = len(below)
            if len(self.below_ms) < n:
                self.below_ms.extend([0] * (n - len(self.below_ms)))
            for i in range(n):
                if below[i]:
                    self.below_ms[i] += ms

    def episode(self, i: int, n: int) -> None:
        if len(self.episodes) < n:
            self.episodes.extend([0] * (n - len(self.episodes)))
        self.episodes[i] += 1


@dataclass(slots=True)
class _Hour:
    evaluations: int = 0
    book_updates: int = 0
    opportunity_ms: int = 0
    best_profit: float | None = None
    yes: GapStats | None = None
    no: GapStats | None = None
    tw: _TW = field(default_factory=_TW)

    def active(self, n_thresholds: int) -> bool:
        """Worth an hourly row (the rest of the day's hours go to one daily row)."""
        tw = self.tw
        below_top = n_thresholds > 0 and len(tw.below_ms) >= n_thresholds and tw.below_ms[n_thresholds - 1] > 0
        return bool(self.evaluations or self.book_updates or self.opportunity_ms or self.best_profit is not None
                    or below_top)


@dataclass(slots=True)
class _State:
    since_ms: int
    value: float | None  # None: books unusable
    size: float | None
    below: tuple[bool, ...] | None


def _tw_fields(tw: _TW, thresholds: Sequence[float]) -> dict[str, Any]:
    below: dict[str, list[int]] = {}
    for i, t in enumerate(thresholds):
        ms = tw.below_ms[i] if i < len(tw.below_ms) else 0
        n = tw.episodes[i] if i < len(tw.episodes) else 0
        if ms or n:
            below[threshold_key(t)] = [int(ms), int(n)]
    return {
        "usable_ms": tw.usable_ms, "gap_ms": tw.gap_ms, "nocover_ms": tw.nocover_ms,
        "gap_min": tw.min if tw.min < INF else None, "gap_size_at_min": tw.size_at_min if tw.min < INF else None,
        "gap_mean": tw.tw_sum / tw.gap_ms if tw.gap_ms > 0 else None, "gap_last": tw.last,
        "below": below or None,
    }


def _add(a: Any, b: Any) -> Any:
    if a is None and b is None:
        return None
    return (a or 0) + (b or 0)


def _min(a: Any, b: Any) -> Any:
    if a is None:
        return b
    if b is None:
        return a
    return min(a, b)


def merge_rows(base: Mapping[str, Any], cur: dict[str, Any]) -> dict[str, Any]:
    """``cur`` (this run's values of a row) continued from ``base`` (the row a previous run of
    the same hour / day left in observe.db). Only the columns both carry are merged."""
    out = dict(cur)
    for c in ("evaluations", "book_updates", "opportunity_ms", "usable_ms", "gap_ms", "nocover_ms", "hours"):
        if c in cur:
            out[c] = _add(base.get(c), cur.get(c))
    if "best_profit" in cur and base.get("best_profit") is not None:
        bp = cur.get("best_profit")
        out["best_profit"] = base["best_profit"] if bp is None else max(bp, base["best_profit"])
    for side in ("yes", "no"):
        mn, md, n = f"min_gap_{side}", f"med_gap_{side}", f"n_gap_{side}"
        if mn not in cur:
            continue
        out[mn] = _min(base.get(mn), cur.get(mn))
        wa = base.get(n) or (1 if base.get(md) is not None else 0)
        wb = cur.get(n) or (1 if cur.get(md) is not None else 0)
        if base.get(md) is not None and cur.get(md) is not None and wa + wb > 0:
            out[md] = (base[md] * wa + cur[md] * wb) / (wa + wb)
        elif cur.get(md) is None:
            out[md] = base.get(md)
        out[n] = _add(base.get(n), cur.get(n))
    if base.get("gap_min") is not None and (cur.get("gap_min") is None or base["gap_min"] < cur["gap_min"]):
        out["gap_min"] = base["gap_min"]
        if "gap_size_at_min" in cur:
            out["gap_size_at_min"] = base.get("gap_size_at_min")
    gms_a, gms_b = base.get("gap_ms") or 0, cur.get("gap_ms") or 0
    if "gap_mean" in cur and gms_a + gms_b > 0:
        out["gap_mean"] = ((base.get("gap_mean") or 0.0) * gms_a + (cur.get("gap_mean") or 0.0) * gms_b) / (gms_a + gms_b)
    if not cur.get("usable_ms") and cur.get("gap_last") is None and "gap_last" in cur:
        out["gap_last"] = base.get("gap_last")
    if "below" in cur:
        merged: dict[str, list[int]] = {}
        for src in (_json(base.get("below")), cur.get("below") or {}):
            for k, (ms, n) in src.items():
                have = merged.setdefault(k, [0, 0])
                have[0] += int(ms)
                have[1] += int(n)
        out["below"] = merged or None
    out["sessions"] = int(base.get("sessions") or 1) + 1
    return out


def _json(text: Any) -> dict[str, list[int]]:
    if not text:
        return {}
    if isinstance(text, dict):
        return text
    try:
        data = json.loads(text)
    except (TypeError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


class Landscape(LandscapeHook):
    """The default :class:`~apab.observe.hooks.LandscapeHook` of the Observer (see the module
    docstring). ``on_book_update`` is the hot path: one dict increment. ``flush_s``: checkpoint
    interval of the rows in progress (None: written only when their hour / day is over and at
    shutdown)."""

    def __init__(self, store: ObservationStore, *, reservoir: int = RESERVOIR, seed: int = 0,
                 thresholds: Iterable[float] = DEFAULT_THRESHOLDS, flush_s: float | None = None):
        self.store = store
        self.reservoir = max(1, int(reservoir))
        self.thresholds: tuple[float, ...] = tuple(sorted({float(t) for t in thresholds}))
        self.flush_ms = float(flush_s) * 1000.0 if flush_s else None
        self.phase_ms = 0.0  # set by a worker: its checkpoints spread from the other workers'
        self._rng = random.Random(seed)
        self._hours: dict[int, dict[str, _Hour]] = {}
        self._days: dict[int, dict[str, _TW]] = {}  # silent hours folded, per day
        self._day_hours: dict[int, dict[str, int]] = {}  # how many silent hours each day row holds
        self._state: dict[str, _State] = {}
        self._updates: defaultdict[str, int] = defaultdict(int)
        self._hour: int | None = None  # the current hour: earlier ones are written
        self._row_ids: dict[tuple[str, int], int] = {}  # (rid, hour) -> obs_landscape id
        self._day_ids: dict[tuple[str, int], int] = {}  # (rid, day) -> obs_landscape_daily id
        self._base: dict[tuple[str, int], dict[str, Any]] = {}  # rows a previous run left (continued)
        self._day_base: dict[tuple[str, int], dict[str, Any]] = {}
        self._loaded = False
        self._first_hour: int | None = None  # the first hour this run holds
        self._written: set[tuple[str, int]] = set()  # hourly rows written by this run
        self._last_flush: int | None = None
        self._closed = False
        self._n: dict[str, float] = {"landscape_rows": 0, "landscape_late": 0, "landscape_daily_rows": 0,
                                     "landscape_continued": 0, "landscape_checkpoints": 0}

    # ------------------------------------------------------------------ hook interface
    def on_evaluation(
        self,
        relationship_id: str,
        now_ms: int,
        gap_yes: float | None,
        gap_no: float | None,
        had_opportunity: bool,
        profit: float | None,
    ) -> None:
        if self._closed:
            return
        h = self._bucket_hour(int(now_ms))
        agg = self._agg(h, relationship_id)
        agg.evaluations += 1
        if gap_yes is not None and math.isfinite(gap_yes):
            if agg.yes is None:
                agg.yes = GapStats()
            agg.yes.add(float(gap_yes), self._rng, self.reservoir)
        if gap_no is not None and math.isfinite(gap_no):
            if agg.no is None:
                agg.no = GapStats()
            agg.no.add(float(gap_no), self._rng, self.reservoir)
        if (had_opportunity and profit is not None and math.isfinite(profit)
                and (agg.best_profit is None or profit > agg.best_profit)):
            agg.best_profit = float(profit)

    def on_gap(self, relationship_id: str, now_ms: int, value: float | None, size: float | None) -> None:
        """The gap of an evaluation at ``now_ms`` (None: a needed book was not usable; +inf: no
        buyable basket covers every world). It holds until the next one."""
        if self._closed:
            return
        now = int(now_ms)
        h = self._bucket_hour(now)
        now = max(now, h)
        st = self._state.get(relationship_id)
        if value is not None and math.isnan(value):
            value = None
        if st is not None and value is not None and st.value == value and st.size == size:
            # the same value goes on holding: one stretch, accrued when it ends (or at an hour's
            # end, a checkpoint), so that the sums do not depend on how often it was re-reported
            # (a skipped evaluation, observe.eval_on_top_change_only, reports nothing)
            self._agg(h, relationship_id).tw.point(value, size)
            return
        if st is not None:
            self._accrue(relationship_id, st, now)
        below = None if value is None else tuple(value < t for t in self.thresholds)
        agg = self._agg(h, relationship_id)
        prev = st.below if st is not None else None
        if below is not None:
            n = len(below)
            for i in range(n):
                if below[i] and (prev is None or not prev[i]):
                    agg.tw.episode(i, n)
        agg.tw.point(value, size)
        if st is None:
            self._state[relationship_id] = _State(now, value, size, below)
        else:  # (a wall clock that went back does not count the same time twice)
            st.since_ms, st.value, st.size, st.below = max(st.since_ms, now), value, size, below

    def on_unknown(self, relationship_ids: Iterable[str] | None, now_ms: int) -> None:
        """From ``now_ms`` nothing is known about these relationships' gaps (all with None: a
        sleep / stall; a relationship left the universe) until their next evaluation."""
        if self._closed:
            return
        now = int(now_ms)
        rids = list(self._state) if relationship_ids is None else [r for r in relationship_ids if r in self._state]
        if self._hour is not None:
            now = max(now, self._hour)
        for rid in rids:
            st = self._state.pop(rid)
            self._accrue(rid, st, now)

    def on_book_update(self, relationship_id: str) -> None:
        self._updates[relationship_id] += 1

    def on_window_time(self, relationship_id: str, start_ms: int, end_ms: int) -> None:
        if self._closed:
            return
        start, end = int(start_ms), int(end_ms)
        if end <= start:
            return
        if self._hour is None:
            self._hour = hour_of(end)
        if start < self._hour:  # only after the wall clock went back: that hour is written already
            self._n["landscape_late"] += 1
            start = self._hour
        while start < end:
            h = hour_of(start)
            stop = min(end, h + HOUR_MS)
            self._agg(h, relationship_id).opportunity_ms += stop - start
            start = stop

    def tick(self, now_ms: int) -> None:
        if self._closed:
            return
        now = int(now_ms)
        h = hour_of(now)
        if self._hour is None:
            self._hour = self._first_hour = h
        elif h > self._hour:
            self._accrue_all(h)
            self._flush(before=h)
            self._hour = h
        if self._last_flush is None:  # a worker's first checkpoint comes phase_ms later than worker 0's
            self._last_flush = now + int(self.phase_ms)
        elif self.flush_ms is not None and now - self._last_flush >= self.flush_ms:
            self._last_flush = now
            self._checkpoint(max(now, self._hour))

    def close(self, now_ms: int) -> None:
        """Shutdown: write every hour still held, the current (partial) one included."""
        if self._closed:
            return
        now = int(now_ms)
        if self._hour is None:
            self._hour = hour_of(now)
        self._accrue_all(max(now, self._hour))
        self._flush(before=None)
        self._closed = True

    def counters(self) -> dict[str, float]:
        return dict(self._n)

    # ------------------------------------------------------------------ helpers
    def _bucket_hour(self, ts_ms: int) -> int:
        h = hour_of(ts_ms)
        if self._hour is None:
            self._hour = self._first_hour = h
        elif h < self._hour:  # the wall clock went back into a written hour: count it in the current one
            self._n["landscape_late"] += 1
            h = self._hour
        return h

    def _agg(self, hour_ms: int, rid: str) -> _Hour:
        bucket = self._hours.get(hour_ms)
        if bucket is None:
            bucket = self._hours[hour_ms] = {}
        agg = bucket.get(rid)
        if agg is None:
            agg = bucket[rid] = _Hour()
        return agg

    def _accrue(self, rid: str, st: _State, end: int) -> None:
        """Add the time ``st`` held, from its start to ``end``, to the hours it spans."""
        start = st.since_ms
        if end <= start:
            return
        while start < end:
            h = hour_of(start)
            stop = min(end, h + HOUR_MS)
            self._agg(h, rid).tw.accrue(st.value, st.size, st.below, stop - start)
            start = stop
        st.since_ms = end

    def _accrue_all(self, end: int) -> None:
        for rid, st in self._state.items():
            self._accrue(rid, st, end)

    def _load_base(self) -> None:
        """The rows a previous run left for the hours / days this run holds (continued, not
        duplicated). Read once, at the first write."""
        if self._loaded:
            return
        self._loaded = True
        now = self._first_hour if self._first_hour is not None else (self._hour or 0)
        owns = getattr(self.store, "owns", None)  # a worker process continues its own relationships' rows
        owns = owns if callable(owns) else (lambda _rid: True)
        try:
            for r in self.store.query(f"SELECT * FROM {TABLE} WHERE hour_ms >= ?", (hour_of(now),)):
                if not owns(str(r["relationship_id"])):
                    continue
                key = (str(r["relationship_id"]), int(r["hour_ms"]))
                self._base[key] = dict(r)
                self._row_ids[key] = int(r["id"])
            for r in self.store.query(f"SELECT * FROM {DAILY_TABLE} WHERE day_ms >= ?", (day_of(now),)):
                if not owns(str(r["relationship_id"])):
                    continue
                key = (str(r["relationship_id"]), int(r["day_ms"]))
                self._day_base[key] = dict(r)
                self._day_ids[key] = int(r["id"])
        except Exception:  # an unreadable file: the rows of this run are written as new ones
            log.exception("landscape: could not read the rows of the current hour (they are not continued)")

    def _hour_row(self, rid: str, h: int, agg: _Hour) -> dict[str, Any]:
        row: dict[str, Any] = {
            "relationship_id": rid, "hour_ms": h, "evaluations": agg.evaluations,
            "book_updates": agg.book_updates, "opportunity_ms": agg.opportunity_ms, "best_profit": agg.best_profit,
        }
        for side, stats in (("yes", agg.yes), ("no", agg.no)):
            has = stats is not None and stats.n > 0
            row[f"min_gap_{side}"] = stats.min if has and stats is not None else None
            row[f"med_gap_{side}"] = stats.median() if has and stats is not None else None
            row[f"n_gap_{side}"] = stats.n if has and stats is not None else 0
        row.update(_tw_fields(agg.tw, self.thresholds))
        row["sessions"] = 1
        return row

    def _write_hour(self, rid: str, h: int, agg: _Hour) -> None:
        key = (rid, h)
        row = self._hour_row(rid, h, agg)
        base = self._base.get(key)
        if base is not None:
            row = merge_rows(base, row)
        row_id = self._row_ids.get(key)
        if row_id is None:
            new = self.store.insert(TABLE, row)
            if new is not None:
                self._row_ids[key] = new
            self._n["landscape_rows"] += 1
        else:
            if base is not None and key not in self._written:
                self._n["landscape_continued"] += 1
            self.store.update(TABLE, row_id, {k: v for k, v in row.items() if k not in ("relationship_id", "hour_ms")})
        self._written.add(key)

    def _write_day(self, rid: str, day: int, tw: _TW, hours: int) -> None:
        key = (rid, day)
        fields = _tw_fields(tw, ())
        row: dict[str, Any] = {"relationship_id": rid, "day_ms": day, "hours": hours, "sessions": 1,
                               **{k: fields[k] for k in ("usable_ms", "gap_ms", "nocover_ms", "gap_min", "gap_mean",
                                                         "gap_last")}}
        base = self._day_base.get(key)
        if base is not None:
            row = merge_rows(base, row)
        did = self._day_ids.get(key)
        if did is None:
            new = self.store.insert(DAILY_TABLE, row)
            if new is not None:
                self._day_ids[key] = new
            self._n["landscape_daily_rows"] += 1
        else:
            self.store.update(DAILY_TABLE, did, {k: v for k, v in row.items() if k not in ("relationship_id", "day_ms")})

    def _move_updates(self) -> None:
        if self._updates and self._hour is not None:
            updates, self._updates = self._updates, defaultdict(int)
            for rid, n in updates.items():
                self._agg(self._hour, rid).book_updates += n

    def _is_hourly(self, rid: str, h: int, agg: _Hour) -> bool:
        return agg.active(len(self.thresholds)) or (rid, h) in self._row_ids

    def _flush(self, *, before: int | None) -> None:
        """Write the hours before ``before`` (all with None) and the days they finish; book
        updates go to the current hour."""
        self._move_updates()
        self._load_base()
        touched_days: set[int] = set()
        for h in sorted(self._hours):
            if before is not None and h >= before:
                continue
            for rid, agg in self._hours.pop(h).items():
                if self._is_hourly(rid, h, agg):
                    self._write_hour(rid, h, agg)
                elif agg.tw.seen:
                    self._fold_day(rid, h, agg.tw)
                    touched_days.add(day_of(h))
        for day in sorted(self._days):
            finished = before is None or day + DAY_MS <= before
            if finished or day in touched_days:
                for rid, tw in self._days[day].items():
                    self._write_day(rid, day, tw, self._day_hours[day][rid])
            if finished:
                del self._days[day]
                del self._day_hours[day]
        if before is not None:  # written hours and finished days never come back (a late sample goes
            # to the current hour): forget their row ids, or a run of weeks keeps one per relationship-hour
            for d in (self._row_ids, self._base):
                for key in [k for k in d if k[1] < before]:
                    del d[key]
            self._written = {k for k in self._written if k[1] >= before}
            first_open_day = min(self._days, default=day_of(before))
            for d in (self._day_ids, self._day_base):
                for key in [k for k in d if k[1] < first_open_day]:
                    del d[key]

    def _fold_day(self, rid: str, h: int, src: _TW) -> None:
        day = day_of(h)
        per = self._days.setdefault(day, {})
        tw = per.get(rid)
        if tw is None:
            tw = per[rid] = _TW()
        hours = self._day_hours.setdefault(day, {})
        hours[rid] = hours.get(rid, 0) + 1
        _merge_tw(tw, src)

    def _checkpoint(self, now: int) -> None:
        """Write the rows in progress (the current hour; silent relationships' day rows with the
        current hour's partial time) so that a crash loses at most ``flush_s``."""
        self._accrue_all(now)
        self._move_updates()
        self._load_base()
        self._n["landscape_checkpoints"] += 1
        partial: dict[tuple[str, int], tuple[_TW, int]] = {}
        for h, bucket in self._hours.items():
            for rid, agg in bucket.items():
                if self._is_hourly(rid, h, agg):
                    self._write_hour(rid, h, agg)
                elif agg.tw.seen:
                    day = day_of(h)
                    have = partial.get((rid, day))
                    tw = _TW() if have is None else have[0]
                    _merge_tw(tw, agg.tw)
                    partial[(rid, day)] = (tw, (0 if have is None else have[1]) + 1)
        for day, per in self._days.items():
            for rid, tw in per.items():
                extra = partial.pop((rid, day), None)
                total = tw if extra is None else _merged_copy(tw, extra[0])
                self._write_day(rid, day, total, self._day_hours[day][rid] + (extra[1] if extra else 0))
        for (rid, day), (tw, hours) in partial.items():
            self._write_day(rid, day, tw, hours)


def _merge_tw(dst: _TW, src: _TW) -> None:
    """Append ``src`` (later in time) to ``dst``."""
    dst.usable_ms += src.usable_ms
    dst.gap_ms += src.gap_ms
    dst.nocover_ms += src.nocover_ms
    dst.tw_sum += src.tw_sum
    if src.min < dst.min:
        dst.min, dst.size_at_min = src.min, src.size_at_min
    if src.seen:
        dst.last = src.last
        dst.seen = True


def _merged_copy(a: _TW, b: _TW) -> _TW:
    out = _TW()
    _merge_tw(out, a)
    _merge_tw(out, b)
    return out
