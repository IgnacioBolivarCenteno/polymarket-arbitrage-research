"""The slow sweep: what the load controller shed is still looked at, over REST, now and then.

It rotates over the shed relationships (:meth:`Controller.shed_ids`) in rid order, whole
relationships per request (up to ``batch_tokens`` tokens, the CLOB's ``POST /books`` chunk), at
most ``requests_per_s`` requests per second on the monotonic clock. HTTP 429, 5xx and transport
failures back off (doubling, up to ``backoff_max_s``) and retry the same batch; another failure
skips it. The books go into a dict that lives for one batch - NEVER into the live
``OrderBookStore`` - and each relationship's gap is computed from them with its own
:class:`~apab.observe.gap.GapFunction`. Results are written to ``obs_sweep`` (low resolution:
clearly not coverage) and those below ``promote_gap`` are handed to the controller
(:meth:`take_promotions` -> :meth:`Controller.promote`). Idle when nothing is shed.

Only public market data is read (the CLOB's book endpoint); nothing here trades.
"""

from __future__ import annotations

import asyncio
import bisect
import logging
import math
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any

from apab.polymarket.http import ApiError

log = logging.getLogger(__name__)

IDLE_S = 5.0  # wait between looks at an empty target list
BACKOFF_BASE_S = 1.0
BACKOFF_MAX_S = 300.0


def _retryable(exc: ApiError) -> bool:
    return exc.status is None or exc.status == 429 or 500 <= exc.status <= 599


@dataclass(frozen=True, slots=True)
class SweepTarget:
    """A shed relationship: its tokens and its gap function (a ``GapFunction`` or anything that
    takes a token -> book lookup and returns a ``Gap`` or None)."""

    rid: str
    tokens: tuple[str, ...]
    gap: Callable[[Callable[[str], Any]], Any]


@dataclass(frozen=True, slots=True)
class SweepResult:
    rid: str
    ts_ms: int
    gap: float | None  # None: a book missing (or no buyable cover: +inf is kept as inf)
    size: float | None
    book_age_ms: int | None  # now - the oldest exchange timestamp among its books


class Sweep:
    """See the module docstring. ``client`` needs ``async get_books(token_ids) -> {token:
    BookSnapshot}`` (``ClobPublicClient``); ``store`` optionally ``record_sweep``."""

    def __init__(self, client: Any, *, wall_ms: Callable[[], int], requests_per_s: float = 2.0,
                 batch_tokens: int = 50, promote_gap: float = 0.03, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], Any] = asyncio.sleep, store: Any = None, session_id: int | None = None,
                 idle_s: float = IDLE_S, backoff_base_s: float = BACKOFF_BASE_S, backoff_max_s: float = BACKOFF_MAX_S):
        self.client = client
        self.wall_ms = wall_ms
        self.interval_s = 1.0 / max(1e-6, float(requests_per_s))
        self.batch_tokens = max(1, int(batch_tokens))
        self.promote_gap = float(promote_gap)
        self.clock = clock
        self.sleep = sleep
        self.store = store
        self.session_id = session_id
        self.idle_s = float(idle_s)
        self.backoff_base_s = float(backoff_base_s)
        self.backoff_max_s = float(backoff_max_s)
        self.backoff_s = 0.0
        self._targets: dict[str, SweepTarget] = {}
        self._order: list[str] = []
        self._last_rid: str | None = None  # the last relationship swept (the rotation's position)
        self._next_mono: float | None = None  # earliest monotonic time of the next request
        self._promotions: dict[str, tuple[float, float | None]] = {}
        self._wake: asyncio.Event | None = None  # set when targets arrive (ends an idle wait)
        self.latest: dict[str, SweepResult] = {}  # rid -> its last result (forgotten when no longer a target)
        self.n: dict[str, int] = {"requests": 0, "failures": 0, "backoffs": 0, "skipped": 0, "results": 0,
                                  "promotions": 0, "gap_errors": 0}

    @classmethod
    def from_settings(cls, settings: Any, client: Any, **kw: Any) -> Sweep:
        c = settings.observe.controller
        chunk = getattr(client, "books_chunk_size", c.sweep_batch_tokens)
        return cls(client, requests_per_s=c.sweep_requests_per_s, batch_tokens=min(c.sweep_batch_tokens, chunk),
                   promote_gap=c.promote_gap, **kw)

    # ------------------------------------------------------------------ targets
    def set_targets(self, targets: Iterable[SweepTarget]) -> None:
        """What to rotate over now (the shed relationships); the rotation goes on from where it
        was."""
        self._targets = {t.rid: t for t in targets if t.tokens}
        self._order = sorted(self._targets)
        self.latest = {rid: r for rid, r in self.latest.items() if rid in self._targets}
        if self._order and self._wake is not None:
            self._wake.set()

    @property
    def idle(self) -> bool:
        return not self._order

    def next_batch(self) -> list[SweepTarget]:
        """The relationships of the next request: whole relationships after the last one swept
        (wrapping around), while their tokens fit ``batch_tokens`` (always at least one)."""
        if not self._order:
            return []
        i = bisect.bisect_right(self._order, self._last_rid) if self._last_rid is not None else 0
        batch: list[SweepTarget] = []
        tokens: set[str] = set()
        for k in range(len(self._order)):
            t = self._targets[self._order[(i + k) % len(self._order)]]
            new = tokens | set(t.tokens)
            if batch and len(new) > self.batch_tokens:
                break
            batch.append(t)
            tokens = new
        return batch

    # ------------------------------------------------------------------ one request
    async def sweep_once(self) -> list[SweepResult] | None:
        """Wait for the pace, read one batch of books, compute and record the gaps. None when
        idle or when the request failed (the batch is retried after a back-off when the failure
        is 429 / 5xx / transport)."""
        batch = self.next_batch()
        if not batch:
            return None
        if self._next_mono is not None:
            wait = self._next_mono - self.clock()
            if wait > 0:
                await self.sleep(wait)
        tokens = list(dict.fromkeys(t for b in batch for t in b.tokens))
        start = self.clock()
        self.n["requests"] += 1
        try:
            books = await self.client.get_books(tokens)
        except ApiError as exc:
            self.n["failures"] += 1
            if _retryable(exc):
                self.backoff_s = min(self.backoff_max_s, max(self.backoff_base_s, 2.0 * self.backoff_s))
                self.n["backoffs"] += 1
                self._next_mono = start + max(self.interval_s, self.backoff_s)
                log.warning("observe sweep: POST /books failed (%s); backing off %.0f s", exc.status, self.backoff_s)
            else:
                self.n["skipped"] += len(batch)
                self._last_rid = batch[-1].rid
                self._next_mono = start + self.interval_s
                log.warning("observe sweep: POST /books refused (%s); %d relationship(s) skipped", exc.status,
                            len(batch))
            return None
        self.backoff_s = 0.0
        self._next_mono = start + self.interval_s
        self._last_rid = batch[-1].rid
        books = dict(books or {})  # the throwaway store of this batch
        now_ms = int(self.wall_ms())
        results = [self._result(b, books, now_ms) for b in batch]
        del books
        for r in results:
            self._record(r)
        return results

    def _result(self, target: SweepTarget, books: dict[str, Any], now_ms: int) -> SweepResult:
        try:
            gap = target.gap(books.get)
        except Exception:
            self.n["gap_errors"] += 1
            log.exception("observe sweep: gap of %s", target.rid)
            gap = None
        stamps = [b.exchange_ts_ms for t in target.tokens if (b := books.get(t)) is not None
                  and b.exchange_ts_ms is not None]
        age = max(0, now_ms - min(stamps)) if stamps else None
        if gap is None:
            return SweepResult(target.rid, now_ms, None, None, age)
        return SweepResult(target.rid, now_ms, float(gap.value), float(gap.size), age)

    def _record(self, r: SweepResult) -> None:
        self.n["results"] += 1
        if r.rid in self._targets:
            self.latest[r.rid] = r
        if self.store is not None:
            try:
                self.store.record_sweep(self.session_id, r.ts_ms, r.rid, r.gap, r.size, r.book_age_ms)
            except Exception:
                log.exception("observe sweep: record")
        if r.gap is not None and math.isfinite(r.gap) and r.gap < self.promote_gap:
            old = self._promotions.get(r.rid)
            if old is None or r.gap < old[0]:
                self._promotions[r.rid] = (r.gap, r.size)

    def take_promotions(self) -> list[tuple[str, float, float | None]]:
        """Relationships found below ``promote_gap`` since the last call: (rid, gap, size)."""
        out = [(rid, g, s) for rid, (g, s) in sorted(self._promotions.items())]
        self._promotions.clear()
        self.n["promotions"] += len(out)
        return out

    # ------------------------------------------------------------------ the loop
    async def _idle_wait(self) -> None:
        """Nothing to sweep: wait ``idle_s`` or until targets arrive, whichever is first."""
        assert self._wake is not None
        self._wake.clear()
        waiter = asyncio.ensure_future(self._wake.wait())
        sleeper = asyncio.ensure_future(self.sleep(self.idle_s))
        try:
            await asyncio.wait({waiter, sleeper}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for t in (waiter, sleeper):
                t.cancel()
            await asyncio.gather(waiter, sleeper, return_exceptions=True)

    async def run(self, stop: asyncio.Event | None = None) -> None:
        """Sweep until ``stop`` is set (idle while there is nothing to sweep)."""
        if self._wake is None:
            self._wake = asyncio.Event()
        while stop is None or not stop.is_set():
            if self.idle:
                await self._idle_wait()
                continue
            try:
                await self.sweep_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("observe sweep")
                await self.sleep(self.idle_s)
