"""Sync the Gamma catalog (open events and their markets) into the SQLite database.

``sync_catalog`` pages through ``GammaClient.iter_events(closed=False)``, parses every event
with ``apab.polymarket.gamma.parse_event`` (bad markets are skipped, never guessed) and upserts
events and markets in batches.

When a *full* sync (no ``max_events``) completes without errors, every market / event still
marked open in the database that Gamma no longer lists is marked ``closed`` (it resolved, was
closed or became unparseable). Marking something closed only ever makes it non-tradeable, so
this is the fail-closed direction. A sync whose listing may be incomplete keeps what it upserted
and retires nothing, because "not seen" then means nothing: an HTTP / pagination error, a
``max_events`` cut-off, an empty listing, or a listing served by Gamma's deprecated offset
endpoints (they can skip rows while paginating). Retirement also closes the negRisk partitions
built on those markets, and a human approval does not survive that, so it must only follow a
listing that is known to be complete.

The upsert never reopens a market the market feed reported resolved
(``Database.mark_market_closed``): Gamma can list it as open for a while after the resolution.

Clarifications Polymarket publishes for a market (``/market-clarifications``, the UMA bulletin
board) are not in the event listing. ``refresh_clarifications`` fetches and stores them
(``Market.clarifications``, part of the rules fingerprint); ``sync_catalog`` runs it for the
members of every relationship whose rules are checked (``pipeline.rules_checked_members``), so
the rules check that follows a sync suspends a relationship when one of its markets got a new
clarification. Upserts keep what is stored, and a market whose clarifications could not be
fetched keeps what is stored and is reported: its rules are unknown, not "unchanged".
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import aclosing
from dataclasses import dataclass, field
from typing import Any, Protocol

from apab.models import Event, Market
from apab.polymarket.gamma import parse_clarifications, parse_event
from apab.polymarket.http import ApiError
from apab.storage.db import Database

log = logging.getLogger(__name__)

DEFAULT_BATCH_EVENTS = 50


class EventSource(Protocol):
    """The part of ``GammaClient`` that ``sync_catalog`` needs (lets tests pass a fake)."""

    def iter_events(self, *, closed: bool = False, limit: int = 100, **filters: Any) -> AsyncIterator[dict]: ...


class ClarificationSource(Protocol):
    """The part of ``GammaClient`` that ``refresh_clarifications`` needs."""

    async def get_clarifications(self, market_ids: Sequence[str]) -> list[dict]: ...


MAX_CONSECUTIVE_CLARIFICATION_FAILURES = 3  # then Gamma is taken to be down: no more requests
CLARIFICATION_CONCURRENCY = 8  # requests in flight (the client's rate limiter still sets the rate)
EVENT_CROSS_CHECK = 25  # markets read through their event that are asked one by one too
PROGRESS_S = 30.0  # progress log interval of a refresh
# HTTP 429 in a refresh that waits (the catalog sync's): one pause for every request of the run -
# the server's Retry-After when it gave one, else this, doubling up to the maximum - then the run
# goes on at half its pace (never below the floor, in requests a second)
RATE_LIMIT_PAUSE_S = 15.0
RATE_LIMIT_PAUSE_MAX_S = 300.0
RATE_LIMIT_PACE_FLOOR = 0.5
RATE_LIMIT_MAX_PAUSES = 12  # pauses in a row without one answered request: the run gives up ("429")
DEFAULT_PACE = 5.0  # the pace that is halved when the client does not tell its own (requests a second)
CLARIFICATIONS_BUDGET_S = 1200.0  # the catalog sync's default (discovery.clarifications_budget_s)
CHECKS_FLUSH = 200  # check times are written in batches of this many
NOT_FETCHED_KINDS = ("429", "budget", "other")


@dataclass
class ClarificationRefresh:
    """Outcome of ``refresh_clarifications``."""

    checked: list[str] = field(default_factory=list)  # condition ids whose clarifications were fetched
    changed: list[str] = field(default_factory=list)  # ... and differed from what was stored (now stored)
    # condition id -> why its clarifications are unknown (what was stored is kept): its rules may
    # have changed, so it must not be analysed and relationships using it must not be traded
    failed: dict[str, str] = field(default_factory=dict)
    # condition id -> "429" (rate limited) / "budget" (not asked: the time budget was used up); every
    # other failed one is "other"
    kinds: dict[str, str] = field(default_factory=dict)
    rate_limited: int = 0  # requests answered HTTP 429 (asked again after the pause, when the run waits)
    pauses: int = 0  # pauses of the whole run for an HTTP 429 ...
    paused_s: float = 0.0  # ... and their seconds
    pace_per_s: float | None = None  # the run's own pace at its end (None: only the client's limiter)
    stopped: str | None = None  # why the run ended early: "budget", "429", "failures"
    seconds: float = 0.0
    # with the check times tracked (the catalog sync): among the members given, how many were never
    # checked, and the age of the oldest check in hours (None: none was ever checked)
    never_checked: int | None = None
    oldest_check_age_h: float | None = None

    def not_fetched(self) -> dict[str, int]:
        """The failed ones per kind (:data:`NOT_FETCHED_KINDS`)."""
        out = dict.fromkeys(NOT_FETCHED_KINDS, 0)
        for cid in self.failed:
            out[self.kinds.get(cid, "other")] += 1
        return out

    def summary(self) -> dict[str, Any]:
        """What the sync step reports (docs/daily.md)."""
        return {"checked": len(self.checked), "changed": len(self.changed), "not_fetched": len(self.failed),
                "not_fetched_by": self.not_fetched(), "oldest_check_age_h": self.oldest_check_age_h,
                "never_checked": self.never_checked, "rate_limited": self.rate_limited, "pauses": self.pauses,
                "paused_s": round(self.paused_s, 1), "pace_per_s": self.pace_per_s, "stopped": self.stopped,
                "seconds": round(self.seconds, 1)}


@dataclass
class CatalogStats:
    """Outcome of one catalog sync."""

    events: int = 0  # events parsed and upserted
    markets: int = 0  # markets parsed and upserted
    skipped_markets: int = 0  # raw markets that parse_market rejected
    neg_risk_events: int = 0
    skipped_events: int = 0  # raw events without an id / not an object
    retired_markets: int = 0  # DB markets marked closed because Gamma no longer lists them
    retired_events: int = 0
    # True when the listing is known to be complete (no max_events cut-off, no error, no legacy
    # offset fallback); only then are unlisted markets / events retired.
    complete: bool = False
    legacy_fallback: bool = False  # the listing came from the deprecated offset endpoints
    errors: list[str] = field(default_factory=list)
    # the clarifications refreshed for relationship members (None: the source cannot fetch them)
    clarifications: ClarificationRefresh | None = None


@dataclass
class _Batch:
    events: list[Event] = field(default_factory=list)
    markets: list[Market] = field(default_factory=list)

    def flush(self, db: Database) -> None:
        if self.markets or self.events:
            _upsert(db, self.markets, self.events)
        self.events = []
        self.markets = []


def _upsert(db: Database, markets: list[Market], events: list[Event]) -> None:
    """Markets and their events in one transaction: an observer's reload (another process, any
    moment) reads either the catalog before this write or after it, never half of it."""
    both = getattr(db, "upsert_catalog", None)
    if callable(both):
        both(markets, events)
        return
    if markets:
        db.upsert_markets(markets)
    if events:
        db.upsert_events(events)


def _ingest(raw: Any, batch: _Batch, stats: CatalogStats, seen_markets: set[str], seen_events: set[str]) -> None:
    """Parse one raw event into the batch and update the counters."""
    try:
        event, markets = parse_event(raw)
    except ValueError as exc:
        stats.skipped_events += 1
        log.warning("skipping malformed Gamma event: %s", exc)
        return
    raw_markets = raw.get("markets") if isinstance(raw.get("markets"), list) else []
    stats.skipped_markets += max(0, len(raw_markets) - len(markets))
    stats.events += 1
    stats.markets += len(markets)
    stats.neg_risk_events += int(event.neg_risk)
    seen_events.add(event.event_id)
    seen_markets.update(m.condition_id for m in markets)
    batch.events.append(event)
    batch.markets.extend(markets)


def _legacy_fallbacks(gamma: EventSource) -> int:
    """How many listings ``gamma`` has served from the legacy offset endpoints so far (0 for a
    source without that counter, e.g. a test fake)."""
    count = getattr(gamma, "legacy_fallbacks", 0)
    return count if isinstance(count, int) else 0


def _retire_unlisted(db: Database, seen_markets: set[str], seen_events: set[str], stats: CatalogStats) -> None:
    """Mark open DB markets/events that the completed full sync did not see as closed."""
    gone_markets: list[Market] = []
    for m in db.list_markets(active_only=False):
        if not m.closed and m.condition_id not in seen_markets:
            m.closed = True
            gone_markets.append(m)
    gone_events: list[Event] = []
    for e in db.list_events(active_only=False):
        if not e.closed and e.event_id not in seen_events:
            e.closed = True
            gone_events.append(e)
    if gone_markets or gone_events:  # one transaction: no reader sees markets retired and their events not
        _upsert(db, gone_markets, gone_events)
    stats.retired_markets = len(gone_markets)
    stats.retired_events = len(gone_events)
    if gone_markets or gone_events:
        log.info("catalog: marked %d markets and %d events closed (no longer listed by Gamma)",
                 len(gone_markets), len(gone_events))


async def refresh_clarifications(
    db: Database,
    gamma: ClarificationSource,
    condition_ids: Iterable[str],
    *,
    max_consecutive_failures: int = MAX_CONSECUTIVE_CLARIFICATION_FAILURES,
    by_event: bool = False,
    concurrency: int = CLARIFICATION_CONCURRENCY,
    cross_check: int = EVENT_CROSS_CHECK,
    progress_s: float = PROGRESS_S,
    clock: Callable[[], float] = time.monotonic,
    rate_limit_wait: bool = False,
    budget_s: float = 0.0,
    track_checks: bool = False,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    wall_ms: Callable[[], int] | None = None,
) -> ClarificationRefresh:
    """Fetch the clarifications Polymarket published for these markets and store those that
    differ (``Database.set_market_clarifications``; ``gamma.parse_clarifications`` says which
    rows count). A market changed this way has a new rules fingerprint, so the next
    ``check_rules_changes`` suspends the relationships using it.

    Requests: one per EVENT when ``gamma`` has ``get_event_clarifications`` and ``by_event`` (the
    catalog sync's bulk refresh; the small refreshes of a reload or a discovery group stay per market;
    13,468 relationships of a live test have 12,435 member markets in 1,365 events: 46 min of sequential
    per-market requests at the client's rate limit become about 5), else one per market. Up to
    ``concurrency`` requests are in flight; the client's own rate limiter
    (``polymarket.max_requests_per_second``) still bounds the rate, so this hides latency only.
    An event response is used only when every row names that event (``eventId``) and a market
    (``marketId``); and before any is stored, up to ``cross_check`` of its markets (those with
    clarifications first) are fetched one by one and must agree. Any doubt - a failed or
    malformed event response, a disagreement - sends the markets concerned (after a malformed
    response or a disagreement: every market) to the per-market requests: never a market read
    as "no clarifications" because of the event filter. Progress is logged every ``progress_s``.

    Fails closed: a market whose clarifications could not be fetched or stored - an HTTP error, a
    404, an unexpected response, a market unknown to the catalog or without a Gamma id - keeps
    what was stored and is listed in ``failed``. Its rules are unknown, not unchanged: callers must
    not analyse it, and must keep relationships using it out of trading until a refresh succeeds.
    After ``max_consecutive_failures`` failed requests in a row the rest are listed as failed
    without a request (Gamma is taken to be down). Never raises for a single market.

    The catalog sync's nightly refresh of every relationship member also sets (off by default: the
    small refreshes fail fast as they always did):

    * ``rate_limit_wait``: an HTTP 429 (after the client's own retries) is not a failure and does
      not count towards "down". The whole run pauses once - the ``Retry-After`` the error carries,
      else 15 s doubling to 300 s; requests in flight that meet the same limit join that pause -
      the request is asked again, and from then on the run keeps a pace of its own: half the
      client's, halved again at each pause, never below 0.5 a second. Without a 429 the pace is
      the client's. After 12 pauses in a row without one answer the run gives up.
    * ``budget_s`` (> 0): once that long has passed the run asks nothing more (the cross-check
      of event answers already received still runs: nothing unverified is stored); the members
      not asked are listed in ``failed`` with the kind "budget", their stored rules kept.
    * ``track_checks``: the time each member's clarifications were fetched is stored
      (``market_clarification_checks``), and the members never checked, then those checked
      longest ago, are asked first (an event counts as its oldest member): what one night could
      not fetch is first the next night. ``never_checked`` / ``oldest_check_age_h`` say how far
      behind the checks are.
    """
    run = _ClarificationRun(db, gamma, max_consecutive_failures, concurrency, progress_s, clock, sleep=sleep,
                            wall_ms=wall_ms, budget_s=budget_s, rate_limit_wait=rate_limit_wait,
                            track_checks=track_checks)
    ids = list(dict.fromkeys(c for c in condition_ids if c))
    markets = db.get_markets(ids)
    todo: list[str] = []
    for cid in ids:
        m = markets.get(cid)
        if m is None:
            run.out.failed[cid] = "not in the catalog"
        elif not m.market_id:
            run.out.failed[cid] = "no Gamma market id"
        else:
            todo.append(cid)
    run.total = len(todo)
    run.load_checks(ids)
    todo.sort(key=run.check_key)  # (stable: the given order among members checked at the same time or never)
    try:
        if by_event and callable(getattr(gamma, "get_event_clarifications", None)):
            todo = await run.by_event(todo, markets, cross_check)
        await run.by_market(todo, markets)
    finally:
        run.flush_checks()
    out = run.out
    order = {cid: i for i, cid in enumerate(ids)}
    out.checked.sort(key=order.__getitem__)
    out.changed.sort(key=order.__getitem__)
    run.finish(ids)
    run.log_progress(final=True)
    if out.changed:
        log.info("clarifications changed for %d market(s): %s", len(out.changed), ", ".join(out.changed))
    return out


class _EventDoubt(Exception):
    """An event response that cannot be trusted for its markets."""


class _NotAsked(Exception):
    """A request the run did not make: its budget was used up, or it gave up on the rate limit."""


class _ClarificationRun:
    """One :func:`refresh_clarifications`: its requests, failure streak, pauses, pace and progress."""

    def __init__(self, db: Database, gamma: Any, max_failures: int, concurrency: int, progress_s: float,
                 clock: Callable[[], float], *, sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
                 wall_ms: Callable[[], int] | None = None, budget_s: float = 0.0, rate_limit_wait: bool = False,
                 track_checks: bool = False):
        self.db, self.gamma, self.clock = db, gamma, clock
        self.sleep = sleep
        self.wall_ms = wall_ms or (lambda: int(time.time() * 1000))
        self.max_failures = max(1, max_failures)
        self.concurrency = max(1, int(concurrency))
        self.progress_s = progress_s
        self.out = ClarificationRefresh()
        self.streak = 0
        self.requests = 0
        self.done = 0
        self.total = 0
        self.mode = "markets"
        self.started = clock()
        self._logged = self.started
        # the rate limit (rate_limit_wait) and the budget
        self.rate_limit_wait = bool(rate_limit_wait)
        self.budget_s = max(0.0, float(budget_s or 0.0))
        self.stop: str | None = None  # "budget" / "429": nothing more is asked
        self._pause_until = float("-inf")  # clock: no request before this
        self._next_pause = RATE_LIMIT_PAUSE_S
        self._pauses_in_a_row = 0
        own = getattr(getattr(gamma, "limiter", None), "rate", None)
        self._rate = float(own) if isinstance(own, int | float) and own > 0 else DEFAULT_PACE
        self._paced = False  # the run's own pace: only after a pause
        self._next_slot = float("-inf")
        # the check times (track_checks)
        self.track_checks = bool(track_checks) and callable(getattr(db, "clarification_checks", None)) \
            and callable(getattr(db, "set_clarification_checks", None))
        self.checks: dict[str, int] = {}  # condition id -> checked ms, as stored and as made here
        self._unwritten: dict[str, int] = {}

    # ------------------------------------------------------------------ check times
    def load_checks(self, ids: Sequence[str]) -> None:
        if not self.track_checks:
            return
        try:
            self.checks = dict(self.db.clarification_checks(ids))
        except Exception:
            log.exception("clarifications: the check times could not be read (order as given)")
            self.track_checks = False

    def check_key(self, cid: str) -> int:
        """Never checked first, then the oldest check."""
        return self.checks.get(cid, -1)

    def flush_checks(self) -> None:
        todo, self._unwritten = self._unwritten, {}
        if not todo:
            return
        try:
            self.db.set_clarification_checks(todo)
        except Exception as exc:  # the clarifications themselves are stored: only the order suffers
            log.warning("clarifications: %d check time(s) could not be stored (%s)", len(todo), exc)

    def finish(self, ids: Sequence[str]) -> None:
        out = self.out
        out.seconds = self.clock() - self.started
        out.pace_per_s = self._rate if self._paced else None
        out.stopped = self.stop or ("failures" if self.streak >= self.max_failures else None)
        if self.track_checks:
            known = [self.checks[c] for c in ids if c in self.checks]
            out.never_checked = len(ids) - len(known)
            out.oldest_check_age_h = round(max(0.0, self.wall_ms() - min(known)) / 3_600_000.0, 2) if known else None

    # ------------------------------------------------------------------ shared
    def _stopped(self, *, past_budget: bool = False) -> bool:
        if self.streak >= self.max_failures:
            return True
        return self.stop is not None and not (past_budget and self.stop == "budget")

    def _failed(self, exc: BaseException) -> None:
        self.streak += 1

    def _fail(self, cid: str, why: str, kind: str = "other") -> None:
        self.out.failed[cid] = why
        if kind != "other":
            self.out.kinds[cid] = kind

    def _store(self, cid: str, market: Market, texts: tuple[str, ...]) -> None:
        if texts != market.clarifications:
            self.db.set_market_clarifications(cid, texts)
            self.out.changed.append(cid)
        self.out.checked.append(cid)
        self.done += 1
        if self.track_checks:
            self.checks[cid] = self._unwritten[cid] = int(self.wall_ms())
            if len(self._unwritten) >= CHECKS_FLUSH:
                self.flush_checks()

    def log_progress(self, final: bool = False) -> None:
        now = self.clock()
        if not final and now - self._logged < self.progress_s:
            return
        self._logged = now
        elapsed = max(1e-9, now - self.started)
        log.info("clarifications%s: %d of %d market(s) done (%s), %d request(s) in %.0f s (%.1f/s), %d changed, "
                 "%d failed", " done" if final else "", self.done, self.total, self.mode, self.requests, elapsed,
                 self.requests / elapsed, len(self.out.changed), len(self.out.failed))
        if final and (self.out.rate_limited or self.stop):
            log.warning("clarifications: %d request(s) answered HTTP 429, %d pause(s) of %.0f s in all, pace at the end "
                        "%s/s%s", self.out.rate_limited, self.out.pauses, self.out.paused_s,
                        f"{self._rate:g}" if self._paced else "the client's",
                        f"; stopped: {self.stop}" if self.stop else "")

    # ------------------------------------------------------------------ pause, pace, budget
    def _budget_left(self) -> float | None:
        return None if self.budget_s <= 0 else self.budget_s - (self.clock() - self.started)

    async def _turn(self, past_budget: bool) -> bool:
        """Wait for the run's pause and its pace; False when nothing more is asked."""
        while True:
            if self.stop is not None and not (past_budget and self.stop == "budget"):
                return False
            left = None if past_budget else self._budget_left()
            if left is not None and left <= 0:
                self.stop = self.stop or "budget"
                log.warning("clarifications: the time budget of %g s is used up: nothing more is asked", self.budget_s)
                return False
            now = self.clock()
            wait = self._pause_until - now
            if wait <= 0:
                if not self._paced:
                    return True
                slot = max(now, self._next_slot)
                self._next_slot = slot + 1.0 / self._rate
                wait = slot - now
                if wait <= 0:
                    return True
                await self.sleep(wait if left is None else min(wait, left))
                if self.clock() >= self._pause_until and (left is None or (self._budget_left() or 0.0) > 0):
                    return True
                continue  # paused meanwhile, or the budget ended: look again
            await self.sleep(wait if left is None else min(wait, left))

    def _rate_limited(self, exc: BaseException, started: float) -> None:
        """An HTTP 429: a pause for the whole run, unless the request was sent before the last
        pause ended (then it met the limit that pause is already for: it joins it)."""
        self.out.rate_limited += 1
        if started < self._pause_until:
            return
        self._pauses_in_a_row += 1
        if self._pauses_in_a_row > RATE_LIMIT_MAX_PAUSES:
            self.stop = "429"
            log.error("clarifications: HTTP 429 after %d pauses in a row: nothing more is asked", RATE_LIMIT_MAX_PAUSES)
            return
        given = getattr(exc, "retry_after", None)
        if isinstance(given, int | float) and given > 0:
            wait = min(float(given), RATE_LIMIT_PAUSE_MAX_S)
        else:
            wait, self._next_pause = self._next_pause, min(RATE_LIMIT_PAUSE_MAX_S, self._next_pause * 2.0)
        now = self.clock()
        self._pause_until = now + wait
        self._rate = max(RATE_LIMIT_PACE_FLOOR, self._rate / 2.0)
        self._paced = True
        self._next_slot = self._pause_until
        self.out.pauses += 1
        self.out.paused_s += wait
        log.warning("clarifications: HTTP 429 (%s): every request waits %.0f s, then %g request(s) a second",
                    "Retry-After" if given else "no Retry-After", wait, self._rate)

    async def _ask(self, call: Callable[[], Awaitable[Any]], *, past_budget: bool = False) -> Any:
        """One request under the run's rules; an HTTP 429 (``rate_limit_wait``) pauses the run and
        the request is asked again. Raises :class:`_NotAsked` when nothing more is asked."""
        while True:
            if not await self._turn(past_budget):
                raise _NotAsked
            started = self.clock()
            self.requests += 1
            try:
                result = await call()
            except Exception as exc:
                if not (self.rate_limit_wait and getattr(exc, "status", None) == 429):
                    raise
                self._rate_limited(exc, started)
                continue
            self._pauses_in_a_row = 0
            return result

    def _left_reason(self) -> tuple[str, str]:
        if self.stop == "budget":
            return f"budget: not asked, the refresh's time budget of {self.budget_s:g} s was used up", "budget"
        if self.stop == "429":
            return f"not asked: HTTP 429 after {RATE_LIMIT_MAX_PAUSES} pauses in a row", "429"
        return f"not fetched after {self.streak} failed requests in a row", "other"

    async def _pool(self, items: Sequence[Any], work: Callable[[Any], Awaitable[None]], *,
                    past_budget: bool = False) -> list[Any]:
        """Run ``work`` over ``items``, ``concurrency`` at a time, until the failure streak (or
        the budget, or the rate limit) stops it; returns the items never asked."""
        queue = list(reversed(items))
        left: list[Any] = []

        async def worker() -> None:
            while queue:
                if self._stopped(past_budget=past_budget):
                    left.extend(reversed(queue))
                    queue.clear()
                    return
                item = queue.pop()
                try:
                    await work(item)
                except _NotAsked:
                    left.append(item)
                    continue
                self.log_progress()

        await asyncio.gather(*(worker() for _ in range(min(self.concurrency, len(items)) or 1)))
        return left

    # ------------------------------------------------------------------ per market
    async def by_market(self, cids: list[str], markets: Mapping[str, Market]) -> None:
        async def one(cid: str) -> None:
            m = markets[cid]
            try:
                texts = parse_clarifications(await self._ask(lambda: self.gamma.get_clarifications([m.market_id])),
                                             m.market_id)
                self._store(cid, m, texts)
            except _NotAsked:
                raise
            except Exception as exc:  # unknown clarifications are a failure of this market only
                self._failed(exc)
                self._fail(cid, f"{type(exc).__name__}: {exc}"[:300],
                           "429" if getattr(exc, "status", None) == 429 else "other")
                log.warning("clarifications of market %s (%s) not refreshed: %s", m.market_id, cid, exc)
                return
            self.streak = 0

        for cid in await self._pool(cids, one):
            self._fail(cid, *self._left_reason())

    # ------------------------------------------------------------------ per event
    async def by_event(self, cids: list[str], markets: Mapping[str, Market], cross_check: int) -> list[str]:
        """Event requests for the markets that have an event; returns the markets left for
        per-market requests. Nothing is stored before the cross-check passed."""
        groups: dict[str, list[str]] = {}
        rest: list[str] = []
        for cid in cids:
            eid = markets[cid].event_id
            (groups.setdefault(str(eid), []) if eid else rest).append(cid)
        if not groups:
            return cids
        self.mode = "events"
        got: dict[str, tuple[str, ...]] = {}
        doubt: list[str] = []  # why event responses are not used at all

        async def one(eid: str) -> None:
            if doubt:
                rest.extend(groups[eid])
                return
            try:
                rows = await self._ask(lambda: self.gamma.get_event_clarifications(eid))
                _check_event_rows(rows, eid)
            except _NotAsked:
                raise
            except _EventDoubt as exc:
                doubt.append(f"event {eid}: {exc}")
                rest.extend(groups[eid])
                return
            except Exception as exc:  # this event's markets are asked one by one
                self._failed(exc)
                log.info("clarifications of event %s not fetched (%s): its %d market(s) one by one", eid, exc,
                         len(groups[eid]))
                rest.extend(groups[eid])
                return
            self.streak = 0
            for cid in groups[eid]:
                got[cid] = parse_clarifications(rows, markets[cid].market_id)

        # (by id, as always, among events checked at the same time or never; else the oldest check first)
        by_age = sorted(groups, key=lambda e: (min(self.check_key(c) for c in groups[e]), e))
        for eid in await self._pool(by_age, one):
            rest.extend(groups[eid])
        if not doubt and got:
            doubt.extend(await self._cross_check(got, markets, cross_check))
        if doubt:
            log.error("clarifications: the event requests are not trusted (%s); every market is asked one by one "
                      "(slow: about one market per request)", "; ".join(doubt[:3]))
            self.mode = "markets (event responses not trusted)"
            return cids
        for cid, texts in got.items():
            self._store(cid, markets[cid], texts)
        return rest

    async def _cross_check(self, got: Mapping[str, tuple[str, ...]], markets: Mapping[str, Market], n: int
                           ) -> list[str]:
        """Up to ``n`` markets read through their event, asked one by one too (markets with
        clarifications first, stored or new): any difference is a doubt."""
        if n <= 0:
            return []
        ranked = sorted(got, key=lambda c: (not (got[c] or markets[c].clarifications), c))[:n]
        bad: list[str] = []

        async def one(cid: str) -> None:
            m = markets[cid]
            try:  # (past the budget too: answers already received are not stored unverified)
                texts = parse_clarifications(
                    await self._ask(lambda: self.gamma.get_clarifications([m.market_id]), past_budget=True),
                    m.market_id)
            except _NotAsked:
                raise
            except Exception as exc:
                self._failed(exc)
                return  # not a disagreement; the event answer stands
            self.streak = 0
            if texts != got[cid]:
                bad.append(f"market {m.market_id}: {len(texts)} clarification(s) asked alone, {len(got[cid])} "
                           "through its event")

        await self._pool(ranked, one, past_budget=True)
        return bad


def _check_event_rows(rows: Any, event_id: str) -> None:
    """Raise :class:`_EventDoubt` unless every row is an object naming ``event_id`` and a market
    (a filter the server ignored, or rows without their market, would read as "none")."""
    if not isinstance(rows, list):
        raise _EventDoubt("not a list")
    for row in rows:
        if not isinstance(row, dict):
            raise _EventDoubt("a row is not an object")
        owner = row.get("eventId", row.get("event_id"))
        if owner is None or str(owner) != str(event_id):
            raise _EventDoubt(f"a row names event {owner!r}")
        if row.get("marketId", row.get("market_id")) in (None, ""):
            raise _EventDoubt("a row names no market")


async def _refresh_member_clarifications(db: Database, gamma: Any, stats: CatalogStats,
                                         budget_s: float = CLARIFICATIONS_BUDGET_S) -> None:
    """``refresh_clarifications`` for every market whose rules ``check_rules_changes`` compares;
    failures are added to ``stats.errors`` (after ``stats.complete`` was decided: they say nothing
    about the listing)."""
    if not callable(getattr(gamma, "get_clarifications", None)):
        log.debug("catalog source cannot fetch clarifications; not refreshed")
        return
    from apab.discovery.pipeline import rules_checked_members  # pipeline imports this module

    stats.clarifications = refresh = await refresh_clarifications(
        db, gamma, rules_checked_members(db), by_event=True, rate_limit_wait=True, budget_s=budget_s,
        track_checks=True)
    if refresh.failed:
        by = refresh.not_fetched()
        age = refresh.oldest_check_age_h
        behind = ("" if refresh.never_checked is None else
                  f"; oldest check {'none yet' if age is None else f'{age:.1f} h ago'}, "
                  f"{refresh.never_checked} never checked")
        shown = "; ".join(f"{cid}: {why}" for cid, why in list(refresh.failed.items())[:5])
        stats.errors.append(f"clarifications of {len(refresh.failed)} relationship member(s) could not be "
                            f"fetched (HTTP 429: {by['429']}, budget: {by['budget']}, other: {by['other']}; "
                            f"{len(refresh.checked)} checked{behind}) - their rules may have changed unseen, they "
                            f"are asked first at the next sync: {shown}")


async def sync_catalog(
    db: Database,
    gamma: EventSource,
    *,
    max_events: int | None = None,
    batch_events: int = DEFAULT_BATCH_EVENTS,
    page_limit: int = 100,
    clarifications_budget_s: float = CLARIFICATIONS_BUDGET_S,
) -> CatalogStats:
    """Page through all open Gamma events and upsert them (and their markets) into ``db``.

    Args:
        db: target database.
        gamma: a ``GammaClient`` (or anything with a compatible ``iter_events``).
        max_events: stop after this many raw events (a partial sync never retires anything).
        batch_events: events per DB transaction.
        page_limit: Gamma page size.

    Then refreshes the clarifications of every relationship member whose rules are checked
    (``refresh_clarifications``; ``stats.clarifications``) when ``gamma`` can fetch them: waiting
    on HTTP 429, within ``clarifications_budget_s`` (``discovery.clarifications_budget_s``; 0: no
    budget), the members checked longest ago first.

    Returns:
        ``CatalogStats``. HTTP / pagination failures are reported in ``stats.errors`` (what was
        already fetched stays upserted), and so are clarifications that could not be fetched;
        they are not raised.
    """
    stats = CatalogStats()
    batch = _Batch()
    seen_markets: set[str] = set()
    seen_events: set[str] = set()
    raw_count = 0
    cut_off = False
    fallbacks_before = _legacy_fallbacks(gamma)
    try:
        async with aclosing(gamma.iter_events(closed=False, limit=page_limit)) as events:
            async for raw in events:
                if max_events is not None and raw_count >= max_events:
                    cut_off = True
                    break
                raw_count += 1
                if not isinstance(raw, dict):
                    stats.skipped_events += 1
                    continue
                _ingest(raw, batch, stats, seen_markets, seen_events)
                if len(batch.events) >= max(1, batch_events):
                    batch.flush(db)
    except ApiError as exc:
        # Keep what we have; an interrupted listing must not retire markets it never reached.
        stats.errors.append(f"Gamma listing failed after {raw_count} events: {exc}")
        log.error("catalog sync interrupted after %d events: %s", raw_count, exc)
    finally:
        batch.flush(db)

    if _legacy_fallbacks(gamma) > fallbacks_before:
        stats.legacy_fallback = True
        stats.errors.append("Gamma served the listing from its deprecated offset endpoints, which can "
                            "skip rows; not retiring anything")
    stats.complete = not stats.errors and not cut_off and max_events is None
    if stats.complete:
        if seen_events:
            _retire_unlisted(db, seen_markets, seen_events, stats)
        else:
            # An empty listing is far more likely an API glitch than "every market closed".
            stats.complete = False
            stats.errors.append("Gamma listed no open events; not retiring anything")
            log.warning("catalog sync saw no events; skipping retirement of unlisted markets")
    elif max_events is not None or cut_off:
        log.info("partial catalog sync (max_events=%s): retirement of unlisted markets/events skipped", max_events)
    else:
        log.warning("catalog listing incomplete (%s): retirement of unlisted markets/events skipped",
                    "; ".join(stats.errors))
    await _refresh_member_clarifications(db, gamma, stats, clarifications_budget_s)
    log.info(
        "catalog sync: %d events (%d negRisk), %d markets, %d skipped markets, complete=%s",
        stats.events, stats.neg_risk_events, stats.markets, stats.skipped_markets, stats.complete,
    )
    return stats
