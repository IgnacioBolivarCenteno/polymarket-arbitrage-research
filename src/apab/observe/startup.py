"""What the "startup" gap waits for: the initial snapshots of the subscribed tokens.

A token whose market has no order book at all gets no snapshot from the feed, ever. Counting it
as pending made the start-up depend on how the universe is cut: a worker of K = 4 with one
108-token component of which 18 tokens have no book never reached 99% of its tokens with a book
and kept its "startup" gap (and the coordinator's, and the controller's hold) open for the full
time limit, while the same tokens were well under 1% of the one process.

So the start-up asks the exchange, once the feed's dumps are in: when every feed connection is
up and the number of books held has not grown for :data:`PROBE_STALL_S`, the tokens still
without a book are asked over REST (``POST /books``, the resync's request). A token the answer
leaves out has no book (the endpoint returns the books that exist): it is not pending any more.
A token the answer includes has a book the feed has not delivered yet: it stays pending (the
answer is NOT applied: a REST copy cannot make a book usable before the feed's own snapshot
anyway, see :mod:`apab.polymarket.books`). Asked again every :data:`PROBE_RETRY_S` while some
are still missing (a failed request too). Without a ``get_books`` (the replay) nothing is asked
and the start-up is what it was.

This decides only when the start-up gap closes. Coverage is per relationship and starts only
when EVERY book its evaluator needs is usable (:mod:`apab.observe.coverage`); a token without a
book is never usable, so a relationship with a bookless token is never covered, whatever the
start-up says.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable, Collection, Mapping
from typing import Any

log = logging.getLogger("apab.observe.startup")

PROBE_STALL_S = 3.0  # every connection up and no new book for this long: the feed's dumps are in
PROBE_RETRY_S = 10.0  # ask again this often while tokens are still missing
PROBE_EMPTY_S = 30.0  # with no book at all yet the feed is late, not done: ask only after this long
PROBE_MAX_TOKENS = 5_000  # at most this many tokens per probe (a feed that delivered nothing is not "bookless")
LOG_IDS = 5  # token ids named in a log line


class StartupBooks:
    """The tokens known to have no order book (``bookless``) and the REST probe that finds them."""

    def __init__(self) -> None:
        self.bookless: set[str] = set()
        self.with_book: set[str] = set()  # the REST answer had a book: waiting for the feed's own snapshot
        self.probes = 0
        self.probe_errors = 0
        self._held = -1
        self._held_since: float | None = None
        self._next_probe = 0.0
        self._task: asyncio.Task[Any] | None = None

    def count_bookless(self, missing: Collection[str], mirrors: Mapping[str, str]) -> int:
        """How many of the tokens without a book are known to have none (a mirrored token: its source)."""
        if not self.bookless:
            return 0
        return sum(1 for t in missing if mirrors.get(t, t) in self.bookless)

    def observe(self, now: float, held: int, missing: Collection[str], mirrors: Mapping[str, str], *,
                all_up: bool, get_books: Callable[[list[str]], Any] | None) -> bool:
        """Called at each start-up check; starts a probe when it is time. True when one started."""
        if held != self._held or not all_up:
            self._held, self._held_since = held, (now if all_up else None)
            return False
        if self._held_since is None:
            self._held_since = now
        stalled = now - self._held_since
        if get_books is None or not missing or stalled < PROBE_STALL_S or now < self._next_probe:
            return False
        if held == 0 and stalled < PROBE_EMPTY_S:
            return False
        if self._task is not None and not self._task.done():
            return False
        ask = sorted({mirrors.get(t, t) for t in missing} - self.bookless - self.with_book)[:PROBE_MAX_TOKENS]
        if not ask:
            return False
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return False
        self._next_probe = now + PROBE_RETRY_S
        self.probes += 1
        self._task = loop.create_task(self._probe(get_books, ask), name="apab-observe-startup-probe")
        return True

    async def _probe(self, get_books: Callable[[list[str]], Any], ask: list[str]) -> None:
        try:
            books = await get_books(ask)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.probe_errors += 1
            log.warning("start-up: asking the exchange which of %d token(s) without a book have one failed: %s",
                        len(ask), exc, extra={"event": "startup_probe_failed"})
            return
        self.answered(ask, books)

    def answered(self, ask: list[str], books: Mapping[str, Any]) -> None:
        """The REST answer for ``ask``: a token left out has no order book."""
        got = set(books or {})
        none = [t for t in ask if t not in got]
        self.bookless.update(none)
        self.with_book.update(t for t in ask if t in got)
        log.info("start-up: %d of %d token(s) without a book have no order book at the exchange (%s); %d have one the "
                 "feed has not delivered yet", len(none), len(ask), ", ".join(none[:LOG_IDS]) or "-", len(ask) - len(none),
                 extra={"event": "startup_bookless", "bookless": len(none), "asked": len(ask)})

    def cancel(self) -> None:
        if self._task is not None and not self._task.done():
            with contextlib.suppress(Exception):
                self._task.cancel()
        self._task = None
