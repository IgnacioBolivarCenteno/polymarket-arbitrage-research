"""The evaluation pass's scheduling: which dirty relationship is evaluated next, and when the pass
gives the event loop back.

Kept in plain Python on purpose: the hot core (frame decoding, the book store, the evaluation's
quick check) may be replaced by compiled code; the scheduling stays here and calls ONE thing,
``evaluate(rid)`` ("evaluate this relationship now", ``ObserveRuntime.process_relationship``).

* Order: oldest first - the time of the relationship's first book change not evaluated yet
  (``since``, the runtime's ``_dirty_since``), then its id. One marked dirty without a book change
  (a window recheck, a re-add, a CLOB check) has no such time and comes after every one that has,
  by id. Deterministic: the same dirty set and times give the same order.
* Yielding by time: the pass holds the loop for at most ``budget_s`` of evaluation (plus the one
  evaluation that crosses it), then yields ONCE (``await asyncio.sleep(0)``): every callback ready
  at that moment - the frames the sockets received, the timers due - runs before the pass goes on.
  So neither side starves: the feed waits at most one budget for its turn, and the pass gets the
  loop back after one turn of the feed. ``budget_s`` 0 yields after every relationship.
* A relationship evaluated in this pass leaves the NEXT pass's set too when a book changed again
  while it waited (``pending``): its evaluation reads its books as they are when it runs, so it
  already saw that change. Its first unevaluated book change is NOT reset by waiting: the backlog
  signal and the lateness the evaluation records count from the first change (the runtime pops it
  only when it evaluates).
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from apab.observe.cpu_ledger import LEDGER

INF = float("inf")


def eval_order(dirty: Iterable[str], since: Mapping[str, float]) -> list[str]:
    """``dirty`` oldest first: by first unevaluated book change (none: last), then by id."""
    get = since.get
    return sorted(dirty, key=lambda rid: (get(rid, INF), rid))


@dataclass
class PassStats:
    """Counters of the evaluation passes (status ``eval_sched``)."""

    passes: int = 0
    evaluated: int = 0  # relationships handed to evaluate()
    yields: int = 0  # times a pass gave the loop back before its end
    dropped_repeats: int = 0  # re-marked while waiting, already covered by this pass's evaluation
    longest_hold_ms: float = 0.0  # longest stretch the pass held the loop (this minute's worst: max_hold_ms)
    last_pass_ms: float = 0.0  # the last pass, first evaluation to last (yields included)
    last_pass_size: int = 0

    def as_dict(self, budget_s: float) -> dict[str, Any]:
        return {"slice_ms": round(budget_s * 1000.0, 3), "passes": self.passes, "evaluated": self.evaluated,
                "yields": self.yields, "dropped_repeats": self.dropped_repeats,
                "longest_hold_ms": round(self.longest_hold_ms, 2), "last_pass_ms": round(self.last_pass_ms, 1),
                "last_pass_size": self.last_pass_size}


async def run_pass(order: Iterable[str], evaluate: Callable[[str], Awaitable[Any]], *, budget_s: float,
                   pending: Callable[[], set[str]] | None = None,
                   clock: Callable[[], float] = time.perf_counter,
                   yield_: Callable[[], Awaitable[Any]] | None = None,
                   stats: PassStats | None = None) -> int:
    """Evaluate ``order`` one by one, yielding by time (see the module docstring). ``pending()``:
    the set the NEXT pass will take (a relationship evaluated now is removed from it). Returns
    how many were evaluated. Each hold (first evaluation to the yield, or to the end) goes to the
    CPU ledger's ``evaluations`` section with the relationships it handed to ``evaluate``."""
    give = yield_ or (lambda: asyncio.sleep(0))
    budget = max(0.0, float(budget_s))
    n = 0
    start = held_from = clock()
    longest = 0.0
    dropped = 0
    held_n = 0  # handed to evaluate() in the current hold
    for rid in order:
        nxt = pending() if pending is not None else None
        if nxt and rid in nxt:
            nxt.discard(rid)
            dropped += 1
        await evaluate(rid)
        n += 1
        held_n += 1
        now = clock()
        if now - held_from >= budget:
            longest = max(longest, now - held_from)
            LEDGER.add("evaluations", now - held_from, held_n)
            held_n = 0
            await give()
            if stats is not None:
                stats.yields += 1
            held_from = clock()
    end = clock()
    longest = max(longest, end - held_from)
    if held_n:
        LEDGER.add("evaluations", end - held_from, held_n)
    if stats is not None:
        stats.passes += 1
        stats.evaluated += n
        stats.dropped_repeats += dropped
        stats.longest_hold_ms = max(stats.longest_hold_ms, longest * 1000.0)
        stats.last_pass_ms = (end - start) * 1000.0
        stats.last_pass_size = n
    return n
