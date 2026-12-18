"""Extension points the :class:`~apab.observe.recorder.Observer` calls: virtual positions and the
hourly landscape. These base classes do nothing; implementations override what they need. The
Observer's defaults are :class:`apab.observe.virtual.VirtualPositions` and
:class:`apab.observe.landscape.Landscape` (pass ``vp_hook`` / ``landscape_hook`` to replace them).

The Observer calls every method inside ``try`` (an exception is logged and counted as
``hook_errors``, never propagated) and looks methods up by name, so an implementation does not
have to subclass these classes - but a method it lacks is simply not called.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from apab.arb.detector import RelationshipEvaluator
    from apab.arb.solver import Plan
    from apab.models import Settlement
    from apab.polymarket.books import OrderBookStore


class VPHook:
    """Virtual positions: a basket "bought" (no money) at each new window, tracked until its
    markets resolve. Default: no virtual positions."""

    def on_universe(self, relationship_ids: frozenset[str], now_ms: int) -> None:
        """After every universe (re)load: the relationships observed from now on (positions of
        the others close "unloaded")."""

    def on_window_open(
        self,
        window_id: int,
        relationship_id: str,
        evaluator: RelationshipEvaluator,
        plan: Plan | None,
        settlement: Settlement | None,
        books: OrderBookStore,
        now_ms: int,
    ) -> int | None:
        """A window opened. ``evaluator`` is the relaxed twin that found it (its ``markets`` give
        fees); ``plan`` is the relaxed plan at ``observe.vp_budget_usd``, or at the smallest ladder
        budget with one, or the probe-budget plan (None only if there is none). Returns the id of
        the virtual position the window is linked to (a new one, or an open one with the same
        basket), or None."""
        return None

    def on_book_change(self, token_id: str) -> None:
        """Any book changed (hot path: O(1), e.g. mark the token dirty if a position holds it)."""

    def holds(self, relationship_id: str) -> bool:
        """Whether an open position of the relationship is valued at its evaluations (they read
        the depth of its books then, so none may be skipped). A hook that does not override
        this is assumed to hold one, except the default no-op hook."""
        return type(self) is not VPHook

    def on_evaluated(self, relationship_id: str, books: OrderBookStore, now_ms: int) -> None:
        """After each evaluation of a relationship (window or not). ``books`` is the evaluation's
        view of the books (a FreshBooks: ``get_fresh`` returns the snapshots it has already built),
        so positions of that relationship can be revalued without copying a book again."""

    def tick(self, books: OrderBookStore, now_ms: int) -> None:
        """About once a second: revalue the positions whose tokens changed (and no evaluation
        revalued), write marks."""

    def resolution_candidates(self, now_ms: int) -> set[str]:
        """Condition ids worth asking Gamma about (markets of open positions past their end
        date, or reported resolved by the feed)."""
        return set()

    def on_market_resolved(
        self, condition_id: str, prices: tuple[float, float] | None, now_ms: int
    ) -> None:
        """A market's final (YES, NO) prices are known (None: resolved, prices unknown)."""

    def close(self, now_ms: int) -> None:
        """Shutdown (positions stay open in observe.db and are reloaded by the next run)."""

    def counters(self) -> dict[str, float]:
        """Status counters (e.g. vps_open), merged into ``Observer.counters()``."""
        return {}


class LandscapeHook:
    """Hourly per-relationship statistics (``obs_landscape``). Default: none recorded."""

    def on_evaluation(
        self,
        relationship_id: str,
        now_ms: int,
        gap_yes: float | None,
        gap_no: float | None,
        had_opportunity: bool,
        profit: float | None,
    ) -> None:
        """Every evaluation: the quick-filter gaps (negRisk partitions; None otherwise or when
        unknown) and the probe-budget profit when there was an opportunity."""

    def on_book_update(self, relationship_id: str) -> None:
        """A book of one of the relationship's tokens changed (hot path)."""

    def on_window_time(self, relationship_id: str, start_ms: int, end_ms: int) -> None:
        """The relationship had an open window from ``start_ms`` to ``end_ms``: reported in
        consecutive slices (about once a second while open, and at close)."""

    def tick(self, now_ms: int) -> None:
        """About once a second (flush finished hours)."""

    def close(self, now_ms: int) -> None:
        """Shutdown: flush the current hour."""

    def counters(self) -> dict[str, float]:
        return {}
