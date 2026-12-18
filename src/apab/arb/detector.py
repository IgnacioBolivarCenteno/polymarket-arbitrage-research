"""Relationship + live books -> gated :class:`~apab.models.Opportunity`.

The detector is pure, deterministic code: it reads fresh books, asks the solver for the best
worst-case basket and then applies the strategy gates of ``settings.strategy``. An LLM never
sees anything here.

* Every leg is one limit order at the deepest level it walks, so it may fill every share at
  that limit - and a FOK BUY that fills below it may spend its whole ``shares * limit`` on more
  shares, each charged a fee (``ladders.worst_buy_cost``): the solver only returns plans that
  keep ``min_profit_usd`` even then, and the detector re-checks it (``Opportunity.cost_at_limits``).
* The ratio gates (roi, edge, annualised return) are re-solved as solver constraints when the
  most profitable plan fails them, so thin-edge depth does not hide a good top-of-book basket.
* Unless ``execution.onchain_settlement`` (a what-if simulation of on-chain merge/convert) is
  set, MERGE and CONVERT baskets are held to resolution like any other, so the lock-up gates
  apply to them too.
* A market whose YES and NO books contradict each other (stale local book) is skipped and both
  books are marked dirty for a re-snapshot.
"""

from __future__ import annotations

import copy
import logging
import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from apab.arb.ladders import build_token_inputs
from apab.arb.solver import Plan, TokenInput, find_entry, void_stress
from apab.config import Settings
from apab.logic.states import StateSpace, enumerate_states
from apab.models import (
    BookSnapshot,
    LegPlan,
    Market,
    Opportunity,
    Outcome,
    Relationship,
    RelationshipKind,
    Settlement,
    Side,
)
from apab.polymarket.books import OrderBookStore

log = logging.getLogger(__name__)

_MS_PER_DAY = 86_400_000.0
_SHARE_TOL = 1e-6

BookView = Callable[[str, BookSnapshot], BookSnapshot]


class RelationshipError(ValueError):
    """The relationship cannot be evaluated (bad aliases/constraints, unknown markets, ...)."""


@dataclass
class Evaluation:
    """Result of one evaluation of a relationship against the current books."""

    opportunity: Opportunity | None
    reason: str  # "ok" or why nothing is tradeable (for logs/metrics)
    plan: Plan | None = None  # raw solver plan (also when gates reject it)


# ------------------------------------------------------------------------------- helpers


def parse_end_ms(end_date: str | None) -> int | None:
    """Epoch ms of an ISO-8601 date/datetime (naive = UTC), or None if missing/unparseable."""
    if not end_date or not isinstance(end_date, str):
        return None
    text = end_date.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int(dt.timestamp() * 1000)


def _validate_relationship(rel: Relationship, markets: Mapping[str, Market]) -> None:
    if not rel.markets:
        raise RelationshipError(f"relationship {rel.id} has no markets")
    aliases = rel.aliases()
    if len(set(aliases)) != len(aliases):
        raise RelationshipError(f"relationship {rel.id} has duplicate aliases")
    cids = [m.condition_id for m in rel.markets]
    if len(set(cids)) != len(cids):
        raise RelationshipError(f"relationship {rel.id} lists the same market under two aliases")
    missing = [c for c in cids if c not in markets]
    if missing:
        raise RelationshipError(f"relationship {rel.id} references unknown market(s): {', '.join(missing)}")


# ------------------------------------------------------------------------------- settlement


def classify_settlement(rel: Relationship, markets: Mapping[str, Market], plan: Plan) -> Settlement:
    """How the guaranteed payout of ``plan`` is realised.

    * equal YES + NO of a single market -> ``MERGE`` (mergePositions, no resolution risk);
    * a NEGRISK_PARTITION relationship where the plan buys the NO token of every market of the
      relationship in equal size, and the event charges no convert fee
      (``Market.neg_risk_fee_bips``) -> ``CONVERT`` (convertPositions);
    * anything else -> ``RESOLUTION`` (hold, or exit early when prices correct).

    A convert fee would cut the immediate payout to ``(n-1) * (1 - bips/1e4)`` per set while
    holding to resolution pays in full, so such a basket is classified ``RESOLUTION`` (held and
    gated like one).
    """
    if plan.sells or not plan.buys:
        return Settlement.RESOLUTION
    by_market: dict[str, dict[Outcome, float]] = {}
    for leg in plan.buys:
        per = by_market.setdefault(leg.token.condition_id, {})
        per[leg.token.outcome] = per.get(leg.token.outcome, 0.0) + leg.shares

    if len(by_market) == 1:
        (per,) = by_market.values()
        yes, no = per.get(Outcome.YES, 0.0), per.get(Outcome.NO, 0.0)
        if yes > 0 and no > 0 and abs(yes - no) <= _SHARE_TOL:
            return Settlement.MERGE

    if rel.kind is RelationshipKind.NEGRISK_PARTITION and len(rel.markets) >= 2:
        rel_cids = {m.condition_id for m in rel.markets}
        only_no = all(set(per) == {Outcome.NO} for per in by_market.values())
        sizes = [per[Outcome.NO] for per in by_market.values()] if only_no else []
        # convertPositions only exists for negRisk markets: anything else must be held.
        all_negrisk = all(markets.get(c) is not None and markets[c].neg_risk for c in rel_cids)
        fee_free = all_negrisk and all(markets[c].neg_risk_fee_bips <= 0 for c in rel_cids)
        if (
            only_no
            and set(by_market) == rel_cids
            and all_negrisk
            and fee_free
            and max(sizes) - min(sizes) <= _SHARE_TOL
        ):
            # VERIFY-LIVE: v1 convertPositions pays (n-1)*(1-feeBips) - confirm feeBips == 0 for
            # the event; Protocol-V2 events convert via NegRiskModule.convert + merges instead.
            return Settlement.CONVERT
    return Settlement.RESOLUTION


# ------------------------------------------------------------------------------- evaluator


class RelationshipEvaluator:
    """Evaluates one relationship against live books. Feasible worlds are enumerated once."""

    def __init__(self, rel: Relationship, markets: Mapping[str, Market], settings: Settings, *,
                 space: StateSpace | None = None):
        """``space``: the worlds of an earlier evaluator of the same aliases and constraints (a
        universe reload), not enumerated again."""
        _validate_relationship(rel, markets)
        self.rel = rel
        self.markets = markets
        self.settings = settings
        if space is not None:
            self.space: StateSpace = space
        else:
            try:
                self.space = enumerate_states(rel.aliases(), rel.constraints, max_states=settings.strategy.max_states)
            except ValueError as exc:  # DSLError, InfeasibleConstraints, TooManyStates
                raise RelationshipError(f"relationship {rel.id} is invalid: {exc}") from exc
        self.token_ids: set[str] = set()
        for rm in rel.markets:
            m = markets[rm.condition_id]
            if m.tradeable:
                self.token_ids.update((m.yes_token_id, m.no_token_id))

    # ------------------------------------------------------------------ evaluation
    def evaluate(
        self,
        store: OrderBookStore,
        *,
        budget: float,
        now_mono: float,
        now_ms: int,
        book_view: BookView | None = None,
    ) -> Evaluation:
        """Find the best gated opportunity for ``budget`` USDC, or explain why there is none."""
        strat = self.settings.strategy
        if not self.token_ids:
            return Evaluation(None, "no tradeable markets")
        if not (budget > 0 and math.isfinite(budget)):
            return Evaluation(None, "no budget")
        books = self._fresh_books(store, strat.max_book_age_ms, book_view)
        if not books:
            return Evaluation(None, "no fresh books")
        tokens = build_token_inputs(
            self.rel, self.markets, books, self.settings,
            on_inconsistent=lambda market, why: self._mark_inconsistent(store, market, why),
        )
        if not any(t.asks for t in tokens):
            return Evaluation(None, "no ask liquidity")
        deadline_ms, deadline_iso = self._resolution_deadline()
        try:
            plan = self._find(tokens, budget)
            if plan is None or not plan.buys:
                return Evaluation(None, "no arbitrage")
            settlement = classify_settlement(self.rel, self.markets, plan)
            reason = self._hard_gate(plan, settlement, now_ms, deadline_ms)
            if reason is None:
                reason = self._ratio_gate(plan, settlement, now_ms, deadline_ms)
                if reason is not None:
                    # The most profitable plan is diluted by thin-edge depth: look for the most
                    # profitable plan that passes the ratio gates instead.
                    better = self._ratio_constrained(tokens, budget, settlement, now_ms, deadline_ms)
                    if better is not None:
                        plan, settlement = better
                        reason = None
        except (ValueError, ArithmeticError) as exc:
            log.warning("solver failed for relationship %s: %s", self.rel.id, exc)
            return Evaluation(None, f"solver error: {exc}")
        if reason is not None:
            log.debug("relationship %s rejected: %s", self.rel.id, reason)
            return Evaluation(None, reason, plan)
        opp = self._build_opportunity(
            plan, settlement, deadline_iso, store, tokens, now_mono, now_ms
        )
        return Evaluation(opp, "ok", plan)

    # ------------------------------------------------------------------ observation (observe mode)
    # Public building blocks of evaluate() for callers that record opportunities instead of
    # trading them (apab.observe). evaluate() itself does not use them.
    def with_settings(self, settings: Settings) -> RelationshipEvaluator:
        """A twin of this evaluator that plans and gates with ``settings`` (e.g. observe mode's
        relaxed strategy). It shares the relationship, the ``markets`` objects (a market the
        runtime closes is closed for both) and the enumerated worlds, which are not enumerated
        again."""
        twin = copy.copy(self)
        twin.settings = settings
        return twin

    def deadline_ms(self) -> int | None:
        """Latest end date (epoch ms) among the relationship's open markets: the capital lock-up
        the gates use. None when any open market's end date is unknown."""
        return self._resolution_deadline()[0]

    def token_inputs(
        self, store: OrderBookStore, *, book_view: BookView | None = None
    ) -> tuple[list[TokenInput], str]:
        """The solver inputs :meth:`evaluate` builds from the fresh books, with "ok" - or no
        inputs and the reason evaluate() would give: "no tradeable markets", "no fresh books" or
        "no ask liquidity". Inconsistent books are marked dirty, as in evaluate()."""
        if not self.token_ids:
            return [], "no tradeable markets"
        books = self._fresh_books(store, self.settings.strategy.max_book_age_ms, book_view)
        if not books:
            return [], "no fresh books"
        tokens = build_token_inputs(
            self.rel, self.markets, books, self.settings,
            on_inconsistent=lambda market, why: self._mark_inconsistent(store, market, why),
        )
        if not any(t.asks for t in tokens):
            return [], "no ask liquidity"
        return tokens, "ok"

    def best_plan(
        self,
        store: OrderBookStore,
        budget: float,
        *,
        now_ms: int | None = None,
        book_view: BookView | None = None,
        tokens: Sequence[TokenInput] | None = None,
    ) -> tuple[Plan, Settlement] | None:
        """The most profitable basket of at most ``budget`` USDC (its cost at limit prices) whose
        guaranteed profit is at least ``strategy.min_profit_usd`` even with every leg filled at
        its limit price, with its settlement - and no other gate (:meth:`gate_failures` lists the
        ones it fails). None when there is none: no tradeable market, no fresh books, no
        liquidity or no arbitrage (:meth:`token_inputs` says which).

        ``tokens``: inputs from :meth:`token_inputs` to reuse, e.g. for one size ladder over
        several budgets (``store`` is then not read). ``now_ms`` is accepted for symmetry with
        :meth:`evaluate` and unused: no time-dependent gate applies here. Solver errors
        (ValueError, ArithmeticError) propagate."""
        if not (budget > 0 and math.isfinite(budget)):
            return None
        if tokens is None:
            tokens, _reason = self.token_inputs(store, book_view=book_view)
        if not tokens:
            return None
        plan = self._find(list(tokens), budget)
        if plan is None or not plan.buys:
            return None
        return plan, classify_settlement(self.rel, self.markets, plan)

    def gate_failures(self, plan: Plan, settlement: Settlement, now_ms: int) -> list[str]:
        """Every strategy gate ``plan`` fails with this evaluator's settings, as stable short
        codes in this order: "ending_soon", "min_profit", "profit_at_limits", "max_days" or
        "unknown_deadline" (lock-up gates, only where the lock-up applies), "min_roi",
        "min_edge", "annualized". Empty exactly when :meth:`evaluate`'s gates accept ``plan``
        (it reports only the first failure)."""
        strat = self.settings.strategy
        out: list[str] = []
        if self._ending_soon(now_ms, strat.exclude_ending_within_minutes):
            out.append("ending_soon")
        cost = float(plan.cost)
        payout = float(plan.worst_case_payout)
        profit = payout - cost
        if not (cost > 0 and profit > 0 and profit >= strat.min_profit_usd):  # (also NaN)
            out.append("min_profit")
        if not payout - plan.cost_at_limits >= strat.min_profit_usd:
            out.append("profit_at_limits")
        days: float | None = None
        if self._lockup_applies(settlement):
            deadline_ms = self.deadline_ms()
            if deadline_ms is None:
                out.append("unknown_deadline")
            else:
                days = (deadline_ms - now_ms) / _MS_PER_DAY
                if days > strat.max_days_to_resolution:
                    out.append("max_days")
        if cost > 0 and payout > 0:  # the ratios are undefined otherwise ("min_profit" fails)
            roi = profit / cost
            if roi < strat.min_roi:
                out.append("min_roi")
            if profit / payout < strat.min_edge:
                out.append("min_edge")
            if days is not None and roi * 365.0 / max(days, 1.0) < strat.min_annualized_return:
                out.append("annualized")
        return out

    def _find(self, tokens: list[TokenInput], budget: float, *, min_roi: float = 0.0,
              min_edge: float = 0.0) -> Plan | None:
        strat = self.settings.strategy
        return find_entry(
            self.space, tokens, budget, time_limit_s=strat.solver_time_limit_s,
            min_profit=max(strat.min_profit_usd, 1e-9), min_roi=min_roi, min_edge=min_edge,
        )

    def _ratio_constrained(
        self, tokens: list[TokenInput], budget: float, first: Settlement, now_ms: int, deadline_ms: int | None
    ) -> tuple[Plan, Settlement] | None:
        """The most profitable plan passing every gate when the ratio gates are solver
        constraints: roi >= k with k = max(min_roi, min_annualized_return * days / 365) where the
        lock-up gates apply, and edge >= min_edge. None if there is none."""
        strat = self.settings.strategy
        lockup_roi = None
        if deadline_ms is not None:
            days = (deadline_ms - now_ms) / _MS_PER_DAY
            lockup_roi = max(strat.min_roi, strat.min_annualized_return * max(days, 1.0) / 365.0)
        if self._lockup_applies(first) and lockup_roi is not None:
            targets = [lockup_roi]
        else:  # the smaller plan may settle differently: then the lock-up target applies
            targets = [strat.min_roi] + ([lockup_roi] if lockup_roi is not None and lockup_roi > strat.min_roi else [])
        for k in targets:
            plan = self._find(tokens, budget, min_roi=k, min_edge=strat.min_edge)
            if plan is None or not plan.buys:
                continue
            settlement = classify_settlement(self.rel, self.markets, plan)
            if (
                self._hard_gate(plan, settlement, now_ms, deadline_ms) is None
                and self._ratio_gate(plan, settlement, now_ms, deadline_ms) is None
            ):
                return plan, settlement
        return None

    def _mark_inconsistent(self, store: OrderBookStore, market: Market, why: str) -> None:
        """Both books of ``market`` contradict each other: unusable until re-snapshotted."""
        for token_id in (market.yes_token_id, market.no_token_id):
            store.mark_dirty(token_id, f"inconsistent with its mirror book: {why}")

    def _fresh_books(
        self, store: OrderBookStore, max_age_ms: float, book_view: BookView | None
    ) -> dict[str, BookSnapshot]:
        books: dict[str, BookSnapshot] = {}
        for token_id in sorted(self.token_ids):
            book = store.get_fresh(token_id, max_age_ms)
            if book is None:
                continue  # missing, dirty or stale: this token is simply unavailable
            if book_view is not None:
                book = book_view(token_id, book)
                if book is None:
                    continue
            books[token_id] = book
        return books

    # ------------------------------------------------------------------ gates
    def _gate(self, plan: Plan, settlement: Settlement, now_ms: int, deadline_ms: int | None) -> str:
        """"ok", or the first gate ``plan`` fails."""
        return (
            self._hard_gate(plan, settlement, now_ms, deadline_ms)
            or self._ratio_gate(plan, settlement, now_ms, deadline_ms)
            or "ok"
        )

    def _lockup_applies(self, settlement: Settlement) -> bool:
        """Whether the basket's capital stays locked until resolution. MERGE / CONVERT pay out
        at once only when the on-chain settlement is actually carried out - which only the paper
        simulation does (``execution.onchain_settlement``)."""
        instant = settlement is not Settlement.RESOLUTION and self.settings.execution.onchain_settlement
        return not instant

    def _hard_gate(self, plan: Plan, settlement: Settlement, now_ms: int, deadline_ms: int | None) -> str | None:
        """The first non-ratio gate ``plan`` fails, or None."""
        strat = self.settings.strategy
        ending = self._ending_soon(now_ms, strat.exclude_ending_within_minutes)
        if ending:
            return f"market ending within {strat.exclude_ending_within_minutes:g} min: {ending}"
        cost = plan.cost
        profit = plan.worst_case_payout - cost
        if cost <= 0 or profit < strat.min_profit_usd or profit <= 0:
            return f"profit {profit:.4f} < min_profit {strat.min_profit_usd:g}"
        # Each leg is ONE limit order at the deepest level it walks and may fill every share
        # there (a competitor takes the cheap levels first), or spend its whole makerAmount on
        # more shares and their fees (price improvement): the profit must survive the worst.
        profit_at_limits = plan.worst_case_payout - plan.cost_at_limits
        if not profit_at_limits >= strat.min_profit_usd:  # (also rejects NaN)
            return f"profit at limit prices {profit_at_limits:.4f} < min_profit {strat.min_profit_usd:g}"
        if plan.worst_case_payout <= 0:
            return "non-positive guaranteed payout"
        if self._lockup_applies(settlement):
            if deadline_ms is None:
                return "unknown resolution date"
            # VERIFY-LIVE: end_date is the scheduled end; UMA resolution (and disputes) can take
            # longer, so real lock-up may exceed days_to_resolution.
            days = (deadline_ms - now_ms) / _MS_PER_DAY
            if days > strat.max_days_to_resolution:
                return f"days_to_resolution {days:.1f} > max {strat.max_days_to_resolution:g}"
        return None

    def _ratio_gate(self, plan: Plan, settlement: Settlement, now_ms: int, deadline_ms: int | None) -> str | None:
        """The first ratio gate (roi, edge, annualised return) ``plan`` fails, or None.
        Assumes :meth:`_hard_gate` passed (positive cost and payout)."""
        strat = self.settings.strategy
        profit = plan.worst_case_payout - plan.cost
        roi = profit / plan.cost
        if roi < strat.min_roi:
            return f"roi {roi:.5f} < min_roi {strat.min_roi:g}"
        edge = profit / plan.worst_case_payout
        if edge < strat.min_edge:
            return f"edge {edge:.5f} < min_edge {strat.min_edge:g}"
        if self._lockup_applies(settlement) and deadline_ms is not None:
            days = (deadline_ms - now_ms) / _MS_PER_DAY
            annualized = roi * 365.0 / max(days, 1.0)
            if annualized < strat.min_annualized_return:
                return f"annualized return {annualized:.4f} < min {strat.min_annualized_return:g}"
        return None

    def _ending_soon(self, now_ms: int, minutes: float) -> str | None:
        """Alias of an open market whose end_date is within ``minutes`` (or past); unknown or
        unparseable end dates do not block."""
        if minutes <= 0:
            return None
        horizon = now_ms + minutes * 60_000.0
        for rm in self.rel.markets:
            m = self.markets[rm.condition_id]
            if m.closed:
                continue
            end = parse_end_ms(m.end_date)
            if end is not None and end <= horizon:
                return rm.alias
        return None

    def _resolution_deadline(self) -> tuple[int | None, str | None]:
        """Latest end date among the relationship's open markets; (None, None) if any is unknown."""
        best: tuple[int, str] | None = None
        for rm in self.rel.markets:
            m = self.markets[rm.condition_id]
            if m.closed:
                continue
            end = parse_end_ms(m.end_date)
            if end is None:
                return None, None
            if best is None or end > best[0]:
                best = (end, str(m.end_date))
        return (best[0], best[1]) if best else (None, None)

    # ------------------------------------------------------------------ result
    def _build_opportunity(
        self,
        plan: Plan,
        settlement: Settlement,
        deadline_iso: str | None,
        store: OrderBookStore,
        tokens: list[TokenInput],
        now_mono: float,
        now_ms: int,
    ) -> Opportunity:
        legs = [
            LegPlan(
                token_id=leg.token.token_id,
                condition_id=leg.token.condition_id,
                outcome=leg.token.outcome,
                shares=leg.shares,
                limit_price=leg.limit_price,
                expected_cost=leg.value,
                levels=list(leg.levels),
                side=Side.BUY,
            )
            for leg in plan.buys
        ]
        ages = [store.silence_ms(leg.token_id) for leg in legs]
        max_age = max((a for a in ages if a is not None), default=0.0)
        profit = plan.worst_case_payout - plan.cost
        stress = void_stress(self.space, tokens, plan.final_holdings)
        cost_at_limits = plan.cost_at_limits
        notes = [
            f"void_stress={stress:.6f}",
            f"worlds={self.space.n_states}",
            f"solver={plan.solver_status}",
            f"cost_at_limits={cost_at_limits:.6f}",
            f"profit_at_limits={plan.worst_case_payout - cost_at_limits:.6f}",
        ]
        return Opportunity(
            relationship_id=self.rel.id,
            legs=legs,
            total_cost=plan.cost,
            guaranteed_payout=plan.worst_case_payout,
            guaranteed_profit=profit,
            roi=profit / plan.cost,
            max_payout=plan.best_case_payout,
            settlement=settlement,
            resolution_deadline=deadline_iso,
            detected_mono=now_mono,
            detected_ms=now_ms,
            max_book_age_ms=max_age,
            notes=notes,
            cost_at_limits=cost_at_limits,
        )
