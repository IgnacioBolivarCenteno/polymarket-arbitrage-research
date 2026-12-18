"""Traits of an opportunity window at its opening: in which markets it appeared.

Event liquidity / volume / tags come from the catalog database (``apab.db``), read once per
event and universe load (:meth:`TraitsBuilder.reset` on every load). Everything else comes from
the evaluator's markets, the plan and the books of that moment.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from typing import Any

from apab.arb.detector import RelationshipEvaluator
from apab.arb.solver import Plan
from apab.models import BookSnapshot, Level

log = logging.getLogger(__name__)

_MS_PER_DAY = 86_400_000.0


def _num(x: Any) -> float | None:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def _best(levels: tuple[Level, ...], *, lowest: bool) -> Level | None:
    best: Level | None = None
    for lv in levels:
        if not (0.0 < lv.price < 1.0 and lv.size > 0):
            continue
        if best is None or (lv.price < best.price if lowest else lv.price > best.price):
            best = lv
    return best


_MEMBER_FIELDS = ("alias", "fees_enabled", "fee_rate", "fee_exponent", "tick_size", "min_order_size", "end_date",
                  "neg_risk_augmented", "tradeable", "created_at")
_LEG_FIELDS = ("alias", "outcome", "shares", "cost", "limit_price", "levels_used", "best_bid", "best_ask", "spread",
               "top_bid_size", "top_ask_size")


def _round(x: Any) -> float | None:
    v = _num(x)
    return round(v, 6) if v is not None else None


class TraitsBuilder:
    def __init__(self, db: Any | None):
        self.db = db  # apab.storage.db.Database (only get_event is used); None: no event data
        self._events: dict[str, dict[str, Any] | None] = {}

    def reset(self) -> None:
        """Forget the cached event data: the next windows read it again."""
        self._events.clear()

    def event(self, event_id: str) -> dict[str, Any] | None:
        """{id, liquidity, volume, tags} of a catalog event (cached), None if unknown."""
        if event_id in self._events:
            return self._events[event_id]
        info: dict[str, Any] | None = None
        if self.db is not None and event_id:
            try:
                ev = self.db.get_event(event_id)
            except Exception as exc:  # the catalog is busy or broken: no event traits
                log.debug("event %s unreadable for traits: %s", event_id, exc)
                ev = None
            if ev is not None:
                info = {"id": ev.event_id, "liquidity": _num(ev.liquidity), "volume": _num(ev.volume),
                        "tags": list(ev.tags)}
        self._events[event_id] = info
        return info

    def build(
        self,
        ev: RelationshipEvaluator,
        plan: Plan,
        fresh_book: Callable[[str], BookSnapshot | None],
        *,
        deadline_ms: int | None,
        now_ms: int,
        roi: float,
    ) -> dict[str, Any]:
        """The ``traits`` JSON of a window opening with ``plan``. ``members`` and ``legs`` are
        columnar (a dict of equal-length lists: ``pandas.DataFrame(traits["legs"])`` reads them)
        and carry no token / condition ids (the alias and outcome name them; the window's
        basket_sig lists the bought token ids), which keeps a window row small.

        * ``event_ids``, ``events`` [{id, liquidity, volume, tags}], ``event_liquidity`` /
          ``event_volume`` (the least liquid event's, for multi-event relationships), ``tags``
          (union of the events' tags; the markets' when no event is known);
        * ``members``: alias, fees_enabled, fee_rate, fee_exponent, tick_size, min_order_size,
          end_date, neg_risk_augmented, tradeable, created_at (the market's creation time, ISO-8601,
          None if the catalog does not know it; one entry per market of the relationship);
        * ``legs``: alias, outcome, shares, cost, limit_price, levels_used, best_bid, best_ask,
          spread, top_bid_size, top_ask_size (one entry per bought leg; book values of now);
        * ``days_to_resolution`` and ``annualized_return`` (roi * 365 / max(days, 1)), None
          when the deadline is unknown;
        * ``rel_created_at``: when the relationship was discovered (its catalog ``created_at``,
          ISO-8601; None if unknown).

        The catalog keeps no per-market 24 h volume or liquidity (only the event's), so neither
        is recorded per member.
        """
        members: dict[str, list[Any]] = {k: [] for k in _MEMBER_FIELDS}
        event_ids: list[str] = []
        market_tags: set[str] = set()
        for rm in ev.rel.markets:
            m = ev.markets.get(rm.condition_id)
            row: dict[str, Any] = {"alias": rm.alias}
            if m is not None:
                if m.event_id and m.event_id not in event_ids:
                    event_ids.append(m.event_id)
                market_tags.update(m.tags)
                row.update(fees_enabled=bool(m.fees_enabled), fee_rate=_num(m.fee_rate),
                           fee_exponent=_num(m.fee_exponent), tick_size=_num(m.tick_size),
                           min_order_size=_num(m.min_order_size), end_date=m.end_date,
                           neg_risk_augmented=bool(m.neg_risk_augmented), tradeable=bool(m.tradeable),
                           created_at=m.created_at or None)
            for key, column in members.items():
                column.append(row.get(key))
        events = [e for e in (self.event(eid) for eid in event_ids) if e is not None]
        liquidity = [e["liquidity"] for e in events if e["liquidity"] is not None]
        volume = [e["volume"] for e in events if e["volume"] is not None]
        tags = sorted({t for e in events for t in e["tags"]}) if events else sorted(market_tags)
        legs: dict[str, list[Any]] = {k: [] for k in _LEG_FIELDS}
        for leg in plan.buys:
            tok = leg.token
            book = fresh_book(tok.token_id)
            bid = _best(book.bids, lowest=False) if book is not None else None
            ask = _best(book.asks, lowest=True) if book is not None else None
            row = {
                "alias": tok.alias, "outcome": str(tok.outcome), "shares": _round(leg.shares),
                "cost": _round(leg.value), "limit_price": _num(leg.limit_price), "levels_used": len(leg.levels),
                "best_bid": bid.price if bid else None, "best_ask": ask.price if ask else None,
                "spread": _round(ask.price - bid.price) if bid and ask else None,
                "top_bid_size": bid.size if bid else None, "top_ask_size": ask.size if ask else None,
            }
            for key, column in legs.items():
                column.append(row[key])
        days = (deadline_ms - now_ms) / _MS_PER_DAY if deadline_ms is not None else None
        annualized = roi * 365.0 / max(days, 1.0) if days is not None else None
        return {
            "event_ids": event_ids,
            "events": events,
            "event_liquidity": min(liquidity) if liquidity else None,
            "event_volume": min(volume) if volume else None,
            "tags": tags,
            "members": members,
            "legs": legs,
            "days_to_resolution": days,
            "annualized_return": annualized,
            "rel_created_at": ev.rel.created_at or None,
        }
