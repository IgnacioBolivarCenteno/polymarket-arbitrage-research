"""Virtual positions: the basket of a new observation window "bought" with no money, then valued
by selling it back at the bids until its markets resolve - how fast capital could be recycled.

Rows: ``obs_vpositions`` (one per position) and ``obs_vp_marks`` (its exit value over time).

* Opening (:meth:`VirtualPositions.on_window_open`): the Observer passes the relaxed plan at
  ``observe.vp_budget_usd`` (else the smallest ladder budget with one). Holdings are its bought
  shares, ``entry_cost`` its cost, ``guaranteed_payout`` its worst-case payout. At most one OPEN
  position per (relationship, basket_sig): a window with the same basket links to it. Past
  ``observe.vp_max_open`` open positions no new one opens (counted ``vps_capped``, logged once).
* Exit value: the proceeds of selling ALL holdings now - each held token's fresh bid ladder walked
  for its shares, net of the taker fee per share at each level (the fee formula and level rules
  of :func:`apab.arb.ladders.bid_ladder`), summed. A market whose final prices are known counts at
  that price (it redeems). Too-thin bids value the sellable part (``sellable_fraction`` < 1, by
  shares). A held token whose book is unusable when walked (feed down, dirty, no snapshot) makes
  the value unknown: nothing is recorded until that book is back. Revalued when one of its books
  changed, at most once a second per position: by the evaluation of its relationship that the
  change triggers (:meth:`VirtualPositions.on_evaluated`, on the books that evaluation has just
  read), else by the tick after next; only the legs whose book changed are walked again. Also
  valued once when it opens.
* Milestones ``ms_to_breakeven`` / ``ms_to_25`` ... ``ms_to_90`` / ``ms_to_full``: ms from opening
  to the first exit value >= entry_cost + x * (guaranteed_payout - entry_cost) (break-even: x = 0;
  full: >= guaranteed_payout). ``max_exit_value`` / ``max_exit_ms`` keep the best one.
* Marks: a row when the exit value moved by >= max(0.001, 0.1 %) since the last mark, at most one
  per second while the position is under 5 minutes old, one a minute until 24 h, one per 15
  minutes after (a newer value waits, the latest one is written when allowed); one at close; the
  waiting ones are written at shutdown.
* Closing: "resolved" once every held market has final prices (``final_payout`` = sum of shares *
  price, ``resolved_ms`` = when that was learned). Past ``observe.vp_max_days`` a position is no
  longer marked (a last mark is written, ``awaiting_ms`` set) but stays open, awaiting its
  resolution and its payout; ``observe.vp_max_open`` counts only the positions still marked, and a
  new window with the same basket opens a new position. "unloaded" (closed_ms = when it left) once its relationship has been out of the universe for
  :data:`DETACH_GRACE_MS` - unless one of its markets is past its end date, reported resolved or
  has final prices: it then waits for the resolution. Out of the universe it is not valued.
* Persistence: positions stay open across runs. A new run loads the open ones (holdings, entry,
  milestones, the per-token market and fee data of the ``legs`` column, the last mark) and keeps
  tracking them. Its first resolution check asks about all their markets (one may have resolved
  while nothing ran; the feed cannot report that), and so does one every :data:`SWEEP_EVERY_MS`.

Nothing here places, signs or sends an order: positions are rows in observe.db.
"""

from __future__ import annotations

import json
import logging
import math
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from apab.arb.detector import parse_end_ms
from apab.arb.fees import FeeSchedule
from apab.models import Level
from apab.observe.hooks import VPHook

if TYPE_CHECKING:
    from apab.arb.detector import RelationshipEvaluator
    from apab.arb.solver import Plan
    from apab.config import Settings
    from apab.models import Settlement
    from apab.observe.store import ObservationStore
    from apab.polymarket.books import OrderBookStore

log = logging.getLogger(__name__)

TABLE = "obs_vpositions"
MARKS = "obs_vp_marks"
MIN_BID_PRICE = 0.001  # the floor of arb.ladders.bid_ladder: lower bids are not walked
# (column, share of the guaranteed gain): break-even is 0, full is the guaranteed payout itself
MILESTONES: tuple[tuple[str, float], ...] = (
    ("ms_to_breakeven", 0.0), ("ms_to_25", 0.25), ("ms_to_50", 0.5), ("ms_to_75", 0.75), ("ms_to_90", 0.9),
    ("ms_to_full", 1.0),
)
MARK_MIN_CHANGE_USD = 0.001  # a mark needs a move of max(this, MARK_MIN_CHANGE_FRAC * last mark)
MARK_MIN_CHANGE_FRAC = 0.001
# (position age below, minimum ms between two marks)
MARK_CADENCE: tuple[tuple[float, int], ...] = ((5 * 60_000, 1_000), (86_400_000, 60_000), (math.inf, 900_000))
REVALUE_MIN_MS = 900  # at most once a second per position (the tick is ~1 s; 100 ms of jitter allowed)
DETACH_GRACE_MS = 30 * 60_000  # out of the universe this long (and not resolving): closed "unloaded"
SWEEP_EVERY_MS = 6 * 3_600_000  # ask Gamma about every market of the open positions this often
HOUSEKEEPING_EVERY_MS = 10_000  # max_age / unloaded checks
_MS_PER_DAY = 86_400_000
_EPS = 1e-9
_LOGGED_ERRORS = 20


@dataclass(frozen=True, slots=True)
class Leg:
    """One held token: its market, side, shares, fee schedule and the market's end date."""

    token_id: str
    condition_id: str
    outcome: str  # "YES" | "NO"
    shares: float
    fees: FeeSchedule
    end_ms: int | None

    def meta(self) -> dict[str, Any]:
        """The ``legs`` column entry (everything but the shares, which are in ``holdings``)."""
        return {"cid": self.condition_id, "outcome": self.outcome, "fee_rate": self.fees.rate,
                "fee_exponent": self.fees.exponent, "taker_only": self.fees.taker_only, "end_ms": self.end_ms}

    @classmethod
    def from_meta(cls, token_id: str, shares: float, meta: Mapping[str, Any]) -> Leg:
        outcome = str(meta["outcome"])
        if outcome not in ("YES", "NO") or not (math.isfinite(shares) and shares > 0):
            raise ValueError(f"bad leg {token_id}: {outcome!r} x {shares!r}")
        end = meta.get("end_ms")
        fees = FeeSchedule(float(meta["fee_rate"]), float(meta["fee_exponent"]), bool(meta.get("taker_only", True)))
        return cls(str(token_id), str(meta["cid"]), outcome, float(shares), fees, None if end is None else int(end))


def _tradeable(price: float, size: float) -> bool:
    """A level an order can trade against (as ``arb.ladders._valid_levels``)."""
    return math.isfinite(price) and math.isfinite(size) and size > 0 and 0 < price < 1


def best_first(bids: Sequence[Level]) -> Sequence[Level]:
    """``bids`` itself when its levels are best (highest price) first - as an OrderBookStore
    snapshot lists them: one comparison per level, no copy - else its tradeable levels sorted
    best first."""
    prev = math.inf
    for lv in bids:
        price = lv.price
        if price > prev:
            return sorted((lv for lv in bids if _tradeable(float(lv.price), float(lv.size))), key=lambda lv: -lv.price)
        if price == price:  # NaN levels are skipped by the walk
            prev = price
    return bids


def walk_bids(bids: Sequence[Level], fees: FeeSchedule, shares: float) -> tuple[float, float]:
    """``(net proceeds, shares left unsold)`` of selling ``shares`` into ``bids`` now, best price
    first: each level pays its price minus the taker fee per share at that price
    (:meth:`FeeSchedule.taker_fee_per_share`). Levels are taken as
    :func:`apab.arb.ladders.bid_ladder` takes them: untradeable ones are ignored, the walk stops
    below :data:`MIN_BID_PRICE` and a level whose net is not positive is skipped. Only the levels
    needed are visited."""
    left = float(shares)
    if not left > 0:
        return 0.0, 0.0
    proceeds = 0.0
    for lv in best_first(bids):
        price, size = float(lv.price), float(lv.size)
        if not _tradeable(price, size):
            continue
        if price < MIN_BID_PRICE - 1e-12:
            break
        net = price - fees.taker_fee_per_share(price)
        if net <= 0:
            continue
        take = size if size < left else left
        proceeds += take * net
        left -= take
        if left <= 1e-9:
            return proceeds, 0.0
    return proceeds, left


def sell_proceeds(bids: Iterable[Level], fees: FeeSchedule, shares: float) -> tuple[float, float]:
    """``(net proceeds, shares sold)`` of selling ``shares`` of one token into its ``bids`` now."""
    proceeds, left = walk_bids(list(bids), fees, shares)
    return proceeds, float(shares) - left


@dataclass(slots=True)
class _VP:
    id: int
    rid: str
    sig: str
    opened_ms: int
    legs: tuple[Leg, ...]
    entry_cost: float
    payout: float  # guaranteed
    max_exit: float | None = None
    max_exit_ms: int | None = None
    reached: dict[str, int] = field(default_factory=dict)  # milestone column -> ms since opening
    value: float | None = None  # the latest exit value computed ...
    fraction: float | None = None  # ... its sellable fraction
    valued_ms: int | None = None  # ... and when
    mark_value: float | None = None  # the last mark written
    mark_wall_ms: int | None = None  # when it was written
    pending: tuple[int, float, float] | None = None  # (ts, exit value, fraction) waiting to be marked
    detached_ms: int | None = None  # out of the universe since
    leg_walks: list[tuple[float, float] | None] = field(default_factory=list)  # per leg: (proceeds, left)
    stale: set[str] = field(default_factory=set)  # held tokens whose book changed since their walk
    waited: bool = False  # dirty at the last tick already (the tick values it if still dirty at the next)
    awaiting_ms: int | None = None  # past vp_max_days: no longer marked, held until it resolves


class VirtualPositions(VPHook):
    """The default :class:`~apab.observe.hooks.VPHook` of the Observer (see the module docstring).
    Every method is called inside the Observer's ``try``; the hot one (:meth:`on_book_change`) is
    O(1)."""

    def __init__(self, settings: Settings, store: ObservationStore, *, session_id: int):
        obs = settings.observe
        self.store = store
        self.session_id = int(session_id)
        self.max_open = int(obs.vp_max_open)
        self.max_age_ms = float(obs.vp_max_days) * _MS_PER_DAY
        self.book_age_ms = float(settings.strategy.max_book_age_ms)
        self._open: dict[int, _VP] = {}
        self._by_key: dict[tuple[str, str], int] = {}  # (relationship, basket_sig) -> open position
        self._dup_keys: set[tuple[str, str]] = set()
        self._token_vps: dict[str, set[int]] = {}
        self._rid_vps: dict[str, set[int]] = {}
        self._cid_vps: dict[str, set[int]] = {}
        self._cid_end: dict[str, int | None] = {}
        self._dirty: set[int] = set()
        self._pending: set[int] = set()  # positions with a mark waiting for its cadence
        self._awaiting: set[int] = set()  # open positions past vp_max_days (not marked, not capped)
        self._final: dict[str, tuple[float, float]] = {}  # condition id -> final (yes, no) prices
        self._reported: set[str] = set()  # reported resolved, final prices not known yet
        self._next_sweep_ms: int | None = None
        self._next_housekeeping_ms = 0
        self._cap_logged = False
        self._n: dict[str, float] = dict.fromkeys((
            "vps_opened", "vps_linked", "vps_capped", "vps_restored", "vps_unrestorable", "vps_closed",
            "vp_valuations", "vp_unpriced", "vp_marks", "vp_errors", "vps_to_awaiting",
        ), 0)
        self._load()

    # ------------------------------------------------------------------ hook interface
    def on_universe(self, relationship_ids: frozenset[str], now_ms: int) -> None:
        now_ms = int(now_ms)
        for vp in self._open.values():
            if vp.awaiting_ms is not None:
                continue  # not marked: in the universe or not, it waits for its resolution
            if vp.rid in relationship_ids:
                if vp.detached_ms is not None:
                    vp.detached_ms = None
                    vp.leg_walks = [None] * len(vp.legs)  # its books moved meanwhile
                    self._dirty.add(vp.id)
            elif vp.detached_ms is None:
                vp.detached_ms = now_ms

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
        if plan is None:
            return None
        now_ms = int(now_ms)
        holdings: dict[str, float] = {}
        sides: dict[str, tuple[str, str]] = {}
        for leg in plan.buys:
            shares = float(leg.shares)
            if not (math.isfinite(shares) and shares > 0):
                continue
            t = leg.token
            holdings[t.token_id] = holdings.get(t.token_id, 0.0) + shares
            sides[t.token_id] = (t.condition_id, str(t.outcome))
        if not holdings:
            return None
        sig = ",".join(sorted(holdings))
        linked = self._by_key.get((relationship_id, sig))
        if linked is not None:
            self._n["vps_linked"] += 1
            return linked
        if len(self._open) - len(self._awaiting) >= self.max_open:
            self._n["vps_capped"] += 1
            if not self._cap_logged:
                self._cap_logged = True
                log.warning("virtual positions: %d open (observe.vp_max_open); no new ones until some close "
                            "(counted as vps_capped)", len(self._open))
            return None
        try:
            legs = []
            for token_id in sorted(holdings):
                cid, outcome = sides[token_id]
                market = evaluator.markets[cid]
                legs.append(Leg(token_id, cid, outcome, holdings[token_id], FeeSchedule.for_market(market),
                                parse_end_ms(market.end_date)))
            entry, at_limits, payout = float(plan.cost), float(plan.cost_at_limits), float(plan.worst_case_payout)
            if not all(math.isfinite(x) for x in (entry, at_limits, payout)):
                raise ValueError(f"non-finite plan values {entry!r} / {at_limits!r} / {payout!r}")
            deadline = evaluator.deadline_ms()
        except (KeyError, ValueError, TypeError, AttributeError):
            self._error(f"opening a virtual position for {relationship_id}")
            return None
        vid = self.store.insert(TABLE, {
            "session_id": self.session_id, "relationship_id": relationship_id, "basket_sig": sig,
            "opened_ms": now_ms, "window_id": int(window_id), "holdings": holdings, "entry_cost": entry,
            "entry_cost_at_limits": at_limits, "guaranteed_payout": payout, "deadline_ms": deadline,
            "legs": {leg.token_id: leg.meta() for leg in legs},
        })
        if vid is None:  # pragma: no cover - id tables are never dropped
            return None
        vp = _VP(id=vid, rid=relationship_id, sig=sig, opened_ms=now_ms, legs=tuple(legs), entry_cost=entry,
                 payout=payout)
        self._register(vp)
        self._n["vps_opened"] += 1
        try:
            self._value(vp, books, now_ms, {})  # the instant sell-back value (first mark)
        except (ValueError, TypeError, ArithmeticError):
            self._error(f"valuing virtual position {vid}")
        return vid

    def on_book_change(self, token_id: str) -> None:
        vids = self._token_vps.get(token_id)
        if vids:
            for vid in vids:
                self._open[vid].stale.add(token_id)
            self._dirty.update(vids)

    def holds(self, relationship_id: str) -> bool:
        """An open position of the relationship (valued on its books' bids at its evaluations)."""
        return bool(self._rid_vps.get(relationship_id))

    def on_evaluated(self, relationship_id: str, books: Any, now_ms: int) -> None:
        """After each evaluation of a relationship: value its positions whose books changed (and
        that were not valued in the last second) on the evaluation's books (``books``: its
        FreshBooks view, whose snapshots the evaluation has just built - no second copy)."""
        vids = self._rid_vps.get(relationship_id)
        if not vids or self._dirty.isdisjoint(vids):
            return
        now_ms = int(now_ms)
        cache: dict[str, Any] = {}
        for vid in vids & self._dirty:
            vp = self._open[vid]
            if vp.detached_ms is not None or (vp.valued_ms is not None and now_ms - vp.valued_ms < REVALUE_MIN_MS):
                continue
            self._dirty.discard(vid)
            try:
                self._value(vp, books, now_ms, cache)
            except (ValueError, TypeError, ArithmeticError):
                self._error(f"valuing virtual position {vid}")

    def tick(self, books: OrderBookStore, now_ms: int) -> None:
        """Value the positions still dirty since the previous tick (normally the evaluation of
        their relationship values them, on books it has read anyway: see :meth:`on_evaluated`),
        write the marks whose cadence allows, and every 10 s close positions past max_age or
        unloaded."""
        now_ms = int(now_ms)
        if self._dirty:
            cache: dict[str, Any] = {}
            for vid in list(self._dirty):
                vp = self._open.get(vid)
                if vp is None or vp.detached_ms is not None:
                    self._dirty.discard(vid)
                    continue
                if vp.valued_ms is not None and now_ms - vp.valued_ms < REVALUE_MIN_MS:
                    continue  # valued less than a second ago: later
                if not vp.waited:  # an evaluation may value it first, on books it reads anyway
                    vp.waited = True
                    continue
                self._dirty.discard(vid)
                try:
                    self._value(vp, books, now_ms, cache)
                except (ValueError, TypeError, ArithmeticError):
                    self._error(f"valuing virtual position {vid}")
        for vid in list(self._pending):
            vp = self._open.get(vid)
            if vp is None:
                self._pending.discard(vid)
            else:
                self._write_mark(vp, now_ms)
        if now_ms >= self._next_housekeeping_ms:
            self._next_housekeeping_ms = now_ms + HOUSEKEEPING_EVERY_MS
            self._housekeeping(now_ms)

    def resolution_candidates(self, now_ms: int) -> set[str]:
        """Markets of open positions past their end date or reported resolved (final prices not
        known yet), every market of positions out of the universe, and every market of the open
        positions at the first call after restoring some and every :data:`SWEEP_EVERY_MS`."""
        now_ms = int(now_ms)
        if self._next_sweep_ms is None:
            self._next_sweep_ms = now_ms + SWEEP_EVERY_MS
        sweep = now_ms >= self._next_sweep_ms
        if sweep:
            self._next_sweep_ms = now_ms + SWEEP_EVERY_MS
        detached = {leg.condition_id for vp in self._open.values() if vp.detached_ms is not None for leg in vp.legs}
        out: set[str] = set()
        for cid in self._cid_vps:
            if cid in self._final:
                continue
            end = self._cid_end.get(cid)
            if sweep or cid in self._reported or cid in detached or (end is not None and end <= now_ms):
                out.add(cid)
        return out

    def on_market_resolved(self, condition_id: str, prices: tuple[float, float] | None, now_ms: int) -> None:
        vids = self._cid_vps.get(condition_id)
        if not vids:
            return
        now_ms = int(now_ms)
        if prices is None:
            if condition_id not in self._final:
                self._reported.add(condition_id)
            return
        yes, no = float(prices[0]), float(prices[1])
        if not all(math.isfinite(p) and 0.0 <= p <= 1.0 for p in (yes, no)):
            self._error(f"final prices {prices!r} of {condition_id}", trace=False)
            return
        self._final[condition_id] = (yes, no)
        self._reported.discard(condition_id)
        for vid in list(vids):
            vp = self._open.get(vid)
            if vp is None:
                continue
            if all(leg.condition_id in self._final for leg in vp.legs):
                payout = sum(leg.shares * redeem_price(self._final[leg.condition_id], leg) for leg in vp.legs)
                self._close(vp, "resolved", now_ms, final_payout=payout)
            elif vp.awaiting_ms is None:
                self._dirty.add(vid)  # revalued with that leg at its final price

    def close(self, now_ms: int) -> None:
        """Shutdown: write the marks still waiting for their cadence; the positions stay open."""
        now_ms = int(now_ms)
        for vid in list(self._pending):
            vp = self._open.get(vid)
            if vp is not None:
                self._write_mark(vp, now_ms, force=True)
        self._pending.clear()

    def counters(self) -> dict[str, float]:
        out = dict(self._n)
        out["vps_open"] = len(self._open)
        out["vps_detached"] = sum(1 for vp in self._open.values() if vp.detached_ms is not None)
        out["vps_awaiting"] = len(self._awaiting)
        return out

    # ------------------------------------------------------------------ valuation
    def _value(self, vp: _VP, books: Any, now_ms: int, cache: dict[str, Any]) -> None:
        """Revalue ``vp``: legs whose book changed since their last walk (or never walked, or
        unknown then) are walked again on ``books`` (an OrderBookStore or an evaluation's
        FreshBooks view; ``cache`` keeps the books read this round), the others keep their walk;
        a market with final prices counts at them."""
        vp.valued_ms = now_ms
        vp.waited = False
        total = unsold = proceeds = 0.0
        unknown = False
        walks = vp.leg_walks
        for i, leg in enumerate(vp.legs):
            total += leg.shares
            final = self._final.get(leg.condition_id)
            if final is not None:
                proceeds += leg.shares * redeem_price(final, leg)
                continue
            walk = walks[i]
            if walk is None or leg.token_id in vp.stale:
                token = leg.token_id
                if token in cache:
                    book = cache[token]
                else:
                    book = cache[token] = books.get_fresh(token, self.book_age_ms)
                walk = walks[i] = None if book is None else walk_bids(book.bids, leg.fees, leg.shares)
            if walk is None:
                unknown = True  # the other legs are still walked, so their walks stay current
                continue
            proceeds += walk[0]
            unsold += walk[1]
        vp.stale.clear()
        if unknown:
            self._n["vp_unpriced"] += 1
            return  # unknown until that book is back (its next change marks the position dirty)
        self._n["vp_valuations"] += 1
        fraction = 1.0 - unsold / total if total > 0 else 0.0
        self._record(vp, now_ms, proceeds, fraction)

    def _record(self, vp: _VP, now_ms: int, value: float, fraction: float) -> None:
        vp.value, vp.fraction = value, fraction
        fields: dict[str, Any] = {}
        if vp.max_exit is None or value > vp.max_exit + _EPS:
            vp.max_exit, vp.max_exit_ms = value, now_ms
            fields.update(max_exit_value=value, max_exit_ms=now_ms)
        gain = vp.payout - vp.entry_cost
        for column, share in MILESTONES:
            if column in vp.reached:
                continue
            target = vp.payout if share >= 1.0 else vp.entry_cost + share * gain
            if value >= target - _EPS:
                vp.reached[column] = fields[column] = max(0, now_ms - vp.opened_ms)
        if fields:
            self.store.update(TABLE, vp.id, fields)
        last = vp.mark_value
        if last is None or abs(value - last) >= max(MARK_MIN_CHANGE_USD, MARK_MIN_CHANGE_FRAC * abs(last)) - 1e-12:
            vp.pending = (now_ms, value, fraction)
            self._pending.add(vp.id)
        elif vp.pending is not None:  # back near the last mark: nothing new to write
            vp.pending = None
            self._pending.discard(vp.id)
        self._write_mark(vp, now_ms)

    def _write_mark(self, vp: _VP, now_ms: int, *, force: bool = False) -> None:
        p = vp.pending
        if p is None:
            self._pending.discard(vp.id)
            return
        if not force and vp.mark_wall_ms is not None and now_ms - vp.mark_wall_ms < mark_interval_ms(
                now_ms - vp.opened_ms):
            return
        ts, value, fraction = p
        self._insert_mark(vp.id, ts, value, fraction)
        vp.mark_value, vp.mark_wall_ms, vp.pending = value, now_ms, None
        self._pending.discard(vp.id)

    def _insert_mark(self, vid: int, ts: int, value: float, fraction: float | None) -> None:
        self.store.insert(MARKS, {"vp_id": vid, "ts_ms": int(ts), "exit_value": value, "sellable_fraction": fraction})
        self._n["vp_marks"] += 1

    # ------------------------------------------------------------------ lifecycle
    def _resolving(self, vp: _VP, now_ms: int) -> bool:
        for leg in vp.legs:
            cid = leg.condition_id
            if cid in self._final or cid in self._reported or (leg.end_ms is not None and leg.end_ms <= now_ms):
                return True
        return False

    def _housekeeping(self, now_ms: int) -> None:
        for vp in list(self._open.values()):
            if vp.awaiting_ms is not None:
                continue
            if now_ms - vp.opened_ms > self.max_age_ms:
                self._to_awaiting(vp, now_ms)
            elif (vp.detached_ms is not None and now_ms - vp.detached_ms >= DETACH_GRACE_MS
                  and not self._resolving(vp, now_ms)):
                self._close(vp, "unloaded", vp.detached_ms)

    def _to_awaiting(self, vp: _VP, now_ms: int, *, write: bool = True) -> None:
        """Past vp_max_days: no more marks (the last value is marked now), still open until its
        markets resolve; it no longer counts against vp_max_open nor holds its basket's slot."""
        if write:
            if vp.value is not None:
                self._insert_mark(vp.id, now_ms, vp.value, vp.fraction)
            self.store.update(TABLE, vp.id, {"awaiting_ms": now_ms})
            self._n["vps_to_awaiting"] += 1
        vp.awaiting_ms = now_ms
        vp.detached_ms = None
        self._awaiting.add(vp.id)
        key = (vp.rid, vp.sig)
        if self._by_key.get(key) == vp.id:
            del self._by_key[key]
            twin = next((o.id for o in self._open.values()
                         if (o.rid, o.sig) == key and o.id != vp.id and o.awaiting_ms is None), None)
            if twin is not None:
                self._by_key[key] = twin
        self._dirty.discard(vp.id)
        self._pending.discard(vp.id)
        vp.pending = None
        same_rel = self._rid_vps.get(vp.rid)
        if same_rel is not None:
            same_rel.discard(vp.id)
            if not same_rel:
                del self._rid_vps[vp.rid]
        for leg in vp.legs:
            held = self._token_vps.get(leg.token_id)
            if held is not None:
                held.discard(vp.id)
                if not held:
                    del self._token_vps[leg.token_id]

    def _close(self, vp: _VP, reason: str, closed_ms: int, *, final_payout: float | None = None) -> None:
        self._unregister(vp)
        self._awaiting.discard(vp.id)
        fields: dict[str, Any] = {"closed_ms": closed_ms, "close_reason": reason}
        if final_payout is not None:
            fields.update(final_payout=final_payout, resolved_ms=closed_ms)
            self._insert_mark(vp.id, closed_ms, final_payout, 1.0)
        elif vp.value is not None:
            self._insert_mark(vp.id, closed_ms, vp.value, vp.fraction)
        self.store.update(TABLE, vp.id, fields)
        self._n["vps_closed"] += 1
        key = f"vps_closed_{reason}"
        self._n[key] = self._n.get(key, 0) + 1

    def _register(self, vp: _VP) -> None:
        if len(vp.leg_walks) != len(vp.legs):
            vp.leg_walks = [None] * len(vp.legs)
        self._open[vp.id] = vp
        key = (vp.rid, vp.sig)
        if self._by_key.setdefault(key, vp.id) != vp.id:
            self._dup_keys.add(key)  # two open rows with one basket (only from an older run)
        self._rid_vps.setdefault(vp.rid, set()).add(vp.id)
        for leg in vp.legs:
            self._token_vps.setdefault(leg.token_id, set()).add(vp.id)
            self._cid_vps.setdefault(leg.condition_id, set()).add(vp.id)
            self._cid_end[leg.condition_id] = leg.end_ms

    def _unregister(self, vp: _VP) -> None:
        self._open.pop(vp.id, None)
        key = (vp.rid, vp.sig)
        if self._by_key.get(key) == vp.id:
            del self._by_key[key]
            if key in self._dup_keys:  # the duplicate takes over
                twin = next((o.id for o in self._open.values() if (o.rid, o.sig) == key), None)
                if twin is None:
                    self._dup_keys.discard(key)
                else:
                    self._by_key[key] = twin
        self._dirty.discard(vp.id)
        self._pending.discard(vp.id)
        same_rel = self._rid_vps.get(vp.rid)
        if same_rel is not None:
            same_rel.discard(vp.id)
            if not same_rel:
                del self._rid_vps[vp.rid]
        for leg in vp.legs:
            for index, key in ((self._token_vps, leg.token_id), (self._cid_vps, leg.condition_id)):
                held = index.get(key)
                if held is not None:
                    held.discard(vp.id)
                    if not held:
                        del index[key]
            if leg.condition_id not in self._cid_vps:
                self._cid_end.pop(leg.condition_id, None)
                self._final.pop(leg.condition_id, None)
                self._reported.discard(leg.condition_id)

    def _load(self) -> None:
        """Restore the positions a previous run left open (with their last mark)."""
        try:
            self.store.flush()
            rows = self.store.query(f"SELECT * FROM {TABLE} WHERE closed_ms IS NULL ORDER BY id")
            marks = {  # each open position's last mark: one index seek each
                int(r["vp_id"]): r for r in self.store.query(
                    f"SELECT m.vp_id, m.ts_ms, m.exit_value, m.sellable_fraction FROM {TABLE} v "
                    f"JOIN {MARKS} m ON m.rowid = (SELECT rowid FROM {MARKS} WHERE vp_id = v.id "
                    f"ORDER BY ts_ms DESC LIMIT 1) WHERE v.closed_ms IS NULL")
            }
        except Exception:
            self._error("loading the open virtual positions")
            return
        owns = getattr(self.store, "owns", None)  # a worker process restores its own relationships' positions
        for row in rows:
            if callable(owns) and not owns(str(row["relationship_id"])):
                continue
            try:
                vp = self._restore(row)
            except (KeyError, ValueError, TypeError, AttributeError):
                self._n["vps_unrestorable"] += 1
                log.warning("virtual position %s cannot be restored (holdings / legs unreadable); closing it "
                            "\"unloaded\"", row["id"], exc_info=True)
                self.store.update(TABLE, int(row["id"]),
                                  {"closed_ms": int(time.time() * 1000), "close_reason": "unloaded"})
                continue
            mark = marks.get(vp.id)
            if mark is not None and mark["exit_value"] is not None:
                vp.value = vp.mark_value = float(mark["exit_value"])
                vp.fraction = None if mark["sellable_fraction"] is None else float(mark["sellable_fraction"])
                vp.valued_ms = vp.mark_wall_ms = int(mark["ts_ms"])
            self._register(vp)
            if row["awaiting_ms"] is not None:
                self._to_awaiting(vp, int(row["awaiting_ms"]), write=False)
            self._n["vps_restored"] += 1
        if self._open:
            self._next_sweep_ms = 0  # the first resolution check asks about all their markets
            log.info("virtual positions: %d restored from observe.db (still open)", len(self._open))

    @staticmethod
    def _restore(row: Any) -> _VP:
        holdings = json.loads(row["holdings"])
        meta = json.loads(row["legs"])
        if not isinstance(holdings, dict) or not holdings or not isinstance(meta, dict):
            raise ValueError("no holdings")
        legs = tuple(Leg.from_meta(t, float(holdings[t]), meta[t]) for t in sorted(holdings))
        reached = {column: int(row[column]) for column, _ in MILESTONES if row[column] is not None}
        entry, payout = float(row["entry_cost"]), float(row["guaranteed_payout"])
        if not (math.isfinite(entry) and math.isfinite(payout)):
            raise ValueError("non-finite entry / payout")
        sig = row["basket_sig"] or ",".join(sorted(holdings))
        return _VP(id=int(row["id"]), rid=str(row["relationship_id"]), sig=str(sig), opened_ms=int(row["opened_ms"]),
                   legs=legs, entry_cost=entry, payout=payout,
                   max_exit=None if row["max_exit_value"] is None else float(row["max_exit_value"]),
                   max_exit_ms=None if row["max_exit_ms"] is None else int(row["max_exit_ms"]), reached=reached)

    def _error(self, where: str, *, trace: bool = True) -> None:
        self._n["vp_errors"] += 1
        n = int(self._n["vp_errors"])
        if n <= _LOGGED_ERRORS or n % 1000 == 0:
            log.warning("virtual positions: %s failed (error %d; counted as vp_errors)", where, n, exc_info=trace)


def redeem_price(final: tuple[float, float], leg: Leg) -> float:
    """What one share of ``leg`` pays given its market's final (yes, no) prices."""
    return final[0] if leg.outcome == "YES" else final[1]


def mark_interval_ms(age_ms: float) -> int:
    """Minimum ms between two marks of a position ``age_ms`` old (:data:`MARK_CADENCE`)."""
    for below, every in MARK_CADENCE:
        if age_ms < below:
            return every
    return MARK_CADENCE[-1][1]
