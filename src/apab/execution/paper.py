"""Paper trading: orders are filled against the live local order book after a latency.

The simulated fill uses the book as it is *after* ``latency_ms`` - opportunities that vanish
within the latency show up as failed executions, an honest picture of competition.

Consumed liquidity: a real fill removes the resting orders it hits, but in paper mode the
exchange never hears about our "fill", so the feed keeps showing that liquidity. The gateway
therefore remembers, per (token, side, price), how many shares it took, and subtracts them (in
fills and in :meth:`PaperGateway.view`). Paper P&L must never be optimistic, so neither what
other traders do nor time ever shrinks a record - letting paper "buy" the same resting orders
again would book an arbitrage that was never there:

* the level grew: new orders joined behind the ones we took, which stay subtracted;
* the level shrank: others are assumed to have taken (or cancelled) OTHER orders, so the shares
  we took stay subtracted as well and the level shows ``max(0, size - taken)``;
* the level did not change, however long ago we traded there: that is no evidence that anything
  replaced the orders we took (a quiet market keeps showing them, because the exchange never
  saw our fill), so they stay subtracted;
* the level vanished (size 0, or no longer in the book): the record is dropped - nothing of it
  is left to take twice, and orders posted there later are new liquidity. The gateway listens
  to the store's changes, so a level that vanishes and comes back between two looks is new.

A record therefore lives exactly as long as its level, as the books the store has show it. A
book the store does not have - a token a reload unsubscribed, or one not subscribed yet after a
restart - is no evidence that a level vanished: its records wait for the token's next snapshot,
which usually still shows the orders paper took (the exchange never saw the fill).

Durability (``db``, the monitor's database): the records are kept in its kv store under
:data:`CONSUMED_KV_KEY` and loaded when the gateway is created, so a restarted monitor does not
buy again what an earlier run took. They are written after every fill and by
:meth:`PaperGateway.aclose` (when the monitor stops), never on a book update - a record dropped
meanwhile is saved with the next write; a failed write is retried every :data:`SAVE_RETRY_S`.
At load, the records of markets the database lists as closed (or does not list: markets are
never deleted) are dropped - those never trade again - so what is stored stays bounded by the
open markets paper traded. Saved records that cannot be read exactly fail safe: every level a
book shows when the gateway first sees it counts as already taken (until it vanishes; levels
posted later are new liquidity), and the unreadable value is never overwritten, so later runs do
the same until a human deletes it. Without ``db`` (tests, one-off scans) records live in memory.

Research R1-4: the YES and NO books are mirrored views of one set of orders, so taking a YES
ask at p also removes the NO bid at 1-p. The mirrored level is recorded too (``mirror=True``).

FOK BUYs are never booked better than the exchange may fill them. An exchange FOK BUY is an
order for ``shares`` at ``limit_price`` (makerAmount ``shares * limit_price``), and one that fills
below its limit may spend that whole amount and receive more than ``shares`` (taker price
improvement; VERIFY-LIVE: or fill exactly ``shares`` for less).
Extra shares sit on one leg and do not raise a basket's guaranteed payout, so paper books the
worst of both: exactly ``shares`` at ``limit_price``, the liquidity a price-improved fill would
take as consumed, and a fee no fill of the order could exceed (the highest fee per share between
the best level it took and its limit, on every share a price-improved fill takes). That is the
worst case the plan's limit safety is checked against (``ladders.worst_buy_cost``), so on a book
that shows no cheaper ask than the plan saw a limit-safe basket books at least
``min_profit_usd``; the executor's pre-send check counts every BUY at this worst case on the
current books (a fee-free one at ``shares * limit_price``), so a basket a cheaper ask made unsafe
is not sent. FAK SELLs are booked at the bids they walk (research: the taker receives the
price improvement; VERIFY-LIVE).

Taker delays: on a market whose taker orders are delayed (``Market.taker_delay_ms`` != 0, e.g.
sports; the ladders never admit one, so this is defence in depth) a marketable order comes back
"delayed", and an order that is not matched at once is cancelled - it never
fills there, so paper refuses those orders too (:attr:`PaperGateway.fills_delayed_orders`).

The executor passes ``reduce_only=True`` with recovery orders (:attr:`PaperGateway.supports_reduce_only`).
Paper fills them like any other order: the executor itself refuses entry and exit orders while
the kill switch exists.
"""

from __future__ import annotations

import asyncio
import dataclasses
import itertools
import json
import logging
import math
import sqlite3
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any

from apab.arb.fees import FeeSchedule
from apab.arb.ladders import worst_buy_fee
from apab.models import BookSnapshot, Fill, Level, Market, Side

if TYPE_CHECKING:
    from apab.storage.db import Database

log = logging.getLogger(__name__)

SHARE_TOL = 1e-6
PRICE_TOL = 1e-9
_CASH_TOL = 1e-9  # USDC: what is left of a FOK BUY's makerAmount below this buys nothing more
_PRICE_DECIMALS = 6

ASK = "ask"
BID = "bid"

CONSUMED_KV_KEY = "paper:consumed_liquidity"  # the records in the database's kv store (module docstring)
_SAVED_VERSION = 1  # {"version": 1, "records": [[token_id, "ask"|"bid", price, shares], ...]}
SAVE_BUSY_MS = 200  # a save after a fill gives up this soon on a locked database (retried) ...
SAVE_RETRY_S = 5.0  # ... this many seconds later, until it succeeds


def _pkey(price: float) -> float:
    return round(float(price), _PRICE_DECIMALS)


def _shown(levels: Iterable[Level]) -> set[float]:
    """Price keys of the levels that still show liquidity."""
    return {_pkey(lv.price) for lv in levels if lv.size > SHARE_TOL}


def _number(x: Any) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def _parse_saved(raw: str) -> list[tuple[str, str, float, float]]:
    """The records :meth:`PaperGateway._save` wrote; ValueError unless every one reads exactly."""
    try:
        data = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"not JSON ({exc})") from exc
    if not (isinstance(data, dict) and type(data.get("version")) is int and data["version"] == _SAVED_VERSION
            and isinstance(data.get("records"), list)):
        raise ValueError(f"not a version-{_SAVED_VERSION} record list")
    out: list[tuple[str, str, float, float]] = []
    for rec in data["records"]:
        if not (isinstance(rec, list) and len(rec) == 4):
            raise ValueError(f"malformed record {rec!r:.200}")
        token_id, side, price, shares = rec
        if not (isinstance(token_id, str) and token_id and side in (ASK, BID) and _number(price) and 0 < price < 1
                and _number(shares) and shares > 0):
            raise ValueError(f"malformed record {rec!r:.200}")
        out.append((token_id, side, _pkey(price), float(shares)))
    return out


class PaperGateway:
    """Simulated :class:`~apab.execution.base.OrderGateway` filling against ``store``."""

    # Recovery orders arrive with reduce_only=True (the OrderGateway protocol's optional keyword).
    supports_reduce_only = True
    # Orders on a market that delays taker orders never fill (module docstring), as on the exchange.
    fills_delayed_orders = False

    def __init__(
        self,
        store,  # OrderBookStore (untyped to keep this module import-light)
        markets_by_token: Mapping[str, Market],
        latency_ms: float,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        *,
        clock_ms: Callable[[], int] | None = None,
        min_buy_notional: float = 0.0,
        mirror: bool = True,
        db: Database | None = None,
    ):
        if not math.isfinite(latency_ms) or latency_ms < 0:
            raise ValueError(f"invalid latency {latency_ms!r}")
        self.store = store
        self.markets_by_token = markets_by_token
        self.latency_ms = float(latency_ms)
        self._sleep = sleep
        self._clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self.min_buy_notional = float(min_buy_notional)
        self.mirror = mirror
        # token -> {(side, price key): shares this gateway took at that level}; all of them stay
        # subtracted until the level vanishes from the store's book (module docstring)
        self._consumed: dict[str, dict[tuple[str, float], float]] = {}
        self._ids = itertools.count(1)
        self._db = db  # where the records are kept (None: in memory only)
        self._dirty = False  # the records changed since they were last saved
        self._retry: asyncio.TimerHandle | None = None  # a pending retry of a failed save
        # Why the saved records could not be read (None: they could): every book then counts as
        # taken in full at first sight (module docstring); _looked holds the tokens seen since.
        self._unreadable: str | None = None
        self._looked: set[str] = set()
        if db is not None:
            self._load(db)
        store.add_listener(self._on_book_change)
        if self._unreadable is not None:
            for token_id in store.tokens():
                self._first_look(token_id)
        self._sweep()  # the store may already have books: records of levels they no longer show go

    # ------------------------------------------------------------------ durability
    def _load(self, db: Database) -> None:
        """Seed the records from ``db`` (module docstring)."""
        try:
            raw = db.get_kv(CONSUMED_KV_KEY)
        except sqlite3.Error as exc:  # what earlier runs took is unknown: do not trade on a guess
            raise RuntimeError(f"paper trading cannot read the liquidity earlier runs consumed (database key"
                               f" {CONSUMED_KV_KEY!r}): {exc}") from exc
        if raw is None:
            return
        try:
            records = _parse_saved(raw)
        except ValueError as exc:
            self._unreadable = str(exc)
            log.error("the saved paper consumed-liquidity records (database key %r) cannot be read: %s. Every level"
                      " a book shows when paper first sees it counts as already taken until it vanishes, in this"
                      " and every later run, and the value is kept as it is; deleting that key starts afresh but"
                      " lets paper buy again what earlier runs took", CONSUMED_KV_KEY, exc)
            return
        gone: dict[str, bool] = {}
        for token_id, side, price, shares in records:
            if token_id not in gone:
                gone[token_id] = self._market_gone(db, token_id)
            if gone[token_id]:
                self._dirty = True  # the next write leaves it out
            else:
                self._consume(token_id, side, price, shares)
        if any(gone.values()):
            log.info("paper: dropped the consumed-liquidity records of %d token(s) of closed markets",
                     sum(gone.values()))

    @staticmethod
    def _market_gone(db: Database, token_id: str) -> bool:
        """``token_id`` never trades again: its market is closed, or not in ``db`` (markets are
        never deleted). A market that cannot be read keeps its records (fail safe)."""
        try:
            market = db.get_market_by_token(token_id)
        except Exception:
            log.warning("paper: cannot look up the market of %s; its consumed-liquidity records are kept", token_id,
                        exc_info=True)
            return False
        return market is None or bool(market.closed)

    def _save(self, *, busy_ms: int | None = SAVE_BUSY_MS) -> bool:
        """Write the records if they changed since the last write; False if that failed.
        ``busy_ms``: how long to wait for another connection's write lock (None: the database's
        own timeout). Never overwrites saved records that could not be read."""
        db = self._db
        if db is None or not self._dirty or self._unreadable is not None:
            return True
        rows = sorted([token_id, side, price, shares]
                      for token_id, records in self._consumed.items() for (side, price), shares in records.items())
        try:
            value = json.dumps({"version": _SAVED_VERSION, "records": rows}, separators=(",", ":"), allow_nan=False)
            if busy_ms is None:
                db.set_kv(CONSUMED_KV_KEY, value)
            else:
                with db.busy_timeout(busy_ms):  # a fill must not stall the event loop for long
                    db.set_kv(CONSUMED_KV_KEY, value)
        except Exception as exc:  # a failed save must never undo the fill being booked
            log.warning("paper: could not save the consumed-liquidity records (%s: %s)", type(exc).__name__, exc)
            return False
        self._dirty = False
        return True

    def _persist(self) -> None:
        """Save after a fill; a failed save is retried every SAVE_RETRY_S (and at the next fill)."""
        if self._save() or self._retry is not None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:  # no event loop: the next fill or aclose saves
            return
        self._retry = loop.call_later(SAVE_RETRY_S, self._retry_save)

    def _retry_save(self) -> None:
        self._retry = None
        self._persist()

    async def aclose(self) -> None:
        """Save what changed since the last write (the monitor calls this when it stops). The
        gateway writes nothing afterwards, so it can never overwrite a later run's records."""
        if self._retry is not None:
            self._retry.cancel()
            self._retry = None
        if not self._save(busy_ms=None):
            log.error("paper: the consumed-liquidity records taken since the last save are lost; the next run may"
                      " buy that liquidity again")
        self._db = None

    # ------------------------------------------------------------------ view
    def view(self, token_id: str, book: BookSnapshot) -> BookSnapshot:
        """``book`` minus the liquidity this gateway already consumed (see the module docstring
        for how level-size changes are handled). Pass as ``book_view`` to the detector / executor."""
        return dataclasses.replace(
            book,
            bids=tuple(self._effective(token_id, BID, book.bids)),
            asks=tuple(self._effective(token_id, ASK, book.asks)),
        )

    def consumed(self) -> dict[tuple[str, str, float], float]:
        """(token, "ask"|"bid", price) -> shares currently subtracted (diagnostics/tests)."""
        self._sweep()
        return {
            (token_id, side, price): shares
            for token_id, records in self._consumed.items()
            for (side, price), shares in records.items()
        }

    def _effective(self, token_id: str, side: str, levels: tuple[Level, ...]) -> list[Level]:
        if self._unreadable is not None and token_id not in self._looked:
            self._first_look(token_id)
            if token_id not in self._looked:  # no book of it in the store: count nothing as free
                return []
        records = self._consumed.get(token_id, {})
        out: list[Level] = []
        for lv in levels:
            left = lv.size - records.get((side, _pkey(lv.price)), 0.0)  # max(0, size - taken), never less
            if left > SHARE_TOL:
                out.append(Level(lv.price, left))
        return out

    def _on_book_change(self, token_id: str) -> None:
        """Store listener (every change of a book): a level of ``token_id`` that vanished frees
        its record."""
        if self._unreadable is not None and token_id not in self._looked:
            self._first_look(token_id)
        elif token_id in self._consumed:
            self._sweep((token_id,))

    def _first_look(self, token_id: str) -> None:
        """Saved records unreadable: the first time the store has a book of ``token_id``, every
        level it shows counts as taken in full (module docstring)."""
        book = self.store.get(token_id)
        if book is None:
            return
        self._looked.add(token_id)
        records = self._consumed.setdefault(token_id, {})
        for side, levels in ((ASK, book.asks), (BID, book.bids)):
            for price in _shown(levels):
                records[(side, price)] = math.inf
        if not records:
            del self._consumed[token_id]

    def _sweep(self, token_ids: Iterable[str] | None = None) -> None:
        """Drop the records of levels the store's books no longer show (all tokens when
        ``token_ids`` is None). A book the store does not have keeps its records until its next
        snapshot; size changes never shrink a record."""
        for token_id in list(self._consumed if token_ids is None else token_ids):
            records = self._consumed.get(token_id)
            book = self.store.get(token_id)
            if records is None or book is None:
                continue
            shown = {ASK: _shown(book.asks), BID: _shown(book.bids)}
            for key in [k for k in records if k[1] not in shown[k[0]]]:
                del records[key]
                self._dirty = True
            if not records:
                del self._consumed[token_id]

    def _consume(self, token_id: str, side: str, price: float, shares: float) -> None:
        records = self._consumed.setdefault(token_id, {})
        key = (side, _pkey(price))
        records[key] = records.get(key, 0.0) + shares

    def _consume_mirror(self, market: Market, token_id: str, side: str, price: float, shares: float) -> None:
        """Record the mirrored level of the complementary token (YES ask p == NO bid 1-p)."""
        other = market.no_token_id if token_id == market.yes_token_id else market.yes_token_id
        book = self.store.get(other)
        if book is None:
            return
        mside = BID if side == ASK else ASK
        mprice = _pkey(1.0 - price)
        if mprice in _shown(book.bids if mside == BID else book.asks):
            self._consume(other, mside, mprice, shares)

    def _book_fill(self, market: Market, token_id: str, side: str, taken: list[tuple[float, float]]) -> None:
        """Record the liquidity a fill took (and its mirror image), and save the records."""
        for p, q in taken:
            self._consume(token_id, side, p, q)
            if self.mirror:
                self._consume_mirror(market, token_id, side, p, q)
        self._dirty = True
        self._persist()

    # ------------------------------------------------------------------ orders
    async def buy_fok(
        self, token_id: str, limit_price: float, shares: float, *, reduce_only: bool = False
    ) -> Fill | None:
        """Buy ``shares`` at asks <= ``limit_price`` after the latency, or nothing - booked as
        exactly ``shares`` at ``limit_price`` (see the module docstring: an exchange FOK BUY that fills
        below its limit may spend all of ``shares * limit_price``). ``reduce_only`` (a recovery
        order) is filled like any other order."""
        await self._sleep(self.latency_ms / 1000.0)
        prep = self._prepare(token_id, limit_price, shares)
        if prep is None:
            return None
        market, fees, book = prep
        if shares + SHARE_TOL < float(book.min_order_size or 0.0):
            log.info("paper BUY %s rejected: %s shares below book min size %s", token_id, shares, book.min_order_size)
            return None

        def ok(p: float) -> bool:
            return p <= limit_price + PRICE_TOL

        levels = self._effective(token_id, ASK, book.asks)
        taken = self._walk(levels, shares, ok)
        if taken is None:
            log.info("paper FOK BUY %s %s @ <= %s killed: not enough liquidity", token_id, shares, limit_price)
            return None
        notional = sum(p * q for p, q in taken)
        if notional + 1e-9 < self.min_buy_notional:
            log.info("paper BUY %s rejected: notional %.4f below minimum %.2f", token_id, notional, self.min_buy_notional)
            return None
        # An exchange fill below the limit may spend the rest of the makerAmount on more shares (taker
        # price improvement): that liquidity counts as taken, and so does its fee.
        extra = self._walk_cash(levels, taken, shares * limit_price - notional, ok)
        self._book_fill(market, token_id, ASK, taken + extra)
        fee = self._worst_buy_fee(fees, taken + extra, limit_price)
        return self._fill(token_id, Side.BUY, [(limit_price, shares)], fee)

    async def sell_fak(
        self, token_id: str, limit_price: float, shares: float, *, reduce_only: bool = False
    ) -> Fill | None:
        """Sell up to ``shares`` at bids >= ``limit_price`` after the latency (partial allowed).
        ``reduce_only`` (a recovery order) is filled like any other order."""
        await self._sleep(self.latency_ms / 1000.0)
        prep = self._prepare(token_id, limit_price, shares)
        if prep is None:
            return None
        market, fees, book = prep
        if shares + SHARE_TOL < float(book.min_order_size or 0.0):
            log.info("paper SELL %s rejected: %s shares below book min size %s", token_id, shares, book.min_order_size)
            return None
        taken = self._walk(
            self._effective(token_id, BID, book.bids), shares, lambda p: p >= limit_price - PRICE_TOL, partial=True
        )
        if not taken:
            log.info("paper FAK SELL %s %s @ >= %s: no bids", token_id, shares, limit_price)
            return None
        self._book_fill(market, token_id, BID, taken)
        fee = sum(fees.taker_fee(p, q) for p, q in taken)
        return self._fill(token_id, Side.SELL, taken, fee)

    # ------------------------------------------------------------------ internals
    def _prepare(self, token_id: str, limit_price: float, shares: float) -> tuple[Market, FeeSchedule, BookSnapshot] | None:
        if not (math.isfinite(shares) and shares > 0 and math.isfinite(limit_price) and 0 < limit_price < 1):
            log.warning("paper order rejected: invalid shares %r / limit %r", shares, limit_price)
            return None
        market = self.markets_by_token.get(token_id)
        if market is None:
            log.warning("paper order rejected: unknown token %s", token_id)
            return None
        if not market.tradeable:
            log.info("paper order rejected: market %s not tradeable", market.condition_id)
            return None
        if market.taker_delay_ms != 0:
            # As on the exchange: a marketable order there comes back "delayed", and an order that
            # is not matched at once is cancelled - it never fills on such a market.
            log.info("paper order rejected: market %s delays taker orders (%s ms), which never fill on the"
                     " exchange", market.condition_id, market.taker_delay_ms)
            return None
        if shares + SHARE_TOL < market.min_order_size:
            log.info("paper order rejected: %s shares below min order size %s", shares, market.min_order_size)
            return None
        try:
            fees = FeeSchedule.for_market(market)
        except ValueError as exc:
            log.warning("paper order rejected: %s", exc)
            return None
        if self.store.is_dirty(token_id):
            log.info("paper order rejected: book %s is dirty/unknown (cannot simulate)", token_id)
            return None
        book = self.store.get(token_id)
        if book is None:
            return None
        return market, fees, book

    @staticmethod
    def _walk(
        levels: list[Level], shares: float, ok: Callable[[float], bool], *, partial: bool = False
    ) -> list[tuple[float, float]] | None:
        """Take up to ``shares`` best-first from ``levels`` while ``ok(price)``; None if not
        enough and ``partial`` is False."""
        remaining = shares
        taken: list[tuple[float, float]] = []
        for lv in levels:
            if remaining <= SHARE_TOL or not ok(lv.price):
                break
            q = min(lv.size, remaining)
            taken.append((lv.price, q))
            remaining -= q
        if remaining > SHARE_TOL and not partial:
            return None
        return taken

    @staticmethod
    def _walk_cash(
        levels: list[Level], taken: list[tuple[float, float]], cash: float, ok: Callable[[float], bool]
    ) -> list[tuple[float, float]]:
        """The shares ``cash`` USDC buys best-first from ``levels`` while ``ok(price)``, after
        ``taken`` (a :meth:`_walk` of the same levels: one entry per level, best first)."""
        extra: list[tuple[float, float]] = []
        for i, lv in enumerate(levels):
            if cash <= _CASH_TOL or not ok(lv.price):
                break
            left = lv.size - (taken[i][1] if i < len(taken) else 0.0)
            if left <= SHARE_TOL:
                continue
            q = min(left, cash / lv.price)
            extra.append((lv.price, q))
            cash -= q * lv.price
        return extra

    @staticmethod
    def _worst_buy_fee(fees: FeeSchedule, taken: list[tuple[float, float]], limit_price: float) -> float:
        """The most any fill of a BUY limited at ``limit_price`` that took ``taken`` could be
        charged: :func:`~apab.arb.ladders.worst_buy_fee` from its best level - the highest fee
        per share at a price between its best level and its limit, on every share taken. That
        never exceeds the bound the plan was checked against (``ladders.worst_buy_cost`` from
        the plan's best ask) while the book shows no cheaper ask than the plan saw. VERIFY-LIVE:
        which price the operator charges a taker's fee at (each maker's, the average, the limit)
        is unknown; this covers all of them."""
        if fees.is_zero or not taken:
            return 0.0
        received = sum(q for _, q in taken)
        return worst_buy_fee(fees, limit_price, received, min(p for p, _ in taken), received=received)

    def _fill(self, token_id: str, side: Side, taken: list[tuple[float, float]], fee: float) -> Fill:
        shares = sum(q for _, q in taken)
        price = sum(p * q for p, q in taken) / shares
        return Fill(
            token_id=token_id, side=side, price=price, shares=shares, fee=fee,
            order_id=f"paper-{next(self._ids)}", ts_ms=int(self._clock_ms()),
        )
