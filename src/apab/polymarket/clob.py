"""Public (unauthenticated) CLOB REST client: books, market parameters, price history, time.

Facts from ``docs/research/clob-rest-api.md``:

* ``GET /book?token_id=`` / ``POST /books`` (body ``[{"token_id": ...}]``) return books whose
  ``bids`` are ASCENDING and ``asks`` DESCENDING (best level LAST). ``parse_book`` re-sorts
  into the APAB convention (best first), so callers never depend on the wire order.
* Prices / sizes are decimal strings (possibly ``".48"``); ``timestamp`` is epoch ms as a string.
* ``GET /clob-markets/{condition_id}`` returns compact keys: ``c`` condition id, ``t`` tokens
  ``[{"t": id, "o": label}]``, ``mts`` tick size, ``mos`` min order size, ``nr`` neg risk
  (omitted when false), ``fd`` fee ``{r, e, to}`` (absent = no fee).

This module never places orders and handles no credentials.
"""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

import httpx

from apab.models import BookSnapshot, Level
from apab.polymarket.http import ApiClient, ApiError

log = logging.getLogger(__name__)

# VERIFY-LIVE: the maximum number of items POST /books accepts is undocumented; probe it.
BOOKS_CHUNK_SIZE = 50
_PRICE_DECIMALS = 6  # merge key precision for duplicate price levels


# ======================================================================================
# Parsing
# ======================================================================================


def _num(value: Any) -> float | None:
    """A finite float from a number or numeric string (``"0.5"``, ``".48"``); None otherwise."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        result = float(value)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            result = float(text)
        except ValueError:
            return None
    else:
        return None
    return result if math.isfinite(result) else None


def _levels(raw_levels: Any, side: str, token_id: str) -> dict[float, float]:
    """Parse one side into {price: total size}. Malformed levels raise (the book is corrupt)."""
    if raw_levels is None:
        return {}
    if not isinstance(raw_levels, list):
        raise ValueError(f"book {token_id}: {side} is not a list")
    merged: dict[float, float] = {}
    for lvl in raw_levels:
        if not isinstance(lvl, dict):
            raise ValueError(f"book {token_id}: malformed {side} level {lvl!r}")
        price, size = _num(lvl.get("price")), _num(lvl.get("size"))
        if price is None or size is None:
            raise ValueError(f"book {token_id}: non-numeric {side} level {lvl!r}")
        if not 0.0 < price < 1.0:
            raise ValueError(f"book {token_id}: {side} price {price} outside (0, 1)")
        if size <= 0:
            continue
        key = round(price, _PRICE_DECIMALS)
        merged[key] = merged.get(key, 0.0) + size
    return merged


def _ts_ms(value: Any) -> int | None:
    """Integer timestamp from an int or numeric string (exact for digit strings)."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    f = _num(value)
    return int(f) if f is not None else None


def _flag(value: Any) -> bool:
    """Strict boolean: only true / 1 / "true" count (``nr`` is omitted when false)."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value == 1
    return isinstance(value, str) and value.strip().lower() == "true"


def parse_book(raw: dict, received_mono: float) -> BookSnapshot:
    """Normalise a REST book into a ``BookSnapshot`` (bids best-first desc, asks best-first asc).

    Drops levels with size <= 0, merges duplicate prices (sizes summed), parses numeric strings.
    Raises ``ValueError`` for a book without ``asset_id`` or with malformed levels.
    """
    if not isinstance(raw, dict):
        raise ValueError("book is not an object")
    token_id = str(raw.get("asset_id") or "").strip()
    if not token_id:
        raise ValueError("book has no asset_id")
    bids = _levels(raw.get("bids"), "bids", token_id)
    asks = _levels(raw.get("asks"), "asks", token_id)
    tick = _num(raw.get("tick_size"))
    min_size = _num(raw.get("min_order_size"))
    book_hash = raw.get("hash")
    snapshot = BookSnapshot(
        token_id=token_id,
        bids=tuple(Level(p, s) for p, s in sorted(bids.items(), reverse=True)),
        asks=tuple(Level(p, s) for p, s in sorted(asks.items())),
        exchange_ts_ms=_ts_ms(raw.get("timestamp")),
        received_mono=received_mono,
        tick_size=tick if tick is not None and tick > 0 else None,
        min_order_size=min_size if min_size is not None and min_size >= 0 else None,
        book_hash=str(book_hash) if book_hash else None,
    )
    if snapshot.bids and snapshot.asks and snapshot.bids[0].price >= snapshot.asks[0].price:
        log.warning("book %s is crossed (bid %s >= ask %s)", token_id, snapshot.bids[0].price,
                    snapshot.asks[0].price)
    return snapshot


@dataclass
class ClobMarketInfo:
    """Execution-time market parameters from ``GET /clob-markets/{condition_id}``."""

    condition_id: str
    tick_size: float
    min_order_size: float
    neg_risk: bool
    fee_rate: float
    fee_exponent: float
    fee_taker_only: bool
    accepting_orders: bool
    tokens: dict[str, str]  # outcome label (upper-case) -> token id
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    def token_for(self, label: str) -> str | None:
        """Token id for an outcome label (case-insensitive), e.g. ``token_for("Yes")``."""
        return self.tokens.get(label.strip().upper())


def _token_id(value: Any) -> str | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        value = str(value)
    if not isinstance(value, str) or not value.strip().isdigit():
        return None
    return value.strip().lstrip("0") or None


def _parse_tokens(raw_tokens: Any) -> dict[str, str] | None:
    if not isinstance(raw_tokens, list) or not raw_tokens:
        return None
    tokens: dict[str, str] = {}
    for tok in raw_tokens:
        if not isinstance(tok, dict):
            return None
        tid = _token_id(tok.get("t", tok.get("token_id")))
        label = tok.get("o", tok.get("outcome"))
        if tid is None or not isinstance(label, str) or not label.strip():
            return None
        key = label.strip().upper()
        if key in tokens or tid in tokens.values():
            return None  # duplicate label or id: ambiguous, fail closed
        tokens[key] = tid
    return tokens


def _parse_fee(fd: Any) -> tuple[float, float, bool] | None:
    """(rate, exponent, taker_only); absent ``fd`` means a fee-free market; malformed -> None.

    A missing ``r`` / ``e`` inside ``fd`` reads as 0, as in all three official SDKs (py-sdk
    ``_coerce_decimal``, ts-sdk ``MarketFeeInfoSchema``, rs ``FeeDetails`` serde defaults). For
    the exponent that is also the safe reading: ``r * (p(1-p))**e`` is largest at e = 0.
    """
    if fd is None:
        return 0.0, 1.0, True
    if not isinstance(fd, dict):
        return None
    rate = _num(fd.get("r", 0.0))
    exponent = _num(fd.get("e", 0.0))
    if rate is None or rate < 0 or exponent is None or exponent < 0:
        return None
    taker_only = fd.get("to", True)
    return rate, exponent, taker_only if isinstance(taker_only, bool) else True


def parse_market_info(raw: dict, condition_id: str | None = None) -> ClobMarketInfo | None:
    """Parse the compact ``/clob-markets`` payload; ``None`` if anything essential is wrong."""
    if not isinstance(raw, dict):
        return None
    cid = str(raw.get("c") or raw.get("condition_id") or condition_id or "").strip()
    if not cid:
        log.warning("clob-markets: payload without condition id - ignored")
        return None
    if condition_id and cid.lower() != condition_id.strip().lower():
        log.warning("clob-markets: condition id mismatch (asked %s, got %s)", condition_id, cid)
        return None
    tokens = _parse_tokens(raw.get("t", raw.get("tokens")))
    tick = _num(raw.get("mts"))
    fee = _parse_fee(raw.get("fd"))
    if tokens is None or tick is None or tick <= 0 or fee is None:
        log.warning("clob-markets %s: malformed payload - ignored", cid)
        return None
    min_size = _num(raw.get("mos"))
    if min_size is None or min_size < 0:
        # VERIFY-LIVE: confirm `mos` is always present.
        min_size = 5.0
    # VERIFY-LIVE: the compact schema documents no accepting-orders key; we look for the
    # MarketDetails name and a guessed compact one, defaulting to True (Gamma's
    # acceptingOrders remains the primary tradability gate).
    accepting = raw.get("accepting_orders", raw.get("ao", True))
    return ClobMarketInfo(
        condition_id=cid,
        tick_size=tick,
        min_order_size=min_size,
        neg_risk=_flag(raw.get("nr", raw.get("neg_risk"))),
        fee_rate=fee[0],
        fee_exponent=fee[1],
        fee_taker_only=fee[2],
        accepting_orders=accepting if isinstance(accepting, bool) else True,
        tokens=tokens,
        raw=raw,
    )


def _history_points(payload: Any) -> list[tuple[int, float]]:
    rows = payload.get("history") if isinstance(payload, dict) else payload
    if not isinstance(rows, list):
        return []
    points: dict[int, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        ts, price = _ts_ms(row.get("t")), _num(row.get("p"))
        if ts is None or price is None:
            continue
        points[ts] = price
    return sorted(points.items())


# ======================================================================================
# HTTP client
# ======================================================================================


class ClobPublicClient(ApiClient):
    """Async client for the public CLOB market-data endpoints (no authentication)."""

    def __init__(
        self,
        base_url: str,
        timeout_s: float = 15.0,
        max_rps: float = 5.0,
        transport: httpx.AsyncBaseTransport | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
        books_chunk_size: int = BOOKS_CHUNK_SIZE,
        **kwargs: Any,
    ):
        super().__init__(base_url, timeout_s, max_rps, transport, clock=clock, **kwargs)
        if books_chunk_size < 1:
            raise ValueError("books_chunk_size must be >= 1")
        self._clock = clock
        self.books_chunk_size = books_chunk_size

    async def get_book(self, token_id: str) -> BookSnapshot | None:
        """The current book of one token, or None (no book / malformed / wrong asset)."""
        payload = await self.get_json("/book", {"token_id": token_id})
        if payload is None:
            return None
        try:
            book = parse_book(payload, self._clock())
        except ValueError as exc:
            log.warning("GET /book %s: %s", token_id, exc)
            return None
        if book.token_id != str(token_id):
            log.warning("GET /book %s returned asset %s - ignored", token_id, book.token_id)
            return None
        return book

    async def get_books(self, token_ids: Sequence[str]) -> dict[str, BookSnapshot]:
        """Books for many tokens via ``POST /books`` in chunks; missing/bad books are absent.

        A failing chunk is logged and skipped (its tokens simply stay without a fresh
        snapshot); ``ApiError`` is raised only when every chunk failed.
        """
        wanted: list[str] = list(dict.fromkeys(str(t) for t in token_ids if t))
        result: dict[str, BookSnapshot] = {}
        errors: list[ApiError] = []
        chunks = [wanted[i : i + self.books_chunk_size] for i in range(0, len(wanted), self.books_chunk_size)]
        for chunk in chunks:
            try:
                payload = await self.post_json("/books", [{"token_id": t} for t in chunk])
            except ApiError as exc:
                log.warning("POST /books (%d tokens) failed: %s", len(chunk), exc)
                errors.append(exc)
                continue
            result.update(self._books_from(payload, set(chunk)))
        if chunks and len(errors) == len(chunks):
            raise errors[-1]
        return result

    def _books_from(self, payload: Any, wanted: set[str]) -> dict[str, BookSnapshot]:
        if payload is None:
            return {}
        if not isinstance(payload, list):
            log.warning("POST /books: unexpected response shape %s", type(payload).__name__)
            return {}
        received = self._clock()
        out: dict[str, BookSnapshot] = {}
        for raw in payload:
            try:
                book = parse_book(raw, received)
            except ValueError as exc:
                log.warning("POST /books: skipping malformed book: %s", exc)
                continue
            if book.token_id not in wanted:
                log.warning("POST /books: unrequested asset %s - ignored", book.token_id)
                continue
            out[book.token_id] = book
        return out

    async def get_market_info(self, condition_id: str) -> ClobMarketInfo | None:
        """Tick size, min size, neg-risk flag, fee schedule and tokens of one market."""
        payload = await self.get_json(f"/clob-markets/{condition_id}")
        if payload is None:
            return None
        return parse_market_info(payload, condition_id)

    async def get_prices_history(
        self, token_id: str, *, interval: str = "1w", fidelity_min: int = 60
    ) -> list[tuple[int, float]]:
        """``(t, price)`` points sorted by time, from ``GET /prices-history``.

        ``t`` is passed through as returned by the API.
        VERIFY-LIVE: response shape ``{"history": [{"t": <unix seconds>, "p": <price>}]}``.
        """
        payload = await self.get_json(
            "/prices-history", {"market": token_id, "interval": interval, "fidelity": fidelity_min}
        )
        return _history_points(payload)

    async def server_time(self) -> int:
        """CLOB server time from ``GET /time``.

        VERIFY-LIVE: believed to be a bare integer of unix SECONDS.
        """
        payload = await self.get_json("/time")
        if isinstance(payload, dict):
            payload = payload.get("time", payload.get("timestamp"))
        value = _ts_ms(payload)
        if value is None:
            raise ApiError(200, f"unexpected /time payload {payload!r}", f"{self.base_url}/time")
        return value
