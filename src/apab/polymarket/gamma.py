"""Gamma (catalog) REST client and the pure parsers turning Gamma JSON into ``Market``/``Event``.

Facts used here come from ``docs/research/gamma-catalog.md``:

* list endpoints use keyset pagination (``/events/keyset`` / ``/markets/keyset`` with
  ``limit`` + ``after_cursor`` <- ``next_cursor``; only an absent ``next_cursor`` ends a
  listing); the legacy offset endpoints are only a fallback when keyset answers 404, and a
  listing served by them is never complete (``GammaClient.legacy_fallbacks``);
* array query params are repeated keys (``condition_ids=A&condition_ids=B``);
* ``outcomes``, ``outcomePrices``, ``clobTokenIds`` and sometimes ``positionIds`` are
  JSON-encoded strings;
* token ids come from ``clobTokenIds`` for ``version`` "v1" (or missing) and from
  ``positionIds`` for "v2"; any other version is rejected;
* ``active`` is NOT a tradability signal - ``closed``/``enableOrderBook``/``acceptingOrders`` are.

The parsers never guess: a market that is not a clean binary Yes/No market with two distinct
token ids is skipped (``parse_market`` returns ``None``).
"""

from __future__ import annotations

import json
import logging
import math
import re
from collections.abc import AsyncIterator, Sequence
from typing import Any

import httpx

from apab.models import Event, Market
from apab.polymarket.http import ApiClient, ApiError

log = logging.getLogger(__name__)

SUPPORTED_VERSIONS = ("v1", "v2")
KEYSET_MARKETS_MAX_LIMIT = 100  # documented max for /markets/keyset
CONDITION_IDS_PER_REQUEST = 50  # keeps URLs well under common length limits (66 chars per id)
CLARIFICATIONS_PAGE_SIZE = 100  # documented max page size for /market-clarifications
MAX_PAGES = 10_000  # hard stop for any pagination loop
# Fee exponent of a fee-charging market whose Gamma schedule is incomplete (no rate, or a positive
# rate without a usable exponent). It is invalid on purpose: FeeSchedule.for_market raises for it,
# so the market is skipped until the CLOB fd supplies the real schedule
# (apab.polymarket.reconcile). Guessing is unsafe: the fee r*(p(1-p))**e grows as e falls.
INVALID_FEE_EXPONENT = -1.0
# negRiskFeeBips is out of 10,000; an invalid value parses as this (convert fee unknown: fail closed)
MAX_NEG_RISK_FEE_BIPS = 10_000
DEFAULT_TICK_SIZE = 0.01
DEFAULT_MIN_ORDER_SIZE = 5.0

# Augmented negRisk placeholders reportedly carry generic names such as "Person A" / "Team B".
# VERIFY-LIVE: inspect an augmented event (e.g. GET /events/30829) and confirm how placeholder
# markets look (active / enableOrderBook / acceptingOrders / groupItemTitle conventions).
_PLACEHOLDER_TITLE = re.compile(
    r"^(?:person|team|candidate|player|option|outcome|choice|nominee|individual|company|country|"
    r"party|club|driver|fighter|entity|other\s+candidate)\s+(?:[A-Z]|\d{1,3})$",
    re.IGNORECASE,
)
_DECIMAL_ID = re.compile(r"^[0-9]+$")


class GammaPaginationError(ApiError):
    """Keyset pagination misbehaved (repeated cursor / page of already-seen ids)."""


class _KeysetUnavailable(Exception):
    """The keyset endpoint answered 404 on its first page (triggers the legacy fallback)."""


# ======================================================================================
# Small, defensive value parsers
# ======================================================================================


def _json_list(value: Any) -> list[Any] | None:
    """Decode a JSON-string-or-list field. Returns None when absent or not a list."""
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            value = json.loads(text)
        except ValueError:
            return None
    return list(value) if isinstance(value, list) else None


def _json_dict(value: Any) -> dict[str, Any] | None:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    return value if isinstance(value, dict) else None


def _to_bool(value: Any, default: bool) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        low = value.strip().lower()
        if low in ("true", "1", "yes"):
            return True
        if low in ("false", "0", "no"):
            return False
        return default
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return bool(value)
    return default


def _to_float(value: Any) -> float | None:
    """Parse a finite float from a number or numeric string (incl. ".48"); None otherwise."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        result = float(value)
    elif isinstance(value, str):
        try:
            result = float(value.strip())
        except ValueError:
            return None
    else:
        return None
    return result if math.isfinite(result) else None


def _to_str(value: Any) -> str:
    if value is None or isinstance(value, bool):
        return ""
    return str(value).strip()


def _opt_str(value: Any) -> str | None:
    s = _to_str(value)
    return s or None


def _token_id(value: Any) -> str | None:
    """A token / position id as a canonical decimal string (no sign, no leading zeros)."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        value = str(value)
    if not isinstance(value, str):
        return None
    s = value.strip()
    if not _DECIMAL_ID.match(s):
        return None
    s = s.lstrip("0")
    return s or None  # id 0 is never a valid position id


_V2_RESERVED_MASK = ((1 << 64) - 1) << 40  # bits 40..103 of a Protocol-V2 position id are zero


def is_v2_position_id(token_id: str) -> bool:
    """True when a decimal id has the Protocol-V2 packed layout (reserved bits 40..103 zero).

    Layout (research, verifier note 1): [module(8) | baseHash(128) | arity(16) | reserved(64) |
    resolutionChain(16) | conditionIndex(16) | outcomeIndex(8)]. A V1 CTF token id is a hash,
    so 64 zero bits there are practically impossible.
    """
    try:
        value = int(token_id)
    except (TypeError, ValueError):
        return False
    return value > 0 and value < (1 << 256) and (value & _V2_RESERVED_MASK) == 0


def normalize_version(value: Any) -> str | None:
    """Gamma ``version`` -> "v1" / "v2"; missing/null means legacy v1; unknown -> None."""
    if value is None:
        return "v1"
    if not isinstance(value, str):
        return None
    v = value.strip().lower()
    if v == "":
        return "v1"
    return v if v in SUPPORTED_VERSIONS else None


def _tags(*sources: Any) -> tuple[str, ...]:
    """Tag labels (falling back to slugs) from Gamma ``tags`` arrays, de-duplicated in order."""
    out: list[str] = []
    seen: set[str] = set()
    for src in sources:
        for tag in _json_list(src) or []:
            if isinstance(tag, dict):
                name = _to_str(tag.get("label")) or _to_str(tag.get("slug"))
            else:
                name = _to_str(tag)
            if name and name.lower() not in seen:
                seen.add(name.lower())
                out.append(name)
    return tuple(out)


def _event_of(raw_market: dict[str, Any], event_raw: dict[str, Any] | None) -> dict[str, Any]:
    """The parent event: the explicit one, else the first nested ``events`` entry, else {}."""
    if isinstance(event_raw, dict):
        return event_raw
    nested = raw_market.get("events")
    if isinstance(nested, list) and nested and isinstance(nested[0], dict):
        return nested[0]
    return {}


def event_is_augmented(event_raw: dict[str, Any]) -> bool:
    """Augmented negRisk: event ``negRiskAugmented`` together with ``enableNegRisk``/``negRisk``."""
    if not _to_bool(event_raw.get("negRiskAugmented"), False):
        return False
    return _to_bool(event_raw.get("enableNegRisk"), False) or _to_bool(event_raw.get("negRisk"), False)


# ======================================================================================
# Market parsing
# ======================================================================================


def _yes_no_indices(outcomes: list[Any]) -> tuple[int, int] | None:
    """(yes_index, no_index) when the outcomes are exactly Yes/No (case-insensitive)."""
    if len(outcomes) != 2 or not all(isinstance(o, str) for o in outcomes):
        return None
    labels = [o.strip().lower() for o in outcomes]
    if sorted(labels) != ["no", "yes"]:
        return None
    return labels.index("yes"), labels.index("no")


def _token_ids(raw: dict[str, Any], version: str) -> list[str] | None:
    field_name = "positionIds" if version == "v2" else "clobTokenIds"
    ids = _json_list(raw.get(field_name))
    if ids is None or len(ids) != 2:
        return None
    parsed = [_token_id(v) for v in ids]
    if any(p is None for p in parsed) or parsed[0] == parsed[1]:
        return None
    tokens = [p for p in parsed if p is not None]
    # Cross-check the id layout against the declared version (fail closed on disagreement).
    # VERIFY-LIVE: confirm on live v1 and v2 markets that the reserved-bit test separates them.
    if any(is_v2_position_id(t) != (version == "v2") for t in tokens):
        log.warning("market %s: token id layout disagrees with version %s - skipped", raw.get("id"), version)
        return None
    return tokens


def _outcome_prices(raw: dict[str, Any], yes_i: int, no_i: int) -> tuple[float, float] | None:
    prices = _json_list(raw.get("outcomePrices"))
    if prices is None or len(prices) != 2:
        return None
    yes, no = _to_float(prices[yes_i]), _to_float(prices[no_i])
    if yes is None or no is None:
        return None
    return yes, no


def _fees(raw: dict[str, Any]) -> tuple[bool, float, float, bool]:
    """(fees_enabled, rate, exponent, taker_only) - fail closed on inconsistent or partial data.

    A market that charges fees but whose schedule lacks a rate, or has a positive rate without a
    usable exponent (missing / negative / not a number), gets ``INVALID_FEE_EXPONENT``: its fee
    schedule is unusable (the market is skipped) until the CLOB fd supplies one. An exponent of 0
    is valid (a flat fee of ``rate`` per share, the most a rate can charge). Gamma fees are for
    screening only; the CLOB ``fd`` is the authority at execution time (research R1-10).
    """
    enabled = _to_bool(raw.get("feesEnabled"), False)
    sched = _json_dict(raw.get("feeSchedule"))
    rate = _to_float(sched.get("rate")) if sched else None
    exponent = _to_float(sched.get("exponent")) if sched else None
    taker_only = _to_bool(sched.get("takerOnly"), True) if sched else True
    if rate is not None and rate < 0:
        rate = None
    if exponent is not None and exponent < 0:
        exponent = None
    if rate is not None and rate > 0 and not enabled:
        # A positive schedule on a market claiming no fees: assume fees apply (over-estimating
        # cost only loses opportunities). VERIFY-LIVE: compare with CLOB /clob-markets fd.
        log.debug("market %s: feeSchedule rate %s with feesEnabled=false; assuming fees", raw.get("id"), rate)
        enabled = True
    if not enabled:
        return False, 0.0, 1.0 if exponent is None else exponent, taker_only
    if rate is None:
        # Seen live (feesEnabled:true, feeSchedule:null), so not worth a warning per market.
        log.debug("market %s: feesEnabled without a usable feeSchedule rate; fee schedule unusable", raw.get("id"))
        return True, 0.0, INVALID_FEE_EXPONENT, taker_only
    if rate > 0 and exponent is None:
        log.debug("market %s: fee rate %s without a usable exponent; fee schedule unusable", raw.get("id"), rate)
        return True, rate, INVALID_FEE_EXPONENT, taker_only
    return True, rate, 1.0 if exponent is None else exponent, taker_only


def _positive(value: Any, default: float) -> float:
    f = _to_float(value)
    return f if f is not None and f > 0 else default


def _status(raw: dict[str, Any], key: str) -> str:
    """A resolution status field, lower-cased and stripped ("" when absent / null)."""
    return _to_str(raw.get(key)).lower()


def _neg_risk_fee_bips(raw: dict[str, Any], event_raw: dict[str, Any]) -> int:
    """Gamma ``negRiskFeeBips`` (an event field, sometimes also on the market) as an int in
    [0, 10000]: the larger of the market's and the event's value, so neither can hide the other;
    0 when neither is present (absent, null or blank).

    Fails closed: a present value that is not a whole number in [0, 10000] means the convert fee
    is unknown, so the result is ``MAX_NEG_RISK_FEE_BIPS`` - such a basket is never priced as a
    fee-free conversion (the detector holds it to resolution instead)."""
    bips = 0
    for source, where in ((raw, "market"), (event_raw, "event")):
        value = source.get("negRiskFeeBips")
        if value is None or (isinstance(value, str) and not value.strip()):
            continue
        num = _to_float(value)
        if num is None or not num.is_integer() or not 0 <= num <= MAX_NEG_RISK_FEE_BIPS:
            log.warning("market %s: invalid %s negRiskFeeBips %r - convert fee unknown, using %d",
                        raw.get("id"), where, value, MAX_NEG_RISK_FEE_BIPS)
            return MAX_NEG_RISK_FEE_BIPS
        bips = max(bips, int(num))
    return bips


def _is_placeholder(raw: dict[str, Any], augmented: bool, is_other: bool, closed: bool) -> bool:
    """Conservative detection of an unnamed augmented-negRisk placeholder outcome.

    VERIFY-LIVE: placeholders are reportedly ``active:false`` with zero volume and titles like
    "Person A"; confirm against a live augmented event. False positives only make a market
    non-tradeable (fail closed); closed markets are never placeholders.
    """
    if not augmented or is_other or closed:
        return False
    if not _to_bool(raw.get("active"), True):
        return True
    if not _to_bool(raw.get("enableOrderBook"), False) or not _to_bool(raw.get("acceptingOrders"), False):
        return True
    title = _to_str(raw.get("groupItemTitle"))
    return bool(title and _PLACEHOLDER_TITLE.match(title))


UNKNOWN_TAKER_DELAY_MS = 10**9  # unparseable delay: treat as "delayed" (fail closed)


def taker_delay_ms(raw: dict[str, Any]) -> int:
    """Taker matching delay in ms: the LARGEST of ``takerDelayMs`` and the deprecated
    ``secondsDelay`` (a market can carry the new field at its default 0 next to a still
    populated legacy one, so neither field may hide the other).

    Absent / null fields mean no delay; any present value that cannot be parsed counts as a very
    long delay so the market is skipped for multi-leg baskets (fail closed).
    """
    # VERIFY-LIVE: takerDelayMs is in milliseconds and secondsDelay in seconds (research L-11).
    delay = 0
    for key, scale in (("takerDelayMs", 1.0), ("secondsDelay", 1000.0)):
        value = raw.get(key)
        if value is None or value == "":
            continue
        num = _to_float(value)
        if num is None or num < 0:
            return UNKNOWN_TAKER_DELAY_MS
        delay = max(delay, int(round(num * scale)))
    return delay


def _created_at(raw: dict[str, Any]) -> str | None:
    """When the market was created: Gamma's market ``createdAt``, else its ``startDate`` (later
    than ``createdAt`` by seconds to hours on live markets: when trading was enabled), stripped but
    otherwise as given (ISO-8601 UTC, e.g. "2025-11-12T19:15:58.849459Z"); None when neither is a
    non-empty string."""
    for key in ("createdAt", "startDate"):
        value = raw.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def parse_market(raw: dict, event_raw: dict | None = None) -> Market | None:
    """Turn one Gamma market object into a binary ``Market``, or ``None`` if it is not clean.

    ``event_raw`` is the parent event (from ``/events``); without it the first entry of the
    market's own nested ``events`` array is used when present. Rejected: unknown ``version``,
    missing condition id, outcomes other than exactly Yes/No, missing / malformed / duplicate
    token ids, undecodable JSON fields.
    """
    if not isinstance(raw, dict):
        return None
    mid = _to_str(raw.get("id"))
    version = normalize_version(raw.get("version"))
    if version is None:
        log.info("market %s: unsupported version %r - skipped", mid, raw.get("version"))
        return None
    condition_id = _to_str(raw.get("conditionId"))
    if not condition_id:
        log.debug("market %s: no conditionId - skipped", mid)
        return None
    outcomes = _json_list(raw.get("outcomes"))
    indices = _yes_no_indices(outcomes) if outcomes is not None else None
    if indices is None:
        log.debug("market %s: not a Yes/No market (outcomes=%r) - skipped", mid, raw.get("outcomes"))
        return None
    ids = _token_ids(raw, version)
    if ids is None:
        log.info("market %s (%s): missing/invalid token ids - skipped", mid, version)
        return None
    yes_i, no_i = indices
    ev = _event_of(raw, event_raw)
    is_other = _to_bool(raw.get("negRiskOther"), False)
    augmented = event_is_augmented(ev) or is_other
    closed = _to_bool(raw.get("closed"), False)
    fees_enabled, fee_rate, fee_exponent, fee_taker_only = _fees(raw)
    neg_risk = _to_bool(raw.get("negRisk"), False)
    return Market(
        condition_id=condition_id,
        question=_to_str(raw.get("question")),
        yes_token_id=ids[yes_i],
        no_token_id=ids[no_i],
        market_id=mid,
        slug=_to_str(raw.get("slug")),
        event_id=_to_str(ev.get("id")),
        event_slug=_to_str(ev.get("slug")),
        event_title=_to_str(ev.get("title")),
        description=_to_str(raw.get("description")),
        resolution_source=_to_str(raw.get("resolutionSource")),
        end_date=_opt_str(raw.get("endDate")) or _opt_str(raw.get("endDateIso")),
        group_item_title=_to_str(raw.get("groupItemTitle")),
        protocol_version=version,
        question_id=_to_str(raw.get("questionID")),
        neg_risk=neg_risk,
        neg_risk_market_id=_opt_str(raw.get("negRiskMarketID")) or (
            _opt_str(ev.get("negRiskMarketID")) if neg_risk else None
        ),
        neg_risk_augmented=augmented,
        is_placeholder=_is_placeholder(raw, augmented, is_other, closed),
        is_other=is_other,
        tick_size=_positive(raw.get("orderPriceMinTickSize"), DEFAULT_TICK_SIZE),
        min_order_size=_positive(raw.get("orderMinSize"), DEFAULT_MIN_ORDER_SIZE),
        fees_enabled=fees_enabled,
        fee_rate=fee_rate,
        fee_exponent=fee_exponent,
        fee_taker_only=fee_taker_only,
        neg_risk_fee_bips=_neg_risk_fee_bips(raw, ev),
        # Both statuses are kept: a V2 market can show the normal UMA "requested" next to a
        # V2 "resolved" (Market.in_resolution checks both).
        resolution_status=_status(raw, "umaResolutionStatus"),
        v2_resolution_status=_status(raw, "resolutionStatus"),
        taker_delay_ms=taker_delay_ms(raw),
        active=_to_bool(raw.get("active"), True),
        closed=closed,
        # Missing tradability flags fail closed.
        accepting_orders=_to_bool(raw.get("acceptingOrders"), False),
        enable_order_book=_to_bool(raw.get("enableOrderBook"), False),
        outcome_prices=_outcome_prices(raw, yes_i, no_i),
        tags=_tags(ev.get("tags"), raw.get("tags")),
        created_at=_created_at(raw),
        volume=_market_amount(raw, "volumeNum", "volume"),
        volume_24h=_market_amount(raw, "volume24hr"),
        liquidity=_market_amount(raw, "liquidityNum", "liquidity"),
    )


def _market_amount(raw: dict[str, Any], *keys: str) -> float | None:
    """The first of ``keys`` the market record gives as a finite number >= 0 (Gamma sends
    ``volume`` / ``liquidity`` as strings and ``volumeNum`` / ``liquidityNum`` / ``volume24hr`` as
    numbers; a market without trades in 24 h may have no ``volume24hr`` at all), else None:
    absent is unknown, not 0."""
    for key in keys:
        value = _to_float(raw.get(key))
        if value is not None and math.isfinite(value) and value >= 0:
            return value
    return None


# ======================================================================================
# Event parsing
# ======================================================================================


def _event_protocol_version(raw: dict[str, Any], raw_markets: list[Any]) -> str:
    """"v2" only when every market (that states a version) is v2; mixed/unknown -> "v1"."""
    versions = {
        normalize_version(m.get("version")) for m in raw_markets if isinstance(m, dict)
    }
    if not raw_markets:
        return normalize_version(raw.get("version")) or "v1"
    if versions == {"v2"}:
        return "v2"
    if len(versions) > 1:
        log.warning("event %s: mixed market versions %s - treating as v1", raw.get("id"), versions)
    return "v1"


def _amount(raw: dict[str, Any], key: str) -> float:
    value = _to_float(raw.get(key))
    if value is None:
        value = _to_float(raw.get(f"{key}Num"))
    return value or 0.0


def parse_event(raw: dict) -> tuple[Event, list[Market]]:
    """Parse a Gamma event and its nested markets. Bad markets are skipped, never guessed.

    Raises ``ValueError`` only when the event itself has no id.
    """
    if not isinstance(raw, dict):
        raise ValueError("event is not an object")
    event_id = _to_str(raw.get("id"))
    if not event_id:
        raise ValueError("event has no id")
    raw_markets = raw.get("markets")
    raw_markets = raw_markets if isinstance(raw_markets, list) else []
    markets: list[Market] = []
    for rm in raw_markets:
        m = parse_market(rm, raw)
        if m is not None:
            markets.append(m)
    skipped = len(raw_markets) - len(markets)
    if skipped:
        log.debug("event %s: skipped %d of %d markets", event_id, skipped, len(raw_markets))
    neg_risk = _to_bool(raw.get("negRisk"), False) or _to_bool(raw.get("enableNegRisk"), False)
    nr_id = _opt_str(raw.get("negRiskMarketID"))
    if nr_id is None:
        nr_id = next((m.neg_risk_market_id for m in markets if m.neg_risk_market_id), None)
    event = Event(
        event_id=event_id,
        slug=_to_str(raw.get("slug")),
        title=_to_str(raw.get("title")),
        description=_to_str(raw.get("description")),
        neg_risk=neg_risk,
        neg_risk_market_id=nr_id if neg_risk or nr_id else None,
        neg_risk_augmented=event_is_augmented(raw) or any(m.is_other for m in markets),
        protocol_version=_event_protocol_version(raw, raw_markets),
        cumulative_markets=_to_bool(raw.get("cumulativeMarkets"), False),
        end_date=_opt_str(raw.get("endDate")),
        active=_to_bool(raw.get("active"), True),
        closed=_to_bool(raw.get("closed"), False),
        tags=_tags(raw.get("tags")),
        market_condition_ids=tuple(m.condition_id for m in markets),
        liquidity=_amount(raw, "liquidity"),
        volume=_amount(raw, "volume"),
    )
    return event, markets


# Clarification rows in these states were never posted and never will be; every other state
# (pending / queued / success, or one we do not know) may be part of the rules.
VOID_CLARIFICATION_STATES = frozenset({"failed", "cancelled"})
_ISO_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}")


def parse_clarifications(rows: Sequence[Any], market_id: str = "") -> tuple[str, ...]:
    """The clarifications of one market in its Gamma ``/market-clarifications`` rows, oldest
    first, as stored in ``Market.clarifications`` (and so hashed into its rules fingerprint).

    Every row counts except ``failed`` / ``cancelled`` ones - ``pending`` and ``queued`` rows (being
    posted on-chain) and rows with an unknown or missing ``state`` too: a clarification that may
    apply is shown and fingerprinted rather than missed (fail-closed). ``showInFrontend`` is
    ignored. A text is the row's ``content`` with whitespace collapsed, prefixed with the day of its
    ``createdAt`` ("2026-01-04: ..."); rows are ordered by ``createdAt`` then ``id``, rows without
    content are skipped, a repeated content is kept once (its first row) and rows that name
    another market (``marketId`` != ``market_id``) are ignored. Raises ``ValueError`` for a row that
    is not a JSON object.

    VERIFY-LIVE: the row shape ``{id, marketId, content, state, createdAt, ...}`` comes from the
    official TS client (@polymarket/client bindings ``MarketClarificationSchema``), not from a
    live response; confirm that ``content`` is the clarification's full text.
    """
    keyed: list[tuple[tuple[bool, str, int, str], str, str]] = []
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError(f"clarification row is not an object: {row!r:.80}")
        if _to_str(row.get("state")).lower() in VOID_CLARIFICATION_STATES:
            continue
        owner = _to_str(row.get("marketId", row.get("market_id")))
        if market_id and owner and owner != str(market_id):
            continue
        content = row.get("content")
        if content is None:
            continue
        text = " ".join((content if isinstance(content, str) else json.dumps(content, sort_keys=True)).split())
        if not text:
            continue
        created, rid = _to_str(row.get("createdAt")), _to_str(row.get("id"))
        order = (not created, created, int(rid) if _DECIMAL_ID.match(rid) else -1, rid)
        keyed.append((order, created, text))
    out: list[str] = []
    seen: set[str] = set()
    for _, created, text in sorted(keyed):
        if text in seen:
            continue
        seen.add(text)
        out.append(f"{created[:10]}: {text}" if _ISO_DAY.match(created) else text)
    return tuple(out)


# ======================================================================================
# HTTP client
# ======================================================================================


def _chunks(items: Sequence[str], size: int) -> list[list[str]]:
    return [list(items[i : i + size]) for i in range(0, len(items), size)]


def _unique(items: Sequence[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        if item and item not in seen:
            seen.add(item)
            out.append(item)
    return out


def _page_items(payload: Any, key: str, url: str) -> tuple[list[dict], str | None]:
    """Validate a keyset page ``{key: [...], next_cursor?}`` -> (items, next_cursor)."""
    if not isinstance(payload, dict) or not isinstance(payload.get(key), list):
        raise ApiError(200, f"unexpected keyset response shape (expected object with {key!r})", url)
    items = [x for x in payload[key] if isinstance(x, dict)]
    cursor = payload.get("next_cursor")
    return items, (str(cursor) if cursor not in (None, "") else None)


class GammaClient(ApiClient):
    """Async client for the public Gamma catalog API (no authentication)."""

    def __init__(
        self,
        base_url: str,
        timeout_s: float = 15.0,
        max_rps: float = 5.0,
        transport: httpx.AsyncBaseTransport | None = None,
        **kwargs: Any,
    ):
        super().__init__(base_url, timeout_s, max_rps, transport, **kwargs)
        # Listings served by the deprecated offset endpoints since construction (they can skip
        # rows); callers that need a complete listing compare it before and after iterating.
        self.legacy_fallbacks = 0

    # ------------------------------------------------------------------ pagination
    async def _keyset(
        self, path: str, key: str, params: dict[str, Any]
    ) -> AsyncIterator[dict]:
        """Yield items across keyset pages (``_KeysetUnavailable`` if page one is a 404).

        Only an absent ``next_cursor`` ends the listing: an empty page that still carries a
        cursor (e.g. every row filtered out server-side) is skipped, never taken as the end.
        Guards (research 3.1): a repeated cursor, or a non-empty page of already-seen ids, raises
        ``GammaPaginationError`` instead of looping forever. Duplicate ids are yielded once.
        """
        cursor: str | None = None
        seen_cursors: set[str] = set()
        seen_ids: set[str] = set()
        url = f"{self.base_url}{path}"
        for page in range(MAX_PAGES):
            q = dict(params)
            if cursor is not None:
                q["after_cursor"] = cursor
            payload = await self.get_json(path, q)
            if payload is None:
                if page == 0:
                    raise _KeysetUnavailable(path)
                raise ApiError(404, f"{path} disappeared mid-pagination (page {page})", url)
            items, next_cursor = _page_items(payload, key, url)
            new = 0
            for item in items:
                item_id = _to_str(item.get("id"))
                if item_id and item_id in seen_ids:
                    continue
                if item_id:
                    seen_ids.add(item_id)
                new += 1
                yield item
            if next_cursor is None:
                return
            if items and new == 0:
                raise GammaPaginationError(200, f"page {page} only repeated already-seen ids", url)
            if next_cursor in seen_cursors:
                raise GammaPaginationError(200, f"cursor repeated on page {page}", url)
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        raise GammaPaginationError(200, f"more than {MAX_PAGES} pages", url)

    async def _offset(self, path: str, params: dict[str, Any], limit: int) -> AsyncIterator[dict]:
        """Legacy offset pagination over a plain JSON array; stops on a short page.

        A 404 on the first page means the endpoint is gone too (nothing is yielded); a 404 on a
        later page raises ``ApiError`` - the listing is truncated, not finished.
        """
        seen_ids: set[str] = set()
        url = f"{self.base_url}{path}"
        for page in range(MAX_PAGES):
            payload = await self.get_json(path, {**params, "limit": limit, "offset": page * limit})
            if payload is None:
                if page == 0:
                    return
                raise ApiError(404, f"{path} disappeared mid-pagination (offset page {page})", url)
            if not isinstance(payload, list):
                raise ApiError(200, "unexpected legacy response shape (expected array)", url)
            for item in payload:
                if not isinstance(item, dict):
                    continue
                item_id = _to_str(item.get("id"))
                if item_id and item_id in seen_ids:
                    continue  # offset pages can shift while paginating
                if item_id:
                    seen_ids.add(item_id)
                yield item
            if len(payload) < limit:
                return
        raise GammaPaginationError(200, f"more than {MAX_PAGES} pages", url)

    async def _paginate(
        self, keyset_path: str, legacy_path: str, key: str, params: dict[str, Any], limit: int
    ) -> AsyncIterator[dict]:
        """Keyset pagination, falling back to legacy offsets only if keyset 404s on page one.

        Every fallback increments ``legacy_fallbacks``: offset pages can shift while paginating
        and skip rows (research 3.2), so such a listing must never be taken as complete.
        """
        try:
            async for item in self._keyset(keyset_path, key, {**params, "limit": limit}):
                yield item
            return
        except _KeysetUnavailable:
            pass
        self.legacy_fallbacks += 1
        log.warning("%s returned 404; falling back to legacy offset pagination on %s (may skip rows)",
                    keyset_path, legacy_path)
        # VERIFY-LIVE: the legacy endpoints were announced deprecated on 2026-05-01.
        legacy = dict(params)
        if legacy.get("closed") == "any":
            legacy.pop("closed")  # VERIFY-LIVE: legacy endpoints take only true/false
        async for item in self._offset(legacy_path, legacy, limit):
            yield item

    # ------------------------------------------------------------------ public API
    async def iter_events(self, *, closed: bool = False, limit: int = 100, **filters: Any) -> AsyncIterator[dict]:
        """Yield raw event objects (with nested ``markets``) via ``/events/keyset``.

        ``filters`` are passed as Gamma wire names (snake_case); list values become repeated
        keys and every filter is re-sent on every page.
        VERIFY-LIVE: the maximum ``limit`` for /events/keyset is unconfirmed (maybe 500).
        """
        params = {**filters, "closed": closed}
        async for event in self._paginate("/events/keyset", "/events", "events", params, limit):
            yield event

    async def get_event(self, event_id: str) -> dict | None:
        """One raw event by Gamma id, or None if it does not exist."""
        payload = await self.get_json(f"/events/{event_id}")
        if payload is None:
            return None
        if not isinstance(payload, dict):
            raise ApiError(200, "unexpected event response shape", f"{self.base_url}/events/{event_id}")
        return payload

    async def get_markets(self, *, condition_ids: Sequence[str] = (), **filters: Any) -> list[dict]:
        """Raw market objects via ``/markets/keyset``.

        With ``condition_ids`` the ids are sent as repeated keys (chunked) and, unless the
        caller passes ``closed``, ``closed=any`` is used so resolved/closed markets are
        returned too (``any`` is allowed only together with an identifier filter).
        """
        limit = min(int(filters.pop("limit", KEYSET_MARKETS_MAX_LIMIT)), KEYSET_MARKETS_MAX_LIMIT)
        ids = _unique(list(condition_ids))
        out: list[dict] = []
        if not ids:
            async for m in self._paginate("/markets/keyset", "/markets", "markets", dict(filters), limit):
                out.append(m)
            return out
        seen: set[str] = set()
        for chunk in _chunks(ids, CONDITION_IDS_PER_REQUEST):
            params = {"closed": "any", **filters, "condition_ids": chunk}
            async for m in self._paginate("/markets/keyset", "/markets", "markets", params, limit):
                key = _to_str(m.get("id")) or _to_str(m.get("conditionId"))
                if key and key in seen:
                    continue
                seen.add(key)
                out.append(m)
        return out

    async def get_clarifications(self, market_ids: Sequence[str]) -> list[dict]:
        """Clarification / bulletin-board rows (``/market-clarifications``) for Gamma market ids.

        Queried one market id at a time with offset paging (page size <= 100). Fails closed: a
        404, an empty body, a response that is not a list of objects raises ``ApiError`` - never
        read as "no clarifications". (The official TS client parses a plain array and sends
        several market ids as repeated ``market_id`` keys.) VERIFY-LIVE: the plain-array shape
        (a ``{"data": [...]}`` wrapper is accepted too), ``[]`` rather than 404 for a market
        without clarifications, and whether repeated ``market_id`` keys work (which would allow
        batching).
        """
        out: list[dict] = []
        for market_id in _unique([str(m) for m in market_ids]):
            out.extend(await self._clarifications_for(market_id))
        return out

    async def get_event_clarifications(self, event_id: str) -> list[dict]:
        """Every clarification row of one Gamma EVENT (``/market-clarifications?event_id=``, the
        documented filter of the TS client), offset-paged; fails closed like
        :meth:`get_clarifications`. One request for all the markets of an event instead of one
        per market. VERIFY-LIVE: that the filter is honoured and that the rows of every market of
        the event come back with their ``eventId`` and ``marketId`` - the caller
        (``catalog.refresh_clarifications``) checks both on every response and cross-checks a
        sample against per-market requests, falling back to them on any doubt."""
        return await self._clarifications_for(str(event_id), key="event_id")

    async def _clarifications_for(self, market_id: str, key: str = "market_id") -> list[dict]:
        rows: list[dict] = []
        path = "/market-clarifications"
        for page in range(MAX_PAGES):
            payload = await self.get_json(
                path, {key: market_id, "limit": CLARIFICATIONS_PAGE_SIZE,
                       "offset": page * CLARIFICATIONS_PAGE_SIZE},
            )
            if payload is None:  # 404 or an empty body: the clarifications are unknown
                raise ApiError(404, f"404 or an empty response for the clarifications of {key} {market_id}",
                               f"{self.base_url}{path}")
            if isinstance(payload, dict):
                payload = payload.get("data", payload.get("clarifications"))
            if not isinstance(payload, list) or not all(isinstance(r, dict) for r in payload):
                raise ApiError(200, "unexpected clarifications response shape", f"{self.base_url}{path}")
            rows.extend(payload)
            if len(payload) < CLARIFICATIONS_PAGE_SIZE:
                return rows
        return rows
