"""Cross-check catalog markets against the CLOB before they are traded.

Gamma is the catalog; ``GET /clob-markets/{condition_id}`` is the execution-time authority for a
market's token ids, negRisk flag and taker-fee schedule ``fd`` (research: gamma-catalog.md
R1-10 and step 7.5, clob-rest-api.md checklist item 1). ``reconcile_markets`` fetches that
record for every market and

* reports the markets that must not be traded: the record could not be fetched or parsed, its
  token ids (or their YES/NO labels) differ from the catalog's, or its negRisk flag differs;
* updates the fee fields of every other market IN PLACE (``merge_fee_schedule``) so they charge
  at least what either source reports, at every price.

``apply_market_infos`` is the synchronous second half: it applies records fetched earlier (the
monitor keeps them between reloads, which rebuild the markets from the database).

The CLOB client is only read: nothing here places orders or handles credentials.
"""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import Iterable, Mapping
from typing import Protocol

from apab.models import Market
from apab.polymarket.clob import ClobMarketInfo

log = logging.getLogger(__name__)

DEFAULT_CONCURRENCY = 8
NOT_CHECKED = "not checked against the CLOB yet"

# What fetching one record produced: the record, None (404 / unusable payload) or the error.
MarketInfoResult = ClobMarketInfo | None | BaseException


class MarketInfoSource(Protocol):
    """The part of ``ClobPublicClient`` reconciliation needs (lets tests pass a fake)."""

    async def get_market_info(self, condition_id: str) -> ClobMarketInfo | None: ...


def _valid(value: float) -> bool:
    """A usable fee parameter (``FeeSchedule`` rejects negative and non-finite values)."""
    return math.isfinite(value) and value >= 0


def market_info_problem(market: Market, info: ClobMarketInfo) -> str | None:
    """Why the CLOB record contradicts the catalog market (None when they agree).

    The CLOB must list exactly the catalog's two token ids, label the YES token "Yes" and the
    NO token "No" (case-insensitive), and agree on negRisk. A disagreement means one source has
    the wrong token mapping or exchange, so the market is not traded (fail closed).
    VERIFY-LIVE: for Protocol-V2 markets ``t`` should carry the position ids Gamma lists in
    ``positionIds`` (ts-sdk ``MarketToken.assetId: TokenId | PositionId``).
    """
    ids = set(info.tokens.values())
    expected = {market.yes_token_id, market.no_token_id}
    if ids != expected:
        return (f"CLOB token ids differ from the catalog's (CLOB {len(ids)} tokens, "
                f"{len(ids & expected)} of the catalog's 2 among them)")
    if info.token_for("YES") != market.yes_token_id or info.token_for("NO") != market.no_token_id:
        labels = ", ".join(sorted(info.tokens))
        return f"CLOB outcome labels ({labels}) do not map Yes/No to the catalog's YES/NO tokens"
    if info.neg_risk != market.neg_risk:
        return f"negRisk differs: CLOB nr={info.neg_risk}, catalog negRisk={market.neg_risk}"
    if not (_valid(info.fee_rate) and _valid(info.fee_exponent)):
        return f"CLOB fee data unusable (r={info.fee_rate!r}, e={info.fee_exponent!r})"
    return None


def merge_fee_schedule(market: Market, info: ClobMarketInfo) -> bool:
    """Set ``market``'s fee fields to a schedule that charges at least what the CLOB ``fd`` and
    the Gamma schedule each say, at every price. Returns True when a field changed.

    * The CLOB charges nothing (``fd`` absent, ``r == 0``): the market is left as it is - fee-free
      only if Gamma says so too; a Gamma fee, even an unusable schedule, is never dropped.
    * Gamma charges nothing: the CLOB schedule is adopted (Gamma under-reported).
    * Both charge: the larger rate with the smaller exponent (``(p(1-p))**e`` falls as e grows, so
      ``max(r) * (p(1-p))**min(e)`` bounds both schedules). An unusable Gamma exponent (see
      ``apab.polymarket.gamma.INVALID_FEE_EXPONENT``) or rate is replaced by the CLOB's value.
    """
    if not info.fee_rate > 0:
        return False
    before = (market.fees_enabled, market.fee_rate, market.fee_exponent, market.fee_taker_only)
    gamma_usable = _valid(market.fee_rate) and _valid(market.fee_exponent)
    if not market.fees_enabled:
        rate, exponent, taker_only = info.fee_rate, info.fee_exponent, info.fee_taker_only
    else:
        rate = max(market.fee_rate, info.fee_rate) if _valid(market.fee_rate) else info.fee_rate
        exponent = (min(market.fee_exponent, info.fee_exponent) if _valid(market.fee_exponent)
                    else info.fee_exponent)
        taker_only = market.fee_taker_only and info.fee_taker_only
    market.fees_enabled = True
    market.fee_rate, market.fee_exponent, market.fee_taker_only = rate, exponent, taker_only
    if (True, rate, exponent, taker_only) == before:
        return False
    # Filling in an unusable Gamma schedule is routine; Gamma charging less than the CLOB is not.
    level = logging.INFO if before[0] and not gamma_usable else logging.WARNING
    log.log(level, "market %s: fee schedule from CLOB fd (r=%g, e=%g) -> rate %g, exponent %g "
            "(catalog: fees_enabled=%s rate %g exponent %g)", market.condition_id, info.fee_rate,
            info.fee_exponent, rate, exponent, before[0], before[1], before[2])
    return True


def _by_condition(markets: Iterable[Market] | Mapping[str, Market]) -> dict[str, list[Market]]:
    items = markets.values() if isinstance(markets, Mapping) else markets
    grouped: dict[str, list[Market]] = {}
    for m in items:
        grouped.setdefault(m.condition_id, []).append(m)
    return grouped


def apply_market_infos(
    markets: Iterable[Market] | Mapping[str, Market],
    infos: Mapping[str, MarketInfoResult],
) -> dict[str, str]:
    """Apply CLOB records that were already fetched (the synchronous half of
    :func:`reconcile_markets`; logs nothing).

    ``infos`` maps condition ids to what fetching their record produced. A condition id with
    no entry, a failed fetch (an exception), no usable record (None) or a record that
    contradicts the catalog (:func:`market_info_problem`) is a problem; every object of every
    other condition id gets the merged fee schedule (:func:`merge_fee_schedule`, in place).
    Returns ``{condition_id: problem}`` for the markets that must NOT be traded (their fee
    fields are left untouched).
    """
    problems: dict[str, str] = {}
    for condition_id, group in _by_condition(markets).items():
        if condition_id not in infos:
            problems[condition_id] = NOT_CHECKED
            continue
        info = infos[condition_id]
        if isinstance(info, BaseException):
            problems[condition_id] = f"CLOB market info unavailable: {info}"
            continue
        if info is None:
            problems[condition_id] = "CLOB /clob-markets returned no usable record"
            continue
        problem = next((p for p in (market_info_problem(m, info) for m in group) if p is not None), None)
        if problem is not None:
            problems[condition_id] = problem
            continue
        for m in group:
            merge_fee_schedule(m, info)
    return problems


async def reconcile_markets(
    clob: MarketInfoSource,
    markets: Iterable[Market] | Mapping[str, Market],
    *,
    concurrency: int = DEFAULT_CONCURRENCY,
    log_problems: bool = True,
) -> dict[str, str]:
    """Check every market against its CLOB record and adopt the CLOB fee schedule (in place).

    Args:
        clob: a ``ClobPublicClient`` (or anything with a compatible ``get_market_info``).
        markets: catalog markets (or a mapping of them, e.g. keyed by condition id). Several
            objects with one condition id share one fetch and are all updated.
        concurrency: most ``/clob-markets`` requests in flight at once.
        log_problems: log a warning per market that must not be traded (a caller that reports
            the problems itself, like the monitor, turns this off; the summary line remains).

    Returns:
        ``{condition_id: problem}`` for the markets that must NOT be traded: the record could
        not be fetched or parsed (any error fails closed), or token ids / labels / negRisk
        disagree with the catalog. The fee fields of those markets are left untouched; every
        other market had its fee fields merged (``merge_fee_schedule``).
    """
    if concurrency < 1:
        raise ValueError("concurrency must be >= 1")
    grouped = _by_condition(markets)
    gate = asyncio.Semaphore(concurrency)
    infos: dict[str, MarketInfoResult] = {}

    async def fetch(condition_id: str) -> None:
        async with gate:
            try:
                infos[condition_id] = await clob.get_market_info(condition_id)
            except Exception as exc:  # ApiError, a malformed payload, a broken client: fail closed
                infos[condition_id] = exc

    await asyncio.gather(*(fetch(cid) for cid in grouped))
    problems = apply_market_infos([m for group in grouped.values() for m in group], infos)
    for condition_id, problem in sorted(problems.items()) if log_problems else ():
        log.warning("market %s must not be traded: %s", condition_id, problem)
    log.info("reconciled %d markets with the CLOB: %d must not be traded", len(grouped), len(problems))
    return problems
