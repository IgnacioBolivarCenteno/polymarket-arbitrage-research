"""Tests for apab.polymarket.reconcile: Gamma vs CLOB /clob-markets cross-check and fee merge."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from apab.arb.fees import FeeSchedule
from apab.models import Market
from apab.polymarket.clob import ClobMarketInfo, ClobPublicClient
from apab.polymarket.gamma import INVALID_FEE_EXPONENT, parse_event
from apab.polymarket.http import ApiError
from apab.polymarket.reconcile import market_info_problem, merge_fee_schedule, reconcile_markets

FIXTURES = Path(__file__).parent / "fixtures"


def market(cid: str = "0xc1", *, yes: str = "11", no: str = "12", neg_risk: bool = False,
           fees_enabled: bool = False, rate: float = 0.0, exponent: float = 1.0) -> Market:
    return Market(condition_id=cid, question=f"q {cid}", yes_token_id=yes, no_token_id=no, neg_risk=neg_risk,
                  fees_enabled=fees_enabled, fee_rate=rate, fee_exponent=exponent)


def info(cid: str = "0xc1", *, tokens: dict[str, str] | None = None, neg_risk: bool = False,
         rate: float = 0.0, exponent: float = 1.0, taker_only: bool = True) -> ClobMarketInfo:
    return ClobMarketInfo(
        condition_id=cid, tick_size=0.01, min_order_size=5.0, neg_risk=neg_risk, fee_rate=rate,
        fee_exponent=exponent, fee_taker_only=taker_only, accepting_orders=True,
        tokens=tokens if tokens is not None else {"YES": "11", "NO": "12"},
    )


class FakeClob:
    """``get_market_info`` from a table: a ClobMarketInfo, None, or an exception to raise."""

    def __init__(self, table: dict[str, Any]) -> None:
        self.table = table
        self.calls: list[str] = []
        self.in_flight = 0
        self.max_in_flight = 0

    async def get_market_info(self, condition_id: str) -> ClobMarketInfo | None:
        self.calls.append(condition_id)
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        try:
            for _ in range(3):
                await asyncio.sleep(0)  # let the other fetches start
            value = self.table.get(condition_id)
            if isinstance(value, BaseException):
                raise value
            return value
        finally:
            self.in_flight -= 1


def fee(m: Market, price: float) -> float:
    return FeeSchedule.for_market(m).taker_fee_per_share(price)


# ======================================================================================
# fee merge
# ======================================================================================


async def test_clob_fee_on_market_gamma_calls_fee_free_is_adopted():
    """The finding's scenario: Gamma says no fees, CLOB fd r=0.07 e=1. Before reconciliation the
    4-leg NO basket at 0.70/0.75/0.78/0.76 looked like +0.01 per set; with the real fee it loses."""
    asks = {"0xa": 0.70, "0xb": 0.75, "0xc": 0.78, "0xd": 0.76}
    markets = [market(cid, yes=f"{i}1", no=f"{i}2", neg_risk=True) for i, cid in enumerate(asks)]
    clob = FakeClob({m.condition_id: info(m.condition_id, tokens={"YES": m.yes_token_id, "NO": m.no_token_id},
                                          neg_risk=True, rate=0.07, exponent=1.0) for m in markets})
    assert sum(fee(m, asks[m.condition_id]) for m in markets) == 0.0
    problems = await reconcile_markets(clob, markets)
    assert problems == {}
    for m in markets:
        assert m.fees_enabled and (m.fee_rate, m.fee_exponent) == (0.07, 1.0)
    fees = sum(fee(m, asks[m.condition_id]) for m in markets)
    assert fees == pytest.approx(0.07 * (0.21 + 0.1875 + 0.1716 + 0.1824))
    assert 3.0 - sum(asks.values()) - fees < 0  # the basket is now (correctly) a loser


@pytest.mark.parametrize(
    ("gamma", "clob", "expected"),
    [
        # Gamma rate without a usable exponent (unusable) -> the CLOB exponent fills it in
        (dict(fees_enabled=True, rate=0.07, exponent=INVALID_FEE_EXPONENT), (0.07, 0.5), (0.07, 0.5)),
        # feesEnabled with a null Gamma schedule (rate unknown) -> the CLOB schedule as is
        (dict(fees_enabled=True, rate=0.0, exponent=INVALID_FEE_EXPONENT), (0.04, 1.0), (0.04, 1.0)),
        # both known and different: larger rate, smaller exponent (>= both at every price)
        (dict(fees_enabled=True, rate=0.05, exponent=1.0), (0.07, 2.0), (0.07, 1.0)),
        (dict(fees_enabled=True, rate=0.07, exponent=2.0), (0.05, 1.0), (0.07, 1.0)),
        # a CLOB fd without e reads as e = 0 (flat fee): adopted as the smaller exponent
        (dict(fees_enabled=True, rate=0.07, exponent=1.0), (0.07, 0.0), (0.07, 0.0)),
        # Gamma explicitly zero-rated but enabled -> the CLOB rate wins
        (dict(fees_enabled=True, rate=0.0, exponent=1.0), (0.03, 1.0), (0.03, 1.0)),
    ],
)
def test_merge_is_conservative(gamma, clob, expected):
    m = market(**gamma)
    changed = merge_fee_schedule(m, info(rate=clob[0], exponent=clob[1]))
    assert changed
    assert m.fees_enabled and (m.fee_rate, m.fee_exponent) == expected
    merged = FeeSchedule.for_market(m)  # usable now
    for p in (0.05, 0.3, 0.5, 0.8, 0.97):
        assert merged.taker_fee_per_share(p) >= clob[0] * (p * (1 - p)) ** clob[1] - 1e-12
        if gamma["exponent"] >= 0:
            assert merged.taker_fee_per_share(p) >= gamma["rate"] * (p * (1 - p)) ** gamma["exponent"] - 1e-12


def test_clob_without_fee_never_drops_a_gamma_fee():
    charged = market(fees_enabled=True, rate=0.07, exponent=1.0)
    assert not merge_fee_schedule(charged, info(rate=0.0))
    assert (charged.fees_enabled, charged.fee_rate, charged.fee_exponent) == (True, 0.07, 1.0)
    free = market()
    assert not merge_fee_schedule(free, info(rate=0.0))
    assert not free.fees_enabled and FeeSchedule.for_market(free).is_zero  # fee-free only when both agree
    unusable = market(fees_enabled=True, rate=0.07, exponent=INVALID_FEE_EXPONENT)
    assert not merge_fee_schedule(unusable, info(rate=0.0))
    with pytest.raises(ValueError):
        FeeSchedule.for_market(unusable)  # still skipped: Gamma charges, but at an unknown exponent


def test_merge_is_idempotent_and_taker_only_is_conservative():
    m = market(fees_enabled=True, rate=0.05, exponent=1.0)
    assert merge_fee_schedule(m, info(rate=0.07, exponent=1.0, taker_only=False))
    assert not m.fee_taker_only
    assert not merge_fee_schedule(m, info(rate=0.07, exponent=1.0, taker_only=False))


# ======================================================================================
# identity checks
# ======================================================================================


@pytest.mark.parametrize(
    ("clob_info", "fragment"),
    [
        (info(tokens={"YES": "11", "NO": "99"}), "token ids differ"),
        (info(tokens={"YES": "11", "NO": "12", "MAYBE": "13"}), "token ids differ"),
        (info(tokens={"YES": "12", "NO": "11"}), "labels"),  # same ids, swapped labels
        (info(tokens={"UP": "11", "DOWN": "12"}), "labels"),
        (info(neg_risk=True), "negRisk"),
        (info(rate=float("nan")), "fee data unusable"),
        (info(rate=0.07, exponent=-1.0), "fee data unusable"),
    ],
)
def test_identity_mismatch_is_a_problem(clob_info, fragment):
    problem = market_info_problem(market(), clob_info)
    assert problem is not None and fragment in problem


def test_matching_identity_is_not_a_problem():
    assert market_info_problem(market(neg_risk=True), info(neg_risk=True)) is None
    assert market_info_problem(market(), info(tokens={"YES": "11", "NO": "12"})) is None


# ======================================================================================
# reconcile_markets
# ======================================================================================


async def test_reconcile_reports_untradeable_markets_and_leaves_their_fees_alone():
    markets = [
        market("0xok"),
        market("0xtok", fees_enabled=False),
        market("0xnr"),
        market("0xerr"),
        market("0xnone"),
        market("0xboom"),
    ]
    clob = FakeClob({
        "0xok": info("0xok", rate=0.04, exponent=1.0),
        "0xtok": info("0xtok", tokens={"YES": "11", "NO": "77"}, rate=0.07),
        "0xnr": info("0xnr", neg_risk=True),
        "0xerr": ApiError(503, "unavailable", "https://clob.test/clob-markets/0xerr"),
        "0xnone": None,  # 404 or malformed payload
        "0xboom": RuntimeError("client broke"),
    })
    problems = await reconcile_markets(clob, markets)
    assert set(problems) == {"0xtok", "0xnr", "0xerr", "0xnone", "0xboom"}
    assert "token ids differ" in problems["0xtok"]
    assert "negRisk" in problems["0xnr"]
    assert "503" in problems["0xerr"] and "client broke" in problems["0xboom"]
    ok, tok = markets[0], markets[1]
    assert ok.fees_enabled and ok.fee_rate == 0.04
    assert not tok.fees_enabled  # a market that must not be traded is not touched


async def test_reconcile_bounds_concurrency_and_fetches_each_condition_once():
    markets = [market(f"0x{i}") for i in range(20)]
    twin = market("0x3")  # a second object for the same condition id
    clob = FakeClob({m.condition_id: info(m.condition_id, rate=0.02) for m in markets})
    problems = await reconcile_markets(clob, {**{m.condition_id: m for m in markets}, "dup": twin}, concurrency=3)
    assert problems == {}
    assert sorted(clob.calls) == sorted(m.condition_id for m in markets)  # one fetch per condition id
    assert 1 < clob.max_in_flight <= 3
    assert twin.fee_rate == 0.02 and markets[3].fee_rate == 0.02


async def test_reconcile_rejects_bad_concurrency_and_handles_no_markets():
    with pytest.raises(ValueError):
        await reconcile_markets(FakeClob({}), [], concurrency=0)
    assert await reconcile_markets(FakeClob({}), []) == {}


async def test_reconcile_with_real_clob_client_and_gamma_markets():
    """Gamma v2 fixture markets against /clob-markets served through httpx.MockTransport."""
    _, (first, second) = parse_event(json.loads((FIXTURES / "gamma_event_v2_fees.json").read_text()))
    record = json.loads((FIXTURES / "clob_market_info.json").read_text())  # same market as `first`
    assert record["c"] == first.condition_id
    second_record = {
        "c": second.condition_id, "mts": 0.01, "mos": 5, "fd": {"r": 0.07, "e": 1, "to": True},
        "t": [{"t": second.yes_token_id, "o": "Yes"}, {"t": second.no_token_id, "o": "No"}],
    }
    payloads = {f"/clob-markets/{first.condition_id}": record, f"/clob-markets/{second.condition_id}": second_record}

    def handler(request: httpx.Request) -> httpx.Response:
        body = payloads.get(request.url.path)
        return httpx.Response(200, json=body) if body is not None else httpx.Response(404)

    clob = ClobPublicClient("https://clob.test", max_rps=0, transport=httpx.MockTransport(handler))
    try:
        with pytest.raises(ValueError):
            FeeSchedule.for_market(second)  # feesEnabled with a null Gamma schedule: unusable
        problems = await reconcile_markets(clob, [first, second, market("0xmissing")])
    finally:
        await clob.aclose()
    assert set(problems) == {"0xmissing"}
    assert (first.fee_rate, first.fee_exponent) == (0.07, 1.0)  # Gamma and CLOB agree
    assert (second.fee_rate, second.fee_exponent) == (0.07, 1.0)  # filled in from fd
    assert FeeSchedule.for_market(second).taker_fee_per_share(0.5) == pytest.approx(0.0175)
