"""Tests for apab.polymarket.gamma (parsers + GammaClient) and the shared ApiClient retry logic."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from apab.arb.detector import classify_settlement
from apab.arb.fees import FeeSchedule
from apab.arb.solver import Plan, TokenInput, TradeLeg
from apab.models import Outcome, Relationship, RelationshipKind, RelationshipMarket
from apab.polymarket.gamma import (
    INVALID_FEE_EXPONENT,
    MAX_NEG_RISK_FEE_BIPS,
    UNKNOWN_TAKER_DELAY_MS,
    GammaClient,
    GammaPaginationError,
    is_v2_position_id,
    normalize_version,
    parse_event,
    parse_market,
    taker_delay_ms,
)
from apab.polymarket.http import ApiError

FIXTURES = Path(__file__).parent / "fixtures"
BASE = "https://gamma.test"


def load(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


class FakeSleep:
    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


def make_client(handler, **kwargs: Any) -> tuple[GammaClient, FakeSleep]:
    sleep = FakeSleep()
    client = GammaClient(
        BASE, max_rps=0, transport=httpx.MockTransport(handler), sleep=sleep, rng=lambda: 0.0, **kwargs
    )
    return client, sleep


def by_title(markets):
    return {m.group_item_title: m for m in markets}


# ======================================================================================
# parse_event / parse_market - negRisk augmented event (v1)
# ======================================================================================


@pytest.fixture
def augmented_raw() -> dict:
    return load("gamma_event_negrisk_augmented.json")


def test_augmented_event_fields(augmented_raw):
    event, markets = parse_event(augmented_raw)
    assert event.event_id == "30829"
    assert event.slug == "democratic-presidential-nominee-2028"
    assert event.neg_risk and event.neg_risk_augmented
    assert event.neg_risk_market_id == augmented_raw["negRiskMarketID"]
    assert event.protocol_version == "v1"  # version null on legacy markets -> v1
    assert event.cumulative_markets is False
    assert event.liquidity == pytest.approx(812345.67)
    assert event.volume == pytest.approx(345678901.23)
    assert event.tags == ("Politics", "Elections")  # case-insensitive de-duplication
    # the undeployed market (conditionId "") is skipped, never guessed
    assert len(markets) == 5
    assert event.market_condition_ids == tuple(m.condition_id for m in markets)
    assert "" not in event.market_condition_ids


def test_string_encoded_arrays_and_v1_tokens(augmented_raw):
    _, markets = parse_event(augmented_raw)
    newsom = by_title(markets)["Gavin Newsom"]
    raw = augmented_raw["markets"][0]
    ids = json.loads(raw["clobTokenIds"])
    assert newsom.yes_token_id == ids[0] and newsom.no_token_id == ids[1]
    assert newsom.outcome_prices == (0.315, 0.685)
    assert newsom.condition_id == raw["conditionId"]
    assert newsom.market_id == "559650"
    assert newsom.question_id == raw["questionID"]
    assert newsom.neg_risk and newsom.neg_risk_market_id == raw["negRiskMarketID"]
    assert newsom.neg_risk_augmented and not newsom.is_other and not newsom.is_placeholder
    assert newsom.tick_size == 0.001 and newsom.min_order_size == 5.0
    assert newsom.fees_enabled is False and newsom.fee_rate == 0.0
    assert newsom.event_id == "30829" and newsom.event_title == "Democratic Presidential Nominee 2028"
    assert newsom.event_slug == "democratic-presidential-nominee-2028"
    assert newsom.end_date == "2028-11-07T12:00:00Z"
    assert newsom.description.startswith("This market will resolve")
    assert newsom.protocol_version == "v1"
    assert newsom.tags == ("Politics", "Elections")
    assert newsom.tradeable


def test_reversed_outcome_order_maps_by_label(augmented_raw):
    _, markets = parse_event(augmented_raw)
    whitmer = by_title(markets)["Gretchen Whitmer"]
    raw = augmented_raw["markets"][1]
    assert json.loads(raw["outcomes"]) == ["No", "Yes"]
    ids = json.loads(raw["clobTokenIds"])
    assert whitmer.yes_token_id == ids[1]
    assert whitmer.no_token_id == ids[0]
    assert whitmer.outcome_prices == (0.03, 0.97)  # (yes, no) regardless of wire order


def test_other_placeholder_and_closed_markets(augmented_raw):
    _, markets = parse_event(augmented_raw)
    m = by_title(markets)
    assert m["Other"].is_other and m["Other"].neg_risk_augmented and not m["Other"].is_placeholder
    person_a = m["Person A"]
    assert person_a.is_placeholder and not person_a.tradeable
    closed = m["Joe Manchin"]
    assert closed.closed and not closed.is_placeholder  # closed markets are never placeholders
    assert closed.resolution_status == "resolved"
    assert not closed.tradeable


def test_placeholder_detected_by_title_alone(augmented_raw):
    raw = copy.deepcopy(augmented_raw["markets"][0])
    raw["groupItemTitle"] = "Team B"
    assert parse_market(raw, augmented_raw).is_placeholder
    raw["groupItemTitle"] = "Team USA"  # a real name, not a placeholder pattern
    assert not parse_market(raw, augmented_raw).is_placeholder


def test_placeholder_heuristics_only_apply_to_augmented_events(augmented_raw):
    event = dict(augmented_raw, negRiskAugmented=False)
    raw = copy.deepcopy(augmented_raw["markets"][3])  # Person A, active false
    m = parse_market(raw, event)
    assert m is not None and not m.is_placeholder and not m.neg_risk_augmented


def test_augmented_requires_neg_risk_on_event(augmented_raw):
    event = dict(augmented_raw, enableNegRisk=False, negRisk=False)
    m = parse_market(augmented_raw["markets"][0], event)
    assert m is not None and not m.neg_risk_augmented
    # but an Other market always marks augmentation
    other = parse_market(augmented_raw["markets"][2], event)
    assert other is not None and other.neg_risk_augmented


def test_parse_market_uses_nested_events_when_no_event_given(augmented_raw):
    raw = copy.deepcopy(augmented_raw["markets"][0])
    raw["events"] = [{k: v for k, v in augmented_raw.items() if k != "markets"}]
    m = parse_market(raw)
    assert m is not None
    assert m.event_id == "30829" and m.neg_risk_augmented and m.tags == ("Politics", "Elections")
    bare = parse_market(augmented_raw["markets"][0])
    assert bare is not None and bare.event_id == "" and not bare.neg_risk_augmented


# ======================================================================================
# v2 markets and fees
# ======================================================================================


def test_v2_event_position_ids_and_fees():
    raw = load("gamma_event_v2_fees.json")
    event, markets = parse_event(raw)
    assert event.protocol_version == "v2"
    assert event.cumulative_markets is True
    assert event.liquidity == 10643.0 and event.volume == pytest.approx(176000.5)
    assert not event.neg_risk and event.neg_risk_market_id is None
    assert event.tags == ("Crypto", "Bitcoin")
    assert len(markets) == 2
    first, second = markets
    # positionIds as a real array
    assert (first.yes_token_id, first.no_token_id) == tuple(raw["markets"][0]["positionIds"])
    # positionIds as a JSON string
    assert (second.yes_token_id, second.no_token_id) == tuple(json.loads(raw["markets"][1]["positionIds"]))
    for m in markets:
        assert m.protocol_version == "v2"
        assert is_v2_position_id(m.yes_token_id) and is_v2_position_id(m.no_token_id)
        assert m.outcome_prices == (0.62, 0.38)  # ".62" style strings
        assert m.resolution_status == ""  # umaResolutionStatus null
        assert m.v2_resolution_status == "active"  # the normal V2 state: not a resolution
        assert not m.in_resolution
        assert m.neg_risk_market_id is None  # "" is not an id
    assert first.fees_enabled and first.fee_rate == 0.07 and first.fee_exponent == 1.0 and first.fee_taker_only
    assert first.tradeable
    # feesEnabled with feeSchedule null: never fee-free, and no guessed rate either - the fee
    # schedule is unusable (the market is skipped) until the CLOB fd supplies one
    assert second.fees_enabled and second.fee_exponent == INVALID_FEE_EXPONENT
    with pytest.raises(ValueError):
        FeeSchedule.for_market(second)


def test_fee_schedule_variants(augmented_raw):
    raw = copy.deepcopy(augmented_raw["markets"][0])
    raw["feesEnabled"] = False
    raw["feeSchedule"] = {"exponent": 2, "rate": 0.03, "takerOnly": False}
    m = parse_market(raw, augmented_raw)
    assert m.fees_enabled and m.fee_rate == 0.03 and m.fee_exponent == 2.0 and not m.fee_taker_only
    raw["feeSchedule"] = json.dumps({"rate": "0.04", "exponent": "0.5"})  # JSON-string schedule
    raw["feesEnabled"] = True
    m = parse_market(raw, augmented_raw)
    assert m.fee_rate == 0.04 and m.fee_exponent == 0.5 and m.fee_taker_only
    raw["feesEnabled"] = False
    raw["feeSchedule"] = None
    m = parse_market(raw, augmented_raw)
    assert not m.fees_enabled and m.fee_rate == 0.0


def test_v2_resolution_status_resolved_is_kept():
    raw = load("gamma_event_v2_fees.json")
    raw["markets"][0]["resolutionStatus"] = "resolved"
    _, markets = parse_event(raw)
    assert markets[0].v2_resolution_status == "resolved"
    assert markets[0].in_resolution and not markets[0].tradeable


# ======================================================================================
# fee schedules fail closed, taker delays, resolution status, negRiskFeeBips
# ======================================================================================


@pytest.mark.parametrize(
    "schedule",
    [
        {"rate": 0.07},  # a rate without exponent: assuming e=1 under-charges any real e < 1
        {"rate": 0.07, "exponent": None},
        {"rate": 0.07, "exponent": "abc"},
        {"rate": 0.07, "exponent": -1},
        json.dumps({"rate": "0.07"}),
    ],
)
def test_positive_rate_without_usable_exponent_is_unusable(augmented_raw, schedule):
    raw = dict(augmented_raw["markets"][0], feesEnabled=True, feeSchedule=schedule)
    m = parse_market(raw, augmented_raw)
    assert m is not None and m.fees_enabled and m.fee_rate == 0.07
    assert m.fee_exponent == INVALID_FEE_EXPONENT
    with pytest.raises(ValueError):
        FeeSchedule.for_market(m)  # every caller skips such a market rather than guess its fees


def test_rate_on_market_claiming_no_fees_still_needs_an_exponent(augmented_raw):
    raw = dict(augmented_raw["markets"][0], feesEnabled=False, feeSchedule={"rate": 0.05})
    m = parse_market(raw, augmented_raw)
    assert m.fees_enabled and m.fee_exponent == INVALID_FEE_EXPONENT


def test_complete_fee_schedules_stay_usable(augmented_raw):
    base = augmented_raw["markets"][0]
    flat = parse_market(dict(base, feesEnabled=True, feeSchedule={"rate": 0.05, "exponent": 0}), augmented_raw)
    assert FeeSchedule.for_market(flat).taker_fee_per_share(0.9) == pytest.approx(0.05)  # e=0: flat fee
    zero = parse_market(dict(base, feesEnabled=True, feeSchedule={"rate": 0}), augmented_raw)
    assert FeeSchedule.for_market(zero).is_zero  # a zero rate needs no exponent
    off = parse_market(dict(base, feesEnabled=False, feeSchedule=None), augmented_raw)
    assert not off.fees_enabled and FeeSchedule.for_market(off).is_zero


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        ({"takerDelayMs": 0, "secondsDelay": 3}, 3000),  # the new field at 0 must not hide the old one
        ({"takerDelayMs": 5000, "secondsDelay": 3}, 5000),
        ({"takerDelayMs": "250", "secondsDelay": None}, 250),
        ({"takerDelayMs": None, "secondsDelay": "0"}, 0),
        ({"takerDelayMs": 0, "secondsDelay": "soon"}, UNKNOWN_TAKER_DELAY_MS),
        ({"takerDelayMs": "soon", "secondsDelay": 0}, UNKNOWN_TAKER_DELAY_MS),
        ({"takerDelayMs": 0, "secondsDelay": -1}, UNKNOWN_TAKER_DELAY_MS),
        ({}, 0),
    ],
)
def test_taker_delay_is_the_largest_delay_field(fields, expected):
    assert taker_delay_ms(fields) == expected


def test_parse_market_taker_delay_uses_both_fields(augmented_raw):
    raw = dict(augmented_raw["markets"][0], takerDelayMs=0, secondsDelay=3)
    assert parse_market(raw, augmented_raw).taker_delay_ms == 3000


@pytest.mark.parametrize(
    ("uma", "v2", "in_resolution"),
    [
        (None, None, False),
        ("", "", False),
        ("requested", None, False),  # the normal UMA state from creation
        (None, "active", False),  # the normal V2 state
        ("requested", "active", False),
        ("requested", "resolved", True),  # the UMA status must not hide the V2 one
        (None, "inactive", True),
        ("Proposed", "active", True),
        ("disputed", None, True),
        ("resolved", "active", True),
    ],
)
def test_resolution_status_checks_both_fields(augmented_raw, uma, v2, in_resolution):
    raw = dict(augmented_raw["markets"][0], umaResolutionStatus=uma, resolutionStatus=v2)
    m = parse_market(raw, augmented_raw)
    assert m.resolution_status == (uma or "").lower()
    assert m.v2_resolution_status == (v2 or "").lower()
    assert m.in_resolution is in_resolution
    assert m.tradeable is (not in_resolution)


@pytest.mark.parametrize(
    ("event_value", "market_value", "expected"),
    [
        (None, None, 0),  # absent: no convert fee
        ("", " ", 0),
        (50, None, 50),
        ("75", None, 75),
        (50.0, None, 50),
        (None, 30, 30),
        (50, 20, 50),  # the larger of the market's and the event's value: neither hides the other
        (75, 0, 75),  # was 0: a market's explicit 0 hid the event's fee
        (20, 50, 50),
        (0, 0, 0),
        # present but invalid: the fee is unknown -> fail closed (was 0, i.e. "fee-free")
        ("abc", None, 10_000),
        (-5, None, 10_000),
        (12.5, None, 10_000),
        (20_000, None, 10_000),
        (True, None, 10_000),
        (None, "abc", 10_000),
        (50, -1, 10_000),
    ],
)
def test_neg_risk_fee_bips(augmented_raw, event_value, market_value, expected):
    event = dict(augmented_raw, negRiskFeeBips=event_value)
    raw = dict(augmented_raw["markets"][0], negRiskFeeBips=market_value)
    m = parse_market(raw, event)
    assert m.neg_risk_fee_bips == expected and type(m.neg_risk_fee_bips) is int


def test_parse_event_copies_neg_risk_fee_bips_to_markets(augmented_raw):
    _, markets = parse_event(dict(augmented_raw, negRiskFeeBips=100))
    assert markets and all(m.neg_risk_fee_bips == 100 for m in markets)
    _, markets = parse_event(augmented_raw)
    assert all(m.neg_risk_fee_bips == 0 for m in markets)
    _, markets = parse_event(dict(augmented_raw, negRiskFeeBips="12.5"))
    assert markets and all(m.neg_risk_fee_bips == MAX_NEG_RISK_FEE_BIPS for m in markets)


@pytest.mark.parametrize(("fee_bips", "settlement"), [(None, "convert"), (0, "convert"), (25, "resolution"),
                                                     ("abc", "resolution"), (12.5, "resolution")])
def test_invalid_neg_risk_fee_bips_is_never_a_fee_free_conversion(augmented_raw, fee_bips, settlement):
    """A NO basket on every question of a negRisk event is a CONVERT only when the event charges
    no convert fee; an unparseable fee must hold it to resolution like a known fee (read as 0,
    on-chain settlement would credit (n - 1) at once)."""
    event = dict(augmented_raw, negRiskFeeBips=fee_bips)
    parsed = (parse_market(r, event) for r in augmented_raw["markets"])
    markets = {m.condition_id: m for m in parsed if m is not None and m.tradeable and m.neg_risk}
    assert len(markets) >= 2
    aliases = {cid: f"M{i}" for i, cid in enumerate(markets)}
    rel = Relationship("r", RelationshipKind.NEGRISK_PARTITION, "t",
                       [RelationshipMarket(a, cid) for cid, a in aliases.items()],
                       [f"at_most_one({', '.join(aliases.values())})"])
    legs = [TradeLeg(TokenInput(m.no_token_id, aliases[cid], Outcome.NO, cid), "BUY", 10.0, 5.0, 0.5)
            for cid, m in markets.items()]
    plan = Plan(legs=legs, cost=5.0 * len(legs), proceeds=0.0, final_holdings={}, worst_case_payout=0.0,
                best_case_payout=0.0, worst_case_value=0.0, baseline_value=0.0, improvement=0.0,
                payout_by_world=None, solver_status="optimal")
    assert str(classify_settlement(rel, markets, plan)) == settlement


def test_mixed_versions_event_is_v1():
    raw = load("gamma_event_v2_fees.json")
    v1 = load("gamma_event_negrisk_augmented.json")["markets"][0]
    raw["markets"].append(v1)
    event, markets = parse_event(raw)
    assert event.protocol_version == "v1"
    assert len(markets) == 3


# ======================================================================================
# rejections
# ======================================================================================


@pytest.mark.parametrize("raw", load("gamma_markets_invalid.json"), ids=lambda r: r["_note"])
def test_invalid_markets_return_none(raw):
    assert parse_market(raw) is None


def test_missing_tradability_flags_fail_closed(augmented_raw):
    raw = copy.deepcopy(augmented_raw["markets"][0])
    del raw["acceptingOrders"], raw["enableOrderBook"], raw["orderPriceMinTickSize"], raw["orderMinSize"]
    m = parse_market(raw, augmented_raw)
    assert m is not None
    assert not m.accepting_orders and not m.enable_order_book and not m.tradeable
    assert m.tick_size == 0.01 and m.min_order_size == 5.0


def test_bad_outcome_prices_do_not_reject_market(augmented_raw):
    raw = copy.deepcopy(augmented_raw["markets"][0])
    raw["outcomePrices"] = "not json"
    m = parse_market(raw, augmented_raw)
    assert m is not None and m.outcome_prices is None


def test_parse_market_rejects_non_dict():
    assert parse_market(None) is None  # type: ignore[arg-type]
    assert parse_market([]) is None  # type: ignore[arg-type]


def test_parse_event_requires_id_and_tolerates_missing_markets():
    with pytest.raises(ValueError):
        parse_event({"title": "no id"})
    with pytest.raises(ValueError):
        parse_event("nope")  # type: ignore[arg-type]
    event, markets = parse_event({"id": 7, "title": "empty", "markets": None})
    assert event.event_id == "7" and markets == [] and event.market_condition_ids == ()


def test_normalize_version_and_v2_layout():
    assert normalize_version(None) == "v1"
    assert normalize_version("") == "v1"
    assert normalize_version("V2") == "v2"
    assert normalize_version("v3") is None
    assert normalize_version(2) is None
    v2 = (1 << 248) | (12345 << 120) | (2 << 104) | 1
    assert is_v2_position_id(str(v2))
    assert not is_v2_position_id(str(v2 | (1 << 50)))
    assert not is_v2_position_id("0")
    assert not is_v2_position_id("abc")


# ======================================================================================
# GammaClient - pagination
# ======================================================================================


async def test_keyset_pagination_over_three_pages():
    pages = [load(f"gamma_keyset_page{i}.json") for i in (1, 2, 3)]
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.url.path == "/events/keyset"
        cursor = request.url.params.get("after_cursor")
        idx = {None: 0, "MTAy": 1, "MTA0": 2}[cursor]
        return httpx.Response(200, json=pages[idx])

    client, _ = make_client(handler)
    events = [e async for e in client.iter_events(limit=2, tag_id=[2, 21], liquidity_min=1000)]
    await client.aclose()
    assert [e["id"] for e in events] == ["101", "102", "103", "104", "105"]
    assert len(requests) == 3
    assert client.legacy_fallbacks == 0
    for i, req in enumerate(requests):
        params = req.url.params
        assert params["closed"] == "false"
        assert params["limit"] == "2"
        assert params.get_list("tag_id") == ["2", "21"]  # repeated keys, re-sent on every page
        assert params["liquidity_min"] == "1000"
        assert "offset" not in params
        assert params.get("after_cursor") == [None, "MTAy", "MTA0"][i]
        assert req.headers["User-Agent"] == "apab/0.1"
    # every page parses
    for e in events:
        ev, ms = parse_event(e)
        assert len(ms) == 1 and ev.market_condition_ids


async def test_keyset_404_falls_back_to_legacy_offsets():
    events = [{"id": str(i), "title": f"e{i}"} for i in range(5)]
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == "/events/keyset":
            return httpx.Response(404, json={"error": "not found"})
        assert request.url.path == "/events"
        off, lim = int(request.url.params["offset"]), int(request.url.params["limit"])
        # simulate a shifted page: overlap one item that must be de-duplicated
        start = max(0, off - 1) if off else 0
        return httpx.Response(200, json=events[start : off + lim])

    client, _ = make_client(handler)
    got = [e["id"] async for e in client.iter_events(limit=2, closed=True)]
    await client.aclose()
    assert got == ["0", "1", "2", "3", "4"]
    assert client.legacy_fallbacks == 1  # a fallback listing is never taken as complete
    legacy = [r for r in seen if r.url.path == "/events"]
    # offset 4 still returns a full (overlapping) page, so one more empty page ends it
    assert [r.url.params["offset"] for r in legacy] == ["0", "2", "4", "6"]
    assert all(r.url.params["closed"] == "true" for r in legacy)


async def test_keyset_404_mid_pagination_raises():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("after_cursor"):
            return httpx.Response(404)
        return httpx.Response(200, json=load("gamma_keyset_page1.json"))

    client, _ = make_client(handler)
    got = []
    with pytest.raises(ApiError) as info:
        async for e in client.iter_events():
            got.append(e["id"])
    await client.aclose()
    assert info.value.status == 404
    assert got == ["101", "102"]


async def test_repeated_cursor_raises():
    page = load("gamma_keyset_page1.json")
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        body = copy.deepcopy(page)
        for i, e in enumerate(body["events"]):
            e["id"] = f"{calls['n']}-{i}"  # fresh ids, but the cursor never advances
        return httpx.Response(200, json=body)

    client, _ = make_client(handler)
    with pytest.raises(GammaPaginationError):
        _ = [e async for e in client.iter_events()]
    await client.aclose()
    assert calls["n"] == 2


async def test_cursor_ignored_bug_detected():
    """A server that ignores after_cursor returns page 1 again with a new cursor."""
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        body = load("gamma_keyset_page1.json")
        body["next_cursor"] = f"c{calls['n']}"
        return httpx.Response(200, json=body)

    client, _ = make_client(handler)
    got: list[str] = []
    with pytest.raises(GammaPaginationError):
        async for e in client.iter_events():
            got.append(e["id"])
    await client.aclose()
    assert got == ["101", "102"]  # duplicates never yielded


async def test_keyset_empty_page_with_cursor_does_not_end_listing():
    """An empty page (e.g. every row filtered out server-side) that still carries a cursor is
    skipped; only an absent next_cursor ends the listing."""
    pages = {
        None: {"events": [{"id": "1"}], "next_cursor": "c1"},
        "c1": {"events": [], "next_cursor": "c2"},
        "c2": {"events": [], "next_cursor": "c3"},
        "c3": {"events": [{"id": "2"}], "next_cursor": None},
    }
    client, _ = make_client(lambda r: httpx.Response(200, json=pages[r.url.params.get("after_cursor")]))
    got = [e["id"] async for e in client.iter_events(limit=1)]
    await client.aclose()
    assert got == ["1", "2"]


async def test_keyset_empty_pages_cannot_loop():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("after_cursor") is None:
            return httpx.Response(200, json={"events": [{"id": "1"}], "next_cursor": "c1"})
        return httpx.Response(200, json={"events": [], "next_cursor": "c1"})  # the cursor never moves

    client, _ = make_client(handler)
    with pytest.raises(GammaPaginationError):
        _ = [e async for e in client.iter_events()]
    await client.aclose()


async def test_legacy_offset_404_after_first_page_raises():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/events/keyset":
            return httpx.Response(404)
        if request.url.params["offset"] == "0":
            return httpx.Response(200, json=[{"id": "1"}, {"id": "2"}])
        return httpx.Response(404)  # the listing is truncated, not finished

    client, _ = make_client(handler)
    got: list[str] = []
    with pytest.raises(ApiError) as info:
        async for e in client.iter_events(limit=2):
            got.append(e["id"])
    await client.aclose()
    assert info.value.status == 404 and got == ["1", "2"]
    assert client.legacy_fallbacks == 1


async def test_unexpected_keyset_shape_raises():
    client, _ = make_client(lambda r: httpx.Response(200, json=[{"id": "1"}]))
    with pytest.raises(ApiError):
        _ = [e async for e in client.iter_events()]
    await client.aclose()


# ======================================================================================
# GammaClient - retries and errors (ApiClient behaviour)
# ======================================================================================


async def test_429_retry_then_success_honours_retry_after():
    responses = [
        httpx.Response(429, headers={"Retry-After": "3"}, text="slow down"),
        httpx.Response(503, text="unavailable"),
        httpx.Response(200, json={"id": "30829", "title": "x"}),
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        return responses.pop(0)

    client, sleep = make_client(handler)
    ev = await client.get_event("30829")
    await client.aclose()
    assert ev == {"id": "30829", "title": "x"}
    assert sleep.calls[0] == pytest.approx(3.0)  # Retry-After wins over the 0.5 s backoff
    assert sleep.calls[1] == pytest.approx(1.0)  # exponential: 0.5 * 2 (jitter rng = 0)
    assert not responses


async def test_retries_exhausted_raises_api_error():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(502, text="bad gateway")

    client, sleep = make_client(handler)
    with pytest.raises(ApiError) as info:
        await client.get_event("1")
    await client.aclose()
    assert info.value.status == 502 and "bad gateway" in info.value.body
    assert calls["n"] == 4 and len(sleep.calls) == 3
    assert sleep.calls == sorted(sleep.calls)


async def test_transport_error_is_retried():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            raise httpx.ConnectError("boom", request=request)
        return httpx.Response(200, json={"id": "1"})

    client, sleep = make_client(handler)
    assert await client.get_event("1") == {"id": "1"}
    await client.aclose()
    assert calls["n"] == 2 and len(sleep.calls) == 1


async def test_transport_errors_exhausted():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=request)

    client, _ = make_client(handler, max_attempts=2)
    with pytest.raises(ApiError) as info:
        await client.get_event("1")
    await client.aclose()
    assert info.value.status is None and "ReadTimeout" in info.value.body


async def test_4xx_raises_without_retry():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(400, json={"error": "offset is not allowed"})

    client, sleep = make_client(handler)
    with pytest.raises(ApiError) as info:
        _ = [e async for e in client.iter_events()]
    await client.aclose()
    assert info.value.status == 400 and "offset" in info.value.body
    assert calls["n"] == 1 and sleep.calls == []


async def test_invalid_json_raises():
    client, _ = make_client(lambda r: httpx.Response(200, text="<html>"))
    with pytest.raises(ApiError):
        await client.get_event("1")
    await client.aclose()


async def test_get_event_404_and_bad_shape():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/events/404":
            return httpx.Response(404, json={"error": "not found"})
        return httpx.Response(200, json=["not", "an", "object"])

    client, _ = make_client(handler)
    assert await client.get_event("404") is None
    with pytest.raises(ApiError):
        await client.get_event("2")
    await client.aclose()


# ======================================================================================
# GammaClient - markets and clarifications
# ======================================================================================


async def test_get_markets_by_condition_ids_chunks_and_repeats_keys():
    cids = [f"0x{i:064x}" for i in range(60)] + ["0x" + "0" * 64]  # last one duplicates id 0
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.url.path == "/markets/keyset"
        ids = request.url.params.get_list("condition_ids")
        return httpx.Response(200, json={"markets": [{"id": str(int(c, 16)), "conditionId": c} for c in ids]})

    client, _ = make_client(handler)
    markets = await client.get_markets(condition_ids=cids)
    await client.aclose()
    assert len(markets) == 60
    assert [len(r.url.params.get_list("condition_ids")) for r in requests] == [50, 10]
    assert all(r.url.params["closed"] == "any" for r in requests)
    assert all(r.url.params["limit"] == "100" for r in requests)


async def test_get_markets_caller_closed_and_limit_cap():
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"markets": [{"id": "1"}]})

    client, _ = make_client(handler)
    assert await client.get_markets(condition_ids=["0xabc"], closed=False, limit=500) == [{"id": "1"}]
    assert await client.get_markets(tag_id=5) == [{"id": "1"}]
    await client.aclose()
    assert requests[0].url.params["closed"] == "false"
    assert requests[0].url.params["limit"] == "100"
    assert "closed" not in requests[1].url.params and requests[1].url.params["tag_id"] == "5"


async def test_get_markets_legacy_fallback_drops_closed_any():
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == "/markets/keyset":
            return httpx.Response(404)
        return httpx.Response(200, json=[{"id": "9", "conditionId": "0xabc"}])

    client, _ = make_client(handler)
    assert await client.get_markets(condition_ids=["0xabc"]) == [{"id": "9", "conditionId": "0xabc"}]
    await client.aclose()
    legacy = requests[-1]
    assert legacy.url.path == "/markets" and "closed" not in legacy.url.params
    assert legacy.url.params.get_list("condition_ids") == ["0xabc"]


async def test_get_clarifications_pages_per_market():
    rows = [{"id": str(i), "marketId": "559660", "content": f"note {i}", "state": "success"} for i in range(130)]
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.url.path == "/market-clarifications"
        mid = request.url.params["market_id"]
        if mid == "wrapped":
            return httpx.Response(200, json={"data": [{"id": "w1", "marketId": "wrapped"}]})
        off, lim = int(request.url.params["offset"]), int(request.url.params["limit"])
        return httpx.Response(200, json=rows[off : off + lim])

    client, _ = make_client(handler)
    got = await client.get_clarifications(["559660", "wrapped", "559660"])  # a 404 raises: see test_round4_d1
    await client.aclose()
    assert len(got) == 131 and got[-1]["id"] == "w1"
    assert [r.url.params["offset"] for r in requests if r.url.params["market_id"] == "559660"] == ["0", "100"]
    assert all(r.url.params["limit"] == "100" for r in requests)


async def test_get_clarifications_bad_shape_raises():
    client, _ = make_client(lambda r: httpx.Response(200, json={"weird": 1}))
    with pytest.raises(ApiError):
        await client.get_clarifications(["1"])
    await client.aclose()


async def test_rate_limiter_is_applied_per_request():
    sleeps: list[float] = []
    now = {"t": 0.0}

    async def sleep(s: float) -> None:
        sleeps.append(s)
        now["t"] += s

    client = GammaClient(
        BASE, max_rps=2.0, transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"id": "1"})),
        sleep=sleep, clock=lambda: now["t"],
    )
    for _ in range(4):
        await client.get_event("1")
    await client.aclose()
    # bucket of 2 tokens at 2/s: two immediate calls, then 0.5 s waits
    assert sleeps == [pytest.approx(0.5), pytest.approx(0.5)]
