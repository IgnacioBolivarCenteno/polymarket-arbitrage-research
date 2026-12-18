"""Tests for apab.polymarket.clob and the shared http helpers (rate limiter, params, Retry-After)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from apab.models import Level
from apab.polymarket.clob import (
    BOOKS_CHUNK_SIZE,
    ClobPublicClient,
    parse_book,
    parse_market_info,
)
from apab.polymarket.http import ApiClient, ApiError, RateLimiter, encode_params, parse_retry_after

FIXTURES = Path(__file__).parent / "fixtures"
BASE = "https://clob.test"


def load(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


class FakeSleep:
    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


def make_client(handler, **kwargs: Any) -> ClobPublicClient:
    kwargs.setdefault("clock", lambda: 123.5)
    return ClobPublicClient(
        BASE, max_rps=0, transport=httpx.MockTransport(handler), sleep=FakeSleep(), rng=lambda: 0.0, **kwargs
    )


# ======================================================================================
# parse_book
# ======================================================================================


def test_parse_book_normalises_wire_order():
    raw = load("clob_book.json")
    book = parse_book(raw, received_mono=42.0)
    assert book.token_id == raw["asset_id"]
    # bids best (highest) first; ".30" parsed; size-0 level dropped; duplicate 0.313 merged
    assert book.bids == (Level(0.313, 20.0), Level(0.312, 120.0), Level(0.30, 50.0))
    # asks best (lowest) first; ".316" parsed; "0.000" size dropped
    assert book.asks == (Level(0.316, 10.0), Level(0.318, 75.0), Level(0.40, 200.0), Level(0.99, 1000.0))
    assert book.best_bid() == Level(0.313, 20.0) and book.best_ask() == Level(0.316, 10.0)
    assert book.exchange_ts_ms == 1757908892351 and isinstance(book.exchange_ts_ms, int)
    assert book.received_mono == 42.0
    assert book.tick_size == 0.001 and book.min_order_size == 5.0
    assert book.book_hash == raw["hash"]


def test_parse_book_wire_order_reversed_is_irrelevant():
    raw = load("clob_book.json")
    flipped = dict(raw, bids=list(reversed(raw["bids"])), asks=list(reversed(raw["asks"])))
    a, b = parse_book(raw, 0.0), parse_book(flipped, 0.0)
    assert a.bids == b.bids and a.asks == b.asks


def test_parse_book_empty_and_missing_optional_fields():
    book = parse_book({"asset_id": "123", "bids": [], "asks": None}, 1.0)
    assert book.bids == () and book.asks == ()
    assert book.exchange_ts_ms is None and book.tick_size is None
    assert book.min_order_size is None and book.book_hash is None


def test_parse_book_numeric_values_and_float_noise_merge():
    raw = {"asset_id": "9", "bids": [{"price": 0.1 + 0.2, "size": 1}, {"price": "0.3", "size": "2.5"}],
           "asks": [], "timestamp": 1700000000000}
    book = parse_book(raw, 0.0)
    assert book.bids == (Level(0.3, 3.5),)
    assert book.exchange_ts_ms == 1700000000000


@pytest.mark.parametrize(
    "raw",
    [
        {"bids": [], "asks": []},  # no asset_id
        {"asset_id": "1", "bids": [{"price": "abc", "size": "1"}]},
        {"asset_id": "1", "bids": [{"price": "0.5"}]},
        {"asset_id": "1", "asks": [{"price": "1.5", "size": "1"}]},
        {"asset_id": "1", "asks": [{"price": "0", "size": "1"}]},
        {"asset_id": "1", "asks": [{"price": "nan", "size": "1"}]},
        {"asset_id": "1", "asks": "0.5"},
        {"asset_id": "1", "asks": [["0.5", "1"]]},
        "not a book",
    ],
)
def test_parse_book_rejects_malformed(raw):
    with pytest.raises(ValueError):
        parse_book(raw, 0.0)


def test_parse_book_garbage_timestamp_is_none():
    assert parse_book({"asset_id": "1", "timestamp": "soon"}, 0.0).exchange_ts_ms is None


# ======================================================================================
# get_book / get_books
# ======================================================================================


async def test_get_book_ok_and_params():
    raw = load("clob_book.json")
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=raw)

    client = make_client(handler)
    book = await client.get_book(raw["asset_id"])
    await client.aclose()
    assert book is not None and book.received_mono == 123.5
    assert requests[0].url.path == "/book" and requests[0].url.params["token_id"] == raw["asset_id"]
    assert requests[0].headers["User-Agent"] == "apab/0.1"


async def test_get_book_404_mismatch_and_malformed_return_none():
    raw = load("clob_book.json")

    def handler(request: httpx.Request) -> httpx.Response:
        tid = request.url.params["token_id"]
        if tid == "missing":
            return httpx.Response(404, json={"error": "No orderbook exists for the requested token id"})
        if tid == "bad":
            return httpx.Response(200, json={"asset_id": "bad", "bids": [{"price": "x", "size": "1"}]})
        return httpx.Response(200, json=raw)  # always the same asset

    client = make_client(handler)
    assert await client.get_book("missing") is None
    assert await client.get_book("bad") is None
    assert await client.get_book("someone-else") is None
    await client.aclose()


async def test_get_book_4xx_raises():
    client = make_client(lambda r: httpx.Response(400, json={"error": "invalid token id"}))
    with pytest.raises(ApiError) as info:
        await client.get_book("x")
    await client.aclose()
    assert info.value.status == 400


async def test_get_books_posts_body_and_parses():
    books = load("clob_books.json")
    ids = [b["asset_id"] for b in books]
    bodies: list[Any] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST" and request.url.path == "/books"
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json=books + [{"asset_id": "999", "bids": [], "asks": []}, {"junk": 1}])

    client = make_client(handler)
    got = await client.get_books(ids + [ids[0]])  # duplicate request id is de-duplicated
    await client.aclose()
    assert bodies == [[{"token_id": ids[0]}, {"token_id": ids[1]}]]
    assert set(got) == set(ids)  # unrequested asset 999 and the malformed entry are dropped
    no_book = got[ids[1]]
    assert no_book.asks == (Level(0.687, 20.0), Level(0.688, 120.0))
    assert no_book.received_mono == 123.5


async def test_get_books_chunking():
    ids = [str(10**70 + i) for i in range(2 * BOOKS_CHUNK_SIZE + 20)]
    sizes: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        sizes.append(len(body))
        return httpx.Response(200, json=[{"asset_id": b["token_id"], "bids": [], "asks": []} for b in body])

    client = make_client(handler)
    got = await client.get_books(ids)
    await client.aclose()
    assert sizes == [50, 50, 20]
    assert set(got) == set(ids)


async def test_get_books_partial_failure_and_total_failure():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        body = json.loads(request.content)
        if body[0]["token_id"] == "1":
            return httpx.Response(400, json={"error": "too many"})
        return httpx.Response(200, json=[{"asset_id": b["token_id"]} for b in body])

    client = make_client(handler, books_chunk_size=2)
    got = await client.get_books(["1", "2", "3", "4"])
    assert set(got) == {"3", "4"}  # failing chunk skipped, the rest still delivered
    with pytest.raises(ApiError):
        await client.get_books(["1", "2"])  # every chunk failed
    assert await client.get_books([]) == {}
    await client.aclose()


async def test_get_books_unexpected_shape_and_404():
    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        if body[0]["token_id"] == "404":
            return httpx.Response(404)
        return httpx.Response(200, json={"books": []})

    client = make_client(handler)
    assert await client.get_books(["404"]) == {}
    assert await client.get_books(["x"]) == {}
    await client.aclose()


def test_books_chunk_size_validation():
    with pytest.raises(ValueError):
        make_client(lambda r: httpx.Response(200), books_chunk_size=0)


# ======================================================================================
# market info
# ======================================================================================


async def test_get_market_info_fee_market():
    raw = load("clob_market_info.json")
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(200, json=raw)

    client = make_client(handler)
    info = await client.get_market_info(raw["c"])
    await client.aclose()
    assert paths == [f"/clob-markets/{raw['c']}"]
    assert info is not None
    assert info.condition_id == raw["c"]
    assert info.tick_size == 0.01 and info.min_order_size == 5.0
    assert info.neg_risk is False  # nr omitted when false
    assert info.fee_rate == 0.07 and info.fee_exponent == 1.0 and info.fee_taker_only is True
    assert info.accepting_orders is True
    assert info.tokens == {"YES": raw["t"][0]["t"], "NO": raw["t"][1]["t"]}
    assert info.token_for("yes") == raw["t"][0]["t"]


def test_market_info_negrisk_without_fee():
    raw = load("clob_market_info_negrisk.json")
    info = parse_market_info(raw, raw["c"].upper().replace("0X", "0x"))  # case-insensitive id match
    assert info is not None
    assert info.neg_risk is True
    assert (info.fee_rate, info.fee_exponent, info.fee_taker_only) == (0.0, 1.0, True)  # fd absent
    assert info.tick_size == 0.001


@pytest.mark.parametrize(
    "mutate",
    [
        lambda r: r.pop("mts"),
        lambda r: r.update(mts=0),
        lambda r: r.update(t=[{"t": "1", "o": "Yes"}, {"t": "2", "o": "yes"}]),  # duplicate labels
        lambda r: r.update(t=[{"t": "1", "o": "Yes"}, {"t": "1", "o": "No"}]),  # duplicate ids
        lambda r: r.update(t=[{"t": "0xdead", "o": "Yes"}]),
        lambda r: r.update(t=[]),
        lambda r: r.update(fd={"r": "abc"}),
        lambda r: r.update(fd={"r": 0.05, "e": -1}),
        lambda r: r.update(fd={"r": -0.01, "e": 1}),
        lambda r: r.update(fd={"r": 0.05, "e": "abc"}),
        lambda r: r.update(fd="0.07"),
        lambda r: r.update(c="0xsomethingelse"),
    ],
)
def test_market_info_malformed_returns_none(mutate):
    raw = load("clob_market_info.json")
    cid = raw["c"]
    mutate(raw)
    assert parse_market_info(raw, cid) is None


def test_market_info_fee_exponent_zero_and_missing_rate():
    raw = load("clob_market_info.json")
    raw["fd"] = {"r": 0.05, "e": 0}  # e = 0 is a valid (flat) fee, not a malformed payload
    info = parse_market_info(raw)
    assert info is not None and (info.fee_rate, info.fee_exponent) == (0.05, 0.0)
    raw["fd"] = {"e": 1, "to": True}  # no rate: no fee (the SDKs read a missing r as 0 too)
    info = parse_market_info(raw)
    assert info is not None and info.fee_rate == 0.0


def test_market_info_defaults_and_flags():
    raw = load("clob_market_info.json")
    raw.pop("mos")
    raw["accepting_orders"] = False
    raw["nr"] = "false"
    raw["fd"] = {"r": "0.04"}
    info = parse_market_info(raw)
    assert info is not None
    assert info.min_order_size == 5.0 and info.accepting_orders is False and info.neg_risk is False
    # a missing e reads as 0 like in every official SDK: the largest fee r * (p(1-p))**e can be
    assert info.fee_rate == 0.04 and info.fee_exponent == 0.0 and info.fee_taker_only is True
    assert parse_market_info("nope") is None  # type: ignore[arg-type]


async def test_get_market_info_404():
    client = make_client(lambda r: httpx.Response(404))
    assert await client.get_market_info("0xabc") is None
    await client.aclose()


# ======================================================================================
# prices history / time
# ======================================================================================


async def test_prices_history():
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=load("clob_prices_history.json"))

    client = make_client(handler)
    points = await client.get_prices_history("777", interval="1d", fidelity_min=5)
    await client.aclose()
    params = requests[0].url.params
    assert requests[0].url.path == "/prices-history"
    assert (params["market"], params["interval"], params["fidelity"]) == ("777", "1d", "5")
    assert points == [(1761955200, 0.3), (1762041600, 0.31), (1762128000, 0.315)]


async def test_prices_history_empty_cases():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params["market"] == "404":
            return httpx.Response(404)
        return httpx.Response(200, json={"history": "nope"})

    client = make_client(handler)
    assert await client.get_prices_history("404") == []
    assert await client.get_prices_history("x") == []
    await client.aclose()


@pytest.mark.parametrize("payload", [1762128000, "1762128000", {"time": 1762128000}])
async def test_server_time(payload):
    client = make_client(lambda r: httpx.Response(200, json=payload))
    assert await client.server_time() == 1762128000
    await client.aclose()


async def test_server_time_garbage_raises():
    client = make_client(lambda r: httpx.Response(200, json={"weird": True}))
    with pytest.raises(ApiError):
        await client.server_time()
    await client.aclose()


# ======================================================================================
# shared http helpers
# ======================================================================================


async def test_rate_limiter_token_bucket():
    now = {"t": 0.0}
    sleeps: list[float] = []

    async def sleep(s: float) -> None:
        sleeps.append(s)
        now["t"] += s

    limiter = RateLimiter(4.0, burst=2, clock=lambda: now["t"], sleep=sleep)
    for _ in range(4):
        await limiter.acquire()
    assert sleeps == [pytest.approx(0.25), pytest.approx(0.25)]
    now["t"] += 10.0  # long idle: refills only up to the burst capacity
    sleeps.clear()
    for _ in range(3):
        await limiter.acquire()
    assert sleeps == [pytest.approx(0.25)]


async def test_rate_limiter_disabled_and_validation():
    limiter = RateLimiter(0)
    for _ in range(100):
        await limiter.acquire()
    with pytest.raises(ValueError):
        RateLimiter(1.0, burst=0.5)


def test_encode_params():
    assert encode_params({"a": [1, 2], "b": True, "c": None, "d": ("x",), "e": False, "f": "s"}) == [
        ("a", "1"), ("a", "2"), ("b", "true"), ("d", "x"), ("e", "false"), ("f", "s"),
    ]
    assert encode_params(None) == []


def test_parse_retry_after():
    now = datetime(2026, 11, 3, 12, 0, 0, tzinfo=UTC)
    assert parse_retry_after("2") == 2.0
    assert parse_retry_after("-5") == 0.0
    assert parse_retry_after("Tue, 03 Nov 2026 12:00:07 GMT", now=now) == pytest.approx(7.0)
    assert parse_retry_after("garbage") is None
    assert parse_retry_after(None) is None
    assert parse_retry_after("inf") is None


async def test_backoff_is_capped_and_retry_after_capped():
    sleep = FakeSleep()
    client = ApiClient(
        BASE, max_rps=0, sleep=sleep, rng=lambda: 1.0, max_attempts=4, backoff_base_s=1.0, backoff_max_s=3.0,
        transport=httpx.MockTransport(lambda r: httpx.Response(429, headers={"Retry-After": "3600"})),
    )
    with pytest.raises(ApiError) as info:
        await client.get_json("/x")
    await client.aclose()
    assert info.value.status == 429
    assert sleep.calls == [3.0, 3.0, 3.0]  # Retry-After and backoff both capped at backoff_max_s


async def test_post_json_sends_body_and_empty_body_is_none():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, content=b"")

    client = ApiClient(BASE, max_rps=0, transport=httpx.MockTransport(handler))
    assert await client.post_json("/echo", {"k": [1]}, params={"q": "1"}) is None
    await client.aclose()
    assert json.loads(seen[0].content) == {"k": [1]} and seen[0].url.params["q"] == "1"


def test_api_client_validation():
    with pytest.raises(ValueError):
        ApiClient(BASE, max_attempts=0)
