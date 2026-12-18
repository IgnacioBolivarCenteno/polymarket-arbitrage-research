"""Catalog sync completeness: a listing that may be truncated must never retire anything.

Uses the real GammaClient over httpx.MockTransport (no network).
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable

import httpx
import pytest

from apab.config import Settings
from apab.discovery.catalog import sync_catalog
from apab.discovery.negrisk import build_negrisk_relationships
from apab.models import RelationshipStatus
from apab.polymarket.gamma import GammaClient
from apab.storage.db import Database

NR = "0x" + "ab" * 31 + "00"


def raw_market(i: int, *, neg_risk: bool = True) -> dict:
    return {
        "id": f"m{i}", "question": f"Candidate {i} wins?", "conditionId": f"0xc{i}", "outcomes": '["Yes","No"]',
        "negRisk": neg_risk, "negRiskMarketID": NR if neg_risk else None,
        "questionID": NR[:-2] + f"{i:02x}", "groupItemTitle": f"Cand {i}",
        "clobTokenIds": json.dumps([str(10**70 + 2 * i + 1), str(10**70 + 2 * i + 2)]),
        "acceptingOrders": True, "enableOrderBook": True, "active": True, "closed": False,
    }


EV_NR = {"id": "100", "title": "Who wins", "negRisk": True, "enableNegRisk": True, "negRiskMarketID": NR,
         "markets": [raw_market(1), raw_market(2), raw_market(3)]}
EV_X = {"id": "200", "title": "x", "markets": [raw_market(9, neg_risk=False)]}


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "catalog.db")
    yield d
    d.close()


def gamma_for(handler: Callable[[httpx.Request], httpx.Response]) -> GammaClient:
    return GammaClient("https://gamma.test", max_rps=0, transport=httpx.MockTransport(handler))


async def sync(db: Database, handler: Callable[[httpx.Request], httpx.Response]):
    gamma = gamma_for(handler)
    try:
        return await sync_catalog(db, gamma, page_limit=1)
    finally:
        await gamma.aclose()


def keyset(pages: dict[str | None, dict]) -> Callable[[httpx.Request], httpx.Response]:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/events/keyset"
        return httpx.Response(200, json=pages[request.url.params.get("after_cursor")])

    return handler


FULL = {None: {"events": [EV_X], "next_cursor": "c1"}, "c1": {"events": [EV_NR]}}


async def test_empty_page_with_cursor_does_not_retire_approved_partition(db):
    """Page 2 is empty but still has a cursor, page 3 holds the negRisk event. Stopping at the
    empty page would call the sync complete, retire the event's markets, and bring the
    human-approved partition back only as VERIFIED."""
    settings = Settings()
    assert (await sync(db, keyset(FULL))).complete
    (rel,) = build_negrisk_relationships(db, settings)
    db.set_relationship_status(rel.id, RelationshipStatus.ACTIVE, note="human approved")

    gap = {None: {"events": [EV_X], "next_cursor": "c1"}, "c1": {"events": [], "next_cursor": "c2"},
           "c2": {"events": [EV_NR]}}
    stats = await sync(db, keyset(gap))
    assert stats.complete and stats.events == 2
    assert (stats.retired_markets, stats.retired_events) == (0, 0)
    assert not db.get_event("100").closed and not db.get_market("0xc1").closed
    build_negrisk_relationships(db, settings)
    assert db.get_relationship(rel.id).status is RelationshipStatus.ACTIVE


async def test_legacy_fallback_listing_never_retires(db, caplog):
    assert (await sync(db, keyset(FULL))).complete

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/events/keyset":
            return httpx.Response(404)  # e.g. a transient 404 on page one
        assert request.url.path == "/events"
        # the offset listing skipped the negRisk event while paginating
        return httpx.Response(200, json=[EV_X] if request.url.params["offset"] == "0" else [])

    with caplog.at_level(logging.WARNING, logger="apab.discovery.catalog"):
        stats = await sync(db, handler)
    assert stats.legacy_fallback and not stats.complete
    assert stats.events == 1 and stats.retired_markets == 0 and stats.retired_events == 0
    assert any("offset" in e for e in stats.errors)
    assert not db.get_market("0xc1").closed and not db.get_event("100").closed
    assert "retirement of unlisted markets/events skipped" in caplog.text


async def test_legacy_offset_404_mid_listing_is_an_error(db):
    assert (await sync(db, keyset(FULL))).complete

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/events/keyset":
            return httpx.Response(404)
        return httpx.Response(200, json=[EV_X]) if request.url.params["offset"] == "0" else httpx.Response(404)

    stats = await sync(db, handler)
    assert not stats.complete and stats.retired_markets == 0
    assert any("404" in e for e in stats.errors)
    assert not db.get_market("0xc1").closed


async def test_complete_keyset_listing_still_retires(db):
    assert (await sync(db, keyset(FULL))).complete
    stats = await sync(db, keyset({None: {"events": [EV_X]}}))  # the negRisk event is really gone
    assert stats.complete and not stats.legacy_fallback
    assert (stats.retired_markets, stats.retired_events) == (3, 1)
    assert db.get_market("0xc1").closed and db.get_event("100").closed


async def test_empty_listing_is_not_complete(db):
    assert (await sync(db, keyset(FULL))).complete
    stats = await sync(db, keyset({None: {"events": []}}))
    assert not stats.complete and stats.errors and stats.retired_markets == 0
    assert not db.get_market("0xc1").closed
