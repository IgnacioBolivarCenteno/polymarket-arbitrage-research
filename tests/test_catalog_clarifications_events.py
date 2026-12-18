"""The catalog sync's clarification refresh by EVENT: one request per event instead of
one per market, concurrent under the client's rate limiter, every event response checked (each
row names the event and a market) and a sample cross-checked against per-market requests; any
doubt falls back to per-market requests. Canned responses only."""

from __future__ import annotations

import asyncio
import logging

import httpx
import pytest

from apab.discovery.catalog import refresh_clarifications
from apab.models import Market
from apab.polymarket.gamma import GammaClient
from apab.polymarket.http import ApiError
from apab.storage.db import Database


def row(mid: str, eid: str | None, content: str, rid: int = 1) -> dict:
    r = {"id": rid, "marketId": int(mid), "content": content, "state": "success", "createdAt": "2026-11-05T12:00:00Z"}
    if eid is not None:
        r["eventId"] = int(eid)
    return r


class Fake:
    """Clarification rows per market (and so per event); records requests and the most in flight."""

    def __init__(self, rows: dict[str, list[dict]], events: dict[str, list[str]], *, delay: float = 0.0,
                 event_rows=None, fail_events: tuple[str, ...] = (), down: bool = False):
        self.rows, self.events, self.delay = rows, events, delay
        self.event_rows = event_rows  # eid -> rows to answer instead (a server that misbehaves)
        self.fail_events, self.down = set(fail_events), down
        self.market_calls: list[str] = []
        self.event_calls: list[str] = []
        self.in_flight = self.peak = 0

    async def _wait(self):
        self.in_flight += 1
        self.peak = max(self.peak, self.in_flight)
        await asyncio.sleep(self.delay)
        self.in_flight -= 1

    async def get_clarifications(self, market_ids):
        (mid,) = market_ids
        self.market_calls.append(mid)
        await self._wait()
        if self.down:
            raise ApiError(None, "down", "x")
        return list(self.rows.get(mid, []))

    async def get_event_clarifications(self, eid):
        self.event_calls.append(eid)
        await self._wait()
        if self.down or eid in self.fail_events:
            raise ApiError(503, "unavailable", "x")
        if self.event_rows is not None and eid in self.event_rows:
            return list(self.event_rows[eid])
        return [r for mid in self.events[eid] for r in self.rows.get(mid, [])]


@pytest.fixture
def world(tmp_path):
    """60 markets in 12 events (5 each); markets 1007 and 1031 have a clarification."""
    db = Database(tmp_path / "c.db")
    events: dict[str, list[str]] = {}
    markets = []
    for i in range(60):
        mid, eid = str(1000 + i), str(500 + i // 5)
        events.setdefault(eid, []).append(mid)
        markets.append(Market(condition_id=f"0x{i:02d}", question=f"q{i}", yes_token_id=f"y{i}", no_token_id=f"n{i}",
                              market_id=mid, event_id=eid))
    db.upsert_markets(markets)
    rows = {"1007": [row("1007", "501", "Only the scheduled meeting counts.")],
            "1031": [row("1031", "506", "Placeholder B is Alice.", rid=2)]}
    yield db, rows, events
    db.close()


async def test_one_request_per_event_concurrent_and_the_same_answers(world, caplog):
    db, rows, events = world
    ids = [f"0x{i:02d}" for i in range(60)]
    fake = Fake(rows, events, delay=0.01)
    with caplog.at_level(logging.INFO, logger="apab.discovery.catalog"):
        out = await refresh_clarifications(db, fake, by_event=True, condition_ids=ids, cross_check=3, concurrency=4)
    assert sorted(fake.event_calls) == sorted(events) and len(fake.event_calls) == 12
    # the cross-check: 3 markets one by one, those with clarifications first
    assert fake.market_calls[:2] and {"1007", "1031"} <= set(fake.market_calls) and len(fake.market_calls) == 3
    assert 1 < fake.peak <= 4
    assert out.checked == ids and out.changed == ["0x07", "0x31"] and out.failed == {}
    assert db.get_market("0x07").clarifications == ("2026-11-05: Only the scheduled meeting counts.",)
    assert db.get_market("0x31").clarifications == ("2026-11-05: Placeholder B is Alice.",)
    assert any("clarifications done: 60 of 60" in r.getMessage() for r in caplog.records)
    # the same answers market by market (and nothing changes the second time)
    again = await refresh_clarifications(db, Fake(rows, events), ids, by_event=False)
    assert again.checked == ids and again.changed == []


async def test_a_filter_the_server_ignores_falls_back_to_every_market(world):
    db, rows, events = world
    ids = [f"0x{i:02d}" for i in range(60)]
    # event 503 answers with another event's rows: the filter cannot be trusted at all
    fake = Fake(rows, events, event_rows={"503": [row("1007", "501", "x")]})
    out = await refresh_clarifications(db, fake, by_event=True, condition_ids=ids, cross_check=0, concurrency=1)
    assert len(fake.market_calls) == 60 and out.changed == ["0x07", "0x31"] and out.checked == ids


async def test_rows_without_their_event_or_a_disagreeing_sample_fall_back(world):
    db, rows, events = world
    ids = [f"0x{i:02d}" for i in range(60)]
    no_event = {**rows, "1031": [row("1031", None, "Placeholder B is Alice.", rid=2)]}
    fake = Fake(no_event, events)
    out = await refresh_clarifications(db, fake, by_event=True, condition_ids=ids, cross_check=0)
    assert len(fake.market_calls) == 60 and "0x31" in out.changed
    # an event filter that silently misses a market's clarification: the cross-check catches it
    fake = Fake(rows, events, event_rows={"506": []})  # 1031's row is not returned through its event
    out = await refresh_clarifications(db, fake, by_event=True, condition_ids=["0x30", "0x31", "0x32"], cross_check=5)
    assert out.changed == [] and out.checked == ["0x30", "0x31", "0x32"]  # stored already: nothing new
    db.set_market_clarifications("0x31", ())  # a NEW clarification the event filter would miss
    fake = Fake(rows, events, event_rows={"506": []})
    out = await refresh_clarifications(db, fake, by_event=True, condition_ids=["0x30", "0x31", "0x32"], cross_check=5)
    assert out.changed == ["0x31"]  # found one by one after the disagreement


async def test_a_failed_event_is_asked_market_by_market_and_a_dead_gamma_stops(world):
    db, rows, events = world
    ids = [f"0x{i:02d}" for i in range(60)]
    fake = Fake(rows, events, fail_events=("501",))
    out = await refresh_clarifications(db, fake, by_event=True, condition_ids=ids, cross_check=0, concurrency=2)
    assert sorted(fake.market_calls) == events["501"] and out.changed == ["0x07", "0x31"] and out.failed == {}
    dead = Fake(rows, events, down=True)
    out = await refresh_clarifications(db, dead, by_event=True, condition_ids=ids, cross_check=0, concurrency=2,
                                       max_consecutive_failures=3)
    assert len(dead.event_calls) + len(dead.market_calls) <= 3 + 2  # the streak stops it (2 already in flight)
    assert set(out.failed) == set(ids) and out.checked == []


async def test_the_gamma_client_asks_by_event_id():
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(dict(request.url.params))
        return httpx.Response(200, json=[row("1", "9", "c")])

    client = GammaClient("https://gamma.test", max_rps=0, transport=httpx.MockTransport(handler))
    try:
        assert await client.get_event_clarifications("9") == [row("1", "9", "c")]
    finally:
        await client.aclose()
    assert seen == [{"event_id": "9", "limit": "100", "offset": "0"}]
