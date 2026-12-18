"""The model step's refresh of the relationship members' clarifications at its start
(``pipeline._refresh_members``): members the catalog sync checked recently are not asked again;
the others are asked at the sync's pace (an HTTP 429 waited out, not a failure), and what could
not be fetched is counted in markets and events."""

from __future__ import annotations

import time

import pytest

from apab.config import Settings
from apab.discovery import pipeline
from apab.discovery.llm import FakeBackend
from apab.discovery.pipeline import DiscoveryReport, _refresh_members, run_discovery, run_summary
from apab.models import Market
from apab.polymarket.http import ApiError
from apab.storage.db import Database

IDS = [f"0x{i:02d}" for i in range(12)]
HOUR_MS = 3_600_000


@pytest.fixture
def db(tmp_path, monkeypatch):
    """12 markets in 6 events (2 each), every one a relationship member."""
    d = Database(tmp_path / "m.db")
    d.upsert_markets([Market(condition_id=f"0x{i:02d}", question=f"q{i}", yes_token_id=f"y{i}", no_token_id=f"n{i}",
                             market_id=str(1000 + i), event_id=str(500 + i // 2)) for i in range(12)])
    monkeypatch.setattr(pipeline, "rules_checked_members", lambda db: list(IDS))
    yield d
    d.close()


class Limiter:
    rate = 1000.0  # (the run's own pace after a 429 is half of it: no slow test)


class Gamma:
    """``get_clarifications`` per Gamma market id; ``script``: market id -> errors raised first."""

    def __init__(self, script: dict[str, list[Exception]] | None = None) -> None:
        self.script = {k: list(v) for k, v in (script or {}).items()}
        self.requested: list[str] = []
        self.limiter = Limiter()

    async def get_clarifications(self, market_ids):
        (mid,) = market_ids
        self.requested.append(mid)
        errors = self.script.get(mid)
        if errors:
            raise errors.pop(0)
        return []


def too_many() -> ApiError:
    return ApiError(429, "Too Many Requests", "https://gamma.test/market-clarifications", retry_after=0.01)


def down() -> ApiError:
    return ApiError(503, "unavailable", "https://gamma.test/market-clarifications")


def now_ms() -> int:
    return int(time.time() * 1000)


async def test_members_the_sync_checked_recently_are_not_asked_again(db):
    db.set_clarification_checks({cid: now_ms() - 1 * HOUR_MS for cid in IDS})  # the sync, an hour before
    gamma, report = Gamma(), DiscoveryReport()
    await _refresh_members(db, Settings(), gamma, report)
    assert gamma.requested == [] and report.errors == []
    assert report.members_refresh == {"members": 12, "fresh": 12, "asked": 0, "fresh_h": 6.0}


async def test_only_the_stale_members_are_asked_and_their_checks_stored(db):
    old = now_ms() - 7 * HOUR_MS
    db.set_clarification_checks({**{cid: now_ms() for cid in IDS[:6]}, **{cid: old for cid in IDS[6:9]}})
    gamma, report = Gamma(), DiscoveryReport()
    await _refresh_members(db, Settings(), gamma, report)
    assert sorted(gamma.requested) == [str(1000 + i) for i in range(6, 12)]  # 3 stale, 3 never checked
    assert report.errors == []
    r = report.members_refresh
    assert (r["fresh"], r["asked"], r["checked"], r["not_fetched"]) == (6, 6, 6, 0)
    checks = db.clarification_checks(IDS)
    assert all(checks[cid] > old for cid in IDS[6:])  # (the next run within the age asks none)


async def test_an_age_of_zero_asks_every_member(db):
    db.set_clarification_checks({cid: now_ms() for cid in IDS})
    s = Settings()
    s.discovery.clarifications_fresh_h = 0.0
    gamma = Gamma()
    await _refresh_members(db, s, gamma, DiscoveryReport())
    assert len(gamma.requested) == 12


async def test_http_429_is_waited_out_as_the_sync_does(db):
    """Three 429s in a row must not take Gamma for down and mark every member left 'not fetched'."""
    gamma, report = Gamma({"1000": [too_many(), too_many(), too_many()]}), DiscoveryReport()
    await _refresh_members(db, Settings(), gamma, report)
    assert report.errors == [] and report.members_refresh["not_fetched"] == 0
    assert report.members_refresh["rate_limited"] == 3 and report.members_refresh["checked"] == 12


async def test_what_could_not_be_fetched_is_counted_in_markets_and_events(db):
    gamma, report = Gamma({"1000": [down()], "1002": [down()]}), DiscoveryReport()
    await _refresh_members(db, Settings(), gamma, report)
    (error,) = report.errors
    assert error.startswith("the clarifications of 2 market(s) in 2 event(s) could not be fetched "
                            "(HTTP 429: 0, budget: 0, other: 2; 10 of 12 asked fetched, 0 fresh not asked)")
    assert "member" not in error
    r = report.members_refresh
    assert (r["not_fetched"], r["not_fetched_events"], r["checked"]) == (2, 2, 10)


async def test_the_run_reports_the_refresh_in_its_summary(db):
    db.set_clarification_checks({cid: now_ms() for cid in IDS})
    be = FakeBackend({"propose": lambda s, p, sc: {"relationships": [], "notes": ""}, "verify": []})
    gamma = Gamma()
    rep = await run_discovery(db, Settings(), be, gamma=gamma, max_groups=0)
    assert gamma.requested == [] and not any("clarifications" in e for e in rep.errors)
    assert run_summary(rep)["members_refresh"]["fresh"] == 12
