"""The catalog sync's clarifications refresh under HTTP 429.

A rate-limit window of a few seconds must not end the night's refresh or mark the remaining
members as failed without a request (which would make the next night start with the same members
again). In the catalog sync's refresh: a 429 pauses the whole run once and the request is asked
again, the run goes on at half its pace, a time budget ends it cleanly ("budget"), and the members
never checked or checked longest ago come first. Fakes only: a scripted source, a virtual clock.
"""

from __future__ import annotations

import asyncio
import sqlite3
import time as time_module

import httpx
import pytest

from apab.config import DiscoverySettings
from apab.discovery.catalog import (
    RATE_LIMIT_MAX_PAUSES,
    CatalogStats,
    _refresh_member_clarifications,
    refresh_clarifications,
)
from apab.models import Market
from apab.polymarket.http import ApiClient, ApiError
from apab.storage.db import Database

T0 = 5000.0
WALL0 = 1_800_000_000_000


class Time:
    """The run's clock and sleep: a sleep moves the clock (one coroutine at a time: concurrency 1,
    or sleeps that end together)."""

    def __init__(self) -> None:
        self.now = T0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def wall_ms(self) -> int:
        return int(WALL0 + (self.now - T0) * 1000)

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(round(seconds, 3))
        until = self.now + max(0.0, seconds)
        await asyncio.sleep(0)  # (the others run up to their own wait first)
        self.now = max(self.now, until)


class Source:
    """Answers per event (and per market) from a script: ``answers`` is a list consumed one per
    request, each "ok", an exception to raise, or a callable; after the script: "ok"."""

    def __init__(self, time: Time, script=(), *, cost_s: float = 0.0, in_flight: bool = False) -> None:
        self.time, self.script, self.cost_s, self.in_flight = time, list(script), cost_s, in_flight
        self.calls: list[tuple[str, str, float]] = []  # (kind, id, clock)

    async def _answer(self, kind: str, ident: str) -> list[dict]:
        self.calls.append((kind, ident, round(self.time.now - T0, 3)))
        if self.in_flight:
            await asyncio.sleep(0)  # the answer comes after the other requests were sent
        self.time.now += self.cost_s
        step = self.script.pop(0) if self.script else "ok"
        if isinstance(step, BaseException):
            raise step
        return []

    async def get_clarifications(self, market_ids):
        return await self._answer("market", market_ids[0])

    async def get_event_clarifications(self, eid):
        return await self._answer("event", eid)


def too_many(retry_after: float | None = None) -> ApiError:
    return ApiError(429, "Too Many Requests", "https://gamma.test/market-clarifications", retry_after)


@pytest.fixture
def db(tmp_path):
    """12 markets in 6 events (2 each): 0x00, 0x01 in event 500, ..."""
    d = Database(tmp_path / "c.db")
    d.upsert_markets([Market(condition_id=f"0x{i:02d}", question=f"q{i}", yes_token_id=f"y{i}", no_token_id=f"n{i}",
                             market_id=str(1000 + i), event_id=str(500 + i // 2)) for i in range(12)])
    yield d
    d.close()


IDS = [f"0x{i:02d}" for i in range(12)]


async def run(db, source: Source, time: Time, **kw):
    kw.setdefault("by_event", True)
    kw.setdefault("cross_check", 0)
    kw.setdefault("concurrency", 1)
    return await refresh_clarifications(db, source, IDS, rate_limit_wait=True, track_checks=True, clock=time.clock,
                                        sleep=time.sleep, wall_ms=time.wall_ms, **kw)


async def test_a_429_pauses_the_run_and_the_request_is_asked_again(db):
    time = Time()
    source = Source(time, ["ok", too_many(), "ok"])
    out = await run(db, source, time)
    events = [i for _k, i, _t in source.calls]
    assert events[:4] == ["500", "501", "501", "502"]  # 501 answered 429: asked again after the pause
    assert [t for _k, _i, t in source.calls][:3] == [0.0, 0.0, 15.0]  # 15 s without a Retry-After
    assert out.failed == {} and out.checked == IDS
    assert (out.rate_limited, out.pauses, out.paused_s, out.stopped) == (1, 1, 15.0, None)


async def test_requests_in_flight_join_the_one_pause(db):
    """Three requests in flight meet the same limit: ONE pause (and one halving), each asked again."""
    time = Time()
    source = Source(time, [too_many(), too_many(), too_many()], in_flight=True)
    out = await run(db, source, time, concurrency=3)
    assert (out.rate_limited, out.pauses, out.paused_s) == (3, 1, 15.0)
    assert out.pace_per_s == 2.5 and out.failed == {} and out.checked == IDS
    first = [(i, t) for _k, i, t in source.calls[:3]]
    assert {i for i, _t in first} == {"500", "501", "502"} and {t for _i, t in first} == {0.0}
    again = [t for _k, _i, t in source.calls[3:6]]
    assert all(t >= 15.0 for t in again)  # nobody asked during the pause


async def test_the_server_s_retry_after_is_the_pause_and_the_wait_grows_without_one(db):
    time = Time()
    source = Source(time, [too_many(40.0), too_many(), too_many(), too_many(1000.0), "ok"])
    out = await run(db, source, time)
    pauses = [s for s in time.sleeps if s >= 15.0]
    assert pauses == [40.0, 15.0, 30.0, 300.0]  # Retry-After as given (at most 300 s); else 15 s doubling
    assert out.pauses == 4 and out.failed == {}


async def test_the_pace_halves_at_each_pause_and_has_a_floor(db):
    time = Time()
    source = Source(time, [too_many(1.0)] * 6)
    source.limiter = type("L", (), {"rate": 4.0})()  # the client's own pace: 4 a second
    out = await run(db, source, time, by_event=False)
    assert out.pauses == 6 and out.pace_per_s == 0.5  # 4 -> 2 -> 1 -> 0.5 -> 0.5 ...
    asked = [t for _k, _i, t in source.calls]
    apart = [round(b - a, 3) for a, b in zip(asked[6:], asked[7:], strict=False)]
    assert apart and all(d == 2.0 for d in apart)  # after the last pause: one request per 2 s
    assert out.failed == {} and out.checked == IDS


async def test_without_a_429_there_is_no_pace_of_the_run_s_own(db):
    time = Time()
    source = Source(time)
    out = await run(db, source, time)
    assert time.sleeps == [] and out.pace_per_s is None and (out.rate_limited, out.pauses) == (0, 0)


async def test_three_429_in_a_row_do_not_end_the_run_but_three_other_failures_do(db):
    time = Time()
    source = Source(time, [too_many(), too_many(), too_many(), too_many()])
    out = await run(db, source, time, max_consecutive_failures=3)
    assert out.failed == {} and out.checked == IDS and out.stopped is None
    # other failures keep the rule: an event that fails sends its markets one by one, and three
    # failed requests in a row end the run with everything left listed as failed
    time = Time()
    down = [ApiError(503, "unavailable", "x")] * 50
    out = await run(db, Source(time, down), time, max_consecutive_failures=3)
    assert set(out.failed) == set(IDS) and out.checked == [] and out.stopped == "failures"
    assert out.not_fetched() == {"429": 0, "budget": 0, "other": 12} and out.pauses == 0


async def test_a_429_that_never_ends_stops_the_run_as_429(db):
    time = Time()
    source = Source(time, [too_many(1.0)] * 500)
    out = await run(db, source, time)
    assert out.stopped == "429" and out.pauses == RATE_LIMIT_MAX_PAUSES
    assert out.not_fetched() == {"429": 12, "budget": 0, "other": 0} and out.checked == []


async def test_the_budget_ends_the_run_cleanly_with_budget(db):
    time = Time()
    source = Source(time, cost_s=30.0)  # every request takes 30 s
    out = await run(db, source, time, budget_s=100.0)
    assert [i for _k, i, _t in source.calls] == ["500", "501", "502", "503"]  # asked at 0, 30, 60, 90 s
    assert out.checked == IDS[:8] and out.stopped == "budget"
    assert set(out.failed) == set(IDS[8:]) and out.not_fetched() == {"429": 0, "budget": 4, "other": 0}
    assert all(why.startswith("budget:") for why in out.failed.values())
    assert db.get_market("0x09").clarifications == ()  # stored rules kept
    # a pause that would outlast the budget ends at the budget
    time = Time()
    out = await run(db, Source(time, [too_many(250.0)]), time, budget_s=100.0)
    assert time.sleeps == [100.0] and out.stopped == "budget" and out.not_fetched()["budget"] == 12
    assert out.rate_limited == 1


async def test_answers_received_are_cross_checked_past_the_budget_before_they_are_stored(db):
    time = Time()
    source = Source(time, cost_s=30.0)
    out = await run(db, source, time, budget_s=100.0, cross_check=2)
    kinds = [k for k, _i, _t in source.calls]
    assert kinds == ["event"] * 4 + ["market"] * 2  # the two checks ran although the budget was used up
    assert out.checked == IDS[:8] and out.not_fetched()["budget"] == 4


async def test_never_checked_then_the_oldest_check_come_first_and_the_time_is_written(db):
    hour = 3_600_000
    db.set_clarification_checks({"0x00": WALL0 - 2 * hour, "0x01": WALL0 - 2 * hour,  # event 500: 2 h ago
                                 "0x02": WALL0 - 50 * hour, "0x03": WALL0 - 1 * hour,  # event 501: its oldest 50 h
                                 "0x04": WALL0 - 9 * hour, "0x05": WALL0 - 9 * hour,  # event 502: 9 h
                                 "0x06": WALL0 - 3 * hour, "0x07": WALL0 - 3 * hour,  # event 503: 3 h
                                 "0x08": WALL0 - 4 * hour})  # event 504: 0x09 never; event 505: never
    time = Time()
    source = Source(time, cost_s=30.0)
    out = await run(db, source, time, budget_s=100.0)  # room for four events
    assert [i for _k, i, _t in source.calls] == ["504", "505", "501", "502"]  # never first, then 50 h, 9 h
    assert sorted(out.checked) == ["0x02", "0x03", "0x04", "0x05", "0x08", "0x09", "0x10", "0x11"]
    assert set(out.failed) == {"0x00", "0x01", "0x06", "0x07"}
    checks = db.clarification_checks(IDS)
    assert checks["0x00"] == WALL0 - 2 * hour  # not asked: its time stays
    assert all(checks[c] >= WALL0 for c in out.checked)  # asked: now, changed or not
    assert out.never_checked == 0 and out.oldest_check_age_h == pytest.approx(3.0, abs=0.1)
    # the next night starts with what this one left
    time2 = Time()
    time2.now += 86_400.0
    source2 = Source(time2, cost_s=30.0)
    await run(db, source2, time2, budget_s=50.0)
    assert [i for _k, i, _t in source2.calls] == ["503", "500"]


async def test_per_market_requests_follow_the_same_order(db):
    db.set_clarification_checks({c: WALL0 - 1000 for c in IDS if c not in ("0x07", "0x03")})
    db.set_clarification_checks({"0x05": WALL0 - 9_000_000})
    time = Time()
    source = Source(time)
    out = await run(db, source, time, by_event=False)
    assert [i for _k, i, _t in source.calls][:3] == ["1003", "1007", "1005"]  # never (as given), then the oldest
    assert out.checked == IDS  # the result keeps the given order


async def test_a_database_from_before_the_table_gets_it_and_everything_counts_as_never_checked(tmp_path):
    path = tmp_path / "old.db"
    d = Database(path)
    d.upsert_markets([Market(condition_id=f"0x{i:02d}", question=f"q{i}", yes_token_id=f"y{i}", no_token_id=f"n{i}",
                             market_id=str(1000 + i), event_id=str(500 + i // 2)) for i in range(12)])
    d.close()
    raw = sqlite3.connect(path)
    raw.execute("DROP TABLE market_clarification_checks")  # a database without the table
    raw.commit()
    raw.close()
    d = Database(path)  # the first open creates it
    try:
        assert d.clarification_checks(IDS) == {}
        time = Time()
        source = Source(time)
        out = await run(d, source, time)
        assert [i for _k, i, _t in source.calls] == ["500", "501", "502", "503", "504", "505"]  # by id, as before
        assert out.checked == IDS and out.never_checked == 0 and out.oldest_check_age_h == 0.0
        assert len(d.clarification_checks(IDS)) == 12
    finally:
        d.close()


async def test_the_small_refreshes_are_as_they_were(db):
    """Without the three switches (a reload, a discovery group, the verifier): a 429 is a failure
    of its market, three in a row end the run, nothing is paced, ordered or noted."""
    time = Time()
    source = Source(time, [too_many()] * 20)
    out = await refresh_clarifications(db, source, IDS, clock=time.clock, sleep=time.sleep, concurrency=1,
                                       max_consecutive_failures=3)
    assert len(source.calls) == 3 and time.sleeps == [] and set(out.failed) == set(IDS)
    assert out.not_fetched() == {"429": 3, "budget": 0, "other": 9}  # three asked and refused, the rest not asked
    assert (out.pauses, out.never_checked, out.oldest_check_age_h) == (0, None, None)
    assert db.clarification_checks(IDS) == {}
    ok = await refresh_clarifications(db, Source(time), IDS, clock=time.clock, sleep=time.sleep)
    assert ok.checked == IDS and db.clarification_checks(IDS) == {}


async def test_the_sync_s_warning_says_how_many_why_and_how_far_behind(db, monkeypatch):
    from apab.discovery import pipeline

    monkeypatch.setattr(pipeline, "rules_checked_members", lambda _db: list(IDS))
    db.set_clarification_checks({"0x10": int(time_module.time() * 1000) - 5 * 3_600_000})

    class Slow(Source):
        async def get_event_clarifications(self, eid):
            if len(self.calls) >= 2:
                raise ApiError(503, "unavailable", "x")
            return await self._answer("event", eid)

        async def get_clarifications(self, market_ids):
            self.calls.append(("market", market_ids[0], 0.0))
            raise ApiError(503, "unavailable", "x")

    stats = CatalogStats()
    await _refresh_member_clarifications(db, Slow(Time()), stats, budget_s=600.0)
    assert stats.clarifications is not None and len(stats.clarifications.checked) == 4
    (error,) = stats.errors
    assert error.startswith("clarifications of 8 relationship member(s) could not be fetched "
                            "(HTTP 429: 0, budget: 0, other: 8; 4 checked; oldest check 5.0 h ago, 7 never checked) - their rules "
                            "may have changed unseen, they are asked first at the next sync: ")
    summary = stats.clarifications.summary()
    assert summary["not_fetched_by"] == {"429": 0, "budget": 0, "other": 8}
    assert (summary["checked"], summary["not_fetched"], summary["never_checked"]) == (4, 8, 7)
    assert summary["oldest_check_age_h"] == pytest.approx(5.0, abs=0.05) and summary["stopped"] == "failures"


async def test_the_client_s_error_carries_the_retry_after_header():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"Retry-After": "42"}, text="slow down")

    async def no_sleep(_s: float) -> None:
        return None

    client = ApiClient("https://gamma.test", transport=httpx.MockTransport(handler), sleep=no_sleep, max_attempts=2)
    try:
        with pytest.raises(ApiError) as caught:
            await client.get_json("/market-clarifications")
    finally:
        await client.aclose()
    assert caught.value.status == 429 and caught.value.retry_after == 42.0
    assert ApiError(500, "x").retry_after is None


def test_the_budget_setting():
    assert DiscoverySettings().clarifications_budget_s == 1200.0
    assert DiscoverySettings(clarifications_budget_s=0).clarifications_budget_s == 0.0
    with pytest.raises(ValueError):
        DiscoverySettings(clarifications_budget_s=-1)


def test_the_daily_sync_step_reports_the_clarifications_and_passes_the_budget(tmp_path, monkeypatch):
    from apab.config import Settings
    from apab.daily import WARNING, run_daily
    from apab.discovery import catalog
    from apab.discovery.catalog import ClarificationRefresh

    seen: dict = {}

    async def fake_sync(db, gamma, **kw):
        seen.update(kw)
        stats = CatalogStats(events=3, markets=5)
        stats.clarifications = ClarificationRefresh(
            checked=["a", "b"], failed={"c": "budget: not asked", "d": "ApiError: HTTP 503"}, kinds={"c": "budget"},
            never_checked=1, oldest_check_age_h=30.5, stopped="budget", rate_limited=4, pauses=2, paused_s=45.0)
        stats.errors.append("clarifications of 2 relationship member(s) could not be fetched (...)")
        return stats

    class Gamma:
        async def aclose(self) -> None:
            return None

    monkeypatch.setattr(catalog, "sync_catalog", fake_sync)
    s = Settings()
    s.general.data_dir = str(tmp_path / "data")
    s.general.db_path = str(tmp_path / "data" / "apab.db")
    s.discovery.clarifications_budget_s = 77.0
    _code, rec = run_daily(s, only="sync", gamma_factory=lambda _s: Gamma())
    step = rec["steps"]["sync"]
    assert seen == {"clarifications_budget_s": 77.0}
    assert step["status"] == WARNING and "could not be fetched" in step["message"]  # a warning, as before
    assert step["summary"]["clarifications"] == {
        "checked": 2, "changed": 0, "not_fetched": 2, "not_fetched_by": {"429": 0, "budget": 1, "other": 1},
        "oldest_check_age_h": 30.5, "never_checked": 1, "rate_limited": 4, "pauses": 2, "paused_s": 45.0,
        "pace_per_s": None, "stopped": "budget", "seconds": 0.0}
