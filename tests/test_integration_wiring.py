"""Integration wiring: the CLOB cross-check (``reconcile_markets``) in the monitor and the scan,
rules-change suspension at catalog sync and at monitor (re)load, YES/NO tokens of a market
sharing one WebSocket connection, and smaller cross-module details (fee-warning flood, risk
budget at limit prices, unrecorded exits, no new exits while stopping)."""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3

import httpx
import pytest
from test_e2e import (
    _OPEN_DBS,
    FakePolymarket,
    cid,
    clients,
    make_settings,
    monitor_for,
    open_db,
    raw_event,
    raw_market,
    seed,
    token,
    wait_until,
    write_config,
)
from test_exec_positions import BASKET, Env, Gateway
from test_risk import opp
from typer.testing import CliRunner

import apab.cli as cli
import apab.execution.positions as positions_mod
from apab.arb import ladders
from apab.config import GeneralSettings, RiskSettings, Settings
from apab.discovery.pipeline import rules_baseline
from apab.execution.positions import PARTIAL_EXIT_REASON
from apab.execution.risk import RiskManager
from apab.models import (
    BookSnapshot,
    Level,
    Position,
    PositionStatus,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    RelationshipStatus,
)
from apab.monitor import (
    MARKET_INFO_MAX_AGE_S,
    MARKET_INFO_RETRY_S,
    MARKET_INFO_TTL_S,
    MarketInfoCache,
    build_report,
    default_feed_factory,
    scan_once,
)
from apab.polymarket.books import OrderBookStore
from apab.polymarket.gamma import INVALID_FEE_EXPONENT, parse_market
from apab.polymarket.http import ApiError
from apab.storage.db import Database, utc_now_iso


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN_DBS:
        _OPEN_DBS.pop().close()


def clob_calls(fake: FakePolymarket) -> list[str]:
    return [c for c in fake.calls if "/clob-markets/" in c]


def exclusive_pair(db: Database, rid: str = "llm-ab") -> Relationship:
    """An LLM-style relationship over markets A and B (not a negRisk partition: rules-checked), with the
    baseline the pipeline records when it verifies one (an LLM row without it is suspended as legacy)."""
    rel = Relationship(rid, RelationshipKind.INTRA_EVENT, "A and B cannot both win",
                       [RelationshipMarket("A", cid("A")), RelationshipMarket("B", cid("B"))], ["not (A and B)"],
                       status=RelationshipStatus.ACTIVE, source="llm:test", approved_by="human",
                       approved_at=utc_now_iso())
    rel.verification.update(rules_baseline(db, rel))
    return rel


# ============================================================================ CLOB cross-check


async def test_markets_failing_the_clob_check_are_not_traded_and_are_listed(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    fake = FakePolymarket()
    yes, no = fake.market_info[cid("B")]["t"]
    fake.market_info[cid("B")]["t"] = [{"t": yes["t"], "o": "No"}, {"t": no["t"], "o": "Yes"}]  # labels swapped
    mon, _ = monitor_for(settings, db, fake)
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(lambda: mon.stats.evaluations > 0)
    problems = mon.status()["market_problems"]
    assert set(problems) == {cid("B")} and "labels" in problems[cid("B")]
    assert "untraded_markets=1" in mon.status_line()
    ev = mon.evaluators[rel.id]
    assert not ev.markets[cid("B")].tradeable and ev.markets[cid("A")].tradeable
    assert not {token("B-YES"), token("B-NO")} & mon.subscribed and len(mon.subscribed) == 4
    assert db.get_market(cid("B")).tradeable  # in memory only: the catalog keeps Gamma's view
    await asyncio.sleep(0.1)
    mon.stop()
    await task
    assert db.list_executions() == []  # without B the NO basket is no arbitrage


async def test_clob_fees_are_merged_and_reapplied_at_reload_without_new_requests(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    fake = FakePolymarket()
    fake.market_info[cid("A")]["fd"] = {"r": 0.07, "e": 1, "to": True}  # Gamma says fee-free
    mon, _ = monitor_for(settings, db, fake)
    await mon.reload()
    a = mon.evaluators[rel.id].markets[cid("A")]
    assert (a.fees_enabled, a.fee_rate, a.fee_exponent) == (True, 0.07, 1.0)
    assert mon.markets_by_token[token("A-NO")] is a  # the gateway prices fees on the same object
    fetched = clob_calls(fake)
    assert len(fetched) == 3  # A, B, C (the placeholder D is not tradeable: not checked)
    await mon.reload()
    again = mon.evaluators[rel.id].markets[cid("A")]
    assert again is not a and again.fee_rate == 0.07  # rebuilt from the database, re-applied
    assert clob_calls(fake) == fetched  # from the cache: no new requests within the TTL
    assert not db.get_market(cid("A")).fees_enabled
    await mon.clob.aclose()
    await mon.gamma.aclose()


class GatedMarketInfo:
    """A CLOB whose /clob-markets answers wait for ``release``."""

    def __init__(self, clob):
        self.clob = clob
        self.release = asyncio.Event()
        self.calls = 0

    async def get_market_info(self, condition_id):
        self.calls += 1
        await self.release.wait()
        return await self.clob.get_market_info(condition_id)


async def test_startup_waits_only_briefly_for_the_clob_check_then_trades_once_it_answers(tmp_path):
    settings, db, _ = seed(tmp_path)
    mon, feeds = monitor_for(settings, db, FakePolymarket(), reconcile_wait_s=0.05)
    gate = GatedMarketInfo(mon.clob)
    mon.market_info = MarketInfoCache(gate)
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(lambda: feeds and feeds[0].set_calls)  # the feed starts without the CLOB
    assert feeds[0].set_calls[0] == [] and gate.calls == 3
    assert set(mon.status()["market_problems"]) == {cid(x) for x in "ABC"}
    assert db.list_executions() == []
    gate.release.set()  # the records arrive in the background and wake a reload
    await wait_until(lambda: len(mon.subscribed) == 6)
    assert mon.status()["market_problems"] == {}
    await wait_until(lambda: db.list_positions(mode="paper"))  # the planted arbitrage is traded
    mon.stop()
    await task
    (execution,) = db.list_executions()
    assert json.loads(execution["detail"])["state_unknown"] is False


async def test_market_info_cache_ttl_retry_and_max_age():
    now = [0.0]

    class Clob:
        answer: object = "record"

        async def get_market_info(self, condition_id):
            if isinstance(self.answer, Exception):
                raise self.answer
            return self.answer

    clob = Clob()
    cache = MarketInfoCache(clob, clock=lambda: now[0])
    assert cache.due(["c"]) == ["c"] and cache.snapshot() == {}
    assert await cache.get_market_info("c") == "record"
    assert cache.due(["c"]) == [] and cache.snapshot() == {"c": "record"}
    now[0] = MARKET_INFO_TTL_S
    assert cache.due(["c"]) == ["c"]  # stale: fetch again
    clob.answer = ApiError(503, "unavailable")
    with pytest.raises(ApiError):
        await cache.get_market_info("c")
    assert cache.snapshot() == {"c": "record"}  # a failed refresh keeps the last good record
    assert cache.due(["c"]) == []  # ...and is retried only after MARKET_INFO_RETRY_S
    now[0] += MARKET_INFO_RETRY_S
    assert cache.due(["c"]) == ["c"]
    now[0] = MARKET_INFO_MAX_AGE_S + 1.0
    assert isinstance(cache.snapshot()["c"], ApiError)  # too old to trust: the error explains why
    assert (cache.answers, cache.failures) == (1, 1)


async def test_scan_excludes_markets_failing_the_clob_check(tmp_path):
    settings, db, _ = seed(tmp_path)
    fake = FakePolymarket()
    _, clob = clients(fake)
    assert len((await scan_once(settings, db, clob)).opportunities) == 1  # the planted NO basket
    del fake.market_info[cid("C")]  # /clob-markets answers 404
    result = await scan_once(settings, db, clob)
    await clob.aclose()
    assert set(result.excluded) == {cid("C")} and "no usable record" in result.excluded[cid("C")]
    assert result.opportunities == []  # the NO basket needs C


def test_scan_cli_says_which_markets_failed_the_clob_check(tmp_path, monkeypatch):
    settings, _, _ = seed(tmp_path)
    fake = FakePolymarket()
    del fake.market_info[cid("C")]
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", fake.transport())
    monkeypatch.setattr(cli, "CLIENT_KWARGS", {"max_attempts": 1})
    cfg = write_config(settings, tmp_path / "config.toml")
    res = CliRunner().invoke(cli.app, ["--config", str(cfg), "scan"], env={"COLUMNS": "250"})
    assert res.exit_code == 0, res.output
    assert f"market {cid('C')} not traded (CLOB check)" in res.output and "opportunities (0)" in res.output


async def test_both_books_of_a_market_share_one_feed_connection(tmp_path):
    settings, db, _ = seed(tmp_path)
    settings.polymarket.ws_max_assets_per_connection = 5  # odd: rounded down to 4
    mon, _ = monitor_for(settings, db, FakePolymarket())
    await mon.refresh_market_info()
    tokens = mon.load_relationships()
    feed = default_feed_factory(settings)(OrderBookStore(), lambda event: None)
    await feed.set_assets(mon._subscription_order(tokens))
    assert feed.stats()["connections"] == 2 and feed.stats()["assets"] == 6
    for x in "ABC":
        assert feed._shard_of[token(f"{x}-YES")] is feed._shard_of[token(f"{x}-NO")]
    await mon.clob.aclose()
    await mon.gamma.aclose()


# ============================================================================ rules changes


class AnswersClarifications(FakePolymarket):
    """Also answers Gamma's /market-clarifications as it does for a market without any: ``[]``
    (the monitor refreshes them at every reload; a failed refresh keeps the relationship out of
    trading)."""

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/market-clarifications":
            return httpx.Response(200, json=[])
        return super().handle(request)


async def test_monitor_reload_suspends_relationships_whose_rules_changed(tmp_path):
    settings, db, (partition,) = seed(tmp_path)
    db.save_relationship(exclusive_pair(db))
    mon, _ = monitor_for(settings, db, AnswersClarifications())
    await mon.reload()  # first look: the recorded baseline matches, nothing is suspended
    assert mon.trading_ids == {partition.id, "llm-ab"} and mon.stats.rules_suspended == 0
    a = db.get_market(cid("A"))
    a.description = "Resolves Yes if candidate A wins the runoff."  # a rules clarification
    db.upsert_markets([a])
    await mon.reload()
    assert mon.trading_ids == {partition.id} and mon.stats.rules_suspended == 1  # negRisk: not rules-checked
    stored = db.get_relationship("llm-ab")
    assert stored.status is RelationshipStatus.SUSPENDED
    assert stored.verification["status_notes"][-1]["note"] == "rules changed: A"
    await mon.clob.aclose()
    await mon.gamma.aclose()


class ChangingRules(FakePolymarket):
    """Serves market A with ``description`` as its rules once it is set."""

    description: str | None = None

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/events/keyset" and self.description:
            event = raw_event()
            event["markets"][0]["description"] = self.description
            return httpx.Response(200, json={"events": [event], "next_cursor": None})
        return super().handle(request)


def test_catalog_sync_suspends_relationships_whose_rules_changed_and_says_so(tmp_path, monkeypatch):
    fake = ChangingRules()
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", fake.transport())
    monkeypatch.setattr(cli, "CLIENT_KWARGS", {"max_attempts": 1})
    settings = make_settings(tmp_path)
    cfg = write_config(settings, tmp_path / "config.toml")
    runner = CliRunner()

    def apab(*args: str) -> str:
        res = runner.invoke(cli.app, ["--config", str(cfg), *args], env={"COLUMNS": "250"})
        assert res.exit_code == 0, res.output
        return res.output

    apab("init")
    apab("catalog", "sync")
    db = open_db(settings.general.db_path)
    db.save_relationship(exclusive_pair(db))
    out = apab("catalog", "sync")  # first check: the recorded baseline matches
    assert "suspended: " not in out and "legacy_fallback" in out
    fake.description = "Resolves Yes if candidate A wins the runoff."
    out = apab("catalog", "sync")
    assert "1 relationship(s) suspended: their logic may no longer hold" in out
    assert "  llm-ab: rules changed: A" in out  # each one with the reason it was suspended for
    assert db.get_relationship("llm-ab").status is RelationshipStatus.SUSPENDED
    out = apab("rel", "resume", "llm-ab")
    assert "note: llm-ab was suspended automatically" in out and "rules changed: A" in out
    out = apab("catalog", "sync")  # the person accepted the new rules
    assert "suspended: " not in out
    assert db.get_relationship("llm-ab").status is RelationshipStatus.ACTIVE


# ============================================================================ other follow-ups


def test_unusable_fee_schedule_is_warned_once_per_market(caplog):
    """A market skipped for its fee schedule is skipped at every evaluation: one warning."""
    bad, good = parse_market(raw_market("A")), parse_market(raw_market("B"))
    bad.fees_enabled, bad.fee_rate, bad.fee_exponent = True, 0.07, INVALID_FEE_EXPONENT
    rel = Relationship("r", RelationshipKind.NEGRISK_PARTITION, "t",
                       [RelationshipMarket("A", bad.condition_id), RelationshipMarket("B", good.condition_id)],
                       ["at_most_one(A, B)"])
    books = {t: BookSnapshot(t, (Level(0.4, 10),), (Level(0.5, 10),))
             for m in (bad, good) for t in (m.yes_token_id, m.no_token_id)}
    ladders._FEE_WARNED.clear()
    with caplog.at_level(logging.DEBUG, logger="apab.arb.ladders"):
        for _ in range(3):
            tokens = ladders.build_token_inputs(rel, {bad.condition_id: bad, good.condition_id: good}, books, Settings())
            assert {t.alias for t in tokens} == {"B"}
    skipped = [r for r in caplog.records if bad.condition_id in r.getMessage()]
    assert [r.levelno for r in skipped] == [logging.WARNING, logging.DEBUG, logging.DEBUG]


def test_risk_budget_bounds_the_spend_at_limit_prices(tmp_path):
    settings = Settings(general=GeneralSettings(data_dir=str(tmp_path)), risk=RiskSettings(max_cost_per_trade_usd=5.0))
    db = Database(":memory:")
    rm = RiskManager(settings, db, "paper")
    walked = opp(4.0, 6.5)
    assert rm.check_entry(walked).ok  # no limit-price cost known: the walked cost decides
    walked.cost_at_limits = 4.9
    assert rm.check_entry(walked).ok
    walked.cost_at_limits = 5.6  # every leg filling at its limit could spend more than the budget
    refused = rm.check_entry(walked)
    assert not refused.ok and "cost at limit prices 5.6000 exceeds budget 5.0000" in refused.reason
    walked.cost_at_limits = float("nan")
    assert not rm.check_entry(walked).ok
    db.close()


async def test_exit_whose_fills_cannot_be_recorded_trips_the_kill_switch(tmp_path, monkeypatch):
    env = Env(tmp_path)
    for x in "ABC":
        env.no_book(x, bids=[(0.75, 400)])  # selling the basket (225) beats holding it (200)
    first, second = env.position(BASKET, 190.0, 200.0), env.position(BASKET, 190.0, 200.0)

    def locked(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(env.db, "close_position", locked)
    monkeypatch.setattr(positions_mod, "DB_RETRY_DELAYS_S", (0.01, 0.01))  # retried, then given up
    gw = Gateway(env)
    msgs = await env.review(gw)
    assert "NOT RECORDED" in msgs[0] and msgs[-1].startswith("review stopped")
    assert env.settings.kill_switch_active() and "could not be recorded" in env.settings.kill_switch_path.read_text()
    assert len(gw.calls) == 3  # the first basket was sold; nothing more was sent
    assert env.db.get_position(first).status is PositionStatus.OPEN  # the database never took it...
    assert env.db.get_position(second).status is PositionStatus.OPEN  # ...and nothing else was touched
    pending, failed = env.pm.journal.entries()  # ...but the fills are in the journal
    assert (pending["event"], pending["kind"], failed["event"]) == ("pending", "exit", "failed")
    assert pending["key"] == failed["key"] and len(pending["result"]["fills"]) == 3


async def test_review_starts_no_new_exit_once_the_monitor_stops(tmp_path):
    env = Env(tmp_path)
    for x in "ABC":
        env.no_book(x, bids=[(0.75, 400)])
    first, second = env.position(BASKET, 190.0, 200.0), env.position(BASKET, 190.0, 200.0)
    stopping: list[bool] = []
    gw = Gateway(env, after={3: lambda: stopping.append(True)})  # shutdown starts during the first exit
    msgs = await env.pm.review(env.store, {"rel": env.ev}, gw, should_stop=lambda: bool(stopping))
    assert env.db.get_position(first).status is PositionStatus.CLOSED  # the exit in flight completes
    assert env.db.get_position(second).status is PositionStatus.OPEN and len(gw.calls) == 3
    assert msgs[-1] == "review stopped: shutting down"


def test_report_counts_realised_parts_of_positions_apart():
    db = Database(":memory:")
    whole = db.open_position(Position("r", "paper", {"t": 1.0}, 5.0, 6.0, utc_now_iso()))
    db.close_position(whole, 6.0, "resolved")  # a basket that closed: +1
    part = db.open_position(Position("r", "paper", {"t": 1.0}, 2.0, 3.0, utc_now_iso()))
    db.close_position(part, 3.0, f"{PARTIAL_EXIT_REASON} 7")  # profit realised from part of position 7: +1
    row = build_report(db)["positions"]["paper"]
    assert (row["closed"], row["wins"], row["losses"], row["realised_parts"]) == (1, 1, 0, 1)
    assert row["realized_pnl"] == pytest.approx(2.0)
    db.close()
