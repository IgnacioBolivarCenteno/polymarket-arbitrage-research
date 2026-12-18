"""End to end: the observe runtime (``ObserveRuntime``) with the REAL observation store and
observer (``apab.observe``) on a temporary data directory; the feed, the CLOB and Gamma are
offline fakes. Opportunity -> window (samples, ladder, gate flags, verdict, traits, virtual
position when a VP hook is installed) -> gone; windows left open -> closed "restart" by the next
run; resolutions; nothing that trades is ever built or touched."""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from typer.testing import CliRunner

import apab.cli as cli
import apab.monitor as monitor_module
from apab.config import (
    ExecutionSettings,
    GeneralSettings,
    PolymarketSettings,
    Settings,
    StrategySettings,
)
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.monitor import ObserveRuntime, observe_db_path
from apab.observe.hooks import LandscapeHook, VPHook
from apab.polymarket.clob import ClobMarketInfo
from apab.storage.db import Database

END = (datetime.now(UTC) + timedelta(days=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
MARKETS = {"0xa1": ("101", "102"), "0xa2": ("103", "104"), "0xa3": ("105", "106")}  # cid -> (YES, NO)
RID = "nr-e2e"

_OPEN: list[Database] = []

# the sections of obs_sessions.settings (schema 9 added risk, evaluation and code)
SESSION_SETTINGS = {"observe", "strategy", "polymarket", "risk", "evaluation", "code"}


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN:
        _OPEN.pop().close()


def make_settings(tmp_path: Path, **observe) -> Settings:
    data = tmp_path / "data"
    return Settings(
        general=GeneralSettings(data_dir=str(data), db_path=str(data / "apab.db")),
        polymarket=PolymarketSettings(gamma_url="https://gamma.test", clob_url="https://clob.test",
                                      rest_resync_interval_s=1000.0),
        strategy=StrategySettings(min_roi=0.5),  # the probe plan (ROI ~11%) fails the real min_roi gate
        execution=ExecutionSettings(mode="paper"),
        observe={"sample_interval_s": 0.05, **observe},
    )


def seed(db: Database) -> None:
    db.upsert_events([Event(event_id="E1", slug="e1", title="Who wins?", neg_risk=True, liquidity=50_000.0,
                            volume=90_000.0, tags=("Politics",))])
    db.upsert_markets([Market(condition_id=c, question=f"Will {c} win?", yes_token_id=y, no_token_id=n,
                              event_id="E1", neg_risk=True, end_date=END, min_order_size=5.0)
                       for c, (y, n) in MARKETS.items()])
    aliases = [f"m{i}" for i in range(len(MARKETS))]
    db.save_relationship(Relationship(
        id=RID, kind=RelationshipKind.NEGRISK_PARTITION, title="Who wins?",
        markets=[RelationshipMarket(a, c) for a, c in zip(aliases, MARKETS, strict=True)],
        constraints=[f"exactly_one({', '.join(aliases)})"], status=RelationshipStatus.VERIFIED,
        verification={"event_id": "E1"}))


class FakeFeed:
    def __init__(self, store, on_event):
        self.store = store
        self.on_event = on_event
        self.assets: list[str] = []
        self.frames = 0

    async def set_assets(self, tokens) -> None:
        self.assets = list(tokens)

    def put(self, cid: str, ask: float, bid: float, size: float = 100.0) -> None:
        """YES book (bid, ask); the NO book mirrors it (NO ask = 1 - YES bid)."""
        yes, no = MARKETS[cid]
        self.frames += 1
        self.store.apply_snapshot(yes, [(bid, size)], [(ask, size)], min_order_size=5)
        self.store.apply_snapshot(no, [(round(1 - ask, 6), size)], [(round(1 - bid, 6), size)], min_order_size=5)

    def put_all(self, ask: float, bid: float) -> None:
        for cid in MARKETS:
            self.put(cid, ask, bid)

    async def run(self) -> None:
        while True:
            self.store.mark_feed_alive(self.assets)
            await asyncio.sleep(0.005)

    def stats(self) -> dict:
        return {"connected": 1, "connections": 1, "frames": self.frames,
                "shards": [{"index": 0, "assets": len(self.assets), "connected": True}]}


class FakeClob:
    def __init__(self):
        self.info_calls: list[str] = []

    async def get_market_info(self, cid: str) -> ClobMarketInfo | None:
        self.info_calls.append(cid)
        yes, no = MARKETS[cid]
        return ClobMarketInfo(condition_id=cid, tick_size=0.01, min_order_size=5.0, neg_risk=True, fee_rate=0.0,
                              fee_exponent=1.0, fee_taker_only=True, accepting_orders=True,
                              tokens={"YES": yes, "NO": no})

    async def get_books(self, tokens):
        return {}


class FakeGamma:
    def __init__(self):
        self.records: dict[str, dict] = {}
        self.calls: list[list[str]] = []

    def resolve(self, cid: str, yes: str, no: str) -> None:
        self.records[cid] = {"conditionId": cid, "closed": True, "outcomes": '["Yes", "No"]',
                             "outcomePrices": json.dumps([yes, no])}

    async def get_markets(self, *, condition_ids=(), **filters):
        self.calls.append(sorted(condition_ids))
        return [dict(self.records.get(c) or {"conditionId": c, "closed": False}) for c in condition_ids]


def build(tmp_path: Path, *, gamma: FakeGamma | None = None, clob: FakeClob | None = None, **kw) -> SimpleNamespace:
    settings = make_settings(tmp_path)
    db = Database(settings.general.db_path)
    _OPEN.append(db)
    if not db.list_relationships():
        seed(db)
    box = SimpleNamespace(settings=settings, db=db, feeds=[], gamma=gamma or FakeGamma(), clob=clob or FakeClob())

    def feed_factory(store, on_event):
        box.feeds.append(FakeFeed(store, on_event))
        return box.feeds[-1]

    params = dict(debounce_s=0.0, reload_interval_s=1000.0, resolution_interval_s=1000.0, status_interval_s=1000.0,
                  window_recheck_s=0.05, tick_interval_s=0.02)
    params.update(kw)
    # store_factory / observer_factory left out: apab.observe's ObservationStore and Observer
    box.rt = ObserveRuntime(settings, db, gamma=box.gamma, clob=box.clob, feed_factory=feed_factory, **params)
    return box


async def wait_for(cond, task: asyncio.Task, timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not cond():
        if task.done():
            task.result()
            raise AssertionError("the runtime stopped before the condition held")
        assert loop.time() < deadline, "timed out"
        await asyncio.sleep(0.01)


async def started(box: SimpleNamespace, task: asyncio.Task) -> None:
    """Running, with every market's CLOB record checked and applied."""
    rt = box.rt
    await wait_for(lambda: rt.observer is not None and box.feeds and RID in rt.evaluators
                   and len(rt.market_checks) == 3 and all(v is not None for v in rt.market_checks.values()), task)


def counter(box: SimpleNamespace, name: str) -> float:
    return box.rt.observer.counters().get(name, 0)


def rows(path: Path, sql: str, params=()) -> list[sqlite3.Row]:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def has_vp_hook(box: SimpleNamespace) -> bool:
    return type(box.rt.observer.vp) is not VPHook


# What the trading Monitor has and the observer must not (it derives from the trading-free core).
TRADING_PARTS = ("gateway", "executor", "risk", "positions", "journal", "trading_ids", "halted", "_init_trading",
                 "_setup_gateway", "_maybe_execute", "_execute_locked", "review_positions", "_check_journal",
                 "_trip_kill_switch", "refresh_member_clarifications", "_record", "_exec_lock")


@pytest.fixture
def no_trading(monkeypatch):
    """Every trading part raises if anything builds or calls it."""
    touched: list[str] = []

    def boom(name):
        def fail(*args, **kwargs):
            touched.append(name)
            raise AssertionError(f"observe mode touched {name}")
        return fail

    for name in ("PaperGateway", "Executor", "RiskManager", "PositionManager", "ExecutionJournal",
                 "kill_switch_unwritable", "journal_unwritable"):
        monkeypatch.setattr(monitor_module, name, boom(name))
    return touched


def assert_nothing_traded(box: SimpleNamespace, touched: list[str]) -> None:
    rt = box.rt
    assert touched == []
    # trading-free by construction: the observer has no trading parts or entry points at all
    assert not [name for name in TRADING_PARTS if hasattr(rt, name)]
    data = box.settings.data_path
    assert not (data / "KILL").exists() and not (data / "execution-journal.jsonl").exists()
    assert {p.name for p in data.iterdir()} <= {"apab.db", "apab.db-wal", "apab.db-shm", "observe.db",
                                                 "observe.db-wal", "observe.db-shm", "monitor.lock",
                                                 "observe"}  # status.json (apab.observe.status)


# ------------------------------------------------------------------------------------- tests


async def test_an_opportunity_is_recorded_from_open_to_gone_with_the_real_store_and_observer(tmp_path, no_trading):
    box = build(tmp_path)
    rt = box.rt
    task = asyncio.create_task(rt.run())
    await started(box, task)
    feed = box.feeds[0]
    # YES asks 0.30 x3 = 0.90 a set paying 1 (NO asks 0.75 x3 = 2.25 for 2: no basket there)
    feed.put_all(ask=0.30, bid=0.25)
    await wait_for(lambda: counter(box, "windows_open") == 1, task)
    vp_hook = has_vp_hook(box)
    landscape_hook = type(rt.observer.landscape) is not LandscapeHook
    feed.put("0xa1", ask=0.29, bid=0.25)  # a better price: the window is updated, a new sample
    await wait_for(lambda: counter(box, "samples") >= 2, task)
    # YES asks 0.36 x3 = 1.08 and NO asks 0.68 x3 = 2.04: no basket (the quick filter proves it)
    skips = counter(box, "quick_skips")
    feed.put_all(ask=0.36, bid=0.32)
    await wait_for(lambda: counter(box, "windows_closed") == 1, task)
    assert counter(box, "quick_skips") > skips
    assert counter(box, "windows_open") == 0 and counter(box, "windows_today") == 1
    status = rt.status()  # since the start: solver runs while the basket existed, quick skips after
    assert 0 < status["quick_skip_pct"] < 100 and status["windows_today"] == 1
    assert "qskip=" in rt.status_line()
    rt.stop()
    await asyncio.wait_for(task, 5)

    path = observe_db_path(box.settings)
    assert path == box.settings.data_path / "observe.db" and path.exists()
    (session,) = rows(path, "SELECT * FROM obs_sessions")
    assert session["end_reason"] == "stopped" and session["ended_ms"] >= session["started_ms"]
    assert set(json.loads(session["settings"])) == SESSION_SETTINGS
    assert json.loads(session["universe"])["relationships"] == 1
    counters = json.loads(session["counters"])
    assert counters["observer"]["windows_opened"] == 1 and counters["runtime"]["errors"] == {}
    assert counters["store"]["flush_errors"] == 0 and counters["store"]["dropped_bad_rows"] == 0
    (uni,) = rows(path, "SELECT * FROM obs_universe")
    assert (uni["relationship_id"], uni["stratum"], uni["k"], uni["event_id"]) == (RID, "top", 3, "E1")
    cached = {r["condition_id"]: json.loads(r["payload"]) for r in rows(path, "SELECT * FROM market_info")}
    assert set(cached) == set(MARKETS) and cached["0xa1"]["tokens"] == {"YES": "101", "NO": "102"}

    (w,) = rows(path, "SELECT * FROM obs_windows")
    assert (w["relationship_id"], w["k"], w["close_reason"]) == (RID, 3, "gone")
    assert w["opened_ms"] <= w["last_seen_ms"] <= w["closed_ms"] and w["observations"] >= 2
    assert w["basket_sig"] == "101,103,105" and w["basket_changes"] == 0
    # 100 shares of each YES (all the depth) for 90 USDC, paying 100
    assert w["open_cost"] == pytest.approx(90.0) and w["open_profit"] == pytest.approx(10.0)
    assert w["open_roi"] == pytest.approx(10 / 90) and w["peak_profit"] == pytest.approx(11.0)
    assert w["deadline_ms"] > w["opened_ms"]
    assert "min_roi" in json.loads(w["gate_failures"])
    assert w["strategy_ok"] == 0 and w["strategy_reason"]
    assert w["fee_checked"] == 1 and w["fee_info_age_s"] >= 0
    traits = json.loads(w["traits"])
    assert traits and "error" not in traits
    samples = rows(path, "SELECT * FROM obs_samples WHERE window_id = ? ORDER BY ts_ms", (w["id"],))
    assert len(samples) >= 2
    assert samples[0]["ts_ms"] == w["opened_ms"] and samples[0]["cost"] == pytest.approx(90.0)
    assert samples[-1]["ts_ms"] <= w["closed_ms"] and max(s["profit"] for s in samples) == pytest.approx(11.0)
    ladders = rows(path, "SELECT * FROM obs_ladders WHERE window_id = ?", (w["id"],))
    ladder = {e["budget"]: e for e in json.loads(ladders[0]["ladder"])}
    assert sorted(ladder) == sorted(box.settings.observe.ladder_usd)
    assert ladder[1000.0]["profit"] == pytest.approx(10.0) and ladder[1000.0]["legs"] == 3
    assert ladder[10.0]["cost"] is not None and ladder[10.0]["cost"] <= 10.0  # the minimum capital
    if vp_hook:  # agent C's virtual positions, when installed
        (vp,) = rows(path, "SELECT * FROM obs_vpositions")
        assert w["vp_id"] == vp["id"] and vp["basket_sig"] == w["basket_sig"]
        assert vp["closed_ms"] is None  # positions persist across runs
    if landscape_hook:  # the hour in progress is written at shutdown
        hours = rows(path, "SELECT * FROM obs_landscape WHERE relationship_id = ?", (RID,))
        assert sum(h["evaluations"] for h in hours) >= 3 and sum(h["opportunity_ms"] for h in hours) > 0
        assert min(h["min_gap_yes"] for h in hours) == pytest.approx(-0.11)  # YES asks 0.29 + 0.30 + 0.30 - 1
    assert_nothing_traded(box, no_trading)


async def test_windows_left_open_by_a_run_are_closed_restart_by_the_next_one(tmp_path, no_trading):
    first = build(tmp_path)
    task = asyncio.create_task(first.rt.run())
    await started(first, task)
    first.feeds[0].put_all(ask=0.30, bid=0.25)
    await wait_for(lambda: counter(first, "windows_open") == 1, task)
    await wait_for(lambda: first.rt.obs_store.pending_rows() == 0, task)
    first.rt.observer.close = lambda reason, now_ms: None  # a crash: the window is never closed
    first.rt.stop()
    await asyncio.wait_for(task, 5)
    path = observe_db_path(first.settings)
    (w,) = rows(path, "SELECT * FROM obs_windows")
    assert w["closed_ms"] is None and w["close_reason"] is None

    second = build(tmp_path)  # same data directory: the saved CLOB records are reused, not fetched again
    task = asyncio.create_task(second.rt.run())
    await wait_for(lambda: second.rt.observer is not None and second.feeds, task)
    assert second.rt.market_info.loaded == 3
    assert second.rt.observer.counters()["windows_restart_closed"] == 1
    await asyncio.sleep(0.1)
    assert second.clob.info_calls == []
    second.rt.stop()
    await asyncio.wait_for(task, 5)
    (w,) = rows(path, "SELECT * FROM obs_windows")
    assert w["close_reason"] == "restart" and w["closed_ms"] == w["last_seen_ms"]
    sessions = rows(path, "SELECT id, end_reason FROM obs_sessions ORDER BY id")
    assert [(s["id"], s["end_reason"]) for s in sessions] == [(1, "stopped"), (2, "stopped")]
    assert_nothing_traded(second, no_trading)


async def test_resolutions_close_the_window_and_reach_the_observer_without_touching_the_catalog(tmp_path, no_trading):
    box = build(tmp_path, resolution_interval_s=0.05)
    rt = box.rt
    task = asyncio.create_task(rt.run())
    await started(box, task)
    feed = box.feeds[0]
    feed.put_all(ask=0.30, bid=0.25)
    await wait_for(lambda: counter(box, "windows_open") == 1, task)
    heard: list[tuple] = []
    real = rt.observer.on_market_resolved

    def spy(cid, prices, now_ms):
        heard.append((cid, prices))
        real(cid, prices, now_ms)

    rt.observer.on_market_resolved = spy
    for cid, prices in (("0xa1", ("1", "0")), ("0xa2", ("0", "1")), ("0xa3", ("0", "1"))):
        box.gamma.resolve(cid, *prices)
    # the feed reports the first market resolved: the window holding it closes "excluded" at once
    feed.on_event({"event_type": "market_resolved", "market": "0xa1", "assets_ids": ["101", "102"]})
    assert ("0xa1", None) in heard
    await wait_for(lambda: counter(box, "windows_closed") == 1, task)
    for cid in ("0xa2", "0xa3"):
        yes, no = MARKETS[cid]
        feed.on_event({"event_type": "market_resolved", "market": cid, "assets_ids": [yes, no]})
    # Gamma's final prices reach the observer (and its virtual positions)
    await wait_for(lambda: {("0xa1", (1.0, 0.0)), ("0xa2", (0.0, 1.0)), ("0xa3", (0.0, 1.0))} <= set(heard), task)
    assert rt._pending_resolutions == set()
    rt.stop()
    await asyncio.wait_for(task, 5)
    path = observe_db_path(box.settings)
    (w,) = rows(path, "SELECT * FROM obs_windows")
    assert w["close_reason"] == "excluded"
    if has_vp_hook(box):  # every member resolved: the virtual position is closed with its payout
        (vp,) = rows(path, "SELECT * FROM obs_vpositions")
        assert vp["close_reason"] == "resolved" and vp["final_payout"] == pytest.approx(vp["guaranteed_payout"])
    assert all(not box.db.get_market(c).closed for c in MARKETS)  # in memory only: apab.db is never written
    assert all(m.closed for m in rt.markets_by_token.values())
    assert_nothing_traded(box, no_trading)


def test_cli_observe_records_into_observe_db_with_the_real_store(tmp_path, monkeypatch, no_trading):
    settings = make_settings(tmp_path)
    db = Database(settings.general.db_path)
    seed(db)
    db.close()
    cfg = tmp_path / "config.toml"
    cfg.write_text("".join(f"[{section}]\n" + "".join(f"{k} = {cli._toml_value(v)}\n" for k, v in values.items())
                           for section, values in settings.model_dump().items()))
    requests: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request.url.path)
        if request.url.path == "/time":
            return httpx.Response(200, json=1700000000)
        return httpx.Response(404, json={"error": "not found"})

    httpx_levels: list[int] = []

    def feed_factory(store, on_event):
        httpx_levels.append(logging.getLogger("httpx").getEffectiveLevel())
        return FakeFeed(store, on_event)

    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(handler))
    monkeypatch.setattr(cli, "CLIENT_KWARGS", {"max_attempts": 1})
    monkeypatch.setattr(cli, "FEED_FACTORY", feed_factory)
    before = logging.getLogger("httpx").level
    result = CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "--duration", "0.5"])
    assert result.exit_code == 0, result.output
    # at INFO, one line per REST request would flood a weeks-long log: httpx is quieted while observing
    assert httpx_levels == [logging.WARNING] and logging.getLogger("httpx").level == before
    path = observe_db_path(settings)
    (session,) = rows(path, "SELECT * FROM obs_sessions")
    assert session["end_reason"] == "duration"
    assert [r["relationship_id"] for r in rows(path, "SELECT * FROM obs_universe")] == [RID]
    assert "/time" in requests and no_trading == []
