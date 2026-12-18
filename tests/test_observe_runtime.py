"""Observe runtime end to end with fakes: universe load, dispatch to the observer, ticks and
flushes, window rechecks, the resolution job, the CLOB-record cache, gaps, graceful stop, the
single-instance lock, `apab observe` - and that nothing that trades is ever built or touched."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from typer.testing import CliRunner

import apab.cli as cli
import apab.monitor as monitor_module
from apab.config import ExecutionSettings, GeneralSettings, PolymarketSettings, Settings
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.monitor import (
    MONITOR_LOCK_FILENAME,
    MonitorAlreadyRunning,
    MonitorLock,
    ObserveRuntime,
    market_info_to_dict,
    observe_db_path,
)
from apab.polymarket.clob import ClobMarketInfo
from apab.storage.db import Database

END = (datetime.now(UTC) + timedelta(days=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
HOUR_MS = 3_600_000
# condition id -> (yes token, no token, event id, negRisk)
MARKETS = {
    "0xa1": ("101", "102", "E1", True), "0xa2": ("103", "104", "E1", True), "0xa3": ("105", "106", "E1", True),
    "0xb1": ("201", "202", "E2", True), "0xb2": ("203", "204", "E2", True),
    "0xc1": ("301", "302", "E3", False), "0xc2": ("303", "304", "E4", False),
}
LIQUIDITY = {"E1": 50_000.0, "E2": 5_000.0, "E3": 100.0, "E4": 200.0}

_OPEN_DBS: list[Database] = []

# the sections of obs_sessions.settings (schema 9 added risk, evaluation and code)
SESSION_SETTINGS = {"observe", "strategy", "polymarket", "risk", "evaluation", "code"}


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN_DBS:
        _OPEN_DBS.pop().close()


def now_ms() -> int:
    return int(datetime.now(UTC).timestamp() * 1000)


def make_settings(tmp_path: Path, mode: str = "paper", **observe) -> Settings:
    # These worlds keep a PROPOSED partition ("nr-proposed") outside the observed statuses (the
    # pre-protocol default); observe.statuses now defaults to proposed + verified + active.
    observe = {"statuses": ["verified", "active"], **observe}
    data = tmp_path / "data"
    return Settings(
        general=GeneralSettings(data_dir=str(data), db_path=str(data / "apab.db")),
        polymarket=PolymarketSettings(gamma_url="https://gamma.test", clob_url="https://clob.test",
                                      rest_resync_interval_s=1000.0),
        execution=ExecutionSettings(mode=mode),
        observe=observe,
    )


def partition(rid: str, eid: str, cids: list[str], func: str, status=RelationshipStatus.VERIFIED) -> Relationship:
    aliases = [f"m{i}" for i in range(len(cids))]
    return Relationship(id=rid, kind=RelationshipKind.NEGRISK_PARTITION, title=rid,
                        markets=[RelationshipMarket(a, c) for a, c in zip(aliases, cids, strict=True)],
                        constraints=[f"{func}({', '.join(aliases)})"], status=status,
                        verification={"event_id": eid})


def seed(db: Database) -> None:
    db.upsert_events([Event(event_id=e, slug=e, title=e, neg_risk=e in ("E1", "E2"), liquidity=liq, volume=liq * 2)
                      for e, liq in LIQUIDITY.items()])
    db.upsert_markets([Market(condition_id=c, question=f"q {c}", yes_token_id=y, no_token_id=n, event_id=e,
                              neg_risk=nr, end_date=END, min_order_size=5.0)
                       for c, (y, n, e, nr) in MARKETS.items()])
    db.save_relationship(partition("nr-big", "E1", ["0xa1", "0xa2", "0xa3"], "exactly_one"))
    db.save_relationship(partition("nr-small", "E2", ["0xb1", "0xb2"], "at_most_one"))
    db.save_relationship(partition("nr-proposed", "E2", ["0xb1", "0xb2"], "at_most_one",
                                   status=RelationshipStatus.PROPOSED))
    db.save_relationship(Relationship(id="x-ai", kind=RelationshipKind.CROSS_EVENT, title="x",
                                      markets=[RelationshipMarket("a", "0xc1"), RelationshipMarket("b", "0xc2")],
                                      constraints=["implies(a, b)"], status=RelationshipStatus.ACTIVE))


def clob_record(cid: str, *, wrong: bool = False) -> ClobMarketInfo:
    yes, no, _, nr = MARKETS[cid]
    return ClobMarketInfo(condition_id=cid, tick_size=0.01, min_order_size=5.0, neg_risk=nr, fee_rate=0.0,
                          fee_exponent=1.0, fee_taker_only=True, accepting_orders=True,
                          tokens={"YES": "999" if wrong else yes, "NO": no})


# ------------------------------------------------------------------------------------- fakes


class FakeFeed:
    def __init__(self, store, on_event):
        self.store = store
        self.on_event = on_event
        self.assets: list[str] = []
        self.set_calls: list[list[str]] = []
        self.connected = 1
        self.connections = 1
        self.frames = 0

    async def set_assets(self, tokens) -> None:
        self.assets = list(tokens)
        self.set_calls.append(list(self.assets))

    def push(self, token: str, bids, asks) -> None:
        self.frames += 1
        self.store.apply_snapshot(token, bids, asks, min_order_size=5)

    async def run(self) -> None:
        while True:
            self.store.mark_feed_alive(self.assets)
            await asyncio.sleep(0.005)

    def stats(self) -> dict:
        return {"connected": self.connected, "connections": self.connections, "frames": self.frames,
                "shards": [{"index": i, "assets": 10, "connected": i < self.connected}
                           for i in range(self.connections)]}


class FakeClob:
    def __init__(self, records: dict[str, ClobMarketInfo | None] | None = None):
        self.records = {c: clob_record(c) for c in MARKETS} if records is None else records
        self.info_calls: list[str] = []
        self.book_calls = 0

    async def get_market_info(self, cid: str) -> ClobMarketInfo | None:
        self.info_calls.append(cid)
        await asyncio.sleep(0)
        return self.records.get(cid)

    async def get_books(self, tokens):
        self.book_calls += 1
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


class FakeStore:
    def __init__(self, path, *, max_db_bytes=None, saved=None):
        self.path = path
        self.max_db_bytes = max_db_bytes
        self.sessions: dict[int, dict] = {}
        self.universe_calls: list[tuple] = []
        self.gaps: dict[int, dict] = {}
        self.saved: dict[str, tuple] = dict(saved or {})
        self.saves: list[str] = []
        self.flushes = 0
        self.closed = False

    def start_session(self, *, apab_version, settings, started_ms):
        sid = len(self.sessions) + 1
        self.sessions[sid] = {"version": apab_version, "settings": settings, "started_ms": started_ms}
        return sid

    def end_session(self, session_id, *, ended_ms, reason, counters):
        self.sessions[session_id].update(ended_ms=ended_ms, reason=reason, counters=counters)

    def record_universe(self, session_id, rows, loaded_ms, *, extra=None):
        self.universe_calls.append((session_id, rows, loaded_ms, extra))

    def open_gap(self, session_id, kind, start_ms, detail):
        gid = len(self.gaps) + 1
        self.gaps[gid] = {"kind": kind, "start_ms": start_ms, "end_ms": None, "detail": dict(detail)}
        return gid

    def close_gap(self, gap_id, end_ms, detail=None):
        self.gaps[gap_id]["end_ms"] = end_ms
        if detail is not None:
            self.gaps[gap_id]["detail"] = dict(detail)

    def load_market_infos(self, condition_ids=None):
        return {c: r for c, r in self.saved.items() if condition_ids is None or c in set(condition_ids)}

    def save_market_info(self, condition_id, fetched_ms, payload, error):
        self.saves.append(condition_id)
        self.saved[condition_id] = (fetched_ms, payload, error)

    def flush(self):
        self.flushes += 1

    def size_bytes(self):
        return 2_500_000

    def close(self):
        self.closed = True


class FakeObserver:
    def __init__(self, settings, db, store, *, session_id):
        self.session_id = session_id
        self.evaluators: dict = {}
        self.strata: dict = {}
        self.universe_calls = 0
        self.checks: dict | None = None
        self.checks_history: list[dict] = []
        self.observed: list[str] = []
        self.book_changes: list[str] = []
        self.ticks = 0
        self.recheck: set[str] = set()
        self.candidates: set[str] = set()
        self.resolved: list[tuple] = []
        self.closed: str | None = None
        self.fail_observe = False

    def set_universe(self, evaluators, strata, now_ms):
        self.evaluators, self.strata = dict(evaluators), dict(strata)
        self.universe_calls += 1

    def set_market_checks(self, mapping):
        self.checks = dict(mapping)
        self.checks_history.append(dict(mapping))

    def observe(self, rid, books, *, now_mono, now_ms):
        self.observed.append(rid)
        if self.fail_observe:
            raise RuntimeError("observer bug")

    def on_book_change(self, token_id, now_ms):
        self.book_changes.append(token_id)

    def tick(self, books, *, now_mono, now_ms):
        self.ticks += 1

    def recheck_ids(self):
        return set(self.recheck)

    def resolution_candidates(self, now_ms):
        return set(self.candidates)

    def on_market_resolved(self, condition_id, prices, now_ms):
        self.resolved.append((condition_id, prices))

    def counters(self):
        return {"windows_open": 2.0, "windows_today": 7.0, "vps_open": 3.0, "dropped_samples": 4.0}

    def close(self, reason, now_ms):
        self.closed = reason


def build(tmp_path: Path, *, saved=None, clob=None, mode: str = "paper", observe=None, **kw) -> SimpleNamespace:
    settings = make_settings(tmp_path, mode=mode, **(observe or {}))
    db = Database(settings.general.db_path)
    _OPEN_DBS.append(db)
    seed(db)
    box = SimpleNamespace(store=None, observer=None, feeds=[], settings=settings, db=db,
                          clob=clob or FakeClob(), gamma=FakeGamma())

    def store_factory(path, *, max_db_bytes):
        box.store = FakeStore(path, max_db_bytes=max_db_bytes, saved=saved)
        return box.store

    def observer_factory(settings, db, store, *, session_id):
        box.observer = FakeObserver(settings, db, store, session_id=session_id)
        return box.observer

    def feed_factory(store, on_event):
        feed = FakeFeed(store, on_event)
        box.feeds.append(feed)
        return feed

    params = dict(debounce_s=0.0, reload_interval_s=1000.0, resolution_interval_s=1000.0, status_interval_s=1000.0,
                  window_recheck_s=0.02, tick_interval_s=0.02)
    params.update(kw)
    box.rt = ObserveRuntime(settings, db, gamma=box.gamma, clob=box.clob, store_factory=store_factory,
                            observer_factory=observer_factory, feed_factory=feed_factory, **params)
    return box


async def wait_for(cond, task: asyncio.Task | None = None, timeout: float = 30.0) -> None:
    """Wait until ``cond()`` holds. ``timeout`` only bounds a hang: under CPU load (the full suite
    in parallel) a few seconds of real time are not enough, and no test relies on it."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not cond():
        if task is not None and task.done():
            task.result()
            raise AssertionError("the runtime stopped before the condition held")
        assert loop.time() < deadline, "timed out"
        await asyncio.sleep(0.01)


async def stop(box: SimpleNamespace, task: asyncio.Task) -> None:
    box.rt.stop()
    await asyncio.wait_for(task, 5)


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


# ------------------------------------------------------------------------------------- end to end


async def test_observes_the_universe_through_the_observer_and_never_trades(tmp_path, no_trading):
    box = build(tmp_path)
    rt = box.rt
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: box.observer is not None and box.observer.universe_calls and box.feeds, task)
    obs = box.observer
    # the universe: both partitions by liquidity, the LLM-style relationship in "ai"; proposed left out
    assert obs.strata == {"nr-big": "top", "nr-small": "top", "x-ai": "ai"}
    assert set(obs.evaluators) == set(rt.evaluators) == {"nr-big", "nr-small", "x-ai"}
    feed = box.feeds[0]
    assert sorted(feed.assets) == sorted(t for c, (y, n, _, _) in MARKETS.items() for t in (y, n))
    assert feed.assets[:2] == ["101", "102"]  # grouped by market, YES then NO
    rows = box.store.universe_calls[0][1]
    assert {r["relationship_id"]: r["stratum"] for r in rows} == obs.strata
    assert box.store.universe_calls[0][3]["skipped"] == {}
    assert set(box.store.sessions[1]["settings"]) == SESSION_SETTINGS
    assert box.store.max_db_bytes == 5_000_000_000
    assert box.store.path == observe_db_path(box.settings)
    # every relationship is evaluated once at start; a book change goes to the observer and its relationships
    await wait_for(lambda: {"nr-big", "nr-small", "x-ai"} <= set(obs.observed), task)
    before = obs.observed.count("nr-big")
    feed.push("103", [(0.30, 100)], [(0.32, 100)])
    await wait_for(lambda: obs.observed.count("nr-big") > before and "103" in obs.book_changes, task)
    assert rt.load._lag_seen >= 1  # the book change's lag to its evaluation was measured
    # relationships with an open window are re-evaluated without book changes
    obs.recheck = {"nr-small"}
    n = obs.observed.count("nr-small")
    await wait_for(lambda: obs.observed.count("nr-small") >= n + 3, task)
    # ticks and flushes about every tick interval
    await wait_for(lambda: obs.ticks >= 3 and box.store.flushes >= 3, task)
    line = rt.status_line()
    assert line.startswith("[observe] rels=3 markets=7 tokens=14 feed=1/1")
    assert "windows_open=2 windows_today=7 vps_open=3 db=2.5MB" in line
    assert "skipped_rels=0 dropped=4" in line
    await stop(box, task)
    # graceful stop: windows closed "stopped", session ended, store closed
    assert obs.closed == "stopped"
    session = box.store.sessions[1]
    assert session["reason"] == "stopped"
    assert session["counters"]["universe"]["strata"]["ai"]["relationships"] == 1
    assert session["counters"]["observer"]["vps_open"] == 3.0
    assert box.store.closed
    # nothing that trades exists, was built or was touched
    assert no_trading == []
    # trading-free by construction: the observer has no trading parts or entry points at all
    assert not [name for name in TRADING_PARTS if hasattr(rt, name)]
    data = box.settings.data_path
    assert not (data / "KILL").exists() and not (data / "execution-journal.jsonl").exists()
    assert rt.end_reason == "stopped"


async def test_duration_ends_the_session_and_observer_errors_never_stop_the_run(tmp_path, no_trading):
    box = build(tmp_path)
    task = asyncio.create_task(box.rt.run(duration_s=0.4))
    # (the feed is made after the first universe call: waiting for the observer alone raced it)
    await wait_for(lambda: box.observer is not None and box.observer.universe_calls and box.feeds, task)
    box.observer.fail_observe = True
    box.feeds[0].push("101", [(0.3, 10)], [(0.4, 10)])
    await asyncio.wait_for(task, 5)
    assert box.store.sessions[1]["reason"] == "duration"
    assert box.rt.stats.eval_errors >= 1
    assert box.rt.errors["observer observe"] >= 1
    assert box.store.sessions[1]["counters"]["runtime"]["errors"]["observer observe"] >= 1
    assert box.observer.closed == "stopped" and box.store.closed


async def test_resolution_job_sends_gamma_final_prices_and_feed_resolutions_to_the_observer(tmp_path, no_trading):
    box = build(tmp_path, resolution_interval_s=0.05)
    task = asyncio.create_task(box.rt.run())
    await wait_for(lambda: box.observer is not None and box.observer.universe_calls, task)
    obs = box.observer
    obs.candidates = {"0xa1", "0xb1"}
    box.gamma.resolve("0xa1", "1", "0")
    await wait_for(lambda: ("0xa1", (1.0, 0.0)) in obs.resolved, task)
    assert all(c != "0xb1" for c, _ in obs.resolved)  # not resolved yet: nothing sent
    assert box.rt.markets_by_token["101"].closed  # closed in memory...
    # the feed reports a resolution: the observer hears it at once, Gamma is asked for the prices
    box.gamma.resolve("0xa2", "0", "1")
    box.feeds[0].on_event({"event_type": "market_resolved", "market": "0xa2", "assets_ids": ["103", "104"]})
    assert ("0xa2", None) in obs.resolved
    await wait_for(lambda: ("0xa2", (0.0, 1.0)) in obs.resolved, task)
    assert any("0xa2" in call for call in box.gamma.calls)
    assert box.rt._pending_resolutions == set()
    await stop(box, task)
    # ...and never written to the catalog database
    assert not box.db.get_market("0xa1").closed and not box.db.get_market("0xa2").closed
    assert box.rt.stats.resolution_checks >= 2


async def test_clob_checks_use_the_saved_records_and_save_new_answers(tmp_path, no_trading):
    t = now_ms()
    saved = {
        "0xa1": (t - 1000, market_info_to_dict(clob_record("0xa1")), None),  # fresh: not fetched again
        "0xa2": (t - 48 * HOUR_MS, market_info_to_dict(clob_record("0xa2")), None),  # older than the TTL
        "0xb1": (t - 1000, market_info_to_dict(clob_record("0xb1", wrong=True)), None),  # contradicts the catalog
    }
    box = build(tmp_path, saved=saved)
    rt = box.rt
    task = asyncio.create_task(rt.run())
    # (the feed is built after the checks: wait for it too, the assertions below read it)
    await wait_for(lambda: box.observer is not None and box.observer.checks is not None and box.feeds, task)
    first = box.observer.checks_history[0]
    # never-checked markets are observed with Gamma's fees; the stale record is used meanwhile
    assert first["0xa1"] == t - 1000 and first["0xa2"] == t - 48 * HOUR_MS
    assert first["0xa3"] is None and first["0xb2"] is None
    assert "0xb1" not in first and "0xb1" in rt.market_problems
    assert "201" not in box.feeds[0].assets  # a contradicting record: not observed
    # fetch order: never checked first by event liquidity, then the oldest record
    # wait for the saves (each comes after its fetch's await), not for the calls: the five calls
    # can all have started before any of them answered
    await wait_for(lambda: len(box.store.saves) == 5, task)
    assert box.clob.info_calls == ["0xa3", "0xb2", "0xc2", "0xc1", "0xa2"]
    assert set(box.store.saves) == {"0xa3", "0xb2", "0xc2", "0xc1", "0xa2"}
    # the finished check wakes a reload that applies the new records
    await wait_for(lambda: box.observer.checks.get("0xa3") is not None, task)
    assert box.observer.checks["0xa2"] > t - HOUR_MS
    # (the reload is counted after it applied the records: wait for the count, do not race it)
    await wait_for(lambda: rt.stats.reloads >= 1, task)
    await stop(box, task)
    assert box.store.sessions[1]["counters"]["runtime"]["market_info"]["answers"] == 5


async def test_a_reload_picks_up_new_relationships_and_evaluates_them(tmp_path, no_trading):
    box = build(tmp_path, reload_interval_s=0.05)
    task = asyncio.create_task(box.rt.run())
    # (the feed is built after the first universe call: wait for it too)
    await wait_for(lambda: box.observer is not None and box.observer.universe_calls and box.feeds, task)
    box.feeds[0].on_event({"event_type": "market_resolved", "market": "0xb2", "assets_ids": ["203", "204"]})
    old = box.rt.evaluators["nr-small"]
    box.db.set_relationship_status("nr-proposed", RelationshipStatus.VERIFIED)
    await wait_for(lambda: "nr-proposed" in box.observer.strata, task)
    await wait_for(lambda: "nr-proposed" in box.observer.observed, task)
    # the reload rebuilt the markets from the catalog: the feed-reported resolution still holds
    assert box.rt.evaluators["nr-small"] is not old
    assert box.rt.evaluators["nr-small"].markets["0xb2"].closed
    assert box.rt.evaluators["nr-proposed"].markets["0xb2"].closed
    await stop(box, task)
    assert len(box.store.universe_calls) >= 2
    assert not box.db.get_market("0xb2").closed


# ------------------------------------------------------------------------------------- gaps


class Clocks:
    def __init__(self):
        self.mono = 1000.0
        self.wall = 1_700_000_000_000

    def advance(self, seconds: float, wall_seconds: float | None = None) -> None:
        self.mono += seconds
        self.wall += int((seconds if wall_seconds is None else wall_seconds) * 1000)


def gap_runtime(tmp_path) -> tuple[SimpleNamespace, Clocks]:
    clocks = Clocks()
    box = build(tmp_path, clock=lambda: clocks.mono, wall_ms=lambda: clocks.wall, tick_interval_s=1.0)
    rt = box.rt
    rt._open_session()
    rt.feed = FakeFeed(rt.store, rt._on_feed_event)
    return box, clocks


def gaps(box, kind):
    return [g for g in box.store.gaps.values() if g["kind"] == kind]


def test_feed_down_gap_opens_when_a_connection_drops_and_closes_when_it_is_back(tmp_path):
    box, clocks = gap_runtime(tmp_path)
    rt, feed = box.rt, box.rt.feed
    feed.connections, feed.connected = 2, 0  # still connecting at start: no gap yet
    rt.tick()
    assert gaps(box, "feed_down") == []
    feed.connected = 2
    clocks.advance(1)
    rt.tick()
    feed.connected = 1
    clocks.advance(1)
    rt.tick()
    down_at = clocks.wall
    clocks.advance(1)
    rt.tick()
    (gap,) = gaps(box, "feed_down")
    assert gap["start_ms"] == down_at and gap["end_ms"] is None
    assert gap["detail"]["down"] == 1 and gap["detail"]["shards_down"] == [1]
    assert "feed_down" in rt.status()["gaps_open"]
    feed.connected = 2
    clocks.advance(1)
    rt.tick()
    assert gap["end_ms"] == clocks.wall


def test_feed_that_never_connects_opens_a_gap_from_the_start_after_the_grace(tmp_path):
    box, clocks = gap_runtime(tmp_path)
    started = clocks.wall
    box.rt.feed.connected = 0
    box.rt.tick()
    clocks.advance(monitor_module.FEED_STARTUP_GRACE_S + 1)
    box.rt.tick()
    (gap,) = gaps(box, "feed_down")
    assert gap["start_ms"] == started


def test_a_wall_clock_jump_between_ticks_is_a_sleep_gap(tmp_path):
    box, clocks = gap_runtime(tmp_path)
    box.rt.tick()
    last = clocks.wall
    clocks.advance(1, wall_seconds=300)  # the machine slept: the monotonic clock barely moved
    box.rt.tick()
    (gap,) = gaps(box, "sleep")
    assert (gap["start_ms"], gap["end_ms"]) == (last, clocks.wall)
    assert gap["detail"] == {"wall_s": 300.0, "monotonic_s": 1.0}
    clocks.advance(1)
    box.rt.tick()
    assert len(gaps(box, "sleep")) == 1


def test_a_minute_with_loop_lag_p95_over_a_second_is_an_overload_gap(tmp_path):
    box, clocks = gap_runtime(tmp_path)
    rt = box.rt
    rt.tick()  # the books are in (none subscribed): the start-up is over, later minutes can be overloads
    minute_start = clocks.wall
    for _ in range(20):
        rt.load.lag(2.5)
    clocks.advance(61)
    rt.tick()
    (gap,) = gaps(box, "overload")
    assert gap["start_ms"] == minute_start and gap["end_ms"] is None
    assert gap["detail"]["lag_p95_ms"] == 2500.0 and gap["detail"]["samples"] == 20
    good_minute = clocks.wall
    for _ in range(20):
        rt.load.lag(0.05)
    clocks.advance(61)
    rt.tick()
    assert gap["end_ms"] == good_minute
    assert rt.status()["lag_p95_ms"] == pytest.approx(50.0)
    # open gaps are closed when the session ends
    for _ in range(5):
        rt.load.lag(3.0)
    clocks.advance(61)
    rt.tick()
    rt._close_session("stopped")
    assert all(g["end_ms"] is not None for g in box.store.gaps.values())


def test_rest_resync_is_spaced_so_it_uses_at_most_half_the_request_rate(tmp_path):
    box = build(tmp_path)
    rt = box.rt
    rt.settings = rt.settings.model_copy(update={"polymarket": rt.settings.polymarket.model_copy(
        update={"rest_resync_interval_s": 60.0})})
    rt.subscribed = {str(i) for i in range(16_000)}
    box.clob.books_chunk_size = 50  # 320 requests at 5/s: 64 s, at most half the budget -> 128 s
    assert rt.resync_interval_s() == pytest.approx(128.0)
    rt.subscribed = {"1", "2"}
    assert rt.resync_interval_s() == 60.0  # the configured interval when it is long enough


def test_load_meter_reports_rates_since_the_previous_status():
    meter = monitor_module.LoadMeter(now_mono=0.0, process_time=0.0)
    for _ in range(10):
        meter.evaluated(0.004)
    first = meter.interval(2.0, 1.0, frames=100)
    assert first["evals_per_s"] == 5.0 and first["eval_ms"] == pytest.approx(4.0)
    assert first["cpu_pct"] == 50.0 and first["frames_per_s"] is None
    second = meter.interval(4.0, 1.5, frames=300)
    assert second["frames_per_s"] == 100.0 and second["cpu_pct"] == 25.0 and second["evals_per_s"] == 0.0


# ------------------------------------------------------------------------------------- lock and CLI


async def test_refuses_to_start_while_another_runtime_holds_the_data_directory(tmp_path, no_trading):
    box = build(tmp_path)
    lock = MonitorLock(box.settings.data_path / MONITOR_LOCK_FILENAME)
    lock.acquire()
    try:
        with pytest.raises(MonitorAlreadyRunning):
            await box.rt.run(duration_s=0.1)
    finally:
        lock.release()
    assert box.store is None  # observe.db never opened


def write_config(settings: Settings, path: Path) -> Path:
    lines = []
    for section, values in settings.model_dump().items():
        lines.append(f"[{section}]")
        lines.extend(f"{k} = {cli._toml_value(v)}" for k, v in values.items())
    path.write_text("\n".join(lines) + "\n")
    return path


@pytest.fixture
def cli_env(tmp_path, monkeypatch):
    settings = make_settings(tmp_path)
    db = Database(settings.general.db_path)
    seed(db)
    db.close()
    cfg = write_config(settings, tmp_path / "config.toml")
    box = SimpleNamespace(stores=[], observers=[], settings=settings, cfg=cfg, requests=[])

    def handler(request: httpx.Request) -> httpx.Response:
        box.requests.append(f"{request.method} {request.url.path}")
        if request.url.path == "/time":
            return httpx.Response(200, json=1700000000)
        return httpx.Response(404, json={"error": "not found"})

    def store_factory(path, *, max_db_bytes):
        box.stores.append(FakeStore(path, max_db_bytes=max_db_bytes))
        return box.stores[-1]

    def observer_factory(settings, db, store, *, session_id):
        box.observers.append(FakeObserver(settings, db, store, session_id=session_id))
        return box.observers[-1]

    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(handler))
    monkeypatch.setattr(cli, "CLIENT_KWARGS", {"max_attempts": 1})
    monkeypatch.setattr(cli, "FEED_FACTORY", lambda store, on_event: FakeFeed(store, on_event))
    monkeypatch.setattr(cli, "OBSERVE_STORE_FACTORY", store_factory)
    monkeypatch.setattr(cli, "OBSERVER_FACTORY", observer_factory)
    return box


def test_cli_observe_says_it_never_trades_and_records_until_the_duration(cli_env, no_trading):
    result = CliRunner().invoke(cli.app, ["--config", str(cli_env.cfg), "observe", "--duration", "0.3"])
    assert result.exit_code == 0, result.output
    out = " ".join(result.output.split())
    assert "NEVER trades" in out
    flat = "".join(result.output.split())  # rich may wrap the long paths
    assert str(observe_db_path(cli_env.settings).absolute()) in flat
    assert f"datadir:{cli_env.settings.data_path.absolute()}" in flat
    (store,) = cli_env.stores
    assert store.sessions[1]["reason"] == "duration" and store.closed
    assert cli_env.observers[0].closed == "stopped"
    assert "GET /time" in cli_env.requests
    assert no_trading == []


def test_cli_observe_refuses_while_the_data_directory_is_locked(cli_env, no_trading):
    lock = MonitorLock(cli_env.settings.data_path / MONITOR_LOCK_FILENAME)
    lock.acquire()
    try:
        result = CliRunner().invoke(cli.app, ["--config", str(cli_env.cfg), "observe", "--duration", "0.2"])
    finally:
        lock.release()
    assert result.exit_code == 1
    assert "already running" in " ".join(result.output.split())
    assert cli_env.stores == []


def test_cli_observe_rejects_a_negative_duration(cli_env):
    result = CliRunner().invoke(cli.app, ["--config", str(cli_env.cfg), "observe", "--duration", "-1"])
    assert result.exit_code == cli.EXIT_CONFIG
