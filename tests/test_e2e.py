"""End-to-end paper run with fakes only (no network), plus Monitor unit tests.

Flow: fake Gamma (httpx.MockTransport) with an augmented negRisk event -> `apab catalog sync`
-> `apab discover negrisk` (auto_negrisk) -> `apab scan` finds the planted NO-basket arbitrage
-> Monitor with a fake feed that injects book snapshots -> paper execution -> position opened
-> fake resolution via Gamma -> realised P&L in `apab report`.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from typer.testing import CliRunner

import apab.cli as cli
from apab.config import (
    DiscoverySettings,
    ExecutionSettings,
    GeneralSettings,
    PolymarketSettings,
    RiskSettings,
    Settings,
    StrategySettings,
)
from apab.discovery.catalog import sync_catalog
from apab.discovery.negrisk import build_negrisk_relationships
from apab.models import (
    BookSnapshot,
    ExecutionStatus,
    Level,
    PositionStatus,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    RelationshipStatus,
    Settlement,
)
from apab.monitor import Monitor, apply_rest_book, build_report, is_network_error, scan_once
from apab.polymarket.books import OrderBookStore
from apab.polymarket.clob import ClobPublicClient
from apab.polymarket.gamma import GammaClient
from apab.polymarket.http import ApiError
from apab.storage.db import Database

GAMMA = "https://gamma.test"
CLOB = "https://clob.test"
NR_ID = "0x" + "ab" * 32
END = (datetime.now(UTC) + timedelta(days=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
LETTERS = ("A", "B", "C", "D")


_OPEN_DBS: list[Database] = []


def open_db(path: str) -> Database:
    db = Database(path)
    _OPEN_DBS.append(db)
    return db


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN_DBS:
        _OPEN_DBS.pop().close()


def token(name: str) -> str:
    """A v1-looking (hash-like) decimal token id."""
    return str(int(hashlib.sha256(name.encode()).hexdigest(), 16))


def cid(letter: str) -> str:
    return "0x" + hashlib.sha256(f"cond-{letter}".encode()).hexdigest()


# YES bids -> mirrored NO asks: NO asks A 0.60, B 0.60, C 0.70 = 1.90 for >= 2.00 guaranteed.
YES_BOOKS = {
    "A": ([(0.40, 50), (0.35, 100)], [(0.42, 100)]),
    "B": ([(0.40, 50), (0.35, 100)], [(0.42, 100)]),
    "C": ([(0.30, 50), (0.20, 100)], [(0.33, 100)]),
}


def book_table(yes_books=YES_BOOKS) -> dict[str, tuple[list, list]]:
    """token -> (bids, asks) for YES and the mirrored NO books."""
    out = {}
    for letter, (bids, asks) in yes_books.items():
        out[token(f"{letter}-YES")] = (list(bids), list(asks))
        out[token(f"{letter}-NO")] = ([(round(1 - p, 6), s) for p, s in asks], [(round(1 - p, 6), s) for p, s in bids])
    return out


def raw_market(letter: str, *, resolved: tuple[float, float] | None = None) -> dict:
    placeholder = letter == "D"
    m = {
        "id": f"m{letter}",
        "question": f"Will candidate {letter} win?",
        "conditionId": cid(letter),
        "slug": f"cand-{letter.lower()}",
        "description": f"Resolves Yes if candidate {letter} wins.",
        "endDate": END,
        "outcomes": json.dumps(["Yes", "No"]),
        "outcomePrices": json.dumps(["0.4", "0.6"]),
        "clobTokenIds": json.dumps([token(f"{letter}-YES"), token(f"{letter}-NO")]),
        "version": None,
        "questionID": NR_ID[:-2] + f"0{LETTERS.index(letter)}",
        "negRisk": True,
        "negRiskMarketID": NR_ID,
        "negRiskOther": False,
        "groupItemTitle": {"A": "Alice", "B": "Bob", "C": "Carol", "D": "Person D"}[letter],
        "active": not placeholder,
        "closed": False,
        "enableOrderBook": not placeholder,
        "acceptingOrders": not placeholder,
        "orderPriceMinTickSize": 0.01,
        "orderMinSize": 5,
        "feesEnabled": False,
        "feeSchedule": None,
        "umaResolutionStatus": None,
    }
    if resolved is not None:
        m["closed"] = True
        m["outcomePrices"] = json.dumps([str(resolved[0]), str(resolved[1])])
        m["umaResolutionStatus"] = "resolved"
    return m


def clob_record(letter: str) -> dict:
    """The CLOB /clob-markets record (compact keys) agreeing with ``raw_market(letter)``."""
    return {
        "c": cid(letter),
        "t": [{"t": token(f"{letter}-YES"), "o": "Yes"}, {"t": token(f"{letter}-NO"), "o": "No"}],
        "mts": 0.01,
        "mos": 5,
        "nr": True,
    }


def raw_event(**markets_kw) -> dict:
    return {
        "id": "E1",
        "slug": "who-wins",
        "title": "Who will win?",
        "description": "Winner market group.",
        "endDate": END,
        "active": True,
        "closed": False,
        "negRisk": True,
        "enableNegRisk": True,
        "negRiskAugmented": True,
        "negRiskMarketID": NR_ID,
        "liquidity": 50000,
        "volume": 100000,
        "tags": [{"label": "Politics"}],
        "markets": [raw_market(x, **markets_kw) for x in LETTERS],
    }


class FakePolymarket:
    """One MockTransport handler serving the Gamma and CLOB endpoints APAB uses."""

    def __init__(self, books: dict[str, tuple[list, list]] | None = None):
        self.books = books if books is not None else book_table()
        self.resolutions: dict[str, tuple[float, float]] = {}
        self.market_info: dict[str, dict] = {cid(x): clob_record(x) for x in LETTERS}  # /clob-markets
        self.calls: list[str] = []
        self.down = False

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        self.calls.append(f"{request.method} {request.url.host}{path}")
        if self.down:
            raise httpx.ConnectError("blocked by test", request=request)
        if path == "/events/keyset":
            return httpx.Response(200, json={"events": [raw_event()], "next_cursor": None})
        if path == "/markets/keyset":
            wanted = set(request.url.params.get_list("condition_ids"))
            out = [raw_market(x, resolved=self.resolutions.get(cid(x))) for x in LETTERS if cid(x) in wanted]
            return httpx.Response(200, json={"markets": out, "next_cursor": None})
        if path == "/books" and request.method == "POST":
            body = json.loads(request.content)
            out = []
            for item in body:
                t = item["token_id"]
                if t in self.books:
                    bids, asks = self.books[t]
                    out.append({
                        "asset_id": t, "timestamp": "1700000000000", "hash": "h", "tick_size": "0.01",
                        "min_order_size": "5",
                        "bids": [{"price": str(p), "size": str(s)} for p, s in bids],
                        "asks": [{"price": str(p), "size": str(s)} for p, s in asks],
                    })
            return httpx.Response(200, json=out)
        if path == "/time":
            return httpx.Response(200, json=1700000000)
        if path == "/market-clarifications":  # as Gamma answers for a market without clarifications
            return httpx.Response(200, json=[])
        if path.startswith("/clob-markets/"):
            record = self.market_info.get(path.rsplit("/", 1)[-1])
            if record is not None:
                return httpx.Response(200, json=record)
        return httpx.Response(404, json={"error": "not found"})


class FakeFeed:
    """Stands in for MarketFeed: subscribing applies the snapshots of ``books`` to the store."""

    def __init__(self, store: OrderBookStore, on_event, books: dict[str, tuple[list, list]], *, crash=False):
        self.store = store
        self.on_event = on_event
        self.books = books
        self.assets: list[str] = []
        self.set_calls: list[list[str]] = []
        self.crash = crash

    async def set_assets(self, tokens) -> None:
        self.assets = list(tokens)
        self.set_calls.append(list(self.assets))
        for t in self.assets:
            if t in self.books:
                bids, asks = self.books[t]
                self.store.apply_snapshot(t, bids, asks, min_order_size=5)

    def push(self, token_id: str, bids, asks) -> None:
        self.books[token_id] = (bids, asks)
        self.store.apply_snapshot(token_id, bids, asks, min_order_size=5)

    async def run(self) -> None:
        if self.crash:
            raise RuntimeError("feed exploded")
        while True:
            self.store.mark_feed_alive(self.assets)
            await asyncio.sleep(0.005)

    def stats(self) -> dict:
        return {"connected": 1, "connections": 1, "frames": 0}


def make_settings(tmp_path: Path, **over) -> Settings:
    data = tmp_path / "data"
    return Settings(
        general=GeneralSettings(data_dir=str(data), db_path=str(data / "apab.db")),
        polymarket=PolymarketSettings(gamma_url=GAMMA, clob_url=CLOB, rest_resync_interval_s=over.pop("resync", 1000.0)),
        strategy=StrategySettings(relationship_cooldown_s=over.pop("cooldown", 1000.0)),
        risk=RiskSettings(max_cost_per_trade_usd=20.0, max_total_exposure_usd=40.0),
        execution=ExecutionSettings(paper_latency_ms=0.0, position_check_interval_s=over.pop("review", 0.03),
                                    mode=over.pop("mode", "paper")),
        discovery=DiscoverySettings(approval_mode="auto_negrisk", llm_backend="none"),
    )


def write_config(settings: Settings, path: Path) -> Path:
    lines = []
    for section, values in settings.model_dump().items():
        lines.append(f"[{section}]")
        lines.extend(f"{k} = {cli._toml_value(v)}" for k, v in values.items())
    path.write_text("\n".join(lines) + "\n")
    return path


async def wait_until(cond, timeout: float = 3.0) -> None:
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not cond():
        if loop.time() > end:
            raise AssertionError("condition not reached in time")
        await asyncio.sleep(0.005)


def clients(fake: FakePolymarket) -> tuple[GammaClient, ClobPublicClient]:
    t = fake.transport()
    return (GammaClient(GAMMA, transport=t, max_attempts=1, max_rps=1000),
            ClobPublicClient(CLOB, transport=t, max_attempts=1, max_rps=1000))


def monitor_for(settings, db, fake, *, books=None, crash=False, **kw) -> tuple[Monitor, list[FakeFeed]]:
    gamma, clob = clients(fake)
    feeds: list[FakeFeed] = []

    def factory(store, on_event):
        feed = FakeFeed(store, on_event, dict(books if books is not None else fake.books), crash=crash)
        feeds.append(feed)
        return feed

    defaults = dict(debounce_s=0.0, resolution_interval_s=0.02, status_interval_s=0.02, window_recheck_s=0.02,
                    reload_interval_s=1000.0)
    defaults.update(kw)
    return Monitor(settings, db, gamma=gamma, clob=clob, feed_factory=factory, **defaults), feeds


# =========================================================================================== e2e


def test_end_to_end_paper_run(tmp_path, monkeypatch):
    fake = FakePolymarket()
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", fake.transport())
    monkeypatch.setattr(cli, "CLIENT_KWARGS", {"max_attempts": 1})
    settings = make_settings(tmp_path)
    cfg = write_config(settings, tmp_path / "config.toml")
    runner = CliRunner()

    def apab(*args: str):
        res = runner.invoke(cli.app, ["--config", str(cfg), *args], env={"COLUMNS": "250"})
        assert res.exit_code == 0, res.output
        return res.output

    apab("init")
    out = apab("catalog", "sync")
    assert "events" in out
    db = open_db(settings.general.db_path)
    assert len(db.list_markets(active_only=False)) == 4
    placeholder = db.get_market(cid("D"))
    assert placeholder is not None and placeholder.is_placeholder and not placeholder.tradeable

    out = apab("discover", "negrisk")
    assert "negRisk partitions saved: 1" in out
    (rel,) = db.list_relationships(status=RelationshipStatus.ACTIVE)
    assert rel.kind is RelationshipKind.NEGRISK_PARTITION and rel.approved_by == "auto:auto_negrisk"
    assert len(rel.markets) == 4 and rel.constraints[0].startswith("at_most_one(")

    out = apab("rel", "list", "--status", "active")
    assert rel.id in out
    out = apab("scan")
    assert "opportunities (1)" in out and rel.id in out

    async def run_monitor():
        mon, feeds = monitor_for(settings, db, fake)
        task = asyncio.create_task(mon.run(duration_s=10))
        await wait_until(lambda: db.list_positions(mode="paper"))
        (pos,) = db.list_positions(mode="paper")
        assert pos.status is PositionStatus.OPEN and pos.settlement is Settlement.RESOLUTION
        # candidate A wins: NO on B and C pay 1 each, NO on A pays 0
        fake.resolutions = {cid("A"): (1.0, 0.0), cid("B"): (0.0, 1.0), cid("C"): (0.0, 1.0),
                            cid("D"): (0.0, 1.0)}
        await wait_until(lambda: db.get_position(pos.id).status is PositionStatus.CLOSED)
        mon.stop()
        await task
        return mon, feeds

    mon, feeds = asyncio.run(run_monitor())
    assert feeds[0].set_calls and set(feeds[0].set_calls[0]) == {token(f"{x}-{o}") for x in "ABC" for o in ("YES", "NO")}
    (execution,) = db.list_executions()
    assert execution["status"] == str(ExecutionStatus.FILLED) and execution["mode"] == "paper"
    (pos,) = db.list_positions(mode="paper")
    shares = pos.holdings[token("A-NO")]
    assert set(pos.holdings) == {token(f"{x}-NO") for x in "ABC"}
    assert pos.exit_value == pytest.approx(2 * shares)
    assert pos.realized_pnl == pytest.approx(2 * shares - pos.entry_cost)
    assert pos.realized_pnl > 0 and pos.entry_cost <= 20.0 + 1e-9
    statuses = {w["status"] for w in db.list_opportunities()}
    assert "executed" in statuses and "open" not in statuses  # all windows closed at shutdown
    assert mon.stats.executions == 1 and mon.stats.cooldown_skips >= 0

    rep = build_report(db)
    assert rep["positions"]["paper"]["realized_pnl"] == pytest.approx(pos.realized_pnl)
    db.close()
    out = apab("report")
    assert f"{pos.realized_pnl:+.4f}" in out
    assert "positions and P&L" in out


async def test_convert_basket_closes_immediately_in_paper(tmp_path):
    """Without the placeholder, buying NO on every question is a CONVERT basket: with on-chain
    settlement enabled, paper closes it at once at the guaranteed payout."""
    settings = make_settings(tmp_path)
    settings.execution.onchain_settlement = True  # otherwise it is held like a resolution basket
    fake = FakePolymarket()
    db = open_db(settings.general.db_path)
    gamma, clob = clients(fake)
    event = raw_event()
    event["markets"] = event["markets"][:3]  # drop the placeholder

    class OneEvent:
        async def iter_events(self, **kw):
            yield event

    stats = await sync_catalog(db, OneEvent())
    assert stats.markets == 3
    build_negrisk_relationships(db, settings)
    result = await scan_once(settings, db, clob)
    (row,) = result.opportunities
    assert row.opportunity.settlement is Settlement.CONVERT
    mon, _ = monitor_for(settings, db, fake)
    task = asyncio.create_task(mon.run(duration_s=5))
    await wait_until(lambda: db.list_positions(mode="paper"))
    mon.stop()
    await task
    (pos,) = db.list_positions(mode="paper")
    assert pos.status is PositionStatus.CLOSED and pos.close_reason == "paper convert"
    assert pos.realized_pnl == pytest.approx(pos.guaranteed_payout - pos.entry_cost) and pos.realized_pnl > 0
    await gamma.aclose()
    await clob.aclose()


# ====================================================================================== monitor


def seed(tmp_path, *, approval="auto_negrisk", **over):
    settings = make_settings(tmp_path, **over)
    settings.discovery.approval_mode = approval
    db = open_db(settings.general.db_path)
    db.upsert_markets(m for m in _parsed_markets())
    from apab.polymarket.gamma import parse_event

    ev, _ = parse_event(raw_event())
    db.upsert_events([ev])
    rels = build_negrisk_relationships(db, settings)
    return settings, db, rels


def _parsed_markets():
    from apab.polymarket.gamma import parse_event

    _, markets = parse_event(raw_event())
    return markets


async def test_window_opens_and_closes_without_trading_when_risk_refuses(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    settings.data_path.mkdir(parents=True, exist_ok=True)
    settings.kill_switch_path.write_text("test")  # risk refuses every entry
    fake = FakePolymarket()
    mon, feeds = monitor_for(settings, db, fake)
    task = asyncio.create_task(mon.run(duration_s=5))
    await wait_until(lambda: mon.stats.windows_opened == 1)
    assert mon.stats.risk_refusals >= 1 and mon.stats.executions == 0
    (w,) = db.list_opportunities()
    assert w["status"] == "open" and w["best_profit"] > 0
    # the arbitrage disappears: NO asks of C move up (YES bid of C drops)
    feed = feeds[0]
    feed.push(token("C-YES"), [(0.05, 50)], [(0.33, 100)])
    feed.push(token("C-NO"), [(0.67, 100)], [(0.95, 50)])
    await wait_until(lambda: db.list_opportunities()[0]["status"] == "closed")
    mon.stop()
    await task
    assert db.list_executions() == [] and db.list_positions() == []
    assert db.list_opportunities()[0]["note"] == "no arbitrage"


async def test_invalid_relationship_is_skipped(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    bad = Relationship(id="bad", kind=RelationshipKind.CROSS_EVENT, title="bad",
                       markets=[RelationshipMarket("X", cid("A")), RelationshipMarket("Y", cid("B"))],
                       constraints=["X -> ("], status=RelationshipStatus.ACTIVE)
    unknown = Relationship(id="unknown", kind=RelationshipKind.CROSS_EVENT, title="u",
                           markets=[RelationshipMarket("X", "0xnope"), RelationshipMarket("Y", cid("B"))],
                           constraints=["X -> Y"], status=RelationshipStatus.ACTIVE)
    db.save_relationship(bad)
    db.save_relationship(unknown)
    mon, _ = monitor_for(settings, db, FakePolymarket())
    await mon.refresh_market_info()  # the CLOB check, as run() and reload() do first
    tokens = mon.load_relationships()
    assert set(mon.invalid) == {"bad", "unknown"}
    assert mon.trading_ids == {rel.id}
    assert len(tokens) == 6
    await mon.clob.aclose()
    await mon.gamma.aclose()


async def test_reload_picks_up_new_approvals_and_resubscribes(tmp_path):
    settings, db, (rel,) = seed(tmp_path, approval="manual")
    assert rel.status is RelationshipStatus.VERIFIED
    mon, feeds = monitor_for(settings, db, FakePolymarket(), window_recheck_s=1000)
    task = asyncio.create_task(mon.run(duration_s=5))
    await wait_until(lambda: feeds and feeds[0].set_calls)
    assert feeds[0].set_calls[0] == [] and not mon.trading_ids
    db.set_relationship_status(rel.id, RelationshipStatus.ACTIVE, approved_by="human")
    await mon.reload()
    assert mon.trading_ids == {rel.id} and len(feeds[0].set_calls[-1]) == 6
    await wait_until(lambda: db.list_positions())  # and it trades it
    db.set_relationship_status(rel.id, RelationshipStatus.SUSPENDED)
    await mon.reload()
    # the open position keeps its relationship loaded (for exits) but entries stop
    assert mon.trading_ids == set() and rel.id in mon.evaluators
    mon.stop()
    await task


async def test_crashed_feed_stops_monitor(tmp_path):
    settings, db, _ = seed(tmp_path)
    mon, _ = monitor_for(settings, db, FakePolymarket(), crash=True)
    with pytest.raises(RuntimeError, match="feed exploded"):
        await mon.run(duration_s=5)


async def test_duration_elapses_and_stale_windows_are_closed(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    settings.data_path.mkdir(parents=True, exist_ok=True)
    settings.kill_switch_path.write_text("x")
    mon, _ = monitor_for(settings, db, FakePolymarket(), books={})  # no books at all
    # a window left open by a crashed process
    from apab.models import Opportunity

    opp = Opportunity(relationship_id=rel.id, legs=[], total_cost=1, guaranteed_payout=1.1, guaranteed_profit=0.1,
                      roi=0.1, max_payout=1.1, settlement=Settlement.RESOLUTION, resolution_deadline=None,
                      detected_mono=0, detected_ms=0, max_book_age_ms=0)
    wid = db.open_opportunity_window(opp)
    await mon.run(duration_s=0.05)
    (w,) = [w for w in db.list_opportunities() if w["id"] == wid]
    assert w["status"] == "closed" and w["note"] == "stale at startup"
    assert "rels=1" in mon.status_line() and "kill=ON" in mon.status_line()


async def test_market_resolved_event_triggers_resolution_check(tmp_path):
    settings, db, _ = seed(tmp_path)
    mon, feeds = monitor_for(settings, db, FakePolymarket(), books={}, resolution_interval_s=1000)
    task = asyncio.create_task(mon.run(duration_s=5))
    await wait_until(lambda: feeds)
    assert mon.stats.resolution_checks == 0
    feeds[0].on_event({"event_type": "market_resolved", "market": cid("A"),
                       "assets_ids": [token("A-YES"), token("A-NO")]})
    await wait_until(lambda: mon.stats.resolution_checks == 1)
    # the resolved market is no longer tradeable for new baskets
    ev = next(iter(mon.evaluators.values()))
    assert ev.markets[cid("A")].closed and not ev.markets[cid("A")].tradeable
    assert mon.markets_by_token[token("A-NO")].closed
    mon.stop()
    await task


async def test_rest_resync_heals_drift_and_survives_network_errors(tmp_path):
    settings, db, _ = seed(tmp_path, approval="manual")  # nothing trades
    db.set_relationship_status(db.list_relationships()[0].id, RelationshipStatus.ACTIVE, approved_by="human")
    settings.data_path.mkdir(parents=True, exist_ok=True)
    settings.kill_switch_path.write_text("x")
    fake = FakePolymarket()
    drifted = book_table()
    drifted[token("A-YES")] = ([(0.41, 7)], [(0.42, 100)])  # the local book drifted
    mon, _ = monitor_for(settings, db, fake, books=drifted)
    task = asyncio.create_task(mon.run(duration_s=5))
    await wait_until(lambda: mon.subscribed)
    assert mon.store.get(token("A-YES")).bids[0] == Level(0.41, 7)
    applied = await mon.resync_books()
    assert applied == 1  # only the drifted book was replaced
    assert mon.store.get(token("A-YES")).bids[0] == Level(0.40, 50)
    fake.down = True
    assert await mon.resync_books() == 0 and mon.stats.resync_errors == 1
    mon.stop()
    await task


def test_apply_rest_book_keeps_newer_local_book():
    store = OrderBookStore(clock=lambda: 1.0)
    store.apply_snapshot("t", [(0.4, 10)], [(0.5, 10)], exchange_ts_ms=2000)
    older = BookSnapshot("t", (Level(0.3, 1),), (Level(0.6, 1),), exchange_ts_ms=1000)
    assert apply_rest_book(store, older) is False
    assert store.get("t").bids[0] == Level(0.4, 10)
    newer = BookSnapshot("t", (Level(0.3, 1),), (Level(0.6, 1),), exchange_ts_ms=3000)
    assert apply_rest_book(store, newer) is True
    assert store.get("t").bids[0] == Level(0.3, 1)
    # a dirty book is healed by a snapshot that is not older than it...
    store.mark_dirty("t", "test")
    same = BookSnapshot("t", (Level(0.31, 2),), (Level(0.6, 1),), exchange_ts_ms=3000)
    assert apply_rest_book(store, same) is True and not store.is_dirty("t")
    # ...but never revived by an older one: it stays dirty until a newer snapshot
    store.mark_dirty("t", "test")
    assert apply_rest_book(store, older) is False and store.is_dirty("t")
    assert store.get("t").bids[0] == Level(0.31, 2)


def test_is_network_error():
    assert is_network_error(ApiError(None, "connect failed"))
    assert is_network_error(ApiError(403, "forbidden"))
    assert not is_network_error(ApiError(400, "bad request"))
    assert is_network_error(httpx.ConnectError("x"))
    assert not is_network_error(ValueError("x"))


async def test_scan_reports_near_misses_with_reasons(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    settings.strategy.min_profit_usd = 100.0  # the planted arb no longer passes the gates
    _, clob = clients(FakePolymarket())
    result = await scan_once(settings, db, clob)
    assert result.opportunities == []
    (miss,) = result.near_misses()
    assert miss.relationship_id == rel.id and miss.reason == "no arbitrage"
    assert miss.no_basket_gap == pytest.approx(1.90 - 2.0)
    await clob.aclose()


# ======================================================================== integration fixes


def test_gamma_parses_taker_delay_and_ladders_skip_delayed_markets():
    from apab.arb.ladders import build_token_inputs
    from apab.polymarket.gamma import UNKNOWN_TAKER_DELAY_MS, parse_market

    raw = raw_market("A")
    assert parse_market(raw).taker_delay_ms == 0
    assert parse_market({**raw, "takerDelayMs": 1000}).taker_delay_ms == 1000
    assert parse_market({**raw, "secondsDelay": 3}).taker_delay_ms == 3000
    assert parse_market({**raw, "takerDelayMs": "soon"}).taker_delay_ms == UNKNOWN_TAKER_DELAY_MS
    delayed = parse_market({**raw, "takerDelayMs": 250})
    other = parse_market(raw_market("B"))
    rel = Relationship(id="r", kind=RelationshipKind.NEGRISK_PARTITION, title="t",
                       markets=[RelationshipMarket("A", delayed.condition_id), RelationshipMarket("B", other.condition_id)],
                       constraints=["at_most_one(A, B)"])
    books = {t: BookSnapshot(t, (Level(0.4, 10),), (Level(0.5, 10),))
             for m in (delayed, other) for t in (m.yes_token_id, m.no_token_id)}
    markets = {delayed.condition_id: delayed, other.condition_id: other}
    tokens = build_token_inputs(rel, markets, books, Settings())
    assert {t.alias for t in tokens} == {"B"}
    # No gateway fills an order on a delayed market, so the setting cannot admit one.
    relaxed = Settings(strategy=StrategySettings(max_taker_delay_ms=250))
    assert {t.alias for t in build_token_inputs(rel, markets, books, relaxed)} == {"B"}
