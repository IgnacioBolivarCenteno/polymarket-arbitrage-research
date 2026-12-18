"""Per-relationship coverage (apab.observe.coverage): intervals, blips, end reasons, crash recovery,
checkpoints, the analysis helpers, the fallback freshness adapter, the CPU benchmark, and the
runtime wiring (with the panel and the daily traits snapshot)."""

from __future__ import annotations

import asyncio
import json
import random
import sqlite3
import time
from types import SimpleNamespace

import pytest

from apab.observe.coverage import CoverageTracker, Usability, coverage_bulk, coverage_ms, daily_row, utc_day
from apab.observe.store import ObservationStore
from apab.polymarket.books import OrderBookStore


class NativeBooks:
    """The OrderBookStore usability interface of the feed (usable / unusable_reason /
    drain_usability_changes)."""

    def __init__(self):
        self.state: dict[str, str] = {}
        self.changed: set[str] = set()

    def set(self, token: str, state: str) -> None:
        self.state[token] = state
        self.changed.add(token)

    def usable(self, token):
        return self.state.get(token, "unknown") == "ok"

    def unusable_reason(self, token):
        s = self.state.get(token, "unknown")
        return None if s == "ok" else s

    def drain_usability_changes(self):
        out, self.changed = self.changed, set()
        return out


def coverage_rows(store: ObservationStore) -> list[dict]:
    store.flush()
    return [dict(r) for r in store.query("SELECT relationship_id, start_ms, end_ms, last_alive_ms, blip_ms, end_reason "
                                         "FROM obs_coverage ORDER BY id")]


@pytest.fixture
def env(tmp_path):
    store = ObservationStore(tmp_path / "observe.db")
    books = NativeBooks()
    tracker = CoverageTracker(store, 1, Usability(books, max_age_ms=5000), blip_s=5.0)
    yield store, books, tracker
    store.close()


def test_an_interval_needs_every_book_blips_are_absorbed_and_down_time_is_never_counted(env, tmp_path):
    store, books, tr = env
    assert Usability(books, max_age_ms=1).native
    books.set("a", "ok")
    tr.set_tracked({"R": (["a", "b"], ["m1", "m2"])}, 0)
    assert not tr.covered("R")  # b has no usable book yet
    books.set("b", "ok")
    tr.tick(1000)
    assert tr.covered("R")
    books.set("a", "lagging")
    tr.tick(3000)
    assert not tr.covered("R")
    books.set("a", "ok")
    tr.tick(6000)  # down 3 s < 5 s: a blip
    assert tr.covered("R")
    books.set("a", "feed_down")
    tr.tick(10_000)
    tr.tick(14_000)
    assert tr.open_count() == 1  # still within the blip limit
    tr.tick(15_000)  # 5 s down: the interval ended when the interruption BEGAN
    assert tr.open_count() == 0
    books.set("a", "ok")
    tr.tick(20_000)
    books.set("b", "dirty")
    books.set("b", "ok")  # down and up between two ticks: not even seen
    tr.tick(21_000)
    tr.close(30_000)
    rows = coverage_rows(store)
    assert [(r["start_ms"], r["end_ms"], r["blip_ms"], r["end_reason"]) for r in rows] == [
        (1000, 10_000, 3000, "feed_down"), (20_000, 30_000, 0, "session_end")]
    assert coverage_ms(store.conn, "R", 0, 40_000) == (9000 - 3000) + 10_000
    assert coverage_ms(tmp_path / "observe.db", "R", 25_000, 26_000) == 1000
    assert coverage_ms(store.conn, "R", 5000, 10_000) == pytest.approx(5000 * (1 - 3000 / 9000))  # blips pro rata


def test_a_long_interruption_that_recovers_before_the_tick_still_ends_the_interval(env):
    store, books, tr = env
    books.set("a", "ok")
    tr.set_tracked({"R": (["a"], ["m"])}, 0)
    books.set("a", "lagging")
    tr.tick(1000)
    books.set("a", "ok")
    tr.tick(8000)  # back after 7 s, seen at the same tick as the expiry: close at 1000, reopen at 8000
    tr.close(9000)
    assert [(r["start_ms"], r["end_ms"], r["end_reason"]) for r in coverage_rows(store)] == [
        (0, 1000, "lag"), (8000, 9000, "session_end")]


def test_end_reasons_for_universe_changes_resolution_and_shared_books(env):
    store, books, tr = env
    for t in "abcd":
        books.set(t, "ok")
    tr.set_tracked({"X": (["a", "b"], ["m1"]), "Y": (["b", "c"], ["m2"]), "Z": (["d"], ["m3"])}, 0)
    tr.tick(0)
    assert tr.open_count() == 3
    books.set("b", "awaiting_snapshot")  # shared by X and Y
    tr.tick(100)
    assert not tr.covered("X") and not tr.covered("Y") and tr.covered("Z")
    tr.tick(6000)  # expired: both end at 100, "stale"
    tr.set_tracked({"Z": (["d"], ["m3"]), "W": (["a"], ["m4"])}, 7000, {"X": "shed", "Y": "unloaded"})
    tr.retire(["Z"], 8000, "resolved")
    tr.set_tracked({"Z": (["d"], ["m3"]), "W": (["a"], ["m4"])}, 9000)  # a resolved relationship stays out
    assert tr.tracked() == {"W"}
    tr.set_tracked({}, 10_000, {"W": "shed"})
    rows = {(r["relationship_id"], r["start_ms"]): (r["end_ms"], r["end_reason"]) for r in coverage_rows(store)}
    assert rows == {("X", 0): (100, "stale"), ("Y", 0): (100, "stale"), ("Z", 0): (8000, "resolved"),
                    ("W", 7000): (10_000, "shed")}


def test_flapping_books_make_one_interval_not_millions_of_rows(env):
    store, books, tr = env
    books.set("a", "ok")
    tr.set_tracked({"R": (["a"], ["m"])}, 0)
    t = 0
    for _ in range(2000):  # down 2 s, up 1 s, 2000 times
        t += 1000
        books.set("a", "lagging")
        tr.tick(t)
        t += 2000
        books.set("a", "ok")
        tr.tick(t)
    tr.close(t)
    (row,) = coverage_rows(store)
    assert (row["start_ms"], row["end_ms"], row["blip_ms"]) == (0, t, 2000 * 2000)
    assert coverage_ms(store.conn, "R", 0, t) == pytest.approx(t - 4_000_000)


def test_crash_recovery_closes_open_intervals_at_their_last_checkpoint(tmp_path):
    path = tmp_path / "observe.db"
    store = ObservationStore(path)
    books = NativeBooks()
    for t in "ab":
        books.set(t, "ok")
    tr = CoverageTracker(store, 1, Usability(books, max_age_ms=1), blip_s=5.0)
    tr.set_tracked({"A": (["a"], ["m"]), "B": (["b"], ["n"])}, 1000)
    books.set("b", "lagging")
    tr.tick(50_000)  # B down since 50 s (not expired yet)
    books.set("a", "lagging")
    tr.tick(50_500)
    books.set("a", "ok")
    tr.tick(52_000)  # a 1.5 s blip on A
    store.checkpoint_coverage(1, 60_000, tr.checkpoint(60_000))
    alive = {r["relationship_id"]: (r["last_alive_ms"], r["blip_ms"]) for r in coverage_rows(store)}
    assert alive == {"A": (60_000, 1500), "B": (50_000, 0)}
    store.conn.close()  # the process dies: nothing closed, nothing flushed after this
    store._closed = True
    again = ObservationStore(path)
    assert again.close_crashed_coverage() == 2
    assert again.close_crashed_coverage() == 0
    rows = {r["relationship_id"]: (r["start_ms"], r["end_ms"], r["blip_ms"], r["end_reason"])
            for r in coverage_rows(again)}
    assert rows == {"A": (1000, 60_000, 1500, "crash"), "B": (1000, 50_000, 0, "crash")}
    again.close()


def test_coverage_bulk_clips_ranges_and_counts_open_intervals_to_their_last_checkpoint(tmp_path):
    store = ObservationStore(tmp_path / "observe.db")
    for row in ({"relationship_id": "A", "start_ms": 0, "end_ms": 10_000, "blip_ms": 0},
                {"relationship_id": "A", "start_ms": 20_000, "end_ms": 30_000, "blip_ms": 5000},
                {"relationship_id": "B", "start_ms": 5000, "last_alive_ms": 8000, "blip_ms": 0}):
        store.insert("obs_coverage", {"session_id": 1, **row})
    store.flush()
    assert coverage_bulk(store.conn, 0, 100_000) == {"A": 15_000.0, "B": 3000.0}
    assert coverage_bulk(store.conn, 5000, 25_000, ["A", "C"]) == {"A": 5000.0 + 2500.0, "C": 0.0}
    assert coverage_bulk(store.conn, 40_000, 50_000) == {}
    store.close()


class _StoreWithoutUsability(OrderBookStore):
    """A book store without the feed's usability API (the fallback's case)."""

    usable = None
    unusable_reason = None
    drain_usability_changes = None


def test_fallback_uses_the_freshness_rule_listeners_and_a_rotating_sweep():
    now = [0.0]
    books = _StoreWithoutUsability(clock=lambda: now[0])
    use = Usability(books, max_age_ms=2000, sweep_s=5.0)
    assert not use.native
    tr = CoverageTracker(None, None, use, blip_s=5.0)
    tr.set_tracked({"R": (["y", "n"], ["m"])}, 0)
    books.apply_snapshot("y", [(0.4, 10)], [(0.5, 10)])
    books.apply_snapshot("n", [(0.5, 10)], [(0.6, 10)])
    books.mark_feed_alive(["y", "n"])
    tr.tick(1000)  # the listener saw both books
    assert tr.covered("R")
    for second in range(2, 12):  # the feed goes silent: no listener fires, the sweep notices
        now[0] = float(second)
        tr.tick(second * 1000)
    assert not tr.covered("R") and tr.open_count() == 0
    books.mark_feed_alive(["y", "n"])
    books.mark_dirty("n", "test")
    tr.tick(13_000)
    assert not tr.covered("R")
    books.apply_snapshot("n", [(0.5, 10)], [(0.6, 10)])
    tr.tick(14_000)  # n seen by its listener; y (alive again, no frame) by the sweep within 5 s
    for t in range(15_000, 20_000, 1000):
        tr.tick(t)
    assert tr.covered("R")
    assert use.reason("n") == "stale"


def test_daily_row_traits():
    from apab.models import Market

    books = OrderBookStore()
    books.apply_snapshot("y1", [(0.40, 10)], [(0.45, 10)])
    m1 = Market(condition_id="m1", question="q", yes_token_id="y1", no_token_id="n1", event_id="E1",
                end_date="2026-12-01T00:00:00Z")
    m2 = Market(condition_id="m2", question="q", yes_token_id="y2", no_token_id="n2", event_id="E2", end_date=None)
    from apab.arb.detector import parse_end_ms

    now = parse_end_ms("2026-11-21T00:00:00Z") + 3_600_000
    row = daily_row("R", [m1, m2], books=books, event_liquidity={"E1": 100.0, "E2": 50.0}, event_volume={"E1": 9.0},
                    event_tags={"E1": ("Politics",), "E2": ("Politics", "US")}, now_ms=now, session_id=3,
                    end_ms=parse_end_ms, gap=(type("G", (), {"value": -0.01})(), now - 500))
    assert row["day_ms"] == utc_day(now) == now - 3_600_000
    assert row["event_liquidity_min"] == 50.0 and row["event_volume_min"] == 9.0
    assert row["spread_max"] == pytest.approx(0.05) and row["tags"] == ["Politics", "US"]
    assert row["days_to_resolution"] == pytest.approx(10 - 1 / 24)
    assert row["gap"] == -0.01 and row["gap_age_ms"] == 500 and row["k"] == 2
    assert row["markets"][1]["bid"] is None and row["markets"][0]["volume"] is None  # not in the catalog


# ------------------------------------------------------------------------------------- benchmark


def test_benchmark_30k_relationships_60k_tokens_1pct_changing_per_second_under_2pct_of_a_core(tmp_path):
    """30,000 relationships over 60,000 tokens (2 markets each, shared), 1% of the tokens
    changing usability every second, 120 simulated seconds: the tracker's own CPU (tick, row
    buffering, the checkpoint's in-memory part) must stay under 2% of a core."""
    rng = random.Random(7)
    n_markets, n_rels = 30_000, 30_000
    books = NativeBooks()
    tokens = [f"t{i}{o}" for i in range(n_markets) for o in "yn"]
    for t in tokens:
        books.state[t] = "ok"
    store = ObservationStore(tmp_path / "observe.db")
    tr = CoverageTracker(store, 1, Usability(books, max_age_ms=1), blip_s=5.0)
    members = {}
    for i in range(n_rels):
        a, b = i % n_markets, (i * 7919 + 1) % n_markets
        members[f"r{i}"] = ([f"t{a}y", f"t{a}n", f"t{b}y", f"t{b}n"], [f"m{a}", f"m{b}"])
    t0 = time.process_time()
    tr.set_tracked(members, 0)
    setup_s = time.process_time() - t0
    books.changed.clear()
    seconds = 120
    spent = 0.0
    down: set[str] = set()
    changes = 0
    for s in range(1, seconds + 1):
        for _ in range(len(tokens) // 200):  # 0.5% of the tokens go down each second ...
            t = tokens[rng.randrange(len(tokens))]
            if t not in down:
                books.set(t, rng.choice(("lagging", "feed_down", "dirty")))
                down.add(t)
                changes += 1
        for t in [t for t in down if rng.random() < 0.2]:  # ... and come back after 5 s on average
            books.set(t, "ok")
            down.discard(t)
            changes += 1
        c0 = time.process_time()
        tr.tick(s * 1000)
        if s % 60 == 0:
            tr.checkpoint(s * 1000)
        spent += time.process_time() - c0
        if s % 10 == 0:
            store.flush()  # the flush job (a worker thread in the runtime): not the tracker's cost
    share = spent / seconds
    assert changes / seconds > 0.008 * len(tokens)  # about 1% of the tokens change per second
    assert tr.counts["blips"] > 1000 and tr.counts["closed"] > 1000
    rows = store.query("SELECT COUNT(*) FROM obs_coverage")[0][0]
    print(f"\ncoverage benchmark: setup {setup_s * 1000:.0f} ms; {spent * 1000 / seconds:.2f} ms CPU per second "
          f"({share * 100:.3f}% of a core); {changes / seconds:.0f} token changes/s; {rows} interval rows, "
          f"{tr.counts['blips']} blips")
    assert share < 0.02
    store.close()


# ------------------------------------------------------------------------------------- runtime


def runtime_box(tmp_path, observe: dict | None = None):
    from test_observe_runtime import FakeClob, FakeFeed, FakeGamma, FakeObserver, make_settings, seed

    from apab.observe.runtime import ObserveRuntime
    from apab.storage.db import Database

    settings = make_settings(tmp_path, **(observe or {}))
    db = Database(settings.general.db_path)
    seed(db)
    box = type("Box", (), {})()
    box.db, box.feeds, box.settings = db, [], settings

    def observer_factory(settings, db, store, *, session_id):
        box.observer = FakeObserver(settings, db, store, session_id=session_id)
        return box.observer

    def feed_factory(store, on_event):
        feed = FakeFeed(store, on_event)
        box.feeds.append(feed)
        return feed

    box.rt = ObserveRuntime(settings, db, gamma=FakeGamma(), clob=FakeClob(), observer_factory=observer_factory,
                            feed_factory=feed_factory, debounce_s=0.0, reload_interval_s=1000.0,
                            resolution_interval_s=1000.0, status_interval_s=1000.0, window_recheck_s=0.02,
                            tick_interval_s=0.02)
    return box


def read(path, sql):
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(sql)]
    finally:
        conn.close()


async def test_runtime_records_coverage_daily_traits_and_the_panel(tmp_path, monkeypatch):
    from test_observe_runtime import wait_for

    import apab.observe.runtime as runtime_mod
    from apab.observe.coverage import utc_day

    monkeypatch.setattr(runtime_mod, "STARTUP_BOOKS_SHARE", 0.7)  # 10 of the 14 tokens end the start-up
    box = runtime_box(tmp_path, {"panel_rates": {"partition|*|*": 1.0, "default": 0.0}, "coverage_blip_s": 0.0})
    rt = box.rt
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: box.feeds and rt.coverage is not None, task)
    feed = box.feeds[0]
    for t in ("301", "302", "303", "304"):  # every book of x-ai: usable, but the start-up goes on
        feed.push(t, [(0.30, 100)], [(0.32, 100)])
    await wait_for(lambda: rt.coverage.covered("x-ai"), task)
    await asyncio.sleep(0.1)
    day = utc_day(rt._wall_ms())
    assert "startup" in rt._gaps and rt.obs_store.daily_done(day) == set()  # no row before the start-up ends
    for t in ("101", "102", "103", "104", "105", "106"):  # every book of nr-big: the start-up ends
        feed.push(t, [(0.30, 100)], [(0.32, 100)])
    await wait_for(lambda: rt.coverage.covered("nr-big"), task)
    await wait_for(lambda: rt.obs_store.daily_done(day) == {"x-ai", "nr-big"}, task)
    assert not rt.coverage.covered("nr-small")  # no books yet: no row yet
    feed.on_event({"event_type": "market_resolved", "market": "0xa2", "assets_ids": ["103", "104"]})
    assert "nr-big" not in rt.coverage.tracked()
    await wait_for(lambda: rt.obs_store.pending_rows() == 0 or rt._daily_pending == [], task)
    rt.stop()
    await asyncio.wait_for(task, 5)
    path = rt.db_path
    cov = read(path, "SELECT * FROM obs_coverage")
    assert sorted((r["relationship_id"], r["end_reason"]) for r in cov) == [("nr-big", "resolved"),
                                                                            ("x-ai", "session_end")]
    uni = {r["relationship_id"]: r for r in read(path, "SELECT * FROM obs_universe")}
    assert uni["nr-big"]["panel"] == 1 and uni["nr-big"]["pi"] == 1.0 and uni["nr-big"]["stratum"] == "sample"
    assert uni["x-ai"]["panel"] == 0 and uni["x-ai"]["stratum"] == "ai"  # extended (pi 0 here)
    assert all(r["valid_to_ms"] is not None for r in uni.values())  # closed at session end
    panel = read(path, "SELECT * FROM obs_panel")
    assert {r["relationship_id"] for r in panel} == {"nr-big", "nr-small", "x-ai"}
    rates = {r["stratum"]: r["pi"] for r in read(path, "SELECT * FROM obs_panel_rates")}
    assert rates[uni["nr-big"]["panel_stratum"]] == 1.0 and uni["nr-big"]["panel_stratum"].startswith("partition|")
    assert rates[uni["x-ai"]["panel_stratum"]] == 0.0
    daily = {r["relationship_id"]: r for r in read(path, "SELECT * FROM obs_rel_daily")}
    assert set(daily) == {"nr-big", "nr-small", "x-ai"}
    big = json.loads(daily["nr-big"]["markets"])
    assert all(m["books_usable"] and m["bid"] == 0.30 and m["ask"] == 0.32 for m in big)
    # nr-small's books never came: its row was written at the session end, book fields NULL
    small = json.loads(daily["nr-small"]["markets"])
    assert all(m["books_usable"] is False and m["bid"] is None and m["yes_book"] is None for m in small)
    assert daily["nr-small"]["spread_max"] is None and daily["nr-small"]["gap"] is None
    box.db.close()
    # a second session the same UTC day completes nr-small's row and leaves the complete ones alone
    box2 = runtime_box(tmp_path, {"panel_rates": {"partition|*|*": 1.0, "default": 0.0}, "coverage_blip_s": 0.0})
    rt2 = box2.rt
    task = asyncio.create_task(rt2.run())
    await wait_for(lambda: box2.feeds and rt2.coverage is not None, task)
    for t in box2.feeds[0].assets:
        box2.feeds[0].push(t, [(0.40, 100)], [(0.42, 100)])
    await wait_for(lambda: "nr-small" in rt2.obs_store.daily_done(day), task)
    rt2.stop()
    await asyncio.wait_for(task, 5)
    again = {r["relationship_id"]: r for r in read(path, "SELECT * FROM obs_rel_daily")}
    assert set(again) == set(daily)
    assert again["x-ai"]["session_id"] == daily["x-ai"]["session_id"] == 1  # not written again
    assert again["nr-small"]["session_id"] == 2
    assert all(m["books_usable"] and m["bid"] == 0.40 for m in json.loads(again["nr-small"]["markets"]))
    box2.db.close()


async def test_runtime_refuses_to_start_on_a_lowered_rate_and_closes_a_crashed_sessions_coverage(tmp_path):
    from apab.observe.panel import PanelRatesLowered

    box = runtime_box(tmp_path)
    store = ObservationStore(box.rt.db_path)
    store.save_panel(seed="apab-panel-v1", rates={"partition|unknown|10k+": 0.9}, decisions={}, session_id=1,
                     now_ms=1)
    store.insert("obs_coverage", {"session_id": 1, "relationship_id": "nr-big", "start_ms": 10, "last_alive_ms": 70})
    store.close()
    low = runtime_box(tmp_path, {"panel_rates": {"default": 0.5}})
    with pytest.raises(PanelRatesLowered):
        await low.rt.run(duration_s=0.1)
    ok = runtime_box(tmp_path, {"panel_rates": {"default": 0.95}})  # raising is fine
    await ok.rt.run(duration_s=0.1)
    rows = read(ok.rt.db_path, "SELECT * FROM obs_coverage WHERE session_id = 1")
    assert [(r["end_ms"], r["end_reason"]) for r in rows] == [(70, "crash")]
    assert read(ok.rt.db_path, "SELECT pi FROM obs_panel_rates WHERE stratum = 'partition|unknown|10k+'")[0]["pi"] \
        == 0.95
    for b in (box, low, ok):
        b.db.close()


def test_daily_rows_wait_for_usable_books_and_the_day_end_writes_the_rest(tmp_path):
    from apab.observe.runtime import ObserveRuntime

    store = ObservationStore(tmp_path / "observe.db")
    rt = object.__new__(ObserveRuntime)
    market = SimpleNamespace(condition_id="0xa", yes_token_id="1", no_token_id="2", event_id=None, end_date=None)
    covered = {"r1"}
    rt.obs_store, rt.feed, rt.store, rt.observer, rt.session_id = store, None, None, None, 1
    rt.universe = SimpleNamespace(event_liquidity={}, event_volume={}, event_tags={})
    rt.evaluators = {rid: SimpleNamespace(markets={"0xa": market}) for rid in ("r1", "r2")}
    rt.coverage = SimpleNamespace(covered=lambda rid: rid in covered)
    day1 = 20_000 * 86_400_000
    rt._daily_traits(day1 + 1000)
    assert store.daily_done(day1) == {"r1"}  # r2's books are not usable: it waits
    rt._daily_traits(day1 + 2000)
    assert store.daily_done(day1) == {"r1"}
    rt._daily_traits(day1 + 86_400_000 + 5)  # the next UTC day: r2 gets yesterday's row, books NULL
    store.flush()
    rows = {r["relationship_id"]: r for r in store.query("SELECT * FROM obs_rel_daily WHERE day_ms = ?", (day1,))}
    assert set(rows) == {"r1", "r2"}
    assert json.loads(rows["r2"]["markets"])[0]["books_usable"] is False
    assert json.loads(rows["r1"]["markets"])[0]["books_usable"] is True
    assert store.daily_done(day1) == {"r1"}  # the incomplete row may be completed the same day
    store.close()
