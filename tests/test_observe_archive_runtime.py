"""The raw-feed archive wired into observe mode: MarketFeed's tee (frames, subscriptions,
connection lifecycle), ObserveRuntime (meta, REST snapshots, gaps, status line, session end,
refusing an unwritable directory) and that the trading monitor never archives. Offline fakes."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from test_observe_runtime import (
    FakeClob,
    FakeGamma,
    FakeObserver,
    FakeStore,
    make_settings,
    no_trading,  # noqa: F401 - fixture
    seed,
    stop,
    wait_for,
)
from test_ws import FakeConnector, FakeTime, book, drain, make_feed, started, until

from apab.models import BookSnapshot, Level
from apab.monitor import Monitor, ObserveRuntime
from apab.observe.archive import ArchiveUnavailable, iter_records, list_files, read_index, verify
from apab.polymarket.ws import MarketFeed
from apab.storage.db import Database

# ------------------------------------------------------------------------------------- MarketFeed tee


async def test_the_feed_tees_frames_subscriptions_and_connection_events():
    feed, store, connector, ft, _ = make_feed()
    tee: list[tuple] = []
    feed.set_tee(lambda kind, conn, payload: tee.append((kind, conn, payload)))
    run = await started(feed, connector, ["a", "b"])
    try:
        c0 = connector.conns[0]
        frame = json.dumps([book("a", [("0.4", "1")], [("0.6", "1")])])
        c0.feed(frame)
        c0.feed("PONG")  # keepalive: not archived
        c0.feed("NO NEW ASSETS")
        await drain(c0)
        await feed.set_assets(["a"])
        await feed.set_assets(["a", "c"])
        ft.now += 10  # past the resync interval: a malformed book asks for a fresh one
        bad = json.dumps(book("a", [("0.4", "")], [("0.6", "1")]))
        c0.feed(bad)
        await drain(c0)
        c0.drop()
        await until(lambda: feed.stats()["connected"] == 0)
    finally:
        await run.__aexit__()
    assert tee == [
        ("sub", 0, {"assets": ["a", "b"]}),
        ("open", 0, {"assets": ["a", "b"]}),
        ("ws", 0, frame),
        ("ws", 0, "NO NEW ASSETS"),
        ("unsub", 0, {"assets": ["b"]}),
        ("sub", 0, {"assets": ["c"]}),
        ("ws", 0, bad),
        ("unsub", 0, {"assets": ["a"], "resync": True}),
        ("sub", 0, {"assets": ["a"], "resync": True}),
        ("close", 0, {"reason": "closed by the server"}),
    ]
    assert store.get("a") is not None  # the feed itself worked as always


async def test_a_silent_connection_closes_with_its_reason_and_a_failing_tee_never_breaks_the_feed():
    feed, store, connector, ft, _ = make_feed(FakeTime("manual"), ping_interval_s=10.0, pong_timeout_s=30.0)
    seen: list[tuple] = []

    def tee(kind, conn, payload):
        seen.append((kind, payload))
        if kind == "ws":
            raise RuntimeError("archive bug")

    feed.set_tee(tee)
    run = await started(feed, connector, ["a"])
    try:
        c0 = connector.conns[0]
        c0.feed(book("a", [("0.4", "1")], [("0.6", "1")]))
        await drain(c0)
        assert store.get("a").bids[0].price == 0.4 and feed._tee_errors == 1
        for _ in range(4):  # pings at +10, +20, +30; at +40 the silence exceeds 30 s
            await ft.fire()
        assert c0.closed
    finally:
        await run.__aexit__()
    assert seen[-1] == ("close", {"reason": "no frame/PONG for more than 30s"})


async def test_without_a_tee_the_feed_emits_nothing_and_close_follows_open_only():
    feed, store, connector, ft, _ = make_feed()
    run = await started(feed, connector, ["a"])
    tee: list[tuple] = []
    feed.set_tee(lambda *rec: tee.append(rec))  # set after the connection opened: no close without its open
    try:
        connector.conns[0].feed(book("a", [("0.4", "1")], [("0.6", "1")]))
        await drain(connector.conns[0])
    finally:
        await run.__aexit__()
    assert [r[0] for r in tee] == ["ws"]


# ------------------------------------------------------------------------------------- ObserveRuntime


class BookClob(FakeClob):
    """CLOB fake whose /books answers with ``books``."""

    def __init__(self):
        super().__init__()
        self.books: dict[str, BookSnapshot] = {}

    async def get_books(self, tokens):
        self.book_calls += 1
        return {t: b for t, b in self.books.items() if t in tokens}


def build(tmp_path: Path, *, observe=None, archive_options=None, **kw) -> SimpleNamespace:
    # scope "all" unless a test asks for the panel's (the tests below were written for the whole feed)
    observe = {"archive": True, "archive_dir": str(tmp_path / "arch"), "archive_scope": "all", **(observe or {})}
    settings = make_settings(tmp_path, **observe)
    db = Database(settings.general.db_path)
    seed(db)
    box = SimpleNamespace(store=None, observer=None, settings=settings, db=db, clob=BookClob(), gamma=FakeGamma(),
                          connector=FakeConnector(), feeds=[])

    def store_factory(path, *, max_db_bytes):
        box.store = FakeStore(path, max_db_bytes=max_db_bytes)
        return box.store

    def observer_factory(settings, db, store, *, session_id):
        box.observer = FakeObserver(settings, db, store, session_id=session_id)
        return box.observer

    def feed_factory(store, on_event):
        feed = MarketFeed("wss://example.invalid/ws/market", store, connect=box.connector, on_event=on_event)
        box.feeds.append(feed)
        return feed

    params = dict(debounce_s=0.0, reload_interval_s=1000.0, resolution_interval_s=1000.0, status_interval_s=1000.0,
                  window_recheck_s=0.02, tick_interval_s=0.02)
    params.update(kw)
    box.rt = ObserveRuntime(settings, db, gamma=box.gamma, clob=box.clob, store_factory=store_factory,
                            observer_factory=observer_factory, feed_factory=feed_factory,
                            archive_options=archive_options, **params)
    return box


def rest_copy(held: BookSnapshot, *, ts: int, h: str) -> BookSnapshot:
    return BookSnapshot(held.token_id, held.bids, held.asks, exchange_ts_ms=ts, tick_size=held.tick_size,
                        min_order_size=held.min_order_size, book_hash=h)


def same_entries(rests: list[dict]) -> list[list]:
    """The entries of the compact ("same") REST records, in order. The writer groups snapshots
    handled in the same millisecond and the same batch into one record; under CPU load the two of
    one resync may land in two, so the test reads the entries, not the grouping."""
    return [e for d in rests if set(d) == {"same"} for e in d["same"]]


async def test_observe_archives_the_universe_the_feed_and_rest_snapshots(tmp_path, no_trading):  # noqa: F811
    # deterministic under CPU load: no real-disk floor (the guard would pause on a nearly full
    # test machine), conditions waited on instead of elapsed time, a generous stop deadline
    box = build(tmp_path, observe={"archive_min_free_gb": 0.0})
    rt = box.rt
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: box.connector.conns and box.connector.conns[0].sent, task)
    conn = box.connector.conns[0]
    frame = json.dumps([book("101", [("0.30", "100")], [("0.31", "100")])])
    conn.feed(frame)
    await wait_for(lambda: rt.store.get("101") is not None, task)
    held = rt.store.get("101")
    box.clob.books = {
        "101": rest_copy(held, ts=held.exchange_ts_ms + 5, h="r101"),  # the book held: confirmed
        "104": BookSnapshot("104", (Level(0.2, 7.0),), (Level(0.9, 1.0),), exchange_ts_ms=5, tick_size=0.01,
                            min_order_size=5.0, book_hash="r104"),  # no book yet: applied
    }
    assert await rt.resync_books() == 1
    assert await rt.resync_books() == 0  # nothing changed: both archived compactly
    await wait_for(lambda: rt.archive.stats()["records"] >= 0 and "archive=" in rt.status_line(), task)
    line = rt.status_line()
    assert "MB/day archive_drops=0" in line
    rt.stop()
    await asyncio.wait_for(task, 60)

    recs = list(iter_records(tmp_path / "arch"))
    kinds = [r["k"] for r in recs]
    assert kinds[0] == "meta" and kinds[-1] == "end" and recs[-1]["d"] == {"reason": "session end: stopped"}
    m = recs[0]["d"]
    assert m["full"] is True and m["why"] == "start" and m["settings"]["observe"]["archive"] is True
    assert set(m["universe"]) == {"nr-big", "nr-small", "x-ai"} and m["universe"]["nr-big"]["stratum"] == "top"
    assert m["universe"]["nr-big"]["members"] == [["m0", "0xa1"], ["m1", "0xa2"], ["m2", "0xa3"]]
    assert set(m["markets"]) == {"0xa1", "0xa2", "0xa3", "0xb1", "0xb2", "0xc1", "0xc2"}
    assert m["markets"]["0xa1"]["yes_token_id"] == "101" and set(m["events"]) == {"E1", "E2", "E3", "E4"}
    tokens = sorted(t for cid in m["markets"] for t in (m["markets"][cid]["yes_token_id"],
                                                         m["markets"][cid]["no_token_id"]))
    sub = next(r for r in recs if r["k"] == "sub")
    opened = next(r for r in recs if r["k"] == "open")
    assert sorted(sub["d"]["assets"]) == tokens and sorted(opened["d"]["assets"]) == tokens
    assert any(r["k"] == "ws" and r["d"] == json.loads(frame) for r in recs)
    rests = [r["d"] for r in recs if r["k"] == "rest"]
    assert [d.get("asset_id") for d in rests[:2]] == ["101", "104"]
    assert all(set(d) == {"same"} for d in rests[2:]) and 1 <= len(rests[2:]) <= 2
    assert same_entries(rests[2:]) == [["101", held.exchange_ts_ms + 5, "r101", held.tick_size, held.min_order_size],
                                       ["104", 5, "r104", 0.01, 5.0]]
    assert next(r for r in recs if r["k"] == "close")["d"] == {"reason": "stopped"}
    # the session is closed: the file is finished and indexed, the counters kept
    assert verify(tmp_path / "arch", deep=True)["errors"] == []
    (f,) = list_files(tmp_path / "arch")
    assert read_index(tmp_path / "arch")[f.rel]["records"] == len(recs)
    archive = box.store.sessions[1]["counters"]["archive"]
    assert archive["records"] == len(recs) and archive["rest_same"] == 2 and archive["dropped"] == 0
    assert box.store.gaps == {} or all(g["kind"] not in ("archive_drop", "archive_stopped")
                                       for g in box.store.gaps.values())


async def test_the_panel_scope_archives_the_panels_frames_only(tmp_path, no_trading):  # noqa: F811
    box = build(tmp_path, observe={"archive_min_free_gb": 0.0, "archive_scope": "panel",
                                   "panel_rates": {"partition|*|*": 1.0, "default": 0.0}})
    rt = box.rt
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: box.connector.conns and box.connector.conns[0].sent, task)
    conn = box.connector.conns[0]
    conn.feed(json.dumps([book("101", [("0.30", "100")], [("0.31", "100")]),  # nr-big: panel
                          book("301", [("0.30", "100")], [("0.31", "100")])]))  # x-ai: not in the panel
    conn.feed(json.dumps(book("302", [("0.30", "100")], [("0.31", "100")])))
    await wait_for(lambda: rt.store.get("101") is not None and rt.store.get("302") is not None, task)
    assert rt.archive.stats()["scope"] == "panel" and rt.archive.stats()["scope_tokens"] == 10
    await stop(box, task)
    recs = list(iter_records(tmp_path / "arch"))
    scope = next(r["d"] for r in recs if r["k"] == "scope")
    assert scope["scope"] == "panel" and scope["full"] is True
    assert scope["tokens"] == sorted(["101", "102", "103", "104", "105", "106", "201", "202", "203", "204"])
    frames = [r["d"] for r in recs if r["k"] == "ws"]
    assert frames == [[book("101", [("0.30", "100")], [("0.31", "100")])]]  # cut down; 302 left out
    assert box.store.sessions[1]["counters"]["archive"]["out_of_scope"] == 1


async def test_a_universe_reload_archives_only_what_changed(tmp_path, no_trading):  # noqa: F811
    box = build(tmp_path)
    rt = box.rt
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: box.connector.conns and box.connector.conns[0].sent, task)
    await rt.refresh_market_info(wait_s=2.0)  # CLOB records arrive: the next reload applies them
    await rt.reload()
    await rt.reload()  # nothing new: no meta record
    await stop(box, task)
    metas = [r["d"] for r in iter_records(tmp_path / "arch") if r["k"] == "meta"]
    assert [m["why"] for m in metas] == ["start", "reload"]
    assert set(metas[1]) <= {"full", "why", "markets", "market_info", "universe", "events"}
    assert metas[1]["market_info"]["removed"] == [] and set(metas[1]["market_info"]["set"]) == {
        "0xa1", "0xa2", "0xa3", "0xb1", "0xb2", "0xc1", "0xc2"}
    assert metas[1]["market_info"]["set"]["0xa1"]["record"]["tokens"] == {"YES": "101", "NO": "102"}


async def test_dropped_records_become_an_archive_drop_gap(tmp_path, no_trading):  # noqa: F811
    # the writer thread starts late: its queue only grows, so past the tiny bound frames are dropped
    box = build(tmp_path, archive_options={"queue_limit_bytes": 64, "start": False})
    rt = box.rt
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: box.connector.conns and box.connector.conns[0].sent, task)
    conn = box.connector.conns[0]
    for i in range(5):
        conn.feed(json.dumps([book("101", [("0.30", str(100 + i))], [("0.31", "100")])]))
    await wait_for(lambda: rt.archive.dropped >= 5, task)
    await wait_for(lambda: "archive_drop" in rt._gaps, task)
    assert "archive_drops=" in rt.status_line() and "archive_drop" in rt.status_line()
    rt.archive.start()
    assert await asyncio.to_thread(rt.archive.sync)
    conn.feed(json.dumps([book("102", [("0.60", "1")], [("0.70", "1")])]))  # accepted again
    await wait_for(lambda: "archive_drop" not in rt._gaps, task)
    await stop(box, task)
    (gap,) = [g for g in box.store.gaps.values() if g["kind"] == "archive_drop"]
    assert gap["end_ms"] is not None and gap["detail"]["records"] == rt.archive.dropped >= 5
    recs = list(iter_records(tmp_path / "arch"))
    (drop,) = [r for r in recs if r["k"] == "drop"]
    assert drop["d"]["records"] == rt.archive.dropped


async def test_without_the_disk_guard_a_full_drive_stops_archiving_but_observing_goes_on(
        tmp_path, no_trading, caplog):  # noqa: F811
    # the guard cannot be set up: the writer's own limit is the fallback (with the guard: a pause,
    # test_observe_archive_guard_wiring.py)
    box = build(tmp_path, archive_options={"disk_usage": lambda path: SimpleNamespace(free=1e9)})
    rt = box.rt

    def no_guard(*args, **kw):
        raise OSError("no guard")

    rt._archive_guard_factory = no_guard
    task = asyncio.create_task(rt.run())
    await wait_for(lambda: "archive_stopped" in rt._gaps, task)
    assert "archive=stopped" in rt.status_line()
    n = len(box.observer.observed)
    rt._mark_dirty({"nr-big"})
    await wait_for(lambda: len(box.observer.observed) > n, task)  # still observing
    await stop(box, task)
    (gap,) = [g for g in box.store.gaps.values() if g["kind"] == "archive_stopped"]
    assert "observe.archive_min_free_gb" in gap["detail"]["reason"] and gap["detail"]["open_at_end"] is True
    assert "ARCHIVE STOPPED" in caplog.text
    assert box.store.sessions[1]["reason"] == "stopped"
    assert rt.archive_guard is None and rt.errors["archive guard setup"] == 1


def test_an_unwritable_archive_directory_refuses_to_start(tmp_path):
    blocker = tmp_path / "file"
    blocker.write_text("x")
    settings = make_settings(tmp_path, archive=True, archive_dir=str(blocker / "archive"))
    db = Database(settings.general.db_path)
    try:
        with pytest.raises(ArchiveUnavailable, match="cannot be created or written"):
            ObserveRuntime(settings, db, gamma=FakeGamma(), clob=FakeClob())
    finally:
        db.close()
    assert not (settings.data_path / "observe.db").exists()
    assert not (settings.data_path / "monitor.lock").exists()


def test_archiving_off_creates_nothing_and_shows_off(tmp_path):
    settings = make_settings(tmp_path)
    db = Database(settings.general.db_path)
    try:
        rt = ObserveRuntime(settings, db, gamma=FakeGamma(), clob=FakeClob())
        assert rt.archive_dir is None and rt.archive is None and "archive=off" in rt.status_line()
    finally:
        db.close()
    assert not (settings.data_path / "archive").exists()


async def test_the_trading_monitor_never_archives(tmp_path):
    from test_e2e import FakePolymarket, monitor_for
    from test_e2e import seed as e2e_seed

    settings, db, _ = e2e_seed(tmp_path)
    settings.observe.archive = True
    settings.observe.archive_dir = str(tmp_path / "arch")
    mon, feeds = monitor_for(settings, db, FakePolymarket())
    try:
        await mon.run(duration_s=0.3)
        await mon.resync_books()
    finally:
        await mon.clob.aclose()
        await mon.gamma.aclose()
    assert feeds and getattr(mon, "archive", None) is None
    assert type(mon).resync_books is Monitor.resync_books
    assert not (tmp_path / "arch").exists() and not (settings.data_path / "archive").exists()
