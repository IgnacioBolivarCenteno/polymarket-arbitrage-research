"""Worker process robustness: the start-up that waits for the snapshots (tokens
without an order book are not pending), and other robustness items."""

from __future__ import annotations

import asyncio

from test_observe_runtime import gap_runtime, gaps

from apab.observe import startup as startup_mod
from apab.observe.controller import PRE_S2_RULES
from apab.observe.coverage import CoverageTracker, Usability
from apab.polymarket.books import OrderBookStore

TOKENS = [f"t{i:03d}" for i in range(108)]
BOOKLESS = set(TOKENS[:18])  # 18 of 108 (17%): no order book exists at the exchange


class ProbeClob:
    """``POST /books``: the books that exist (here: every token but ``none``)."""

    def __init__(self, none: set[str]):
        self.none = none
        self.asked: list[list[str]] = []

    async def get_books(self, tokens):
        self.asked.append(list(tokens))
        return {t: object() for t in tokens if t not in self.none}


async def _ticks(rt, clocks, seconds: float, step: float = 1.0) -> None:
    t = 0.0
    while t < seconds:
        clocks.advance(step)
        rt.tick()
        for _ in range(3):  # the probe task runs
            await asyncio.sleep(0)
        t += step


def _startup_runtime(tmp_path, none: set[str]):
    box, clocks = gap_runtime(tmp_path)
    rt = box.rt
    rt.clob = ProbeClob(none)
    rt.subscribed = set(TOKENS)
    rt.tick()
    (gap,) = gaps(box, "startup")
    return box, clocks, rt, gap


async def test_a_worker_with_bookless_tokens_closes_its_start_up_within_seconds_of_the_snapshots(tmp_path):
    box, clocks, rt, gap = _startup_runtime(tmp_path, BOOKLESS)
    await _ticks(rt, clocks, 5)
    assert gap["end_ms"] is None  # the feed's dumps are not in yet
    for t in TOKENS:
        if t not in BOOKLESS:
            rt.feed.push(t, [(0.4, 1)], [(0.5, 1)])
    snapshots_at = clocks.wall
    await _ticks(rt, clocks, 10)
    assert gap["end_ms"] is not None
    assert gap["end_ms"] - snapshots_at <= (startup_mod.PROBE_STALL_S + 2) * 1000
    d = gap["detail"]
    assert d["books"] == 90 and d["bookless"] == 18 and d["pending"] == 0 and d["timed_out"] is False
    assert sorted(rt.clob.asked[0]) == sorted(BOOKLESS)  # only the tokens still without a book were asked


async def test_a_worker_whose_snapshots_are_really_late_keeps_its_start_up_open(tmp_path):
    box, clocks, rt, gap = _startup_runtime(tmp_path, set())  # every token has a book at the exchange
    for t in TOKENS[:54]:
        rt.feed.push(t, [(0.4, 1)], [(0.5, 1)])
    await _ticks(rt, clocks, 60)
    assert gap["end_ms"] is None and rt.clob.asked  # asked: they all have books, the feed is late
    assert len(rt.clob.asked) <= 2  # a token known to have a book is not asked again
    for t in TOKENS[54:]:
        rt.feed.push(t, [(0.4, 1)], [(0.5, 1)])
    await _ticks(rt, clocks, 1)
    assert gap["end_ms"] == clocks.wall and "bookless" not in gap["detail"]


async def test_no_probe_while_a_connection_is_down_or_books_still_arrive(tmp_path):
    box, clocks, rt, gap = _startup_runtime(tmp_path, BOOKLESS)
    rt.feed.connections, rt.feed.connected = 2, 1
    for t in TOKENS[18:]:
        rt.feed.push(t, [(0.4, 1)], [(0.5, 1)])
    await _ticks(rt, clocks, 20)
    assert rt.clob.asked == [] and gap["end_ms"] is None
    rt.feed.connected = 2
    await _ticks(rt, clocks, 2)
    assert rt.clob.asked == []  # the books held must stay put for PROBE_STALL_S with every connection up
    await _ticks(rt, clocks, 4)
    assert gap["end_ms"] is not None


async def test_the_time_limit_is_the_last_resort_and_names_what_is_pending(tmp_path, caplog):
    box, clocks, rt, gap = _startup_runtime(tmp_path, BOOKLESS)
    rt.clob = object()  # no get_books (as the replay): nothing can be asked
    for t in TOKENS[18:]:
        rt.feed.push(t, [(0.4, 1)], [(0.5, 1)])
    await _ticks(rt, clocks, 290, step=10.0)
    assert gap["end_ms"] is None
    with caplog.at_level("WARNING"):
        await _ticks(rt, clocks, 20, step=10.0)
    d = gap["detail"]
    assert d["timed_out"] is True and d["pending"] == 18 and d["pending_ids"] == sorted(BOOKLESS)[:5]
    assert any(getattr(r, "event", None) == "startup_timed_out" for r in caplog.records)


async def test_a_failed_probe_is_asked_again(tmp_path):
    box, clocks, rt, gap = _startup_runtime(tmp_path, BOOKLESS)
    calls = []

    async def failing(tokens):
        calls.append(tokens)
        if len(calls) == 1:
            raise OSError("network")
        return {}

    rt.clob.get_books = failing
    for t in TOKENS[18:]:
        rt.feed.push(t, [(0.4, 1)], [(0.5, 1)])
    await _ticks(rt, clocks, 8)
    assert len(calls) == 1 and gap["end_ms"] is None
    await _ticks(rt, clocks, startup_mod.PROBE_RETRY_S)
    assert len(calls) == 2 and gap["end_ms"] is not None


def test_mirrored_tokens_count_as_bookless_through_their_source():
    sb = startup_mod.StartupBooks()
    sb.answered(["y1", "y2"], {"y2": object()})
    assert sb.bookless == {"y1"} and sb.with_book == {"y2"}
    assert sb.count_bookless(["n1", "y1", "n2"], {"n1": "y1", "n2": "y2"}) == 2


def test_coverage_never_starts_while_one_of_the_relationship_s_books_is_missing(tmp_path):
    """The CHECK of item 1: closing the start-up claims nothing; a relationship is covered only
    once EVERY book its evaluator needs is usable, and a token without a book never is."""
    clock = [100.0]
    books = OrderBookStore(clock=lambda: clock[0])
    rows: list[dict] = []

    class Store:
        def insert(self, table, row):
            rows.append(row)
            return len(rows)

        def update(self, *a, **k):
            pass

    books.apply_snapshot("a", [(0.4, 1)], [(0.5, 1)])
    books.apply_snapshot("b", [(0.4, 1)], [(0.5, 1)])  # "c": no book, ever
    tracker = CoverageTracker(Store(), 1, Usability(books, max_age_ms=3000.0), blip_s=5.0)
    tracker.set_tracked({"r": (("a", "b", "c"), ("m1", "m2")), "s": (("a", "b"), ("m1",))}, 1000)
    tracker.tick(2000)
    assert not tracker.covered("r") and tracker.covered("s")
    books.apply_snapshot("c", [(0.4, 1)], [(0.5, 1)])
    tracker.tick(3000)
    assert tracker.covered("r")


# ------------------------------------------------------------------------------- item 2: one rule for every death


def _q(path, sql, params=()):
    import sqlite3

    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def test_a_killed_single_process_leaves_no_time_between_its_coverage_and_its_session_end(tmp_path):
    from apab.observe.store import UNCLEAN_END, ObservationStore

    p = tmp_path / "observe.db"
    st = ObservationStore(p)
    sid = st.start_session(apab_version="t", settings={}, started_ms=1000)
    st.insert("obs_coverage", {"session_id": sid, "relationship_id": "r", "start_ms": 2000})
    st.insert("obs_coverage", {"session_id": sid, "relationship_id": "s", "start_ms": 30_000})
    st.flush()
    st.checkpoint_coverage(sid, 20_000)  # "s" started after the checkpoint: its end is its start
    st.insert("obs_windows", {"session_id": sid, "relationship_id": "r", "kind": "k", "k": 2, "opened_ms": 21_000,
                              "last_seen_ms": 45_000})
    st.flush()
    st.close()  # SIGKILL: nothing ended
    nxt = ObservationStore(p)  # the next start, in the runtime's order: coverage first, then the session
    assert nxt.close_crashed_coverage() == 2
    assert nxt.close_unfinished_sessions() == [(sid, 45_000)]
    nxt.close()
    gaps = _q(p, "SELECT kind, start_ms, end_ms, worker FROM obs_gaps")
    assert gaps == [{"kind": "crash", "start_ms": 20_000, "end_ms": 45_000, "worker": None}]
    assert _q(p, "SELECT end_reason FROM obs_sessions")[0]["end_reason"] == UNCLEAN_END


def test_a_killed_coordinator_leaves_a_down_gap_per_worker_from_its_coverage_end(tmp_path):
    from apab.observe.store import ObservationStore

    p = tmp_path / "observe.db"
    co = ObservationStore(p, id_slot=0, id_stride=3)
    sid = co.start_session(apab_version="t", settings={}, started_ms=1000)
    co.flush()
    for i, alive in ((0, 20_000), (1, 30_000)):
        w = ObservationStore(p, worker=i, id_slot=i + 1, id_stride=3, migrate=False)
        w.insert("obs_coverage", {"session_id": sid, "relationship_id": f"r{i}", "start_ms": 2000})
        w.flush()
        w.checkpoint_coverage(sid, alive)
        w.close()
    co.open_gap(sid, "lag", 50_000, {})  # the latest sign of life of the session
    co.flush()
    co.close()
    nxt = ObservationStore(p, id_slot=0, id_stride=3)  # the next coordinator's order: sessions first
    assert nxt.close_unfinished_sessions() == [(sid, 50_000)]
    assert nxt.close_crashed_coverage() == 2
    nxt.close()
    gaps = _q(p, "SELECT kind, start_ms, end_ms, worker FROM obs_gaps WHERE kind = 'worker_down' ORDER BY worker")
    assert gaps == [{"kind": "worker_down", "start_ms": 20_000, "end_ms": 50_000, "worker": 0},
                    {"kind": "worker_down", "start_ms": 30_000, "end_ms": 50_000, "worker": 1}]


def test_a_clean_session_gets_no_crash_gap(tmp_path):
    from apab.observe.store import ObservationStore

    p = tmp_path / "observe.db"
    st = ObservationStore(p)
    sid = st.start_session(apab_version="t", settings={}, started_ms=1000)
    st.insert("obs_coverage", {"session_id": sid, "relationship_id": "r", "start_ms": 2000, "end_ms": 9000,
                               "end_reason": "session_end"})
    st.end_session(sid, ended_ms=9000, reason="stopped", counters={})
    st.close()
    nxt = ObservationStore(p)
    assert nxt.close_crashed_coverage() == 0 and nxt.close_unfinished_sessions() == []
    nxt.close()
    assert _q(p, "SELECT * FROM obs_gaps") == []


# ------------------------------------------------------------------------------- item 6: a sync during a run


async def test_a_reload_during_a_catalog_sync_never_reads_half_a_pass(tmp_path):
    """Every write of the sync (a batch of the listing, the retirement) is one transaction with
    markets and events together: a reader at ANY commit sees no market without its event, and no
    market retired while its event is not."""
    import copy
    import sqlite3
    from contextlib import contextmanager

    from test_catalog_sync import EV_NR, EV_X

    from apab.discovery.catalog import sync_catalog
    from apab.storage.db import Database

    path = tmp_path / "apab.db"
    db = Database(path)
    old = copy.deepcopy(EV_X)  # a canned earlier catalog: an event the new listing no longer has
    old["id"], old["markets"][0]["conditionId"], old["markets"][0]["id"] = "300", "0xgone", "mg"

    class Source:
        def __init__(self, events):
            self.events = events

        async def iter_events(self, *, closed=False, limit=100, **filters):
            for e in self.events:
                yield copy.deepcopy(e)

    await sync_catalog(db, Source([old]), batch_events=1)
    states = []
    orig = db.transaction

    @contextmanager
    def watched():
        with orig() as c:
            yield c
        r = sqlite3.connect(path)  # another reader (the observer), between two commits of the sync
        try:
            orphan = r.execute("SELECT COUNT(*) FROM markets m WHERE m.event_id IS NOT NULL AND NOT EXISTS "
                               "(SELECT 1 FROM events e WHERE e.event_id = m.event_id)").fetchone()[0]
            split = r.execute("SELECT COUNT(*) FROM markets m JOIN events e ON e.event_id = m.event_id "
                              "WHERE m.closed = 1 AND e.closed = 0 AND e.event_id = '300'").fetchone()[0]
            states.append((orphan, split))
        finally:
            r.close()

    db.transaction = watched
    stats = await sync_catalog(db, Source([EV_NR, EV_X]), batch_events=1)
    db.transaction = orig
    assert stats.complete and stats.retired_markets == 1 and stats.retired_events == 1
    assert states and all(s == (0, 0) for s in states), states
    db.close()


# ------------------------------------------------------------------------------- item 7: the memory safety net


def test_the_rss_guard_needs_three_new_heartbeats_and_spaces_its_restarts():
    from apab.observe.supervisor import RssGuard

    g = RssGuard(500.0, 3600.0)
    g.observe(1, 600.0, 1)
    g.observe(1, 600.0, 1)  # the same heartbeat again: not counted twice
    g.observe(1, 600.0, 2)
    assert not g.due(1, 0.0)
    g.observe(1, 400.0, 3)  # back under: starts over
    for hb in (4, 5, 6):
        g.observe(1, 600.0, hb)
    assert g.due(1, 10.0)
    g.restarted(1, 10.0, 1234, 600.0)
    assert g.last == {"at_ms": 1234, "key": 1, "rss_mb": 600.0, "limit_mb": 500.0} and g.count == 1
    for hb in (7, 8, 9):
        g.observe(2, 900.0, hb)
    assert not g.due(2, 100.0) and g.due(2, 3610.0)  # at most one every min_s, whichever worker
    off = RssGuard(0.0)
    for hb in (1, 2, 3, 4):
        off.observe(0, 1e9, hb)
    assert not off.due(0, 1e9)


def test_the_supervisor_restarts_a_fat_observer_cleanly(tmp_path):
    import sys
    import time

    import test_observe_supervisor as ts

    from apab.observe.status import read_json
    from apab.observe.supervisor import Supervisor

    script = tmp_path / "fat.py"
    script.write_text(ts.SCRIPTS["beat"].replace('"heartbeat_ms": int(time.time() * 1000)',
                                                 '"heartbeat_ms": int(time.time() * 1000), "rss_mb": 900.0'))
    obs = tmp_path / "data" / "observe"
    sup = Supervisor([sys.executable, str(script), str(obs / "status.json")], obs, hang_timeout_s=30.0,
                     stop_timeout_s=2.0, backoff_start_s=0.05, poll_s=0.02, rss_restart_mb=500.0,
                     rss_restart_min_s=3600.0)
    try:
        sup.acquire()
        first = None
        deadline = time.monotonic() + 15
        while sup.rss_guard.count < 1:
            assert time.monotonic() < deadline, sup.document()
            sup.step()
            first = first or (sup.child.pid if sup.child is not None else None)
            time.sleep(0.03)
        assert sup.restarts[-1].reason == "memory" and sup.restarts[-1].exit_code == 0  # a clean stop
        sup.step()
        assert sup.child is not None and sup.child.pid != first  # started again at once, no back-off
        end = time.monotonic() + 1.0
        while time.monotonic() < end:  # still fat, but not again within min_s
            sup.step()
            time.sleep(0.03)
        assert sup.rss_guard.count == 1
        doc = read_json(obs / "supervisor.json")
        assert doc["memory_guard"]["rss_restart_mb"] == 500.0 and doc["memory_guard"]["last"]["rss_mb"] == 900.0
    finally:
        sup.shutdown()


def test_a_worker_over_its_memory_limit_is_restarted_cleanly_with_a_gap_of_its_own(tmp_path):
    import observe_worker_fakes as fakes
    from test_observe_workers import PARTS, q, seeded, until

    from apab.observe.status import read_json
    from apab.observe.workers import Coordinator

    settings, db = seeded(tmp_path, worker_rss_restart_mb=1.0, worker_rss_restart_min_s=1000.0)
    obs_db = settings.data_path / "observe.db"
    co = Coordinator(settings, db, parts=PARTS, start_method="spawn", reload_interval_s=1000.0, check_s=0.1,
                     status_interval_s=0.2)
    assert fakes  # (the parts module)

    async def scenario() -> None:
        task = asyncio.create_task(co.run(None))
        await until(lambda: co.rss_guard.count == 1, task, what="a memory restart")
        victim = co.rss_guard.last["key"]
        w = co.workers[victim]
        await until(lambda: w.restarts == 1 and w.alive() and w.down_gap is None, task, what="its successor runs")
        sql = "SELECT start_ms, end_ms, detail, worker FROM obs_gaps WHERE kind = 'worker_down'"
        await until(lambda: [g for g in q(obs_db, sql) if g["end_ms"] is not None], task, what="gap written")
        gaps = q(obs_db, sql)
        assert len(gaps) == 1 and gaps[0]["worker"] == victim and gaps[0]["end_ms"] is not None
        detail = json.loads(gaps[0]["detail"])
        assert detail["why"] == "memory" and detail["limit_mb"] == 1.0
        ends = q(obs_db, "SELECT DISTINCT end_reason FROM obs_coverage WHERE worker = ? AND end_ms IS NOT NULL",
                 (victim,))
        assert [r["end_reason"] for r in ends] == ["worker_restart"]  # closed by itself: not a crash
        other = 1 - victim
        assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_coverage WHERE worker = ? AND end_ms IS NOT NULL",
                 (other,))[0]["n"] == 0  # one at a time: the other one untouched
        await asyncio.sleep(1.0)
        assert co.rss_guard.count == 1  # not again within min_s
        co.write_status()
        st = read_json(settings.data_path / "observe" / "status.json")
        assert st["memory_guard"]["rss_restart_mb"] == 1.0 and st["memory_guard"]["last"]["key"] == victim
        assert len(q(obs_db, "SELECT * FROM obs_worker_stats")) == 2  # written during the run (a crash keeps them)
        co.stop()
        await asyncio.wait_for(task, 30)

    import json

    asyncio.run(scenario())
    db.close()
    # item 5: each worker's counters of the session survive it, summed over its processes
    stats = {r["worker"]: dict(r) for r in q(obs_db, "SELECT * FROM obs_worker_stats")}
    victim = co.rss_guard.last["key"]
    assert stats[victim]["processes"] == 2 and stats[victim]["restarts"] == 1
    assert stats[1 - victim]["processes"] == 1 and stats[1 - victim]["restarts"] == 0
    for row in stats.values():
        assert row["frames"] > 0 and row["cpu_s"] > 0 and row["transactions"] > 0 and row["peak_rss_mb"] > 0
        assert row["evaluations"] > 0 and row["lock_waits_over_100ms"] is not None
    from io import StringIO

    from rich.console import Console

    from apab.observe.analysis import build_report, render_report

    rep = build_report(obs_db)
    buf = StringIO()
    render_report(rep, Console(file=buf, width=300))
    lines = [x for x in buf.getvalue().splitlines() if " worker " in x and "process(es)" in x]
    assert len(lines) == 2 and "2 process(es), 1 restart(s)" in lines[victim]


def test_the_doctor_shows_the_memory_limit_and_the_last_restart():
    from apab.observe.doctor import check_observer

    now = 1_800_000_000_000
    status = {"state": "running", "written_ms": now, "process": {"pid": 1, "heartbeat_ms": now, "status_every_s": 5},
              "memory_guard": {"rss_restart_mb": 1500.0, "restarts": 1,
                               "last": {"at_ms": now - 7_200_000, "key": 2, "rss_mb": 1612.0}}}
    (c,) = check_observer(True, status, None, now, alive=lambda pid: True)[:1]
    assert "memory restart above 1500 MB: 1 so far, last 2.0 h ago (1612.0 MB)" in c.detail


# ------------------------------------------------------------------------------- item 3: balance by measured cost


def test_the_estimate_weighs_evaluations_and_balances_what_the_book_count_did_not():
    from apab.observe.assignment import EVAL_WEIGHT, estimate_loads, plan, relationship_cost

    assert relationship_cost(1000.0, 10.0) == 1000.0 + 10.0 * EVAL_WEIGHT
    # four components: two busy books evaluated rarely, two quiet books evaluated a lot (expensive)
    g = {"busy1": ["a1", "a2"], "busy2": ["b1", "b2"], "dear1": ["c1", "c2"], "dear2": ["d1", "d2"],
         "new": ["e1", "e2"]}
    measured = {"busy1": (100_000.0, 100.0), "busy2": (100_000.0, 100.0),
                "dear1": (10_000.0, 4_000.0), "dear2": (10_000.0, 4_000.0)}
    est = estimate_loads(g, measured)
    assert est["dear1"] == 10_000.0 + 4_000.0 * EVAL_WEIGHT
    import statistics

    assert est["new"] == statistics.median(v / 2 for k, v in est.items() if k != "new") * 2  # median per token
    del g["new"]
    p = plan(g, 2, loads=est)
    cost = [sum(est[r] for r in p.of(w)) for w in range(2)]
    assert max(cost) / (sum(cost) / 2) <= 1.15
    assert p.worker_of["dear1"] != p.worker_of["dear2"]  # the book count alone would have paired them
    assert estimate_loads(g, {"busy1": 5.0})["busy1"] == 5.0  # a plain number: the cost itself


# ------------------------------------------------------------------------------- item 8: deaths at awkward moments


def _no_overlap_and_all_closed(obs_db):
    from test_observe_workers import q

    rows = q(obs_db, "SELECT relationship_id, start_ms, end_ms FROM obs_coverage ORDER BY relationship_id, start_ms")
    assert rows and all(r["end_ms"] is not None for r in rows)
    for a, b in zip(rows, rows[1:], strict=False):
        if a["relationship_id"] == b["relationship_id"]:
            assert a["end_ms"] <= b["start_ms"], (a, b)
    assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_assignment WHERE until_ms IS NULL")[0]["n"] == 0
    assert q(obs_db, "SELECT COUNT(*) AS n FROM obs_windows WHERE closed_ms IS NULL")[0]["n"] == 0


def _death_scenario(tmp_path, parts, *, reload_s=1000.0, hook=None):
    from test_observe_workers import q, seeded, until

    from apab.observe.workers import Coordinator

    settings, db = seeded(tmp_path)
    obs_db = settings.data_path / "observe.db"
    co = Coordinator(settings, db, parts=parts, start_method="spawn", reload_interval_s=reload_s, check_s=0.1,
                     status_interval_s=0.2)
    if hook is not None:
        hook(co)
    out = {}

    async def scenario() -> None:
        task = asyncio.create_task(co.run(None))
        await until(lambda: co.workers[1].restarts >= 1, task, what="worker 1 died")
        await until(lambda: co.workers[1].alive() and co.workers[1].down_gap is None, task, what="restarted")
        sql = "SELECT relationship_id, worker FROM obs_coverage WHERE end_ms IS NULL"
        await until(lambda: len(q(obs_db, sql)) == 2, task, what="both relationships covered again")
        out["open_assignment"] = [dict(r) for r in q(obs_db, "SELECT relationship_id, worker FROM obs_assignment "
                                                             "WHERE until_ms IS NULL")]
        co.stop()
        await asyncio.wait_for(task, 30)

    asyncio.run(scenario())
    db.close()
    _no_overlap_and_all_closed(obs_db)
    gaps = q(obs_db, "SELECT start_ms, end_ms, worker, detail FROM obs_gaps WHERE kind = 'worker_down'")
    assert len(gaps) == 1 and gaps[0]["worker"] == 1 and gaps[0]["end_ms"] is not None
    crash = q(obs_db, "SELECT end_ms FROM obs_coverage WHERE end_reason = 'crash'")
    assert all(gaps[0]["start_ms"] <= r["end_ms"] for r in crash)  # no time in neither
    rids = sorted(r["relationship_id"] for r in out["open_assignment"])
    assert rids == sorted(set(rids))  # each relationship in force in one assignment only
    return obs_db, crash


def test_a_worker_dying_during_its_own_start_up(tmp_path):
    obs_db, crash = _death_scenario(tmp_path, "observe_worker_fakes:parts_die_at_start")
    assert crash == []  # it died before any coverage: nothing to close, nothing claimed
    assert (tmp_path / "data" / "died-w1").exists()


def test_a_worker_dying_during_a_reload(tmp_path):
    obs_db, crash = _death_scenario(tmp_path, "observe_worker_fakes:parts_die_in_reload")
    assert (tmp_path / "data" / "died-w1").exists()


def test_a_worker_dying_while_the_coordinator_writes_the_assignment(tmp_path):
    import os
    import signal

    def hook(co):
        def wrap():
            real = co.obs_store.record_assignment
            calls = []

            def record(*a, **kw):
                calls.append(1)
                w = co.workers[1]
                if len(calls) == 2 and w.alive():  # the first reload after the start
                    os.kill(w.pid, signal.SIGKILL)
                return real(*a, **kw)

            co.obs_store.record_assignment = record

        real_open = co._open

        def opened():
            real_open()
            wrap()

        co._open = opened

    _death_scenario(tmp_path, "observe_worker_fakes:parts", reload_s=2.0, hook=hook)


def test_a_workers_controller_under_forced_overload_sheds_no_panel_member_and_records_its_worker(tmp_path):
    import observe_worker_fakes as fakes
    from test_observe_workers import PARTS, q, until

    from apab.observe.workers import Coordinator
    from apab.storage.db import Database

    ctl = {**PRE_S2_RULES, "period_s": 0.2, "confirm_periods": 1, "shed_step": 1.0, "high_cpu_pct": 0.001, "low_cpu_pct": 0.0005,
           "readd_after_s": 1000.0, "min_shed_s": 0.0, "min_tracked_s": 0.0, "probation_s": 0.0,
           "grace_after_gap_s": 0.0}
    settings = fakes.make_settings(tmp_path, workers=2, panel_rates={"partition|*|*": 1.0, "default": 0.0},
                                   controller=ctl)
    db = Database(settings.general.db_path)
    fakes.seed_x(db)
    obs_db = settings.data_path / "observe.db"
    co = Coordinator(settings, db, parts=PARTS, start_method="spawn", reload_interval_s=1000.0, check_s=0.1,
                     status_interval_s=0.2)

    async def scenario() -> None:
        task = asyncio.create_task(co.run(None))
        sql = "SELECT rid, worker, reason FROM obs_controller WHERE action = 'shed'"
        await until(lambda: obs_db.exists() and q(obs_db, sql), task, what="a shed")
        await asyncio.sleep(2.0)  # overloaded all along: whatever else it would shed, it has shed by now
        co.stop()
        await asyncio.wait_for(task, 30)

    asyncio.run(scenario())
    db.close()
    owner = {r["relationship_id"]: r["worker"] for r in q(obs_db, "SELECT relationship_id, worker FROM obs_assignment")}
    sheds = q(obs_db, "SELECT rid, worker, reason FROM obs_controller WHERE action = 'shed'")
    assert {r["rid"] for r in sheds} == {"x-ai"}  # the partitions are panel members: never shed
    assert all(r["worker"] == owner["x-ai"] for r in sheds)  # recorded with the worker that shed it
    cov = q(obs_db, "SELECT end_reason FROM obs_coverage WHERE relationship_id = 'x-ai' ORDER BY id")
    assert cov and cov[0]["end_reason"] == "shed"


# ------------------------------------------------------------------------------- item 4: reconnects across workers


def _max_in_window(times: list[float], window: float) -> int:
    times = sorted(times)
    best, j = 0, 0
    for i, t in enumerate(times):
        while times[j] < t - window + 1e-9:
            j += 1
        best = max(best, i - j + 1)
    return best


def test_slotted_buckets_of_k_workers_never_open_faster_than_one_process():
    from apab.polymarket.feed_health import TokenBucket

    clock = [100.0]
    grants: list[float] = []

    async def sleep(s):  # virtual time: a sleeper wakes when the clock reaches its time
        target = clock[0] + s
        while clock[0] < target - 1e-12:
            await asyncio.sleep(0)
            clock[0] = min(target, clock[0] + 0.001)

    async def worker(i, k, n):
        b = TokenBucket(20.0 / k, clock=lambda: clock[0], sleep=sleep, slot=(i, k))
        for _ in range(n):
            await b.acquire()
            grants.append(clock[0])

    async def main():
        await asyncio.gather(*(worker(i, 4, 25) for i in range(4)))  # 100 opens wanted at once

    asyncio.run(main())
    assert len(grants) == 100
    assert _max_in_window(grants, 1.0) <= 20 + 1  # the one process's pace (20/s), never above
    assert _max_in_window(grants, 0.1) <= 2 + 1
    assert max(grants) - min(grants) <= 100 / 20 + 0.2  # and not slower than it either


async def test_four_feeds_with_every_socket_down_reconnect_at_the_single_process_pace():
    import time

    from apab.config import Settings
    from apab.observe.workers import worker_settings
    from apab.polymarket.books import OrderBookStore
    from apab.polymarket.ws import MarketFeed

    total = 20.0
    ws = [worker_settings(Settings(polymarket={"ws_opens_per_s": total}), 4, i).polymarket for i in range(4)]
    assert [p.ws_open_slot for p in ws] == [[i, 4] for i in range(4)] and ws[0].ws_opens_per_s == total / 4
    opens: list[float] = []

    class Dropped:
        async def send(self, text):
            pass

        async def close(self):
            pass

        def __aiter__(self):
            return self

        async def __anext__(self):
            raise ConnectionError("down")  # every socket drops at once, again and again

    def connect(url):
        opens.append(time.monotonic())
        return Dropped()

    feeds = [MarketFeed("wss://test", OrderBookStore(), max_assets_per_connection=1, connect=connect,
                        backoff_base_s=0.01, backoff_cap_s=0.02, opens_per_s=p.ws_opens_per_s,
                        open_slot=tuple(p.ws_open_slot), monitor_loop=False) for p in ws]
    for i, f in enumerate(feeds):
        await f.set_assets([f"{i}-{j}" for j in range(8)])  # 8 sockets each, 32 in all
    tasks = [asyncio.create_task(f.run()) for f in feeds]
    await asyncio.sleep(2.5)
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    assert len(opens) >= 40  # they kept trying
    assert _max_in_window(opens, 1.0) <= total + 2  # never above one process's pace (20 per s)
    jitter = [f._rand() for f in feeds]
    assert len(set(jitter)) == 4  # seeded by the worker index: not one shared sequence
