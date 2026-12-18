"""An open window's row is not rewritten at every flush (``observe.window_checkpoint_s``).

The running state of a standing window is kept in memory and written with the window's next event
or checkpoint. What must hold: a run that stops without a crash leaves exactly the rows it leaves
with the setting off (every table, every column); each event that another table refers to writes
the row at once; after a crash the row is at most the period old and never older than the coverage
checkpoint in the file; the readers of live open windows that read the process see it as it is."""

from __future__ import annotations

import sqlite3
from types import SimpleNamespace

import pytest
from test_observe_core_recorder import NOW_MS, Clock, Recorder, build_rel, make, observe, set_c, step, tick

from apab.arb.detector import RelationshipEvaluator
from apab.config import ObserveSettings, RiskSettings, Settings, StrategySettings
from apab.models import Event
from apab.observe.recorder import Observer
from apab.observe.store import ObservationStore
from apab.polymarket.books import OrderBookStore
from apab.storage.db import Database

RUNNING = ("last_seen_ms", "observations", "tw_profit", "profit_usd_s", "observed_ms")


def row(env, wid=None):
    """The window's row as the file holds it after a flush (the first window, or ``wid``)."""
    env.store.flush()
    rows = env.store.query("SELECT * FROM obs_windows ORDER BY id")
    return dict(rows[0] if wid is None else next(r for r in rows if r["id"] == wid))


def sight(env, seconds=1.0, rid="rel"):
    step(env, seconds)
    observe(env, rid)


def stale(env, seconds):
    """Advance the clocks without a sign of life from the feed: the books become unusable."""
    env.clock.t += seconds
    env.now += int(seconds * 1000)


def mem(env, rid="rel"):
    return env.obs._windows[rid]


# ----------------------------------------------------------------------------- off: every sighting flushed


def test_off_by_default_every_sighting_goes_to_the_next_flush_and_nothing_is_counted(tmp_path):
    assert ObserveSettings().window_checkpoint_s == 0.0
    env = make(tmp_path)
    observe(env)
    for n in range(2, 6):
        sight(env)
        r = row(env)
        assert (r["last_seen_ms"], r["observations"]) == (env.now, n)
        assert mem(env).unwritten is None
    assert env.obs.checkpoint_windows() == 0
    assert not [k for k in env.obs.counters() if k.startswith("window_checkpoint") or k == "window_updates_held"]
    with pytest.raises(ValueError):
        ObserveSettings(window_checkpoint_s=-1.0)


# ----------------------------------------------------------------------------- on: held, then written


def test_a_standing_windows_running_state_waits_for_the_checkpoint(tmp_path):
    env = make(tmp_path, window_checkpoint_s=60.0, ladder_interval_s=10_000.0)
    observe(env)  # t=0: opens (written at once)
    tick(env)  # the checkpoint's clock starts
    opened = row(env)
    assert (opened["last_seen_ms"], opened["observations"], opened["vp_id"]) == (NOW_MS, 1, 77)
    sight(env, 0.1)  # the delay profile's 100 ms: an event
    assert row(env)["p_100ms"] is not None and row(env)["observations"] == 2
    sight(env, 0.9)  # 1 s: an event
    sight(env, 9.0)  # 10 s: an event
    at_10s = row(env)
    assert at_10s["observations"] == 4 and at_10s["p_10s"] is not None
    flushes = env.store.counters()["flushes"]
    for _ in range(40):  # t=11..50 s: nothing but sightings, a tick and a flush every second
        sight(env)
        tick(env)
        env.store.flush()
    assert row(env) == at_10s  # the file's row did not move ...
    assert env.store.counters()["flushes"] == flushes  # ... and no transaction was made for it
    w = mem(env)
    assert (w.observations, w.last_seen_ms) == (44, NOW_MS + 50_000) and w.unwritten is not None
    for _ in range(9):
        sight(env)
        tick(env)
    assert row(env) == at_10s  # t=59 s: not yet
    sight(env)
    tick(env)  # t=60 s after the first tick: the checkpoint
    r = row(env)
    assert (r["last_seen_ms"], r["observations"], r["observed_ms"]) == (NOW_MS + 60_000, 54, 60_000)
    assert r["tw_profit"] == pytest.approx(5.0) and r["profit_usd_s"] == pytest.approx(300.0)
    assert mem(env).unwritten is None
    c = env.obs.counters()
    assert (c["window_checkpoints"], c["window_checkpoint_rows"], c["window_updates_held"]) == (1, 1, 50)
    sight(env)
    tick(env)
    assert row(env) == r  # the next one is due 60 s after this one


def test_checkpoint_windows_writes_all_open_windows_and_moves_the_clock(tmp_path):
    env = make(tmp_path, n_rels=3, window_checkpoint_s=60.0, ladder_interval_s=10_000.0)
    for rid in ("rel", "rel1", "rel2"):
        observe(env, rid)
    tick(env)
    step(env, 20.0)
    for rid in ("rel", "rel1"):
        observe(env, rid)  # (the 10 s delay: written)
    step(env, 1.0)
    for rid in ("rel", "rel1"):
        observe(env, rid)
    env.store.flush()
    assert [r["observations"] for r in env.store.query("SELECT observations FROM obs_windows ORDER BY id")] == [2, 2, 1]
    assert env.obs.checkpoint_windows(env.clock()) == 2  # (the runtime's call, before a coverage checkpoint)
    env.store.flush()
    assert [r["observations"] for r in env.store.query("SELECT observations FROM obs_windows ORDER BY id")] == [3, 3, 1]
    assert env.obs.checkpoint_windows(env.clock()) == 0
    for _ in range(59):  # the tick's own checkpoint is due 60 s after the runtime's, not after its first tick
        sight(env)
        tick(env)
    assert row(env)["observations"] == 3
    sight(env)
    tick(env)
    assert row(env)["observations"] == 63


# ----------------------------------------------------------------------------- each event writes the row


def test_a_sample_writes_the_row_it_refers_to(tmp_path):
    env = make(tmp_path, window_checkpoint_s=60.0, ladder_interval_s=10_000.0)
    observe(env)
    tick(env)
    sight(env, 20.0)
    for _ in range(5):
        sight(env)
    assert row(env)["observations"] == 2
    step(env, 1.0)
    set_c(env, 0.32)  # the probe profit changes: a sample
    observe(env)
    r = row(env)
    (ts,) = env.store.query("SELECT MAX(ts_ms) FROM obs_samples")[0]
    assert ts == env.now == r["last_seen_ms"] and r["observations"] == 8
    assert r["peak_ms"] == env.now  # the peak that rose with it
    sight(env)
    assert row(env) == r  # the next sighting, unchanged values: held again


def test_a_sample_that_waited_for_its_interval_writes_the_row_at_the_tick(tmp_path):
    env = make(tmp_path, window_checkpoint_s=60.0, ladder_interval_s=10_000.0, sample_interval_s=5.0)
    observe(env)  # the opening sample at t=0
    tick(env)
    sight(env, 0.1)
    sight(env, 0.9)
    step(env, 1.0)
    set_c(env, 0.32)
    observe(env)  # t=2 s: a change, but the last sample is 2 s old: it waits
    assert row(env)["observations"] == 3
    step(env, 3.5)
    tick(env)  # t=5.5 s: the sample is written with the time it was seen
    r = row(env)
    assert env.store.query("SELECT MAX(ts_ms) FROM obs_samples")[0][0] == NOW_MS + 2000
    assert (r["observations"], r["last_seen_ms"]) == (4, NOW_MS + 2000)


def test_a_ladder_writes_the_row_it_refers_to(tmp_path):
    env = make(tmp_path, window_checkpoint_s=600.0, ladder_interval_s=30.0, sample_interval_s=10_000.0)
    observe(env)
    tick(env)
    sight(env, 20.0)
    for _ in range(9):
        sight(env)
    assert row(env)["observations"] == 2  # t=29 s
    step(env, 1.0)
    set_c(env, 0.32)
    observe(env)  # t=30 s: the ladder is due and differs (the sample waits for its interval: no sample row)
    r = row(env)
    rows = env.store.query("SELECT ts_ms FROM obs_ladders ORDER BY rowid")
    assert len(rows) == 2 and rows[-1][0] == env.now == r["last_seen_ms"]
    assert env.store.query("SELECT COUNT(*) FROM obs_samples")[0][0] == 1
    assert r["observations"] == 12


def test_a_suspension_and_its_resume_write_the_row(tmp_path):
    env = make(tmp_path, window_checkpoint_s=600.0, ladder_interval_s=10_000.0, window_resume_s=5.0)
    observe(env)
    tick(env)
    sight(env, 20.0)
    for _ in range(4):
        sight(env)  # t=24 s
    assert row(env)["observations"] == 2
    stale(env, 5.0)
    observe(env)  # t=29 s: the books are unusable: suspended
    r = row(env)
    (s,) = [dict(x) for x in env.store.query("SELECT * FROM obs_window_suspensions")]
    assert (s["outcome"], s["start_ms"]) == ("open", NOW_MS + 24_000)
    assert (r["last_seen_ms"], r["observations"], r["closed_ms"]) == (s["start_ms"], 6, None)
    sight(env)  # t=30 s: back with the same basket
    r = row(env)
    (s,) = [dict(x) for x in env.store.query("SELECT * FROM obs_window_suspensions")]
    assert (s["outcome"], s["end_ms"]) == ("resumed", env.now)
    assert (r["interruptions"], r["suspended_ms"], r["last_seen_ms"], r["observations"]) == (1, 1000, env.now, 7)


@pytest.mark.parametrize("how", ["gone", "shed", "sleep", "unloaded", "stopped", "excluded", "lost"])
def test_every_close_writes_the_whole_running_state(tmp_path, how):
    def run(ckpt):
        env = make(tmp_path / f"c{ckpt}", window_checkpoint_s=ckpt, ladder_interval_s=10_000.0)
        env.books._wall_ms = lambda: NOW_MS  # (open_legs_meta holds the books' receive ages by the wall clock)
        observe(env)
        tick(env)
        sight(env, 20.0)
        for _ in range(7):
            sight(env)
        if ckpt:
            assert row(env)["observations"] == 2
        step(env, 0.5)
        if how == "gone":
            set_c(env, 0.10)
            observe(env)
        elif how == "shed":
            env.obs.shed(["rel"], env.now)
        elif how == "sleep":
            env.obs.on_sleep(env.now - 400, env.now)
        elif how == "unloaded":  # a reload without it (with workers: it moved to another worker)
            env.obs.set_universe({}, {}, env.now)
        elif how == "stopped":  # the graceful stop; a worker's restart by the memory guard is this with its reason
            env.obs.close("worker_restart", env.now)
        elif how == "excluded":
            env.obs.on_market_resolved("A", (1.0, 0.0), env.now)
        else:  # suspended and not seen back
            stale(env, 5.0)
            observe(env)
            stale(env, 6.0)
            tick(env)
        assert not env.obs._windows
        r = row(env)
        samples = [tuple(x) for x in env.store.query("SELECT * FROM obs_samples ORDER BY rowid")]
        return r, samples

    held, held_samples = run(60.0)
    plain, plain_samples = run(0.0)
    assert held == plain and held_samples == plain_samples
    assert held["closed_ms"] is not None and held["observations"] == 9 and held["last_seen_ms"] == NOW_MS + 27_000


# ----------------------------------------------------------------------------- the same rows both ways


def real_env(tmp_path, ckpt):
    """Three relationships, the real virtual positions and landscape."""
    clock = Clock()
    books = OrderBookStore(clock=clock)
    books._wall_ms = lambda: NOW_MS  # (open_legs_meta holds the books' receive ages by the wall clock)
    mk: dict = {}
    rels = {rid: build_rel(books, mk, prefix, rid) for prefix, rid in (("", "rel"), ("R1", "rel1"), ("R2", "rel2"))}
    settings = Settings(strategy=StrategySettings(min_annualized_return=0.15, max_days_to_resolution=90.0),
                        risk=RiskSettings(),
                        observe=ObserveSettings(window_checkpoint_s=ckpt, ladder_interval_s=7.0, sample_interval_s=2.0,
                                                window_resume_s=5.0, landscape_flush_s=20.0))
    db = Database(tmp_path / "apab.db")
    db.upsert_events([Event(event_id="E1", slug="e1", title="Event", liquidity=12345.0, volume=999.0, tags=("Politics",))])
    store = ObservationStore(tmp_path / "observe.db")
    sid = store.start_session(apab_version="test", settings={}, started_ms=NOW_MS)
    obs = Observer(settings, db, store, session_id=sid)
    evs = {rid: RelationshipEvaluator(rel, mk, settings) for rid, rel in rels.items()}
    obs.set_universe(evs, dict.fromkeys(evs, "top"), NOW_MS)
    return SimpleNamespace(clock=clock, books=books, mk=mk, settings=settings, store=store, sid=sid, obs=obs, evs=evs,
                           now=NOW_MS, path=tmp_path / "observe.db")


def check_file(env):
    """What must hold in the file after every flush: no sample, ladder or suspension of an open
    window refers to a time after the row's last_seen_ms."""
    q = env.store.query
    for name, sql in (
        ("sample", "SELECT COUNT(*) FROM obs_samples s JOIN obs_windows w ON w.id = s.window_id "
                   "WHERE w.closed_ms IS NULL AND s.ts_ms > w.last_seen_ms"),
        ("ladder", "SELECT COUNT(*) FROM obs_ladders l JOIN obs_windows w ON w.id = l.window_id "
                   "WHERE w.closed_ms IS NULL AND l.ts_ms > w.last_seen_ms"),
        ("suspension", "SELECT COUNT(*) FROM obs_window_suspensions s JOIN obs_windows w ON w.id = s.window_id "
                       "WHERE w.closed_ms IS NULL AND (s.start_ms > w.last_seen_ms OR "
                       "(s.outcome = 'resumed' AND COALESCE(w.interruptions, 0) = 0))"),
    ):
        assert q(sql)[0][0] == 0, name


def script(tmp_path, ckpt, *, stop=True):
    """200 s of a run, second by second as the runtime does it (evaluations, the tick, the flush;
    every 60 s the coverage checkpoint's call): profits that move, a basket that changes, short
    and long outages, a gone and a reopening, a shed, a sleep, a reload without one relationship,
    then the stop. Returns every table of the file."""
    env = real_env(tmp_path, ckpt)
    obs, store = env.obs, env.store
    bids = {"rel": 0.30, "rel1": 0.30, "rel2": 0.30}
    prefixes = {"rel": "", "rel1": "R1", "rel2": "R2"}
    quiet: dict[str, int] = {}  # rid -> the second its books are back
    shed: set[str] = set()
    for sec in range(200):
        if sec:
            env.clock.t += 1.0
            env.now += 1000
            alive = [t for rid, ev in env.evs.items() if quiet.get(rid, -1) <= sec for t in ev.token_ids]
            env.books.mark_feed_alive(alive)
        for rid in list(quiet):
            if quiet[rid] <= sec:
                del quiet[rid]
                set_c(env, bids[rid], prefixes[rid])
        if sec % 17 == 5:  # rel's profit moves (a sample, sometimes a peak)
            bids["rel"] = round(0.30 + 0.01 * ((sec // 17) % 4), 2)
            set_c(env, bids["rel"])
        if sec == 30:  # rel1: an outage shorter than the resume limit
            quiet["rel1"] = 36
        if sec == 50:  # rel2: gone ...
            bids["rel2"] = 0.10
            set_c(env, 0.10, "R2")
        if sec == 64:  # ... and back
            bids["rel2"] = 0.31
            set_c(env, 0.31, "R2")
        if sec == 80:  # rel1: an outage longer than the limit (closed at its last sighting, a new window after)
            quiet["rel1"] = 95
        if sec == 120:
            obs.shed(["rel2"], env.now)
            shed.add("rel2")
        if sec == 130:
            shed.discard("rel2")
        if sec == 150:
            obs.on_sleep(env.now - 3000, env.now)
        if sec == 170:  # a reload without rel1
            env.evs = {rid: ev for rid, ev in env.evs.items() if rid != "rel1"}
            obs.set_universe(env.evs, dict.fromkeys(env.evs, "top"), env.now)
        for rid in obs.due_rechecks(env.now):
            obs.observe(rid, env.books, now_mono=env.clock(), now_ms=env.now)
        for rid in env.evs:
            if rid not in shed:
                obs.observe(rid, env.books, now_mono=env.clock(), now_ms=env.now)
        obs.tick(env.books, now_mono=env.clock(), now_ms=env.now)
        if sec and sec % 60 == 0:  # the runtime, before its coverage checkpoint
            obs.checkpoint_windows(env.clock())
        store.flush()
        check_file(env)
        behind = {r["id"]: r["last_seen_ms"] for r in store.query("SELECT id, last_seen_ms FROM obs_windows "
                                                                   "WHERE closed_ms IS NULL")}
        assert set(behind) == {w.id for w in obs._windows.values()}  # the file's open windows are the process's
        for w in obs._windows.values():  # ... and never further behind than the period (60 s: the runtime's call)
            assert 0 <= w.last_seen_ms - behind[w.id] <= min(ckpt, 60.0) * 1000, (sec, w.rid)
            assert (w.last_seen_ms == behind[w.id]) or ckpt > 0
    if not stop:
        return env
    obs.close("stopped", env.now)
    counters = obs.counters()
    store.end_session(env.sid, ended_ms=env.now, reason="stopped", counters={})
    transactions = store.counters()["transactions"]
    store.close()
    conn = sqlite3.connect(env.path)
    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")]
    dump = {}
    for t in tables:
        try:
            dump[t] = conn.execute(f"SELECT rowid, * FROM {t} ORDER BY rowid").fetchall()
        except sqlite3.OperationalError:  # a table without rowid: by its key
            dump[t] = conn.execute(f"SELECT NULL, * FROM {t} ORDER BY 2, 3, 4").fetchall()
    conn.close()
    return dump, counters, transactions


EXTRA = {"window_updates_held", "window_checkpoints", "window_checkpoint_rows"}  # counted only with the setting on
OURS = {"flushes", "rows_written", "transactions"}  # the store's own work: less of it


def counts(c):
    """The counters that count events (not the timings *_ms / *_us, not the store's own work)."""
    return {k: v for k, v in c.items() if k not in EXTRA | OURS and "_ms" not in k and "_us" not in k}


def test_a_run_that_stops_cleanly_leaves_exactly_the_same_rows(tmp_path):
    plain, counters, transactions = script(tmp_path / "plain", 0.0)
    assert len(plain["obs_windows"]) >= 7 and len(plain["obs_window_suspensions"]) >= 2
    assert len(plain["obs_samples"]) > 20 and len(plain["obs_ladders"]) > 10 and plain["obs_vpositions"]
    assert {r[0] for r in sqlite_rows(plain, "obs_windows", "close_reason")} >= {"gone", "shed", "sleep", "unloaded",
                                                                                 "stopped", "stale"}
    assert {r[-1] for r in plain["obs_window_suspensions"]} == {"resumed", "lost"}
    for ckpt in (15.0, 60.0, 3600.0):
        held, held_counters, held_transactions = script(tmp_path / f"held{ckpt:.0f}", ckpt)
        assert sorted(held) == sorted(plain)
        for table, rows in plain.items():
            if table == "obs_meta":  # (verify_uid: a random id each file is given)
                rows, held[table] = ([r for r in x if r[1] != "verify_uid"] for x in (rows, held[table]))
            assert held[table] == rows, table  # every table, every column, every rowid
        assert set(held_counters) - set(counters) == EXTRA
        assert counts(held_counters) == counts(counters)
        assert held_counters["window_updates_held"] > 100
        assert held_transactions < transactions


def sqlite_rows(dump, table, column):
    cols = {"obs_windows": 10}  # close_reason is the 10th column of the dump (rowid first)
    return [(r[cols[table]],) for r in dump[table] if column == "close_reason"]


# ----------------------------------------------------------------------------- a crash


def crash_run(tmp_path, ckpt, worker=None):
    """One process (or a worker) with a window open from t=0, its profit unchanged; coverage of its
    relationship open from t=0 and checkpointed at t=60 s by the runtime's sequence; killed at
    t=95.4 s (the last flush at t=95 s). Returns the path and the session."""
    clock = Clock()
    books = OrderBookStore(clock=clock)
    books._wall_ms = lambda: NOW_MS
    mk: dict = {}
    rel = build_rel(books, mk)
    settings = Settings(strategy=StrategySettings(min_annualized_return=0.15, max_days_to_resolution=90.0),
                        observe=ObserveSettings(window_checkpoint_s=ckpt, ladder_interval_s=10_000.0))
    db = Database(tmp_path / "apab.db")
    path = tmp_path / "observe.db"
    first = ObservationStore(path)  # the coordinator's (or the one process's) migration and session
    sid = first.start_session(apab_version="test", settings={}, started_ms=NOW_MS)
    if worker is None:
        store = first
    else:
        first.close()
        store = ObservationStore(path, worker=worker, id_slot=worker + 1, id_stride=5, migrate=False)
    obs = Observer(settings, db, store, session_id=sid, vp_hook=Recorder(), landscape_hook=Recorder())
    obs.set_universe({"rel": RelationshipEvaluator(rel, mk, settings)}, {"rel": "top"}, NOW_MS)
    store.insert("obs_coverage", {"session_id": sid, "relationship_id": "rel", "start_ms": NOW_MS,
                                  "last_alive_ms": NOW_MS, "blip_ms": 0})
    now = NOW_MS
    for sec in range(96):
        if sec:
            clock.t += 1.0
            now += 1000
            books.mark_feed_alive(books.tokens())
        obs.observe("rel", books, now_mono=clock(), now_ms=now)
        obs.tick(books, now_mono=clock(), now_ms=now)
        if sec == 60:  # ObserveRuntime._checkpoint_coverage
            obs.checkpoint_windows(clock())
            store.checkpoint_coverage(sid, now)
        store.flush()
    clock.t += 0.4
    obs.observe("rel", books, now_mono=clock(), now_ms=now + 400)  # seen once more, never flushed
    assert obs._windows["rel"].last_seen_ms == NOW_MS + 95_400
    store.conn.close()  # killed: nothing more is written
    return path, sid


def test_after_a_crash_the_window_closes_at_the_state_of_the_last_checkpoint(tmp_path):
    def restart(ckpt):
        path, sid = crash_run(tmp_path / f"k{ckpt:.0f}", ckpt)
        store = ObservationStore(path)  # the next start (ObserveRuntime._recover, then the observer's own)
        assert store.close_crashed_coverage() == 1
        assert store.close_open_windows("restart") == 1
        (w,) = [dict(r) for r in store.query("SELECT * FROM obs_windows")]
        (c,) = [dict(r) for r in store.query("SELECT * FROM obs_coverage")]
        ended = store.close_unfinished_sessions()
        store.close()
        return w, c, ended

    plain, cov, ended = restart(0.0)
    assert (cov["end_ms"], cov["end_reason"]) == (NOW_MS + 60_000, "crash")
    assert (plain["closed_ms"], plain["close_reason"], plain["observations"]) == (NOW_MS + 95_000, "restart", 96)
    assert ended[0][1] == NOW_MS + 95_000  # the session's last sign of life: the window's
    held, cov60, ended60 = restart(60.0)
    assert cov60 == cov
    # the running columns go back to the checkpoint (35 s here, 60 s at most); the others are the same
    assert (held["closed_ms"], held["last_seen_ms"], held["close_reason"]) == (NOW_MS + 60_000, NOW_MS + 60_000, "restart")
    assert (held["observations"], held["observed_ms"]) == (61, 60_000)
    assert held["profit_usd_s"] == pytest.approx(plain["profit_usd_s"] * 60_000 / 95_000)
    assert held["tw_profit"] == pytest.approx(plain["tw_profit"])
    moved = {k for k in plain if plain[k] != held[k]}
    assert moved == {"closed_ms", "last_seen_ms", "observations", "observed_ms", "profit_usd_s"}
    assert held["closed_ms"] >= cov60["end_ms"]  # never credited less than its coverage
    assert ended60[0][1] == NOW_MS + 60_000  # the session's end by its last sign of life: 35 s earlier too


def test_a_dead_workers_window_closes_at_the_state_of_the_last_checkpoint(tmp_path):
    path, sid = crash_run(tmp_path, 60.0, worker=0)
    coordinator = ObservationStore(path)
    closed = coordinator.close_worker_leftovers(sid, 0, NOW_MS + 95_000)  # (its last heartbeat)
    assert (closed["windows"], closed["coverage"], closed["coverage_end_min_ms"]) == (1, 1, NOW_MS + 60_000)
    (w,) = [dict(r) for r in coordinator.query("SELECT * FROM obs_windows")]
    assert (w["closed_ms"], w["close_reason"], w["observations"], w["worker"]) == (NOW_MS + 60_000, "restart", 61, 0)
    coordinator.close()


def test_a_crash_right_after_an_event_keeps_the_event(tmp_path):
    env = make(tmp_path, window_checkpoint_s=60.0, ladder_interval_s=10_000.0)
    observe(env)
    tick(env)
    sight(env, 20.0)
    for _ in range(10):
        sight(env)
    stale(env, 5.0)
    observe(env)  # suspended at t=35 s (last seen at 30 s)
    env.store.flush()
    env.store.conn.close()  # killed
    store = ObservationStore(tmp_path / "observe.db")
    assert store.close_open_windows("restart") == 1
    (w,) = [dict(r) for r in store.query("SELECT * FROM obs_windows")]
    (s,) = [dict(r) for r in store.query("SELECT * FROM obs_window_suspensions")]
    assert (w["closed_ms"], w["observations"]) == (NOW_MS + 30_000, 12)
    assert (s["start_ms"], s["outcome"]) == (w["closed_ms"], "lost")
    store.close()


# ----------------------------------------------------------------------------- the runtime's call, the readers


def test_the_runtime_checkpoints_the_windows_before_the_coverage(tmp_path):
    from test_observe_runtime import gap_runtime  # noqa: PLC0415

    box, clocks = gap_runtime(tmp_path)
    rt = box.rt
    calls: list = []
    rt.coverage = SimpleNamespace(tick=lambda now_ms: None, checkpoint=lambda now_ms: calls.append("overrides") or [])
    rt.obs_store.checkpoint_coverage = lambda sid, now_ms, overrides: calls.append(("coverage", now_ms))
    rt.observer.checkpoint_windows = lambda mono: calls.append(("windows", mono))
    rt._daily_traits = lambda now_ms: None
    rt._coverage_tick(clocks.mono, clocks.wall)  # the first tick: the clock starts
    clocks.advance(59.0)
    rt._coverage_tick(clocks.mono, clocks.wall)
    assert calls == []
    clocks.advance(1.0)
    rt._coverage_tick(clocks.mono, clocks.wall)
    assert calls == [("windows", clocks.mono), "overrides", ("coverage", clocks.wall)]
    rt.observer.checkpoint_windows = lambda mono: 1 / 0  # a failure there never stops the coverage checkpoint
    clocks.advance(60.0)
    rt._coverage_tick(clocks.mono, clocks.wall)
    assert calls[-1] == ("coverage", clocks.wall)


def test_the_status_reads_the_process_and_sees_the_window_as_it_is(tmp_path):
    from apab.observe.status import windows_section  # noqa: PLC0415

    env = make(tmp_path, window_checkpoint_s=60.0, ladder_interval_s=10_000.0)
    observe(env)
    tick(env)
    sight(env, 20.0)
    for _ in range(15):
        sight(env)
    assert row(env)["observations"] == 2  # the file: 15 s behind
    publisher = SimpleNamespace(opened_since=lambda n, now: {}, _wall_ms=lambda: env.now)
    section = windows_section(SimpleNamespace(observer=env.obs), publisher)
    assert section["open_now"] == 1 and section["profit_now_usd"] == pytest.approx(5.0)
    assert env.obs.counters()["windows_open"] == 1 and env.obs.recheck_ids() == {"rel"}
