"""The gap re-reads only the books that changed (same answers as reading them all),
the per-relationship minimum evaluation interval (postponed, never dropped; the time resolution
recorded in obs_eval_timing), the solver memo, gap functions kept across a universe reload, the
"startup" gap, and recordings whose settings no longer exist."""

from __future__ import annotations

import dataclasses
import json
import random
import sqlite3

import numpy as np
import pytest
from test_observe_gap import Clock, random_case
from test_observe_replay_bench import T0, recording, run  # noqa: F401 - the fixture

import apab.observe.gap as gap_mod
from apab.arb.detector import RelationshipEvaluator
from apab.models import Side
from apab.observe.eval_timing import EvalTiming
from apab.observe.gap import GapFunction
from apab.observe.recorder import FreshBooks, _solver_key
from apab.observe.replay_bench import replay_settings
from apab.polymarket.books import OrderBookStore
from apab.runtime.core import load_evaluators


def same(a, b) -> bool:
    if (a.gap is None) != (b.gap is None) or a.inconsistent != b.inconsistent:
        return False
    if not (a.bound == b.bound or (np.isnan(a.bound) and np.isnan(b.bound))):
        return False
    return a.gap is None or (a.gap.value == b.gap.value and a.gap.basket == b.gap.basket and a.gap.size == b.gap.size)


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_reading_only_the_changed_books_gives_what_reading_all_gives(seed, monkeypatch):
    monkeypatch.setattr(gap_mod, "VERTEX_COMBOS_MAX", 10 if seed == 3 else gap_mod.VERTEX_COMBOS_MAX)
    rng = random.Random(seed)
    for _ in range(25):
        store, ev = random_case(rng, k_max=5)
        clock = store._clock
        fn = GapFunction(ev)
        tokens = sorted(ev.token_ids)
        for _step in range(40):
            action = rng.random()
            t = rng.choice(tokens) if tokens else None
            if t is None:
                break
            if action < 0.45:  # a level moves
                side = rng.choice([Side.BUY, Side.SELL])
                store.apply_level(t, side, round(rng.uniform(0.01, 0.99), 2), rng.choice([0.0, 5.0, 50.0]))
            elif action < 0.55:
                store.mark_dirty(t, "test")
            elif action < 0.62:
                store.apply_snapshot(t, [(0.3, 10)], [(round(rng.uniform(0.31, 0.99), 2), 20)])
            elif action < 0.7:
                clock.t += rng.choice([0.5, 2.0, 4.0])  # time passes: books go stale (3 s)
            elif action < 0.75:
                store.mark_feed_alive(store.tokens())
            elif action < 0.8:
                m = ev.markets[rng.choice(list(ev.markets))]
                m.fee_rate, m.fees_enabled = rng.choice([(0.0, False), (0.05, True)])
            elif action < 0.83:
                m = ev.markets[rng.choice(list(ev.markets))]
                m.closed = not m.closed
            view = FreshBooks(store, ev.settings.strategy.max_book_age_ms)
            got = fn.evaluate(view)
            want = GapFunction(ev).evaluate(store)  # (the plain path: every book read)
            assert same(got, want), (got, want)
            for tok in tokens:  # the view holds what the store would give (the quick filter reads it there)
                if tok in view._cache:
                    assert view._cache[tok] is store.get_fresh(tok, ev.settings.strategy.max_book_age_ms)


def test_store_versions_change_with_every_book_change_and_epoch_with_groups():
    store = OrderBookStore(clock=Clock())
    store.apply_snapshot("a", [(0.4, 1)], [(0.5, 1)])
    v = store.versions["a"]
    store.apply_level("a", Side.BUY, 0.41, 1)
    assert store.versions["a"] > v
    for change in (lambda: store.mark_dirty("a", "x"), lambda: store.apply_snapshot("a", [], [(0.5, 1)]),
                   lambda: store.mark_pending("a", "y"), lambda: store.clear_pending("a"),
                   lambda: store.mark_feed_down(["a"]), lambda: store.set_tick_size("a", 0.001)):
        v = store.versions["a"]
        change()
        assert store.versions["a"] > v
    e = store.epoch
    store.join_feed_group(["a"], "g")
    store.set_group_lag("g", 2000.0, True)
    store.set_group_up("g", False)
    assert store.epoch == e + 3
    snap, alive = store.fresh_entry("a", 3000.0)
    assert snap is store.get_fresh("a", 3000.0)


def test_the_solver_key_compares_by_value_nan_included():
    store, ev = random_case(random.Random(4), k_max=3)
    tokens, _ = ev.token_inputs(store)
    again, _ = ev.token_inputs(store)
    assert _solver_key(tokens) == _solver_key(again)


def test_a_reload_keeps_worlds_and_gap_functions_of_unchanged_relationships():
    store, ev = random_case(random.Random(7), k_max=4)
    markets = {c: dataclasses.replace(m) for c, m in ev.markets.items()}  # a reload: new Market objects
    (new, _bad) = load_evaluators(None, ev.settings, [ev.rel], markets=markets, previous={ev.rel.id: ev})
    ev2 = new[ev.rel.id]
    assert ev2.space is ev.space and ev2.markets is not ev.markets
    fn = GapFunction(ev)
    fn2 = fn.rebound(ev2)
    assert fn2 is not None and fn2.shape == fn.shape and fn2.ev is ev2
    assert same(fn2.evaluate(store), GapFunction(ev2).evaluate(store))
    other = RelationshipEvaluator(ev.rel, markets, ev.settings)  # worlds enumerated again: not the same object
    assert fn.rebound(other) is None


def test_eval_timing_rows():
    rows: list[dict] = []
    t = EvalTiming(rows.append, session_id=1, min_interval_ms=50.0)
    t.evaluated(T0, 1, None)
    t.evaluated(T0 + 10, 3, 120.0)
    t.postponed(T0 + 20)
    t.tick(T0 + 61_000)
    assert len(rows) == 1
    r = rows[0]
    assert (r["evaluations"], r["first_evaluations"], r["deferred"], r["marks"], r["merged_max"]) == (2, 1, 1, 4, 3)
    assert r["interval_max_ms"] == 120.0 and r["eval_min_interval_ms"] == 50.0
    t.flush()
    assert len(rows) == 1  # nothing in the new minute


def test_min_interval_postpones_and_never_drops(recording, tmp_path):  # noqa: F811
    base_rp, base = run(recording, tmp_path / "a")
    rp, res = run(recording, tmp_path / "b", observe={"eval_min_interval_ms": 1000.0})
    conn = sqlite3.connect(rp.rt.db_path)
    try:
        timing = conn.execute("SELECT SUM(evaluations), SUM(deferred), MIN(interval_p50_ms), MAX(eval_min_interval_ms)"
                              " FROM obs_eval_timing").fetchone()
        windows = conn.execute("SELECT opened_ms, closed_ms, close_reason FROM obs_windows").fetchall()
        gaps = conn.execute("SELECT kind, start_ms, end_ms FROM obs_gaps").fetchall()
    finally:
        conn.close()
    evaluations, deferred, p50, setting = timing
    assert deferred > 0 and setting == 1000.0 and p50 >= 1000.0
    # the window is still seen, opened and closed by evaluations of the newest state (within the interval)
    assert len(windows) == 1 and windows[0][2] == "gone"
    assert 2150 <= windows[0][0] - T0 <= 2150 + 1100 and 7150 <= windows[0][1] - T0 <= 7150 + 1100
    assert ("startup", T0, T0 + 1000) in [(k, s, e) for k, s, e in gaps]  # books in at the first tick


def test_replay_settings_drop_what_no_longer_exists(tmp_path):
    meta = {"settings": {"observe": {"no_such_setting": 1, "controller": {"enabled": False, "gone": 2},
                                     "sample_interval_s": 0.5}, "strategy": {}, "polymarket": {}}}
    s = replay_settings(meta, tmp_path, tmp_path / "apab.db")
    assert s.observe.sample_interval_s == 0.5 and s.observe.controller.enabled is False and s.observe.archive is False
    assert json.loads(s.model_dump_json())["observe"]["gap_lp"] == "simplex"


def test_a_lagging_first_minute_is_the_startup_not_an_overload(tmp_path):
    from test_observe_runtime import gap_runtime, gaps

    box, clocks = gap_runtime(tmp_path)
    rt = box.rt
    rt.subscribed = {"t1", "t2"}  # no book yet: the start-up lasts until they are in
    for _ in range(20):
        rt.load.lag(2.5)
    clocks.advance(61)
    rt.tick()
    (start,) = gaps(box, "startup")
    assert gaps(box, "overload") == [] and start["end_ms"] is None
    rt.store.apply_snapshot("t1", [(0.4, 1)], [(0.5, 1)])
    rt.store.apply_snapshot("t2", [(0.4, 1)], [(0.5, 1)])
    clocks.advance(1)
    rt.tick()
    assert start["end_ms"] == clocks.wall and start["detail"]["books"] == 2
    for _ in range(20):  # (the minute in progress began during the start-up: still the start-up's)
        rt.load.lag(2.5)
    clocks.advance(61)
    rt.tick()
    assert gaps(box, "overload") == []
    for _ in range(20):  # a later bad minute is an overload again
        rt.load.lag(2.5)
    clocks.advance(61)
    rt.tick()
    assert len(gaps(box, "overload")) == 1


def test_the_landscape_forgets_the_row_ids_of_written_hours(tmp_path):
    from apab.observe.landscape import DAY_MS, HOUR_MS, Landscape
    from apab.observe.store import ObservationStore

    st = ObservationStore(tmp_path / "observe.db")
    try:
        land = Landscape(st, thresholds=(0.0, 0.01), flush_s=None)
        t0 = 1_795_420_800_000 // DAY_MS * DAY_MS
        for h in range(72):  # three days, ten relationships, every hour
            now = t0 + h * HOUR_MS + 1000
            land.tick(now)
            for i in range(10):
                land.on_gap(f"r{i}", now, -0.01 if i % 2 else 0.02, 5.0)
                land.on_evaluation(f"r{i}", now, -0.01, None, False, None)
            st.flush()
        assert len(land._row_ids) <= 10 and len(land._written) <= 10 and len(land._day_ids) <= 10
        land.close(t0 + 72 * HOUR_MS)
        st.flush()
        assert st.query("SELECT COUNT(*) AS n FROM obs_landscape")[0]["n"] == 720  # every hour still written
    finally:
        st.close()
