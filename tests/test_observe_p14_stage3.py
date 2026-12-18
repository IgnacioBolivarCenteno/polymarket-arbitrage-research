"""An evaluation is skipped when its result cannot have changed - the store's
``top_versions`` ignore changes below the top of the book, ``GapFunction.unchanged`` says the gap
would read the same, the Observer skips only relationships whose last evaluation read nothing but
the top of the book (no solver, window, virtual position, pending "near" request), and the records
are the same with the skip on and off apart from the evaluation counts."""

from __future__ import annotations

import random

import pytest
from test_observe_core_recorder import make, observe, set_c, step, windows
from test_observe_gap import Clock, random_case
from test_observe_p14_stage2 import same

from apab.arb.fees import FeeSchedule
from apab.models import Side
from apab.observe.eval_timing import EvalTiming
from apab.observe.gap import GapFunction, cost_nondecreasing
from apab.observe.hooks import VPHook
from apab.observe.landscape import Landscape
from apab.observe.recorder import FreshBooks
from apab.observe.store import ObservationStore
from apab.polymarket.books import OrderBookStore

T = 1_800_000_000_000


@pytest.mark.parametrize("read_between", [False, True])
def test_top_versions_follow_only_the_best_valid_level_of_each_side(read_between):
    store = OrderBookStore(clock=Clock())
    store.apply_snapshot("a", [(0.40, 10), (0.38, 5)], [(0.45, 10), (0.47, 5)])

    def change(side, price, size):
        before = store.top_versions["a"], store.versions["a"]
        store.apply_level("a", side, price, size)
        if read_between:  # the sorted level lists exist (the path of a book the observer reads)
            store.get("a")
        assert store.versions["a"] > before[1]
        return store.top_versions["a"] != before[0]

    deep = [(Side.SELL, 0.48, 3), (Side.SELL, 0.47, 0), (Side.SELL, 0.47, 2), (Side.BUY, 0.37, 2),
            (Side.BUY, 0.38, 0), (Side.SELL, 1.5, 1), (Side.BUY, -0.1, 1)]
    for side, price, size in deep:
        assert not change(side, price, size), (side, price, size)
    top = [(Side.SELL, 0.45, 7), (Side.SELL, 0.44, 1), (Side.SELL, 0.44, 0), (Side.BUY, 0.40, 3),
           (Side.BUY, 0.41, 1), (Side.BUY, 0.41, 0)]
    for side, price, size in top:
        assert change(side, price, size), (side, price, size)
    v = store.top_versions["a"]
    for other in (lambda: store.mark_pending("a", "x"), lambda: store.clear_pending("a"),
                  lambda: store.set_tick_size("a", 0.001), lambda: store.mark_dirty("a", "y"),
                  lambda: store.apply_snapshot("a", [(0.40, 10)], [(0.45, 10)])):
        other()
        assert store.top_versions["a"] > v
        v = store.top_versions["a"]
    store.forget(["a"])
    assert "a" not in store.top_versions


def test_a_mirrored_token_follows_its_source_bids_top_including_the_size():
    store = OrderBookStore(clock=Clock())
    store.set_mirrors({"b": "a"})  # b's asks are 1 - a's bids
    store.apply_snapshot("a", [(0.40, 10), (0.38, 5)], [(0.45, 10)])
    v = store.top_versions["b"]
    store.apply_level("a", Side.BUY, 0.37, 1)  # b's ask 0.63: below b's best ask 0.60
    assert store.top_versions["b"] == v
    store.apply_level("a", Side.BUY, 0.40, 4)  # the size at b's best ask
    assert store.top_versions["b"] > v


def test_cost_nondecreasing():
    assert cost_nondecreasing(FeeSchedule(rate=0.0, exponent=0.5))
    assert cost_nondecreasing(FeeSchedule(rate=0.25, exponent=1.0))
    assert cost_nondecreasing(FeeSchedule(rate=0.1, exponent=2.0))
    assert cost_nondecreasing(FeeSchedule(rate=0.3, exponent=0.0))
    assert not cost_nondecreasing(FeeSchedule(rate=0.3, exponent=0.5))
    assert not cost_nondecreasing(FeeSchedule(rate=1.0, exponent=1.0))
    for fees in (FeeSchedule(rate=0.25, exponent=1.0), FeeSchedule(rate=0.5, exponent=3.0)):
        if cost_nondecreasing(fees):
            costs = [p / 1000 + fees.taker_fee_per_share(p / 1000) for p in range(1, 1000)]
            assert costs == sorted(costs)


@pytest.mark.parametrize("seed", [21, 22, 23, 24])
def test_unchanged_means_an_evaluation_now_gives_the_same_gap(seed):
    """Random books, random changes (half of them below the top of the book), fees, closures,
    time: whenever ``unchanged`` says so, evaluating again gives exactly the last result."""
    rng = random.Random(seed)
    hits = 0
    for _ in range(25):
        store, ev = random_case(rng, k_max=5)
        clock = store._clock
        age = ev.settings.strategy.max_book_age_ms
        fn = GapFunction(ev)
        last = fn.evaluate(FreshBooks(store, age))
        tokens = sorted(ev.token_ids)
        for _step in range(40):
            t = rng.choice(tokens)
            action = rng.random()
            top = store.top(t)
            if action < 0.5 and top is not None:  # near or below the top of the book
                side = rng.choice([Side.BUY, Side.SELL])
                best = top[0] if side is Side.BUY else top[1]
                if best is not None:
                    d = rng.choice([0.0, 0.001, 0.01, 0.05])
                    price = round(best - d if side is Side.BUY else best + d, 3)
                    store.apply_level(t, side, price, rng.choice([0.0, 3.0, 50.0]))
            elif action < 0.65:
                side = rng.choice([Side.BUY, Side.SELL])
                store.apply_level(t, side, round(rng.uniform(0.01, 0.99), 2), rng.choice([0.0, 5.0, 50.0]))
            elif action < 0.7:
                store.mark_dirty(t, "test")
            elif action < 0.75:
                store.apply_snapshot(t, [(0.3, 10)], [(round(rng.uniform(0.31, 0.99), 2), 20)])
            elif action < 0.82:
                clock.t += rng.choice([0.5, 2.0, 4.0])  # time passes: books go stale (3 s)
            elif action < 0.87:
                store.mark_feed_alive(store.tokens())
            elif action < 0.92:
                m = ev.markets[rng.choice(list(ev.markets))]
                m.fee_rate, m.fee_exponent, m.fees_enabled = rng.choice([(0.0, 1.0, False), (0.05, 1.0, True),
                                                                         (0.3, 0.5, True)])
            elif action < 0.95:
                m = ev.markets[rng.choice(list(ev.markets))]
                m.closed = not m.closed
            if fn.unchanged(store):
                hits += 1
                assert same(last, fn.evaluate(FreshBooks(store, age)))
                assert same(last, GapFunction(ev).evaluate(store))  # (every book read)
            last = fn.evaluate(FreshBooks(store, age))
    assert hits > 20


def test_the_observer_skips_only_what_cannot_change(tmp_path):
    env = make(tmp_path)
    set_c(env, 0.10)  # NO basket A+B+C costs 2.10 for a payout of 2: no opportunity, gap +0.05
    observe(env)
    assert not windows(env)
    step(env, 0.1)
    assert env.obs.skip("rel", env.books, env.now)  # nothing changed
    env.books.apply_level("C-Y", Side.BUY, 0.02, 7)  # below C's best YES bid
    env.books.apply_level("A-N", Side.SELL, 0.75, 9)  # below A's best NO ask
    step(env, 0.1)
    assert env.obs.skip("rel", env.books, env.now)
    assert env.obs._last_clear["rel"] == env.now and env.obs.counters()["eval_skips"] == 2
    env.books.apply_level("A-N", Side.SELL, 0.60, 20)  # the size at the best ask
    assert not env.obs.skip("rel", env.books, env.now)
    observe(env)
    assert env.obs.skip("rel", env.books, env.now)
    env.clock.t += 5.0  # no sign of life for longer than the freshness limit
    assert not env.obs.skip("rel", env.books, env.now)


def test_no_skip_with_a_window_a_position_or_fees_that_make_depth_matter(tmp_path):
    env = make(tmp_path / "w")
    set_c(env, 0.30)  # an opportunity: the window's evaluations read the depth
    observe(env)
    assert len(windows(env)) == 1
    env.books.apply_level("C-Y", Side.BUY, 0.02, 7)
    assert not env.obs.skip("rel", env.books, env.now)

    class Holding(VPHook):
        def holds(self, relationship_id):
            return True

    env = make(tmp_path / "vp", vp=Holding())
    set_c(env, 0.10)
    observe(env)
    assert not env.obs.skip("rel", env.books, env.now)

    env = make(tmp_path / "fee")
    set_c(env, 0.10)
    m = env.mk["A"]
    m.fees_enabled, m.fee_rate, m.fee_exponent = True, 0.3, 0.5  # a deeper ask can be cheaper
    observe(env)
    assert not windows(env)
    assert not env.obs.skip("rel", env.books, env.now)

    env = make(tmp_path / "off", gap_skip_threshold=0.5)  # gap +0.05 below the skip threshold: the solver ran
    set_c(env, 0.10)
    observe(env)
    assert not env.obs.skip("rel", env.books, env.now)


def test_eval_timing_counts_skips_apart():
    rows: list[dict] = []
    t = EvalTiming(rows.append, session_id=1, min_interval_ms=0.0)
    t.skipped(T)
    t.skipped(T + 5)
    t.evaluated(T + 10, 2, 30.0)
    t.tick(T + 61_000)
    assert (rows[0]["evaluations"], rows[0]["skips"]) == (1, 2)
    t.skipped(T + 61_500)
    t.flush()
    assert (rows[1]["evaluations"], rows[1]["skips"]) == (0, 1)  # a minute with skips only is written


def test_the_landscape_sums_do_not_depend_on_how_often_a_value_is_reported(tmp_path):
    out = []
    # (0.0123 * 123 + 0.0123 * 456 != 0.0123 * 579 in floats: a re-report must not split the sum)
    for name, reports in (("a", [(0, 0.0123), (123, 0.0123), (579, 0.2)]), ("b", [(0, 0.0123), (579, 0.2)])):
        store = ObservationStore(tmp_path / f"{name}.db")
        ls = Landscape(store)
        ls.tick(T)
        for dt, value in reports:
            ls.on_gap("r", T + dt, value, 5.0)
        ls.close(T + 1000)
        store.flush()
        out.append([tuple(r)[3:] for t in ("obs_landscape", "obs_landscape_daily")
                    for r in store.query(f"SELECT * FROM {t}")])  # noqa: S608
        store.close()
    assert out[0] == out[1] and out[0]


def test_an_older_file_gets_the_skips_column(tmp_path):
    import sqlite3  # noqa: PLC0415

    path = tmp_path / "observe.db"
    ObservationStore(path).close()
    conn = sqlite3.connect(path)
    conn.execute("ALTER TABLE obs_eval_timing DROP COLUMN skips")  # a schema-9 file
    conn.commit()
    conn.close()
    store = ObservationStore(path)
    assert "skips" in {r["name"] for r in store.conn.execute("PRAGMA table_info(obs_eval_timing)")}
    store.close()
