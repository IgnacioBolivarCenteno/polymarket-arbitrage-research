"""Opportunity windows that say what happened (apab.observe.recorder): suspension instead of split
windows, closing at the last sighting (stale / feed_down / lag / sleep / shed), the delay profile
and its re-evaluation timing, lead time, time-weighted profit, per-leg data quality at the opening,
the cause of a "gone" close, creation-time traits, and the gap evaluated first for every kind."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest
from test_observe_core_recorder import NOW_MS, make, put_market, set_c, step, tick, windows
from test_observe_runtime import Clocks, build

from apab.arb.detector import RelationshipEvaluator
from apab.models import Relationship, RelationshipKind, RelationshipMarket
from apab.observe.gap import Gap
from apab.observe.recorder import Observer
from apab.polymarket.books import OrderBookStore


class ReasonStore(OrderBookStore):
    """A book store with the feed's usability API (``unusable_reason``, ``meta``)."""

    def __init__(self, clock):
        super().__init__(clock=clock)
        self.reasons: dict[str, str] = {}
        self.metas: dict[str, object] = {}

    def get_fresh(self, token_id, max_silence_ms):
        if token_id in self.reasons:
            return None
        return super().get_fresh(token_id, max_silence_ms)

    def unusable_reason(self, token_id):
        return self.reasons.get(token_id)

    def meta(self, token_id):
        return self.metas.get(token_id)


def observe_at(env, books=None):
    env.obs.observe("rel", env.books if books is None else books, now_mono=env.clock(), now_ms=env.now)


def window(env, i=0):
    return windows(env)[i]


def go_stale(env, seconds):
    """Advance both clocks WITHOUT a feed sign of life: the books become unusable."""
    env.clock.t += seconds
    env.now += int(seconds * 1000)


# ----------------------------------------------------------------------------- suspension


def test_a_window_whose_books_become_unusable_is_suspended_and_resumes_with_the_same_basket(tmp_path):
    env = make(tmp_path)
    observe_at(env)  # t=0: opens, profit 5
    go_stale(env, 5.0)
    observe_at(env)  # t=5 s: stale -> suspended, not closed
    assert window(env)["closed_ms"] is None and env.obs.recheck_ids() == {"rel"}
    step(env, 1)
    observe_at(env)  # t=6 s: the same basket is back: the same window goes on
    step(env, 1)
    observe_at(env)  # t=7 s: observed 1 s at profit 5
    step(env, 0.5)
    set_c(env, 0.10)
    observe_at(env)  # t=7.5 s: gone
    (w,) = windows(env)
    assert (w["close_reason"], w["closed_ms"], w["last_seen_ms"]) == ("gone", NOW_MS + 7500, NOW_MS + 7000)
    assert (w["interruptions"], w["suspended_ms"], w["observations"]) == (1, 1000, 3)
    assert (w["observed_ms"], w["tw_profit"], w["profit_usd_s"]) == (1000, pytest.approx(5.0), pytest.approx(5.0))
    c = env.obs.counters()
    assert (c["windows_suspended"], c["windows_resumed"], c["windows_opened"]) == (1, 1, 1)
    # open time to the landscape: only between sightings, not across the suspension
    assert env.landscape.named("on_window_time") == [("rel", NOW_MS + 6000, NOW_MS + 7000)]


def test_a_suspension_longer_than_window_resume_s_closes_at_the_last_sighting(tmp_path):
    env = make(tmp_path, window_resume_s=5.0)
    observe_at(env)
    step(env, 1)
    observe_at(env)  # last sighting at t=1 s
    go_stale(env, 4.0)
    observe_at(env)  # t=5 s: suspended
    env.now += 4000
    tick(env)  # t=9 s: 4 s suspended, still within 5 s
    assert window(env)["closed_ms"] is None
    env.now += 1500
    tick(env)  # t=10.5 s: time is up
    w = window(env)
    assert (w["close_reason"], w["closed_ms"], w["suspended_ms"], w["interruptions"]) == ("stale", NOW_MS + 1000, 0, 0)
    assert env.obs.recheck_ids() == set()


def test_feed_down_and_lag_reasons_come_from_the_book_store(tmp_path):
    for state, reason in (("feed_down", "feed_down"), ("lagging", "lag"), ("dirty", "stale")):
        env = make(tmp_path / state)
        store = ReasonStore(env.clock)
        for t in env.books.tokens():
            book = env.books.get(t)
            store.apply_snapshot(t, [(lv.price, lv.size) for lv in book.bids],
                                 [(lv.price, lv.size) for lv in book.asks], min_order_size=5)
        store.mark_feed_alive(store.tokens())
        observe_at(env, store)
        step(env, 1)
        store.mark_feed_alive(store.tokens())
        store.reasons["C-N"] = state
        observe_at(env, store)  # suspended with that reason
        step(env, 1)
        store.mark_feed_alive(store.tokens())
        set_c(env, 0.10)  # (on the env books only: the ReasonStore still has the old ones)
        del store.reasons["C-N"]
        store.apply_snapshot("C-N", [], [(0.90, 50)], min_order_size=5)  # back, and no basket any more
        observe_at(env, store)
        w = window(env)
        assert (w["close_reason"], w["closed_ms"]) == (reason, NOW_MS), state  # at its last sighting


def test_another_basket_after_a_suspension_is_a_new_window(tmp_path):
    env = make(tmp_path)
    observe_at(env)  # basket A-N,B-N,C-N
    step(env, 1)
    env.books.mark_dirty("C-N", "resync")
    observe_at(env)  # suspended (C-N unusable): A+B alone pays 1 for 1.2 - no plan
    step(env, 1)
    put_market(env.books, env.mk["D"], yes_bids=[(0.25, 500)], yes_asks=[(0.28, 500)])  # NO_D at 0.75
    observe_at(env)  # a plan again, but A-N,B-N,D-N: the first window closes at its last sighting
    w1, w2 = windows(env)
    assert (w1["close_reason"], w1["closed_ms"]) == ("stale", NOW_MS)
    assert (w2["opened_ms"], w2["basket_sig"], w2["closed_ms"]) == (NOW_MS + 2000, "A-N,B-N,D-N", None)


def test_a_sleep_closes_open_windows_at_their_last_sighting_and_shed_does_too(tmp_path):
    env = make(tmp_path, n_rels=2)
    env.obs.observe("rel", env.books, now_mono=env.clock(), now_ms=env.now)
    step(env, 2)
    env.obs.observe("rel1", env.books, now_mono=env.clock(), now_ms=env.now)
    env.obs.shed(["rel1"], env.now + 500)
    env.obs.on_sleep(env.now + 1000, env.now + 300_000)
    w_rel, w_rel1 = windows(env)
    assert (w_rel["close_reason"], w_rel["closed_ms"]) == ("sleep", NOW_MS)
    assert (w_rel1["close_reason"], w_rel1["closed_ms"]) == ("shed", NOW_MS + 2000)
    assert env.landscape.named("on_unknown") == [(["rel1"], NOW_MS + 2500), (None, NOW_MS + 3000)]
    assert env.obs.latest_gap("rel1") is None and env.obs.latest_gap("rel") is not None


# ----------------------------------------------------------------------------- delay profile


def test_delay_profile_from_re_evaluations_at_100_ms_1_s_10_s(tmp_path):
    env = make(tmp_path)
    observe_at(env)
    assert env.obs.next_due_ms() == NOW_MS + 100
    step(env, 0.05)
    assert env.obs.due_rechecks(env.now) == []
    step(env, 0.06)  # t=110 ms
    assert env.obs.due_rechecks(env.now) == ["rel"] and env.obs.due_rechecks(env.now) == []
    observe_at(env)
    step(env, 0.4)
    set_c(env, 0.32)  # profit 6
    observe_at(env)  # a book change at 510 ms: not a delay moment
    step(env, 0.5)
    assert env.obs.due_rechecks(env.now) == ["rel"]
    observe_at(env)  # t=1010 ms
    step(env, 2)
    set_c(env, 0.10)
    observe_at(env)  # gone at 3010 ms: p_10s is NULL, gone by 10 s
    w = window(env)
    assert (w["p_100ms"], w["p_1s"], w["p_10s"], w["gone_by_ms"]) == (pytest.approx(5.0), pytest.approx(6.0), None,
                                                                       10_000)
    assert json.loads(w["delays"]) == {"100": [110, "open"], "1000": [1010, "open"], "10000": [None, "gone"]}
    assert env.obs.next_due_ms() == NOW_MS + 10_000 and env.obs.due_rechecks(env.now + 10_000) == []


def test_a_window_gone_before_100_ms(tmp_path):
    env = make(tmp_path)
    observe_at(env)
    step(env, 0.05)
    set_c(env, 0.10)
    observe_at(env)
    w = window(env)
    assert (w["p_100ms"], w["p_1s"], w["p_10s"], w["gone_by_ms"]) == (None, None, None, 100)
    env2 = make(tmp_path / "stopped")
    observe_at(env2)
    env2.obs.close("stopped", env2.now + 50)
    w2 = window(env2)
    assert w2["gone_by_ms"] is None and json.loads(w2["delays"])["100"] == [None, "stopped"]


def test_the_runtime_re_evaluates_due_windows_within_the_poll_period(tmp_path):
    """The "delays" job with a fake clock: every DELAY_POLL_S (20 ms) it evaluates the windows due
    at once; the achieved offsets are within one poll period of 100 ms / 1 s / 10 s."""
    from apab.observe import runtime as rt_mod

    env = make(tmp_path)
    clocks = Clocks()
    box = build(tmp_path / "rt", clock=lambda: env.clock(), wall_ms=lambda: env.now)
    rt = box.rt
    rt.observer, rt.store = env.obs, env.books
    rt.evaluators = dict(env.evs)
    observe_at(env)  # opens at NOW_MS
    poll_ms = int(rt_mod.DELAY_POLL_S * 1000)
    start = 7  # the poll phase relative to the opening
    step(env, start / 1000)
    for _ in range(11_000 // poll_ms):
        asyncio.run(rt.run_delay_rechecks())
        step(env, poll_ms / 1000)
    offsets = {int(k): v[0] for k, v in json.loads(window(env)["delays"]).items()}
    for d, got in offsets.items():
        assert d <= got < d + poll_ms, (d, got)
    assert clocks is not None


def test_the_runtime_tells_the_observer_about_a_sleep(tmp_path):
    clocks = Clocks()
    box = build(tmp_path, clock=lambda: clocks.mono, wall_ms=lambda: clocks.wall, tick_interval_s=1.0)
    rt = box.rt
    rt._open_session()
    calls = []
    rt.observer.on_sleep = lambda start, end: calls.append((start, end))
    rt.tick()
    last = clocks.wall
    clocks.advance(1, wall_seconds=300)
    rt.tick()
    assert calls == [(last, clocks.wall)]


# ----------------------------------------------------------------------------- lead time, legs, close cause


def test_near_ms_is_the_time_continuously_below_each_threshold_before_opening(tmp_path):
    env = make(tmp_path, gap_thresholds=[0.0, 0.01])
    set_c(env, 0.05)  # gap 0.02 (A's YES + NO pair): above both thresholds
    observe_at(env)
    step(env, 1)
    set_c(env, 0.195)  # NO basket (0.6 + 0.6 + 0.805) / 2 = 1.0025: below 0.01 from t=1 s
    observe_at(env)
    step(env, 1)
    observe_at(env)
    step(env, 1)
    set_c(env, 0.30)  # profitable: opens at t=3 s
    observe_at(env)
    w = window(env)
    assert json.loads(w["near_ms"]) == {"0": 0, "0.01": 2000}
    assert w["open_gap"] == pytest.approx(-0.05)
    g, ms = env.obs.latest_gap("rel")
    assert isinstance(g, Gap) and ms == env.now and set(g.basket) == {"A-N", "B-N", "C-N"}
    # tracking that begins inside an episode does not know its start
    env2 = make(tmp_path / "inside", gap_thresholds=[0.0, 0.01])
    observe_at(env2)
    assert json.loads(window(env2)["near_ms"]) == {"0": None, "0.01": None}


def test_per_leg_book_meta_and_flags_at_the_opening(tmp_path):
    env = make(tmp_path)
    store = ReasonStore(env.clock)
    for t in env.books.tokens():
        book = env.books.get(t)
        store.apply_snapshot(t, [(lv.price, lv.size) for lv in book.bids], [(lv.price, lv.size) for lv in book.asks],
                             min_order_size=5)
    store.mark_feed_alive(store.tokens())
    now = env.now
    for i, t in enumerate(("A-N", "B-N", "C-N")):
        store.metas[t] = SimpleNamespace(token_id=t, exchange_ts_ms=now - 50 - i, updated_ms=now - 10, lag_ms=900.0 + i,
                                         reconnect_age_ms=60_000.0, snapshot_age_ms=5_000.0 if i == 2 else 60_000.0,
                                         state="ok")
    env.obs._lag_flag_ms = 750.0  # half of polymarket.max_feed_lag_ms = 1500 (the feed's setting)
    observe_at(env, store)
    w = window(env)
    meta = json.loads(w["open_legs_meta"])
    assert meta["exchange_age_ms"] == [50, 51, 52] and meta["receive_age_ms"] == [10, 10, 10]
    assert meta["lag_ms"] == [900.0, 901.0, 902.0] and meta["state"] == ["ok"] * 3
    assert (w["opened_under_lag"], w["opened_after_reconnect"]) == (1, 1)  # C-N re-snapshotted 5 s ago < 10 s
    env2 = make(tmp_path / "plain")
    env2.books.meta = None  # a book store without meta(): unknown, not guessed
    observe_at(env2)
    w2 = window(env2)
    assert (w2["open_legs_meta"], w2["opened_under_lag"], w2["opened_after_reconnect"]) == (None, None, None)


def test_close_cause_says_which_legs_moved(tmp_path):
    env = make(tmp_path)
    observe_at(env)  # C-N: ask 0.70, 50 shares at its limit 0.70
    step(env, 1)
    put_market(env.books, env.mk["C"], yes_bids=[(0.30, 2)], yes_asks=[(0.33, 100)])  # only 2 left at 0.70
    env.books.set_last_trade("A-N", 0.6, 1.0, "BUY", env.now - 2000, received_ms=env.now - 2000)  # before: not it
    env.books.set_last_trade("C-N", 0.7, 48.0, "BUY", env.now - 5, received_ms=env.now - 3)  # the print that took it
    observe_at(env)
    cause = json.loads(window(env)["close_cause"])
    assert cause["category"] == "size_taken" and cause["trades"] == [None, None, [0.7, 48.0, "BUY", env.now - 5]]
    assert cause["legs"]["ask_before"] == [0.6, 0.6, 0.7] and cause["legs"]["ask_after"] == [0.6, 0.6, 0.7]
    assert cause["legs"]["depth_before"][2] == 50 and cause["legs"]["depth_after"][2] == 2
    env2 = make(tmp_path / "moved")
    observe_at(env2)
    step(env2, 1)
    set_c(env2, 0.10)  # C-N's ask jumps to 0.90: nothing left at 0.70
    observe_at(env2)
    assert json.loads(window(env2)["close_cause"])["category"] == "both"


def test_traits_carry_creation_times(tmp_path):
    env = make(tmp_path)
    env.mk["A"].created_at = "2026-10-01T00:00:00Z"
    env.evs["rel"].rel.created_at = "2026-10-20T12:00:00Z"
    observe_at(env)
    traits = json.loads(window(env)["traits"])
    assert traits["members"]["created_at"] == ["2026-10-01T00:00:00Z", None, None, None]
    assert traits["rel_created_at"] == "2026-10-20T12:00:00Z"


# ----------------------------------------------------------------------------- the gap first, every kind


def test_the_gap_runs_first_for_every_kind_and_skips_the_solver(tmp_path):
    env = make(tmp_path)
    mk = env.mk
    rel = Relationship(id="imp", kind=RelationshipKind.CROSS_EVENT, title="A -> B",
                       markets=[RelationshipMarket("A", "A"), RelationshipMarket("B", "B")], constraints=["A -> B"])
    evs = {"imp": RelationshipEvaluator(rel, mk, env.settings)}
    obs = Observer(env.settings, env.db, env.store, session_id=env.sid)
    obs.set_universe(evs, {"imp": "ai"}, env.now)
    # NO A at 0.60 + YES B at 0.42 = 1.02: no basket; the solver is not run
    obs.observe("imp", env.books, now_mono=env.clock(), now_ms=env.now)
    c = obs.counters()
    assert (c["evals"], c["solves"], c["quick_skips"], c["gaps"]) == (1, 0, 1, 1)
    # the same per solver shape of the gap function: evaluations, their time, relationships
    shape = obs._rels["imp"].gap.shape
    assert c[f"gaps_{shape}"] == 1 and c[f"relationships_{shape}"] == 1
    assert 0 < c[f"gap_us_{shape}"] == c["gap_us"]
    assert obs.latest_gap("imp")[0].value == pytest.approx(0.02)
    put_market(env.books, mk["B"], yes_bids=[(0.30, 50)], yes_asks=[(0.35, 100)])  # 0.60 + 0.35 = 0.95
    obs.observe("imp", env.books, now_mono=env.clock(), now_ms=env.now + 10)
    c = obs.counters()
    assert c["solves"] == 1 and c["windows_opened"] == 1
    assert obs.latest_gap("imp")[0].value == pytest.approx(-0.05)
    env.books.mark_dirty("A-N", "t")
    obs.observe("imp", env.books, now_mono=env.clock(), now_ms=env.now + 20)
    assert obs.latest_gap("imp") is None and obs.counters()["gaps_unusable"] == 1
    obs.close("stopped", env.now + 30)
    env.store.flush()
    (row,) = env.store.query("SELECT * FROM obs_landscape WHERE relationship_id = 'imp'")
    # the default landscape: 10 ms at 0.02, 10 ms at -0.05, then unusable books
    assert (row["usable_ms"], row["gap_min"], row["evaluations"]) == (20, pytest.approx(-0.05), 3)
    assert row["gap_mean"] == pytest.approx((0.02 - 0.05) / 2)


def test_the_same_basket_back_after_window_resume_s_is_a_new_window(tmp_path):
    env = make(tmp_path, window_resume_s=2.0)
    observe_at(env)
    go_stale(env, 4.0)
    observe_at(env)  # t=4 s: suspended
    step(env, 3)
    observe_at(env)  # t=7 s: back, but 3 s > 2 s after the suspension (no tick closed it yet)
    w1, w2 = windows(env)
    assert (w1["close_reason"], w1["closed_ms"], w2["opened_ms"]) == ("stale", NOW_MS, NOW_MS + 7000)
