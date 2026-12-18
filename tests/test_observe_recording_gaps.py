"""Schema 9: the facts the recording must hold before the run, because none of them can be
rebuilt afterwards - every suspension of a window and what became of it, the last clear evaluation
before an onset, the settings that shaped a window, per-market volume and liquidity (catalog and
daily row, with the book liquidity of each member token), the ladder at each delay re-evaluation,
and the ground truth's first coverage and resolution times."""

from __future__ import annotations

import json
import sqlite3

import pytest
from test_observe_core_recorder import NOW_MS, make, set_c, step, tick, windows
from test_observe_runtime import SESSION_SETTINGS, build
from test_observe_truth import CHAIN, ev
from test_observe_truth import make as make_truth
from test_observe_truth import row as truth_row
from test_observe_windows import go_stale, observe_at

from apab.models import Event, Market
from apab.observe.coverage import CoverageTracker, Usability, book_liquidity, daily_row
from apab.observe.store import R1_ADDED_COLUMNS, SCHEMA, ObservationStore
from apab.polymarket.books import OrderBookStore
from apab.polymarket.gamma import parse_market
from apab.storage.db import Database


def suspensions(env):
    env.store.flush()
    return [dict(r) for r in env.store.query("SELECT * FROM obs_window_suspensions ORDER BY id")]


# ----------------------------------------------------------------------------- 1. suspensions


def test_a_suspension_that_resumes(tmp_path):
    env = make(tmp_path)
    observe_at(env)  # t=0: opens
    step(env, 1)
    observe_at(env)  # t=1 s: last sighting
    go_stale(env, 4.0)
    observe_at(env)  # t=5 s: suspended
    (s,) = suspensions(env)
    assert (s["start_ms"], s["detected_ms"], s["end_ms"], s["reason"], s["outcome"]) == (
        NOW_MS + 1000, NOW_MS + 5000, None, "stale", "open")
    assert s["window_id"] == windows(env)[0]["id"] and s["session_id"] == env.sid
    step(env, 1)
    observe_at(env)  # t=6 s: the same basket is back
    step(env, 1)
    set_c(env, 0.10)
    observe_at(env)  # t=7 s: gone, seen
    (s,) = suspensions(env)
    assert (s["end_ms"], s["outcome"]) == (NOW_MS + 6000, "resumed")
    (w,) = windows(env)
    assert (w["close_reason"], w["end_unseen"], w["end_bound_ms"]) == ("gone", 0, None)


def test_a_suspension_in_which_the_end_happened_unseen(tmp_path):
    env = make(tmp_path)
    observe_at(env)  # t=0: opens (last sighting)
    go_stale(env, 5.0)
    observe_at(env)  # t=5 s: suspended
    step(env, 1)
    set_c(env, 0.10)
    observe_at(env)  # t=6 s: books back, no plan: it ended while unseen
    (s,) = suspensions(env)
    assert (s["start_ms"], s["end_ms"], s["outcome"]) == (NOW_MS, NOW_MS + 6000, "gone")
    (w,) = windows(env)
    assert (w["close_reason"], w["closed_ms"], w["last_seen_ms"]) == ("stale", NOW_MS, NOW_MS)
    assert (w["end_unseen"], w["end_bound_ms"]) == (1, NOW_MS + 6000)  # the end lies in [0 s, 6 s]


def test_a_suspension_that_is_lost(tmp_path):
    env = make(tmp_path, window_resume_s=5.0)
    observe_at(env)
    go_stale(env, 5.0)
    observe_at(env)  # suspended at 2 s
    env.now += 6000
    tick(env)  # time is up: closed at the last sighting, the books never came back
    (s,) = suspensions(env)
    assert (s["end_ms"], s["outcome"]) == (None, "lost")
    (w,) = windows(env)
    assert (w["close_reason"], w["end_unseen"], w["end_bound_ms"]) == ("stale", 0, None)


def test_a_process_stop_or_a_restart_while_suspended_leaves_outcome_lost(tmp_path):
    env = make(tmp_path)
    observe_at(env)
    go_stale(env, 5.0)
    observe_at(env)
    env.obs.close("stopped", env.now)
    assert [(s["outcome"], s["end_ms"]) for s in suspensions(env)] == [("lost", None)]
    # a killed process: the row stays "open" in the file until the next start closes the windows
    env2 = make(tmp_path / "killed")
    observe_at(env2)
    go_stale(env2, 5.0)
    observe_at(env2)
    env2.store.flush()
    assert [s["outcome"] for s in suspensions(env2)] == ["open"]
    assert env2.store.close_open_windows("restart") == 1
    assert [s["outcome"] for s in suspensions(env2)] == ["lost"]


def test_another_basket_after_a_suspension_is_replaced(tmp_path):
    from test_observe_core_recorder import put_market

    env = make(tmp_path)
    observe_at(env)
    step(env, 1)
    env.books.mark_dirty("C-N", "resync")
    observe_at(env)  # suspended
    step(env, 1)
    put_market(env.books, env.mk["D"], yes_bids=[(0.25, 500)], yes_asks=[(0.28, 500)])
    observe_at(env)  # a plan with another basket: this window closes, a new one opens
    (s,) = suspensions(env)
    assert (s["outcome"], s["end_ms"]) == ("replaced", NOW_MS + 2000)
    w1, w2 = windows(env)
    assert (w1["end_unseen"], w1["end_bound_ms"], w2["opened_ms"]) == (0, NOW_MS + 2000, NOW_MS + 2000)
    # the same basket back with a plan after the resume limit (before a tick closed it): replaced too
    env2 = make(tmp_path / "late", window_resume_s=2.0)
    observe_at(env2)
    go_stale(env2, 4.0)
    observe_at(env2)  # suspended at 4 s
    step(env2, 3)
    observe_at(env2)  # 7 s: back, too late for this window
    assert [(s["outcome"], s["end_ms"]) for s in suspensions(env2)] == [("replaced", NOW_MS + 7000)]
    assert len(windows(env2)) == 2


# ----------------------------------------------------------------------------- 2. last clear evaluation


def test_last_clear_ms_is_the_last_usable_evaluation_without_an_opportunity(tmp_path):
    env = make(tmp_path)
    set_c(env, 0.10)
    observe_at(env)  # t=0: usable, no plan
    step(env, 1)
    observe_at(env)  # t=1 s: the last clear one
    step(env, 0.5)
    set_c(env, 0.30)
    observe_at(env)  # t=1.5 s: opens
    (w,) = windows(env)
    assert (w["last_clear_ms"], w["opened_ms"], w["left_censored"]) == (NOW_MS + 1000, NOW_MS + 1500, 0)
    # across an outage it is kept (the onset still lies after it), and the window is left-censored
    env2 = make(tmp_path / "outage")
    set_c(env2, 0.10)
    observe_at(env2)  # clear at 0
    go_stale(env2, 5.0)
    observe_at(env2)  # unusable: tracking lost
    step(env2, 1)
    set_c(env2, 0.30)
    observe_at(env2)
    (w2,) = windows(env2)
    assert (w2["last_clear_ms"], w2["left_censored"]) == (NOW_MS, 1)
    assert w2["last_clear_ms"] < w2["tracking_since_ms"]
    # none at all: NULL
    env3 = make(tmp_path / "none")
    observe_at(env3)
    assert windows(env3)[0]["last_clear_ms"] is None


# ----------------------------------------------------------------------------- 3. settings


async def test_the_session_settings_say_what_shaped_a_window(tmp_path):
    box = build(tmp_path, debounce_s=0.05, window_recheck_s=1.0)
    rt = box.rt
    rt._open_session()
    s = box.store.sessions[1]["settings"]
    assert set(s) == SESSION_SETTINGS
    assert s["evaluation"]["debounce_s"] == 0.05 and s["evaluation"]["window_recheck_s"] == 1.0
    assert s["evaluation"]["tokens_per_socket"] == box.settings.polymarket.ws_max_assets_per_connection
    assert s["evaluation"]["relaxed_strategy"]["min_profit_usd"] == 0.001
    obs = s["observe"]
    for key in ("window_resume_s", "probe_budget_usd", "gap_thresholds", "gap_skip_threshold", "gap_lp",
                "eval_min_interval_ms", "controller"):
        assert key in obs, key
    assert "max_feed_lag_ms" in s["polymarket"] and "single_token_per_market" in s["polymarket"]
    assert "max_book_age_ms" in s["strategy"] and "max_cost_per_trade_usd" in s["risk"]
    commit = s["code"]["git_commit"]
    assert s["code"]["apab_version"] and (commit is None or len(commit.split("+")[0]) == 40)


def test_the_git_commit_is_none_outside_a_checkout(monkeypatch):
    import subprocess

    from apab.observe import runtime as rt_mod

    def fail(*_a, **_k):
        raise FileNotFoundError("git")

    rt_mod._git_commit.cache_clear()
    monkeypatch.setattr(subprocess, "run", fail)
    try:
        assert rt_mod._git_commit() is None
    finally:
        rt_mod._git_commit.cache_clear()


# ----------------------------------------------------------------------------- 4. volume and liquidity

# Two market records as Gamma's /events listing returns them (trimmed to the fields
# parse_market reads): volume and liquidity as strings, volumeNum / liquidityNum / volume24hr as
# numbers; the second has no volume24hr at all (no trade in 24 h: unknown, not 0). Token ids: stand-ins
# shaped like real ones (large integers).
TOK = [str((1 << 250) + (i << 60) + 12345) for i in range(1, 5)]
GAMMA_MARKETS = [
    {"id": "516960", "conditionId": "0xcanned1", "question": "Canned 1?", "outcomes": '["Yes", "No"]',
     "clobTokenIds": json.dumps(TOK[:2]), "version": "v1", "active": True, "closed": False,
     "acceptingOrders": True, "enableOrderBook": True, "liquidity": "1031.9405", "volume": "4140.408444000001",
     "volumeNum": 4140.408444000001, "liquidityNum": 1031.9405, "volume24hr": 138.5, "volume24hrClob": 138.5,
     "liquidityClob": 1031.9405},
    {"id": "516961", "conditionId": "0xcanned2", "question": "Canned 2?", "outcomes": '["Yes", "No"]',
     "clobTokenIds": json.dumps(TOK[2:]), "version": "v1", "active": True, "closed": False,
     "acceptingOrders": True, "enableOrderBook": True, "liquidity": "718.8732", "volume": "4560.829978",
     "volumeNum": 4560.829978, "liquidityNum": 718.8732, "liquidityClob": 718.8732},
]


def test_per_market_volume_and_liquidity_through_sync_and_the_daily_row(tmp_path):
    m1, m2 = (parse_market(r, {"id": "E9"}) for r in GAMMA_MARKETS)
    assert (m1.volume, m1.volume_24h, m1.liquidity) == (pytest.approx(4140.408444), 138.5, pytest.approx(1031.9405))
    assert (m2.volume_24h, m2.liquidity) == (None, pytest.approx(718.8732))
    assert parse_market({**GAMMA_MARKETS[0], "volumeNum": None, "volume": "x"}, {"id": "E9"}).volume is None
    db = Database(tmp_path / "apab.db")
    try:
        db.upsert_events([Event(event_id="E9", slug="e9", title="E", liquidity=5000.0, volume=9000.0)])
        db.upsert_markets([m1, m2])
        got = db.get_markets(["0xcanned1", "0xcanned2"])
    finally:
        db.close()
    assert got["0xcanned1"].volume_24h == 138.5 and got["0xcanned2"].volume_24h is None
    # an old row (stored before the fields existed) reads as unknown
    old = Market(condition_id="0xold", question="?", yes_token_id="1", no_token_id="2")
    assert (old.volume, old.volume_24h, old.liquidity) == (None, None, None)
    clock = type("C", (), {"t": 0.0, "__call__": lambda self: self.t})()
    books = OrderBookStore(clock=clock)
    books.apply_snapshot(TOK[0], [(0.40, 100), (0.39, 50), (0.37, 500)], [(0.43, 20), (0.45, 30), (0.46, 999)],
                         min_order_size=5)
    books.mark_feed_alive([TOK[0]])
    row = daily_row("rel", [got["0xcanned1"], got["0xcanned2"]], books=books, event_liquidity={"E9": 5000.0},
                    event_volume={"E9": 9000.0}, event_tags={}, now_ms=NOW_MS, session_id=1, end_ms=lambda _e: None)
    a, b = row["markets"]
    assert (a["volume"], a["volume_24h"], a["liquidity"]) == (pytest.approx(4140.408444), 138.5,
                                                               pytest.approx(1031.9405))
    assert (a["event_liquidity"], a["event_volume"], a["bid"], a["ask"]) == (5000.0, 9000.0, 0.40, 0.43)
    yb = a["yes_book"]
    assert (yb["bid"], yb["bid_size_2c"], yb["ask"], yb["ask_size_2c"]) == (0.40, 150, 0.43, 50)  # 0.37, 0.46 out
    assert yb["bid_usd_2c"] == pytest.approx(0.40 * 100 + 0.39 * 50) and yb["usable"] is True
    assert a["no_book"] is None and b["yes_book"] is None and b["volume_24h"] is None
    assert book_liquidity(None, TOK[0]) is None


# ----------------------------------------------------------------------------- 5. ladders after delays


def test_the_ladder_is_recorded_at_each_delay_re_evaluation(tmp_path):
    env = make(tmp_path, ladder_usd=[5.0, 10.0, 50.0])
    observe_at(env)  # opens (profit 5 at the probe budget)
    step(env, 0.11)
    observe_at(env)  # the 100 ms re-evaluation
    step(env, 0.9)
    set_c(env, 0.32)  # better now
    observe_at(env)  # the 1 s one
    step(env, 1)
    set_c(env, 0.10)
    observe_at(env)  # gone before 10 s
    (w,) = windows(env)
    ladders = json.loads(w["delay_ladders"])
    assert set(ladders) == {"100", "1000"}  # 10 s: closed by then
    assert [e["budget"] for e in ladders["100"]] == [5.0, 10.0, 50.0]
    assert ladders["1000"][-1]["profit"] > ladders["100"][-1]["profit"]
    env.store.flush()
    (opening,) = [json.loads(r["ladder"]) for r in env.store.query("SELECT ladder FROM obs_ladders")]
    assert ladders["100"] == opening  # the same books as at the opening: the same ladder


# ----------------------------------------------------------------------------- 6. ground truth timing


def test_first_coverage_and_resolution_times_in_the_truth_row(tmp_path):
    store, truth = make_truth(tmp_path)
    truth.note_covered("chain", 5)  # coverage can start before the truth row exists
    truth.on_universe({"chain": ev(CHAIN)}, NOW_MS)
    assert truth_row(store, "chain")["first_covered_ms"] == 5
    truth.note_covered("chain", 9)  # later intervals do not move it
    truth.note_closed_time("e", 100, 160)
    truth.on_market_resolved("e", (0.0, 1.0), 200)
    r = truth_row(store, "chain")
    assert (r["first_covered_ms"], r["resolution_ms"], r["exchange_ms"]) == (5, 160, 100)
    assert json.loads(r["outcomes"])["e"]["uma_end_ms"] == 160
    # a restart restores it
    store.close()
    store2, truth2 = make_truth(tmp_path)
    truth2.note_covered("chain", 10_000)
    assert truth2._rels["chain"].first_covered_ms == 5


def test_the_coverage_tracker_reports_each_new_interval():
    clock = type("C", (), {"t": 0.0, "__call__": lambda self: self.t})()
    books = OrderBookStore(clock=clock)
    for t in ("1", "2"):
        books.apply_snapshot(t, [(0.4, 10)], [(0.5, 10)], min_order_size=5)
    books.mark_feed_alive(["1", "2"])
    tracker = CoverageTracker(None, 1, Usability(books, max_age_ms=3000), blip_s=1.0)
    seen = []
    tracker.on_open = lambda rid, ms: seen.append((rid, ms))
    tracker.set_tracked({"r": (("1", "2"), ("c",))}, 1000)
    assert seen == [("r", 1000)]


# ----------------------------------------------------------------------------- schema


def test_schema_9_migration_is_additive(tmp_path):
    path = tmp_path / "old.db"
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    conn.execute("INSERT INTO obs_windows (relationship_id, opened_ms, last_seen_ms) VALUES ('r', 1, 2)")
    conn.commit()
    conn.close()
    store = ObservationStore(path)
    try:
        for table, column, _decl in R1_ADDED_COLUMNS:
            assert column in store.columns[table], (table, column)
        assert "obs_window_suspensions" in store.columns
        (r,) = store.query("SELECT end_unseen, end_bound_ms, last_clear_ms FROM obs_windows")
        assert tuple(r) == (None, None, None)  # old rows: unknown
    finally:
        store.close()
    ObservationStore(path).close()  # idempotent
