"""Statistics of the recording: a verdict never removes a panel member, the panel rate history,
sleep is not coverage, left-censored windows, a violation is final, and the schema-7 migration.
The verification sample and its consumer are in test_observe_verify_requests.py and
test_discovery_verify_requests.py. Offline."""

from __future__ import annotations

import sqlite3
from types import SimpleNamespace

from test_observe_core_recorder import NOW_MS, observe, set_c, step, windows
from test_observe_core_recorder import make as make_env
from test_observe_coverage import NativeBooks, coverage_rows
from test_observe_panel import NOW_MS as PANEL_NOW
from test_observe_panel import SEED, panel_settings, world
from test_observe_truth import PART, ev, row
from test_observe_truth import make as make_truth

from apab.models import RelationshipStatus
from apab.observe.coverage import CoverageTracker, Usability
from apab.observe.panel import PanelRates, PanelState
from apab.observe.runtime import ObserveRuntime
from apab.observe.store import SCHEMA, SCHEMA_VERSION, STATS_ADDED_COLUMNS, STATS_TABLES, ObservationStore
from apab.observe.truth import AMBIGUOUS, VIOLATED
from apab.observe.universe import select_universe

# ------------------------------------------------------------------------- verdicts and the panel


def test_a_rejected_panel_member_stays_in_the_universe_with_its_status_recorded():
    cat = world()
    settings = panel_settings()
    state = PanelState(seed=SEED)
    u1 = select_universe(cat, settings, PANEL_NOW, panel=state)
    members = sorted(e.relationship.id for e in u1.entries if e.panel)
    others = sorted(e.relationship.id for e in u1.entries if not e.panel)
    assert members and others
    member, other = members[0], others[0]
    assert {r["rel_status"] for r in u1.record_rows()} == {"verified"}
    # a verifier rejects both after their first window
    cat.rels[member].status = RelationshipStatus.REJECTED
    cat.rels[other].status = RelationshipStatus.REJECTED
    u2 = select_universe(cat, settings, PANEL_NOW + 60_000, panel=state)
    entries = {e.relationship.id: e for e in u2.entries}
    assert member in entries and entries[member].panel  # followed whatever is said of it
    assert other not in entries  # a non-member keeps the status filter
    assert sorted(e.relationship.id for e in u2.entries if e.panel) == members
    rows = {r["relationship_id"]: r for r in u2.record_rows()}
    assert rows[member]["rel_status"] == "rejected"  # the obs_universe change log says so
    # its markets close: it leaves as any member does (closed event / market screens)
    for rm in cat.rels[member].markets:
        cat.markets[rm.condition_id].closed = True
        cat.markets[rm.condition_id].active = False
    u3 = select_universe(cat, settings, PANEL_NOW + 120_000, panel=state)
    assert member not in {e.relationship.id for e in u3.entries}


def test_a_relationship_never_decided_is_not_taken_in_whatever_its_status():
    cat = world(n_pairs=20, n_partitions=2)
    for r in cat.rels.values():
        r.status = RelationshipStatus.REJECTED
    state = PanelState(seed=SEED)
    state.apply_config(PanelRates(panel_settings().observe.panel_rates), SEED)
    state.decide("x", lambda: "pair|unknown|<1k", 0)  # a decision exists, but for nobody listed
    u = select_universe(cat, panel_settings(), PANEL_NOW, panel=state)
    assert u.entries == []


# ------------------------------------------------------------------------- panel rate history


def test_panel_rate_history_is_append_only_with_forced_and_seed_changes(tmp_path):
    store = ObservationStore(tmp_path / "observe.db")
    store.save_panel(seed="s1", rates={"a": 0.2, "b": 0.5}, decisions={}, session_id=1, now_ms=10)
    store.save_panel(seed="s1", rates={"a": 0.3}, decisions={}, session_id=1, now_ms=20)  # raised
    store.save_panel(seed="s1", rates={"a": 0.3}, decisions={}, session_id=2, now_ms=25)  # unchanged: no row
    store.flush()
    store.save_panel(seed="s2", rates={"a": 0.1}, decisions={}, session_id=None, now_ms=30)  # forced: seed, lowered
    store.flush()
    hist = [dict(r) for r in store.query("SELECT * FROM obs_panel_rate_history ORDER BY id")]
    assert [(h["set_ms"], h["stratum"], h["pi"], h["prev_pi"], h["change"]) for h in hist] == [
        (10, None, None, None, "seed"), (10, "a", 0.2, None, "new"), (10, "b", 0.5, None, "new"),
        (20, "a", 0.3, 0.2, "raised"), (30, None, None, None, "seed"), (30, "a", 0.1, 0.3, "lowered")]
    assert (hist[4]["seed"], hist[4]["prev_seed"], hist[5]["seed"]) == ("s2", "s1", "s2")
    # the current-rate lookup is as it was
    assert store.load_panel()["rates"] == {"a": 0.1, "b": 0.5} and store.load_panel()["seed"] == "s2"
    store.close()


# ------------------------------------------------------------------------- sleep is not coverage


def tracker(tmp_path, confirm_ms=5000):
    store = ObservationStore(tmp_path / "observe.db")
    books = NativeBooks()
    tr = CoverageTracker(store, 1, Usability(books, max_age_ms=confirm_ms), blip_s=5.0)
    for t in ("a", "b"):
        books.set(t, "ok")
    tr.set_tracked({"r": (["a", "b"], ["ca", "cb"])}, 1_000)
    return store, books, tr


def test_a_sleep_closes_coverage_at_its_start_and_books_must_show_life_again(tmp_path):
    store, books, tr = tracker(tmp_path)
    assert tr.covered("r") and tr.since("r") == 1_000
    # the machine sleeps from 2_000 to 600_000: the books still LOOK usable at the wake-up
    tr.tick(2_000)
    assert tr.sleep(2_000, 600_000) == 1
    assert not tr.covered("r") and tr.since("r") is None
    tr.tick(600_000)
    tr.tick(603_000)  # within confirm_ms of the wake-up: nothing usable yet, whatever the store says
    assert not tr.covered("r")
    tr.tick(605_000)
    assert tr.covered("r") and tr.since("r") == 605_000
    books.set("a", "feed_down")  # a book that never came back after the wake-up stays out
    tr.tick(606_000)
    tr.close(700_000)
    rows = coverage_rows(store)
    assert [(r["start_ms"], r["end_ms"], r["end_reason"]) for r in rows] == [
        (1_000, 2_000, "sleep"), (605_000, 606_000, "feed_down")]
    store.close()


def test_an_interval_interrupted_before_the_sleep_ends_where_the_interruption_began(tmp_path):
    store, books, tr = tracker(tmp_path)
    books.set("a", "lagging")
    tr.tick(1_500)  # down since 1_500 (a blip so far)
    tr.sleep(2_000, 50_000)
    books.set("a", "ok")
    tr.tick(60_000)
    rows = coverage_rows(store)
    assert (rows[0]["end_ms"], rows[0]["end_reason"]) == (1_500, "lag")
    assert rows[1]["start_ms"] == 60_000
    store.close()


def fake_runtime(tr, *, last, interval=1.0):
    calls = []
    fake = SimpleNamespace(_last_tick=last, tick_interval_s=interval, coverage=tr, _error=calls.append)
    fake._open_gap = lambda kind, start, detail: calls.append((kind, start, detail)) or 7
    fake._close_gap_id = lambda gid, end: calls.append(("close", gid, end))
    fake._observer_slept = lambda start, end: calls.append(("observer", start, end))
    fake._coverage_slept = lambda start, end: ObserveRuntime._coverage_slept(fake, start, end)
    return fake, calls


def test_runtime_sleep_check_with_a_fake_clock_either_clock_jumping(tmp_path):
    # the wall clock jumps, the monotonic clock does not (macOS / Linux sleep)
    store, _books, tr = tracker(tmp_path)
    fake, calls = fake_runtime(tr, last=(100.0, 2_000))
    ObserveRuntime._check_sleep(fake, 101.0, 602_000)
    assert ("observer", 2_000, 602_000) in calls and not tr.covered("r")
    assert coverage_rows(store)[0]["end_ms"] == 2_000
    store.close()
    # the reverse: the monotonic clock jumps, the wall clock does not (a clock stepped back during a stall)
    store, _books, tr = tracker(tmp_path / "b")
    fake, calls = fake_runtime(tr, last=(100.0, 2_000))
    ObserveRuntime._check_sleep(fake, 700.0, 3_000)
    assert ("observer", 2_000, 3_000) in calls and not tr.covered("r")
    assert coverage_rows(store)[0]["end_reason"] == "sleep"
    store.close()
    # neither: a normal tick changes nothing
    store, _books, tr = tracker(tmp_path / "c")
    fake, calls = fake_runtime(tr, last=(100.0, 2_000))
    ObserveRuntime._check_sleep(fake, 101.0, 3_000)
    assert calls == [] and tr.covered("r")
    store.close()


# ------------------------------------------------------------------------- left-censored windows


def test_left_censoring_and_tracking_since(tmp_path):
    env = make_env(tmp_path)
    observe(env)  # profitable at the very first evaluation: the start is unknown
    step(env, 1)
    set_c(env, 0.15)
    observe(env)  # gone: an evaluation without an opportunity
    step(env, 1)
    set_c(env, 0.30)
    observe(env)  # a new window whose start was seen
    w1, w2 = windows(env)
    assert (w1["left_censored"], w1["tracking_since_ms"]) == (1, NOW_MS)
    assert (w2["left_censored"], w2["tracking_since_ms"]) == (0, NOW_MS)
    # a sleep loses the continuity: the next window is censored again
    env.obs.on_sleep(env.now, env.now + 60_000)
    step(env, 60)
    observe(env)
    w3 = windows(env)[2]
    assert (w3["left_censored"], w3["tracking_since_ms"]) == (1, env.now)
    # with the coverage tracker's interval: a clear evaluation before the interval began does not count
    step(env, 1)
    set_c(env, 0.15)
    observe(env)
    clear_ms = env.now
    env.obs.coverage_since = lambda rid: clear_ms + 500  # coverage restarted after that evaluation
    step(env, 1)
    set_c(env, 0.30)
    observe(env)
    w4 = windows(env)[3]
    assert (w4["left_censored"], w4["tracking_since_ms"]) == (1, clear_ms + 500)


def test_an_outage_makes_the_next_window_left_censored(tmp_path):
    env = make_env(tmp_path, window_resume_s=0.0)
    step(env, 1)
    set_c(env, 0.15)
    observe(env)  # usable, no opportunity
    step(env, 1)
    set_c(env, 0.30)
    observe(env)  # seen to start
    env.clock.t += 5.0  # the feed goes quiet: books unusable
    env.now += 5000
    observe(env)
    step(env, 1)
    observe(env)  # back, already profitable
    w1, w2 = windows(env)
    assert (w1["left_censored"], w2["left_censored"]) == (0, 1)
    assert w2["tracking_since_ms"] == w2["opened_ms"]


def test_shed_and_restart_lose_the_continuity(tmp_path):
    env = make_env(tmp_path)
    step(env, 1)
    set_c(env, 0.15)
    observe(env)
    env.obs.shed(["rel"], env.now)
    step(env, 1)
    set_c(env, 0.30)
    observe(env)
    assert windows(env)[0]["left_censored"] == 1


# ------------------------------------------------------------------------- violated is final


def test_an_ambiguous_member_never_overwrites_a_violation(tmp_path):
    store, truth = make_truth(tmp_path)
    truth.on_universe({"part": ev(PART)}, 0)
    truth.on_market_resolved("a", (1.0, 0.0), 10)
    truth.on_market_resolved("b", (1.0, 0.0), 20)  # two YES in an exactly_one: violated
    assert row(store, "part")["state"] == VIOLATED
    truth.on_market_resolved("c", (0.5, 0.5), 30)  # a 50-50 resolution afterwards
    r = row(store, "part")
    assert (r["state"], r["first_violation_ms"], r["ambiguous"]) == (VIOLATED, 20, '["C"]')
    assert r["violation"] is not None and r["resolved_members"] == 3


def test_a_violation_after_an_ambiguous_resolution_is_still_found(tmp_path):
    store, truth = make_truth(tmp_path)
    truth.on_universe({"part": ev(PART)}, 0)
    truth.on_market_resolved("c", (0.5, 0.5), 10)
    assert (row(store, "part")["state"], row(store, "part")["ambiguous"]) == (AMBIGUOUS, '["C"]')
    assert truth.resolution_candidates(10 ** 15)  # the other members are still asked about
    truth.on_market_resolved("a", (1.0, 0.0), 20)
    assert row(store, "part")["state"] == AMBIGUOUS  # nothing decisive violated yet
    truth.on_market_resolved("b", (1.0, 0.0), 30)
    r = row(store, "part")
    assert (r["state"], r["first_violation_ms"], r["ambiguous"]) == (VIOLATED, 30, '["C"]')


# ------------------------------------------------------------------------- migration


def test_schema_7_migration_adds_tables_and_columns_if_missing(tmp_path):
    path = tmp_path / "observe.db"
    old = ObservationStore(path)  # a current file, then made to look like schema 6
    old.close()
    conn = sqlite3.connect(path)
    for t in STATS_TABLES:
        conn.execute(f"DROP TABLE {t}")
    conn.execute("UPDATE obs_meta SET value = '6' WHERE key = 'schema_version'")
    conn.commit()
    conn.close()
    # (columns cannot be dropped portably: a schema-1 base file stands in for the old columns)
    base = tmp_path / "base.db"
    conn = sqlite3.connect(base)
    conn.executescript(SCHEMA)
    conn.execute("INSERT INTO obs_windows (relationship_id, opened_ms, last_seen_ms) VALUES ('r', 1, 1)")
    conn.commit()
    conn.close()
    for p in (path, base):
        store = ObservationStore(p)
        assert set(STATS_TABLES) <= set(store.columns)
        for table, column, _decl in STATS_ADDED_COLUMNS:
            assert column in store.columns[table], (table, column)
        assert store.query("SELECT value FROM obs_meta WHERE key = 'schema_version'")[0][0] == str(SCHEMA_VERSION)
        store.close()
        ObservationStore(p).close()  # idempotent
    assert SCHEMA_VERSION == 15  # (8: obs_eval_timing; 9: recording gaps; 10: obs_eval_timing.skips;
    #                              11: worker processes; 12: obs_worker_stats; 13: obs_detail_days;
    #                              14: obs_coverage_days and obs_detail_days.hold; 15: the coverage indexes
    #                              and obs_detail_days.summary_ms)
    conn = sqlite3.connect(base)
    assert conn.execute("SELECT relationship_id, left_censored FROM obs_windows").fetchall() == [("r", None)]
    conn.close()
