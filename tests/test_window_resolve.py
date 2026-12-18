"""The plan solver's accounting (process.cpu.plan) and re-solving a standing window less often
(observe.window_resolve_fraction / _max_s / _min_age_s; apab.observe.recorder)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from test_observe_core_recorder import NOW_MS, make, put_market, set_c, step, tick, windows

from apab.arb import solver
from apab.config import ObserveSettings
from apab.observe import status as status_mod
from apab.observe.landscape import HOUR_MS
from apab.observe.recorder import PLAN_STEPS, FreshBooks


def observe(env, rid="rel"):
    env.obs.observe(rid, env.books, now_mono=env.clock(), now_ms=env.now)


def nudge(env, i):
    """A change below the basket's prices that changes the solver's inputs (no memo hit) but not
    the plan: D's YES ask size."""
    put_market(env.books, env.mk["D"], yes_bids=[(0.004, 500)], yes_asks=[(0.01, 500 + i)])


def on(tmp_path, **kw):
    """The schedule on: fraction 0.5 (an interval of half the window's age), max 4 s, min age 2 s;
    size ladders once a day (an overdue ladder makes the plan due: tested on its own)."""
    cfg = {"window_resolve_fraction": 0.5, "window_resolve_max_s": 4.0, "window_resolve_min_age_s": 2.0,
           "ladder_interval_s": 86_400.0}
    cfg.update(kw)
    return make(tmp_path, **cfg)


def run(env, seconds, every=1.0, nudge_books=True):
    """Evaluate once a second (as the window recheck does), the books changing a little each time."""
    out = []
    for i in range(int(seconds / every)):
        step(env, every)
        if nudge_books:
            nudge(env, i + 1)
        before = env.obs.counters()["plan_deferred"]
        observe(env)
        out.append(env.obs.counters()["plan_deferred"] > before)
    return out


def w_of(env, rid="rel"):
    return env.obs._windows[rid]


# ----------------------------------------------------------------------------- settings


def test_the_settings_default_to_off_and_are_recorded_with_the_observe_section():
    o = ObserveSettings()
    assert (o.window_resolve_fraction, o.window_resolve_max_s, o.window_resolve_min_age_s) == (0.0, 300.0, 5.0)
    dumped = o.model_dump()  # what the session row's settings hold (runtime._session_settings)
    assert {"window_resolve_fraction", "window_resolve_max_s", "window_resolve_min_age_s"} <= dumped.keys()
    with pytest.raises(ValueError):
        ObserveSettings(window_resolve_fraction=1.0)
    with pytest.raises(ValueError):
        ObserveSettings(window_resolve_max_s=-1.0)


def test_off_every_evaluation_of_an_open_window_solves(tmp_path):
    env = make(tmp_path)
    observe(env)
    assert run(env, 20) == [False] * 20
    c = env.obs.counters()
    assert c["plan_deferred"] == 0
    assert c["solves"] + c["solver_memo_hits"] == 21
    assert env.obs.plan_costs()["token_inputs_n"] == 21


# ----------------------------------------------------------------------------- the schedule


def test_the_schedule_age_minimum_and_maximum(tmp_path):
    env = on(tmp_path)
    observe(env)  # opens at 0
    w = w_of(env)
    due = env.obs._plan_due
    assert w.plan_ms == NOW_MS
    w.delays = {100: 100, 1000: 1000, 10_000: 10_000}
    w.plan_ms = NOW_MS + 1900
    assert due(w, NOW_MS + 1999)  # younger than the minimum age (2 s): always due
    assert not due(w, NOW_MS + 2000)  # 2 s old: interval 1 s, 0.1 s since the solve
    # age 100 s: the maximum (4 s) applies, not 50 s
    w.plan_ms = NOW_MS + 96_001
    assert not due(w, NOW_MS + 100_000)
    w.plan_ms = NOW_MS + 96_000
    assert due(w, NOW_MS + 100_000)


def test_the_schedule_exactly(tmp_path):
    env = on(tmp_path, window_resolve_max_s=100.0)
    observe(env)
    w = w_of(env)
    due = env.obs._plan_due
    w.delays = {100: 100, 1000: 1000, 10_000: 10_000}  # every delay seen (they are due otherwise)
    for age_s, since_s, expected in [(3.0, 1.0, False), (3.0, 1.5, True), (4.0, 1.9, False), (4.0, 2.0, True),
                                     (50.0, 24.9, False), (50.0, 25.0, True), (400.0, 99.0, False),
                                     (400.0, 100.0, True)]:
        now = NOW_MS + int(age_s * 1000)
        w.plan_ms = now - int(since_s * 1000)
        assert due(w, now) is expected, (age_s, since_s)


def test_never_due_off_and_always_due_suspended_unsolved_or_in_a_new_hour(tmp_path):
    env = make(tmp_path)
    observe(env)
    w = w_of(env)
    assert env.obs._plan_due(w, NOW_MS + 60_000)  # off: always due
    env = on(tmp_path / "b")
    observe(env)
    w = w_of(env)
    w.delays = {100: 100, 1000: 1000, 10_000: 10_000}
    now = NOW_MS + 30_000
    w.plan_ms = now - 1000
    assert not env.obs._plan_due(w, now)
    w.suspended_since = now - 500
    assert env.obs._plan_due(w, now)
    w.suspended_since = None
    w.plan_ms = None  # a reload rebound the relationship
    assert env.obs._plan_due(w, now)
    # a new UTC hour since the last solve: due (each landscape hour gets its best profit from a solve)
    boundary = (now // HOUR_MS + 1) * HOUR_MS
    w.opened_ms = boundary - 100_000
    w.plan_ms = boundary - 500
    assert env.obs._plan_due(w, boundary + 100)
    assert not env.obs._plan_due(w, boundary - 100)


def test_a_delay_of_the_profile_not_yet_seen_is_never_deferred(tmp_path):
    env = on(tmp_path, window_resolve_min_age_s=0.0, window_resolve_max_s=100.0)
    observe(env)
    w = w_of(env)
    w.delays = {100: 100, 1000: 1000}  # the 10 s delay not seen yet
    w.plan_ms = NOW_MS + 9_900
    assert env.obs._plan_due(w, NOW_MS + 10_000)  # 10 s reached: solve (p_10s needs the plan)
    assert not env.obs._plan_due(w, NOW_MS + 9_950)  # before it: the schedule decides


# ----------------------------------------------------------------------------- deferred evaluations


def test_a_standing_window_is_re_solved_on_the_schedule(tmp_path):
    env = on(tmp_path)
    observe(env)
    deferred = run(env, 12)
    # ages 1..12 s; the minimum age is 2 s; interval min(0.5 x age, 4 s)
    assert deferred[:2] == [False, False]
    assert any(deferred)
    solved_at = [i + 1 for i, d in enumerate(deferred) if not d]
    for a, b in zip(solved_at, solved_at[1:], strict=False):
        # between two solves at a and b (ages), b is the first second at which b - a >= min(0.5 b, 4)
        # (except at the profile's 10 s delay, which always solves)
        assert b - a >= min(0.5 * b, 4.0) or b <= 2 or b == 10
        assert all(not (t - a >= min(0.5 * t, 4.0)) for t in range(a + 1, b)), (a, b)
    assert 10 in solved_at
    c = env.obs.counters()
    assert c["plan_deferred"] == sum(deferred)
    assert env.obs.plan_costs()["token_inputs_n"] == 1 + 12 - sum(deferred)  # no token inputs when deferred


def test_a_deferred_evaluation_counts_the_window_as_seen_with_its_last_plan(tmp_path):
    env = on(tmp_path)
    observe(env)  # opens, profit 5
    run(env, 5)
    w = w_of(env)
    plan_ms = w.plan_ms
    landscape_before = len(env.landscape.named("on_window_time"))
    vp_before = len([c for c in env.vp.calls if c[0] == "on_evaluated"])
    step(env, 1)
    observe(env)  # age 6 s, interval 3 s: deferred if the last solve is < 3 s old
    if w.plan_ms != plan_ms:  # (it was due: try once more)
        plan_ms = w.plan_ms
        landscape_before = len(env.landscape.named("on_window_time"))
        vp_before = len([c for c in env.vp.calls if c[0] == "on_evaluated"])
        step(env, 1)
        observe(env)
    assert w.plan_ms == plan_ms  # deferred
    assert w.last_seen_ms == env.now
    slices = env.landscape.named("on_window_time")
    assert len(slices) == landscape_before + 1 and slices[-1][2] == env.now
    evals = env.landscape.named("on_evaluation")
    assert evals[-1][4:] == (True, None)  # had an opportunity (the standing plan), no new profit
    assert len([c for c in env.vp.calls if c[0] == "on_evaluated"]) == vp_before + 1
    (row,) = windows(env)
    assert row["last_seen_ms"] == env.now and row["closed_ms"] is None
    assert row["observations"] == w.observations


def test_the_gap_closes_a_deferred_window_at_once(tmp_path):
    env = on(tmp_path)
    observe(env)
    run(env, 6)
    w_of(env).plan_ms = env.now  # not due by the schedule
    step(env, 0.5)
    set_c(env, 0.10)  # the gap: no plan can exist
    observe(env)
    (row,) = windows(env)
    assert (row["close_reason"], row["closed_ms"]) == ("gone", env.now)


def test_unusable_books_suspend_a_deferred_window_at_once(tmp_path):
    env = on(tmp_path)
    observe(env)
    run(env, 6)
    env.clock.t += 5.0  # no feed sign of life: the books become unusable
    env.now += 5000
    observe(env)
    (row,) = windows(env)
    assert row["closed_ms"] is None and w_of(env).suspended_since == env.now
    step(env, 1)
    before = env.obs.counters()["plan_deferred"]
    observe(env)  # back: a suspended window is never deferred (it resumes by a solve)
    assert env.obs.counters()["plan_deferred"] == before
    assert w_of(env).suspended_since is None and w_of(env).interruptions == 1


def test_an_excluded_basket_market_closes_a_deferred_window_at_once(tmp_path):
    env = on(tmp_path)
    observe(env)
    run(env, 6)
    w = w_of(env)
    w.plan_ms = env.now  # not due by the schedule
    step(env, 0.5)
    env.mk["A"].closed = True
    observe(env)
    (row,) = windows(env)
    assert (row["close_reason"], row["closed_ms"]) == ("excluded", env.now)


def test_inconsistent_books_and_a_missing_gap_are_never_deferred(tmp_path):
    env = on(tmp_path)
    observe(env)
    run(env, 6)
    w = w_of(env)
    w.plan_ms = env.now
    rel = env.obs._rels["rel"]
    view = FreshBooks(env.books, env.obs._max_age_ms)
    good = SimpleNamespace(gap=object(), inconsistent=False)
    now = env.now + 100
    assert env.obs._may_defer(rel, w, good, view, now)
    assert not env.obs._may_defer(rel, w, SimpleNamespace(gap=object(), inconsistent=True), view, now)
    assert not env.obs._may_defer(rel, w, SimpleNamespace(gap=None, inconsistent=False), view, now)
    assert not env.obs._may_defer(rel, w, None, view, now)
    class OneStale(FreshBooks):
        __slots__ = ()

        def usable(self, token_id):
            return token_id != w.basket_tokens[0]

    assert not env.obs._may_defer(rel, w, good, OneStale(env.books, env.obs._max_age_ms), now)


def thin_a(env, size):
    """A's NO ask (1 - its YES bid 0.40) only ``size`` shares deep: the gap (prices) still allows a
    plan; below the minimum order size (5) the solver finds none."""
    put_market(env.books, env.mk["A"], yes_bids=[(0.40, size)], yes_asks=[(0.42, 100)])


def scripted(env):
    """The same book changes for the off and the on run: a standing window, a deeper level that
    changes every second, A thinned (a plan with fewer shares, then none: a close only the
    solver sees), back (a new window), and the gap closing that one."""
    observe(env)
    script = {13: lambda: set_c(env, 0.33), 17: lambda: set_c(env, 0.36), 22: lambda: set_c(env, 0.31),
              30: lambda: thin_a(env, 20), 34: lambda: thin_a(env, 50), 40: lambda: thin_a(env, 3),
              41: lambda: thin_a(env, 50), 47: lambda: set_c(env, 0.38), 52: lambda: set_c(env, 0.30),
              60: lambda: set_c(env, 0.10)}
    for i in range(1, 70):
        step(env, 1.0)
        nudge(env, i)
        if i in script:
            script[i]()
        observe(env)
        if i % 5 == 0:
            tick(env)


def test_the_same_windows_open_and_close_at_the_same_times_with_the_setting_on(tmp_path):
    off, on_ = make(tmp_path / "off"), on(tmp_path / "on", window_resolve_fraction=0.2,
                                          window_resolve_max_s=10.0, ladder_interval_s=30.0)
    scripted(off)
    scripted(on_)
    assert on_.obs.counters()["plan_deferred"] > 20 and off.obs.counters()["plan_deferred"] == 0
    cols = ("opened_ms", "closed_ms", "close_reason", "last_seen_ms", "observations", "basket_sig", "observed_ms")
    a = [tuple(w[c] for c in cols) for w in windows(off)]
    b = [tuple(w[c] for c in cols) for w in windows(on_)]
    assert len(a) == 2 and a == b
    assert [w["close_reason"] for w in windows(off)] == ["gone", "gone"]
    assert windows(off)[0]["closed_ms"] == NOW_MS + 40_000  # the solver's close: the same evaluation
    assert on_.obs.counters()["solves"] < off.obs.counters()["solves"]

    def ladder_rows(env):
        env.store.flush()
        return [(r["ts_ms"], r["ladder"]) for r in env.store.query("SELECT ts_ms, ladder FROM obs_ladders ORDER BY rowid")]

    assert len(ladder_rows(off)) >= 3 and ladder_rows(on_) == ladder_rows(off)  # an overdue ladder solves
    # a deferred evaluation re-prices the last plan: the peak follows price improvements, never
    # above the solver's by more than its 0.1% optimality gap
    for wa, wb in zip(windows(off), windows(on_), strict=True):
        assert wb["peak_profit"] <= wa["peak_profit"] * (1 + 1e-3) + 1e-9
        assert wb["peak_profit"] == pytest.approx(wa["peak_profit"], rel=1e-9)
        # each instant's value is a feasible plan's profit, a lower bound of the solver's (a larger plan
        # only a solve sees - A thick again at 34 s - is not), so the time-weighted profit is too
        assert wb["tw_profit"] <= wa["tw_profit"] * (1 + 1e-3) + 1e-9


def test_a_deferred_evaluation_holds_the_last_plan_re_priced_on_the_current_books(tmp_path):
    env = on(tmp_path)
    observe(env)  # opens: profit 5 (0.30 - 0.20 a set, 50 sets)
    run(env, 6)
    w = w_of(env)
    w.plan_ms = env.now  # the next evaluation is deferred
    samples_before = env.obs.counters()["samples"]
    step(env, 0.5)
    set_c(env, 0.35)  # C's NO ask 0.65: the same plan now earns 0.15 a set
    before = env.obs.counters()["plan_deferred"]
    observe(env)
    assert env.obs.counters()["plan_deferred"] == before + 1
    assert w.held == pytest.approx(7.5) and w.last[2] == pytest.approx(5.0)  # samples keep the solver's values
    assert (w.peak_profit, w.peak_ms) == (pytest.approx(7.5), env.now)
    assert w.peak_roi == pytest.approx(7.5 / (0.6 + 0.6 + 0.65) / 50)
    assert env.obs.counters()["samples"] == samples_before
    (row,) = windows(env)
    assert (row["peak_profit"], row["peak_ms"]) == (pytest.approx(7.5), env.now)
    profit_ms, seen = w.profit_ms, w.last_seen_ms
    step(env, 0.5)
    observe(env)  # deferred again: the stretch since the last sighting held 7.5
    assert w.profit_ms - profit_ms == pytest.approx(7.5 * (w.last_seen_ms - seen))
    w.plan_ms = env.now - 100_000  # due: the solve takes over, w.held is the solver's again
    step(env, 0.5)
    profit_ms, seen = w.profit_ms, w.last_seen_ms
    observe(env)
    assert w.held is None and w.profit_ms - profit_ms == pytest.approx(7.5 * (w.last_seen_ms - seen))
    assert w.last[2] == pytest.approx(7.5)


def test_off_a_window_never_holds_a_re_priced_value(tmp_path):
    env = make(tmp_path)
    observe(env)
    for i in range(10):
        step(env, 1)
        set_c(env, 0.30 + 0.01 * (i % 3))
        observe(env)
        assert w_of(env).held is None


def test_the_last_plan_holds_until_the_books_no_longer_carry_it(tmp_path):
    env = on(tmp_path)
    observe(env)
    w, rel = w_of(env), env.obs._rels["rel"]

    def holds():
        return env.obs._plan_holds(rel, w, FreshBooks(env.books, env.obs._max_age_ms))

    assert holds()
    nudge(env, 7)  # a book outside the basket: still
    assert holds()
    thin_a(env, 60)  # deeper than the plan's 50 shares: still
    assert holds()
    # one share short at the plan's level: walking one share into 0.65 still pays (1.95 a set < 2)
    put_market(env.books, env.mk["A"], yes_bids=[(0.40, 49), (0.35, 100)], yes_asks=[(0.42, 100)])
    assert holds()
    # ... into 0.75 it does not at limit prices (the whole order limited at 0.75: 2.05 a set)
    put_market(env.books, env.mk["A"], yes_bids=[(0.40, 49), (0.25, 100)], yes_asks=[(0.42, 100)])
    assert not holds()
    thin_a(env, 50)
    assert holds()
    put_market(env.books, env.mk["A"], yes_bids=[(0.30, 50)], yes_asks=[(0.42, 100)])  # A's NO ask 0.70: a loss
    assert not holds()
    thin_a(env, 50)
    env.books.apply_snapshot(env.mk["A"].no_token_id, [(0.58, 100)], [(0.60, 50)], min_order_size=60)
    assert not holds()  # the order minimum changed
    w.found = None
    assert not holds()


def test_an_overdue_ladder_is_never_deferred_and_the_tick_runs_it(tmp_path):
    env = on(tmp_path, ladder_interval_s=2.0)
    observe(env)
    run(env, 6)
    w = w_of(env)
    w.delays = {100: 100, 1000: 1000, 10_000: 10_000}
    w.plan_ms = env.now  # just solved
    w.ladder_ms = env.now
    assert not env.obs._plan_due(w, env.now + 500)
    w.ladder_ms = env.now - 2000  # the ladder is due: so is the plan
    assert env.obs._plan_due(w, env.now + 500)
    calls = []
    real = env.obs.observe
    env.obs.observe = lambda rid, *a, **k: (calls.append(rid), real(rid, *a, **k))
    step(env, 0.5)
    before = env.obs.counters()["ladders"] + env.obs.counters()["ladders_unchanged"]
    tick(env)
    assert calls == ["rel"]  # as without the schedule: the tick re-evaluates, the ladder is written
    assert env.obs.counters()["ladders"] + env.obs.counters()["ladders_unchanged"] == before + 1
    assert w.plan_ms == env.now and w.ladder_ms == env.now


def test_a_reload_that_rebinds_the_relationship_solves_at_once(tmp_path):
    from apab.arb.detector import RelationshipEvaluator  # noqa: PLC0415

    env = on(tmp_path)
    observe(env)
    run(env, 6)
    w = w_of(env)
    w.plan_ms = env.now
    ev = env.evs["rel"]
    env.obs.set_universe({"rel": ev}, {"rel": "top"}, env.now)  # the same evaluator: kept
    assert w.plan_ms == env.now
    new = RelationshipEvaluator(ev.rel, env.mk, env.settings)
    env.obs.set_universe({"rel": new}, {"rel": "top"}, env.now)  # rebound: solve at once
    assert w.plan_ms is None
    step(env, 0.2)
    before = env.obs.counters()["plan_deferred"]
    observe(env)
    assert env.obs.counters()["plan_deferred"] == before and w.plan_ms == env.now


def test_opening_and_a_young_window_are_never_deferred(tmp_path):
    env = on(tmp_path, window_resolve_min_age_s=3.0)
    observe(env)  # opening: a solve
    assert env.obs.counters()["windows_opened"] == 1
    assert run(env, 2.5, every=0.5) == [False] * 5  # younger than 3 s: every evaluation solves


# ----------------------------------------------------------------------------- the accounting


def test_the_plan_accounting_counts_each_step(tmp_path):
    lp0, bb0 = solver.SOLVE_STATS[0], solver.SOLVE_STATS[2]
    env = make(tmp_path)
    observe(env)  # opens: probe solve, ladder solves, verdict
    run(env, 3)
    p = env.obs.plan_costs()
    for k in PLAN_STEPS:
        assert f"{k}_ms" in p and f"{k}_n" in p
    assert p["token_inputs_n"] == 4 and p["probe_n"] == p["solves"] >= 1
    assert p["open_n"] == 1 and p["update_n"] == 3 and p["verdict_n"] == 1 and p["ladder_n"] >= 1
    assert p["probe_ms"] > 0 and p["ladder_ms"] > 0
    assert p["solves"] + p["memo_hits"] == 4 and p["plan_deferred"] == 0 and p["windows_open"] == 1
    assert solver.SOLVE_STATS[0] > lp0 and solver.SOLVE_STATS[1] > 0 and solver.SOLVE_STATS[2] >= bb0
    assert p["lp_relax_n"] == solver.SOLVE_STATS[0]


def test_the_top_list_names_the_costliest_relationships(tmp_path):
    env = make(tmp_path, n_rels=2)
    observe(env)
    observe(env, "rel1")
    for i in range(3):
        step(env, 1)
        nudge(env, i + 1)
        observe(env)
    top = env.obs.plan_costs()["top"]
    assert [t["id"] for t in top] == sorted(["rel", "rel1"], key=lambda r: -next(t["ms"] for t in top if t["id"] == r))
    first = next(t for t in top if t["id"] == "rel")
    assert first["solves"] >= 2 and first["ms"] > 0 and first["window_open"] is True
    assert first["window_since_ms"] == NOW_MS and first["tokens"] > 0 and first["levels"] > 0
    assert first["memo_hits"] + first["solves"] >= 1
    assert len(env.obs.plan_costs(n=1)["top"]) == 1
    env.obs.set_universe({"rel": env.evs["rel"]}, {"rel": "top"}, env.now)  # rel1 leaves: its costs stay
    top = {t["id"]: t for t in env.obs.plan_costs()["top"]}
    assert set(top) == {"rel", "rel1"} and top["rel"]["tracked"] and not top["rel1"]["tracked"]


def test_the_status_has_the_plan_section_and_line(tmp_path):
    env = make(tmp_path)
    observe(env)
    rt = SimpleNamespace(observer=env.obs)
    plan = status_mod._plan_costs(rt)
    assert plan is not None and plan["top"][0]["id"] == "rel"
    line = status_mod.plan_line(plan)
    assert line.startswith("plan: 1 solves") and "costliest rel" in line and "(window open)" in line
    assert status_mod._plan_costs(SimpleNamespace(observer=None)) is None
    assert status_mod.plan_line(None) is None
    lines = status_mod.cpu_lines({"cpu": {"process_s": 10.0, "threads": {"loop": 9.0, "other": 1.0},
                                          "loop": {}, "plan": plan}},
                                 [{"index": 1, "cpu": {"process_s": 5.0, "threads": {"loop": 5.0, "other": 0.0},
                                                       "plan": plan}}])
    assert [x.split(":")[0] for x in lines] == ["cpu", "plan", "cpu w1", "plan w1"]
