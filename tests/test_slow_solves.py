"""Slow plan solves: the accounting kept across a shed, fruitless probes, the probe back-off
(observe.probe_backoff_*) and an old window's ladder cadence (observe.window_ladder_fraction).
The probe's cost comes from an injected clock (``Observer.clock``)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from test_observe_core_recorder import NOW_MS, make, put_market, set_c, step, tick, windows

from apab.observe import status as status_mod


def observe(env, rid="rel"):
    env.obs.observe(rid, env.books, now_mono=env.clock(), now_ms=env.now)


def thin_a(env, size):
    """A's NO ask only ``size`` shares deep: below the minimum order size (5) the gap still lets a
    probe through, the solver finds nothing (a fruitless probe)."""
    put_market(env.books, env.mk["A"], yes_bids=[(0.40, size)], yes_asks=[(0.42, 100)])


def nudge(env, i):
    put_market(env.books, env.mk["D"], yes_bids=[(0.004, 500)], yes_asks=[(0.01, 500 + i)])


def costly(env, costs):
    """Each probe solve "takes" the next of ``costs`` (ms; the last one repeats) on the observer's
    clock; returns the list of solve times (wall ms)."""
    t = SimpleNamespace(s=0.0)
    env.obs.clock = lambda: t.s
    rel = env.obs._rels["rel"]
    real = rel.relaxed.best_plan
    seen = []

    def solve(*a, **k):
        cost = costs[min(len(seen), len(costs) - 1)]
        seen.append(env.now)
        t.s += cost / 1000.0
        return real(*a, **k)

    rel.relaxed.best_plan = solve
    return seen


def backoff(tmp_path, **kw):
    cfg = {"probe_backoff_fraction": 0.02, "probe_backoff_free_ms": 20.0, "probe_backoff_max_s": 30.0}
    cfg.update(kw)
    return make(tmp_path, **cfg)


def every_second(env, n, start=1, script=None):
    for i in range(start, start + n):
        step(env, 1.0)
        nudge(env, i)  # (no memo hit)
        if script and i in script:
            script[i]()
        observe(env)


# ----------------------------------------------------------------------------- the accounting


def test_fruitless_and_slow_solves_are_counted_and_kept_when_the_relationship_leaves(tmp_path):
    env = make(tmp_path)
    thin_a(env, 3)
    costly(env, [150.0, 50.0])
    observe(env)
    every_second(env, 3)
    p = env.obs.plan_costs()
    assert p["fruitless_n"] == 4 and p["fruitless_ms"] == pytest.approx(150 + 3 * 50)
    assert p["slow_solves"] == 1  # over 100 ms
    (t,) = p["top"]
    assert (t["fruitless"], t["fruitless_ms"], t["slow"], t["tracked"]) == (4, pytest.approx(300.0), 1, True)
    env.obs.set_universe({}, {}, env.now)  # shed / unloaded: the costs stay
    (t,) = env.obs.plan_costs()["top"]
    assert t["id"] == "rel" and t["tracked"] is False and t["fruitless"] == 4
    line = status_mod.plan_line(env.obs.plan_costs())
    assert "fruitless 4 (0 s), slow 1" in line


def test_a_probe_that_finds_a_plan_is_not_fruitless(tmp_path):
    env = make(tmp_path)
    costly(env, [300.0])
    observe(env)
    every_second(env, 3)
    assert env.obs.plan_costs()["fruitless_n"] == 0 and env.obs.counters()["windows_opened"] == 1


# ----------------------------------------------------------------------------- the back-off


def test_off_every_probe_solves(tmp_path):
    env = make(tmp_path)
    thin_a(env, 3)
    seen = costly(env, [300.0])
    observe(env)
    every_second(env, 20)
    assert len(seen) == 21 and env.obs.counters()["probe_backed_off"] == 0 and not env.obs._backoff


def test_three_slow_fruitless_probes_in_a_row_wait_d_minus_free_over_fraction(tmp_path):
    env = backoff(tmp_path)
    thin_a(env, 3)
    seen = costly(env, [300.0])
    observe(env)  # 0 s: fruitless 1
    every_second(env, 20)  # 1 s, 2 s: fruitless 2, 3 -> waits (300 - 20) / 0.02 = 14 s
    assert [s - NOW_MS for s in seen] == [0, 1000, 2000, 16_000]
    assert env.obs.counters()["probe_backed_off"] == 20 - 3
    calls = [c for c in env.landscape.calls if c[0] == "on_evaluation"]
    assert len(calls) == 21 and calls[3][5:] == (False, None)  # counted, no opportunity claimed either way


def test_the_cheapest_of_the_three_decides_and_the_free_allowance(tmp_path):
    env = backoff(tmp_path)
    thin_a(env, 3)
    seen = costly(env, [300.0, 5.0, 300.0, 300.0, 300.0, 300.0])
    observe(env)
    every_second(env, 6)  # 300, 5, 300 and 5, 300, 300: the cheapest (5 ms) is free; then 300 x 3: waits
    assert [s - NOW_MS for s in seen] == [0, 1000, 2000, 3000, 4000]
    assert env.obs.counters()["probe_backed_off"] == 2
    env2 = backoff(tmp_path / "b")
    thin_a(env2, 3)
    seen2 = costly(env2, [19.0])
    observe(env2)
    every_second(env2, 10)
    assert len(seen2) == 11  # always under the free allowance: never waits


def test_the_wait_is_at_most_the_maximum(tmp_path):
    env = backoff(tmp_path)
    thin_a(env, 3)
    seen = costly(env, [1000.0])  # (1000 - 20) / 0.02 = 49 s > 30 s
    observe(env)
    every_second(env, 40)
    assert [s - NOW_MS for s in seen] == [0, 1000, 2000, 32_000]


def test_a_found_plan_resets_it_and_a_window_opened_after_a_wait_carries_the_last_real_clear(tmp_path):
    env = backoff(tmp_path, probe_backoff_guard="value")  # (A's depth comes back: the size, not the value)
    thin_a(env, 3)
    seen = costly(env, [300.0])
    observe(env)
    every_second(env, 20, script={8: lambda: thin_a(env, 50)})  # a plan from 8 s; seen at 16 s
    (w,) = windows(env)
    assert w["opened_ms"] == NOW_MS + 16_000  # the wait made it late: at most the wait
    assert w["last_clear_ms"] == NOW_MS + 2000  # the last real (solved) clear evaluation: the bound
    assert "rel" not in env.obs._backoff  # a found plan resets it
    off = make(tmp_path / "off")
    thin_a(off, 3)
    costly(off, [300.0])
    observe(off)
    every_second(off, 20, script={8: lambda: thin_a(off, 50)})
    (w0,) = windows(off)
    assert (w0["opened_ms"], w0["last_clear_ms"]) == (NOW_MS + 8000, NOW_MS + 7000)
    assert [s - NOW_MS for s in seen[:4]] == [0, 1000, 2000, 16_000]  # (then the opening's ladder solves)


def test_an_open_or_suspended_window_is_never_backed_off(tmp_path):
    env = backoff(tmp_path)
    costly(env, [300.0])
    observe(env)  # a window opens
    env.obs._backoff["rel"] = [[300.0, 300.0, 300.0], env.now, 14_000.0]
    before = env.obs.plan_costs()["token_inputs_n"]
    every_second(env, 3)
    assert env.obs.plan_costs()["token_inputs_n"] == before + 3 and env.obs.counters()["probe_backed_off"] == 0


def test_the_gap_s_no_plan_is_a_clear_evaluation_and_does_not_reset_the_wait(tmp_path):
    env = backoff(tmp_path)
    thin_a(env, 3)
    seen = costly(env, [300.0])
    observe(env)
    every_second(env, 6, script={5: lambda: set_c(env, 0.10)})  # 5 s: the gap says no plan can exist
    assert env.obs._last_clear["rel"] == NOW_MS + 6000  # clear evaluations: 5 s and 6 s (as today)
    backed = env.obs.counters()["probe_backed_off"]
    assert backed == 2  # 3 s and 4 s waited; 5 s and 6 s were the gap's clear evaluations
    every_second(env, 3, start=7, script={7: lambda: set_c(env, 0.30)})  # the gap lets it through again
    assert env.obs.counters()["probe_backed_off"] == backed + 3  # still waiting: not reset
    assert env.obs._last_clear["rel"] == NOW_MS + 6000  # the waits are not clear evaluations
    assert len(seen) == 3


# ----------------------------------------------------------------------------- the ladder cadence


def test_the_ladder_cadence_age_fraction_and_maximum(tmp_path):
    env = make(tmp_path, window_ladder_fraction=0.02)
    observe(env)
    w = env.obs._windows["rel"]
    due = env.obs._ladder_due
    for age_s, since_s, expected in [(100, 29.9, False), (100, 30, True), (3000, 59, False), (3000, 60, True),
                                     (20_000, 299, False), (20_000, 300, True)]:
        now = NOW_MS + age_s * 1000
        w.ladder_ms = now - int(since_s * 1000)
        assert due(w, now) is expected, (age_s, since_s)
    assert env.obs.counters()["ladders_stretched"] == 1  # counted once while it waits
    w.ladder_ms = NOW_MS
    w.ladder_stretched = False
    off = make(tmp_path / "off")
    observe(off)
    wo = off.obs._windows["rel"]
    wo.ladder_ms = NOW_MS + 3_000_000 - 30_000
    assert off.obs._ladder_due(wo, NOW_MS + 3_000_000)  # off: every 30 s whatever the age


def test_the_probe_schedule_follows_the_ladder_cadence(tmp_path):
    env = make(tmp_path, window_ladder_fraction=0.02, window_resolve_fraction=0.02)
    observe(env)
    w = env.obs._windows["rel"]
    w.delays = {100: 100, 1000: 1000, 10_000: 10_000}
    now = NOW_MS + 3_000_000  # 50 min old: ladder every 60 s, probe every 60 s
    w.ladder_ms, w.plan_ms = now - 40_000, now - 40_000
    w.opened_ms = NOW_MS
    assert not env.obs._plan_due(w, now)  # (the 30 s ladder would have made it due)
    w.ladder_ms = now - 60_000
    assert env.obs._plan_due(w, now)


def test_the_opening_and_delay_ladders_are_untouched(tmp_path):
    env = make(tmp_path, window_ladder_fraction=0.5)
    observe(env)
    assert env.obs.counters()["ladders"] == 1  # the ladder at the opening
    for _ in range(12):
        step(env, 1.0)
        observe(env)
        tick(env)
    w = env.obs._windows["rel"]
    assert set(w.delay_ladders) >= {"1000", "10000"}  # the delay ladders as always
    assert env.obs.counters()["ladders"] == 1  # no periodic one before max(30 s, 0.5 x age)


def test_the_settings_default_to_off_and_are_in_the_session_row():
    from apab.config import ObserveSettings

    o = ObserveSettings()
    assert (o.probe_backoff_fraction, o.probe_backoff_free_ms, o.probe_backoff_max_s, o.window_ladder_fraction) == (
        0.0, 20.0, 30.0, 0.0)
    assert {"probe_backoff_fraction", "probe_backoff_free_ms", "probe_backoff_max_s",
            "window_ladder_fraction"} <= o.model_dump().keys()  # (runtime._session_settings dumps the section)
    for bad in ({"probe_backoff_fraction": 1.0}, {"window_ladder_fraction": -0.1}, {"probe_backoff_max_s": -1}):
        with pytest.raises(ValueError):
            ObserveSettings(**bad)


def test_one_ladder_per_tick_spreads_the_periodic_ladders(tmp_path):
    from test_observe_core_recorder import ladder_runs

    from apab.config import ObserveSettings
    from apab.observe.recorder import MAX_PERIODIC_LADDERS_PER_TICK

    assert ObserveSettings().ladders_per_tick == MAX_PERIODIC_LADDERS_PER_TICK == 4  # the default is today's
    n = 3
    env = make(tmp_path, n_rels=n, ladder_usd=[50.0, 100.0], ladder_interval_s=30.0, ladders_per_tick=1)
    for rid in env.evs:
        observe(env, rid)
    assert ladder_runs(env) == n  # at the opening: not capped
    step(env, 31)
    tick(env)
    assert ladder_runs(env) == n + 1 and env.obs.counters()["ladders_deferred"] == 2
    for k in (2, 3):
        step(env, 1)
        tick(env)
        assert ladder_runs(env) == n + k  # one a tick: the rows a second apart
    with pytest.raises(ValueError):
        ObserveSettings(ladders_per_tick=0)


# ----------------------------------------------------------------------------- the guard


def test_a_larger_gap_size_ends_the_wait_and_the_opening_is_not_late(tmp_path):
    env = backoff(tmp_path)  # guard "value_size" (the default)
    thin_a(env, 3)
    costly(env, [300.0])
    observe(env)
    every_second(env, 20, script={8: lambda: thin_a(env, 50)})
    (w,) = windows(env)
    assert w["opened_ms"] == NOW_MS + 8000  # as without the back-off
    assert env.obs.counters()["probe_backoff_broken"] == 1


def test_a_better_gap_value_ends_the_wait_and_its_fruitless_probe_moves_the_bar(tmp_path):
    env = backoff(tmp_path, probe_backoff_guard="value")
    thin_a(env, 3)
    seen = costly(env, [300.0])
    observe(env)
    every_second(env, 2)  # three fruitless at 0, 1, 2 s: waits 14 s
    every_second(env, 2, start=3)  # 3 s, 4 s: the same gap: waits
    assert len(seen) == 3 and env.obs.counters()["probe_backed_off"] == 2
    every_second(env, 1, start=5, script={5: lambda: set_c(env, 0.36)})  # C cheaper: a better value
    assert len(seen) == 4 and env.obs.counters()["probe_backoff_broken"] == 1  # probed at once, fruitless
    every_second(env, 3, start=6)  # the bar moved to this gap: equal now, waits again
    assert len(seen) == 4 and env.obs.counters()["probe_backoff_broken"] == 1
    every_second(env, 1, start=9, script={9: lambda: set_c(env, 0.34)})  # worse than the bar: waits
    assert len(seen) == 4
    (t,) = env.obs.plan_costs()["top"]
    assert t["backed_off"] == env.obs.counters()["probe_backed_off"] == 6
    assert "waits broken 1" in status_mod.plan_line(env.obs.plan_costs())


def test_an_equal_or_worse_gap_does_not_end_the_wait(tmp_path):
    env = backoff(tmp_path)
    thin_a(env, 3)
    seen = costly(env, [300.0])
    observe(env)
    every_second(env, 10, script={5: lambda: set_c(env, 0.25)})  # C dearer: worse
    assert len(seen) == 3 and env.obs.counters()["probe_backoff_broken"] == 0


def test_a_probe_without_a_known_gap_enters_the_three_without_a_gap(tmp_path, caplog):
    """Such a probe must not wipe the row of three, or unusable books would switch the back-off
    off (tests/test_observe_l1.py)."""
    caplog.set_level("INFO", logger="apab.observe.recorder")
    env = backoff(tmp_path)
    thin_a(env, 3)
    costly(env, [300.0])
    observe(env)
    every_second(env, 1)
    assert len(env.obs._backoff["rel"][0]) == 2
    env.obs._fruitless("rel", 300.0, env.now, None)  # (gres None: the gap was not known)
    st = env.obs._backoff["rel"]
    assert st[0] == [300.0] * 3 and st[3][2] is None and st[2] == pytest.approx(14_000.0)
    env.obs._fruitless("rel", 300.0, env.now, SimpleNamespace(inconsistent=True, gap=None))
    assert env.obs._backoff["rel"][0] == [300.0] * 3 and env.obs._backoff["rel"][3][1:] == [None, None]
    every_second(env, 6, start=2)
    every_second(env, 30, start=8)
    assert sum("backs off" in r.getMessage() for r in caplog.records) == 1  # once per relationship
