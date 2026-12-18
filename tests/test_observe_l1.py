"""A relationship's solves stay affordable whatever the state of its books (apab.observe.recorder):
the probe back-off holds without a known gap, a suspended window and a young one follow a duty cycle
(cost / window_resolve_fraction), cheap relationships behave exactly as without the duty cycle. A
fake slow solver (the cost injected on the observer's clock) on the real Observer; books made
unusable as the feed does it (``unusable_reason`` "lagging")."""

from __future__ import annotations

import hashlib
import json
from types import SimpleNamespace

import pytest
from test_observe_core_recorder import NOW_MS, make, put_market, step, tick, windows
from test_observe_windows import ReasonStore

MAC = {"probe_backoff_fraction": 0.02, "probe_backoff_free_ms": 20.0, "probe_backoff_max_s": 30.0,
       "window_resolve_fraction": 0.02, "window_resume_s": 60.0}


def lag_env(tmp_path, **cfg):
    """``make`` with a book store whose tokens can be made unusable ("lagging", as a socket marked
    lagging makes its books)."""
    env = make(tmp_path, **cfg)
    store = ReasonStore(env.clock)
    for t in env.books.tokens():
        b = env.books.get(t)
        store.apply_snapshot(t, [(lv.price, lv.size) for lv in b.bids], [(lv.price, lv.size) for lv in b.asks],
                             min_order_size=5)
    store.mark_feed_alive(store.tokens())
    env.books = store
    return env


def slow(env, ms):
    """Every plan solve "takes" ``ms`` on the observer's clock; returns the list of wall ms of the
    PROBE solves (the observer's own count: process.cpu.plan probe_n)."""
    t = SimpleNamespace(s=0.0)
    env.obs.clock = lambda: t.s
    rel = env.obs._rels["rel"]
    real = rel.relaxed.best_plan
    probes = []

    def solve(view, budget, *a, **k):
        t.s += ms / 1000.0
        if budget == env.obs._probe:
            probes.append(env.now - NOW_MS)
        return real(view, budget, *a, **k)

    rel.relaxed.best_plan = solve
    return probes


def thin_a(env, size):
    """A's NO ask only ``size`` shares deep: below 5 the gap lets the probe through, the solver finds
    nothing."""
    put_market(env.books, env.mk["A"], yes_bids=[(0.40, size)], yes_asks=[(0.42, 100)])


def nudge(env, i):
    """A change the solver sees (no memo hit): D's YES ask size."""
    bids, ask = getattr(env, "d_book", ([(0.004, 500)], 0.01))
    put_market(env.books, env.mk["D"], yes_bids=bids, yes_asks=[(ask, 500 + i % 7)])


def d_tempting(env):
    """D's NO ask 0.79 but 3 shares deep: with C-N unusable, A+B+D (1.99 a set paying 2) passes the
    gap and the quick filter, the solver finds nothing (below the minimum size): a suspended
    window's evaluations then reach the solver (as on a lagging socket's many books)."""
    env.d_book = ([(0.21, 3)], 0.25)


def down(env, *tokens):
    for t in tokens:
        env.books.reasons[t] = "lagging"


def up(env, *tokens):
    for t in tokens:
        env.books.reasons.pop(t, None)


def drive(env, seconds, dt=0.5, script=None, start=0.0):
    """The runtime's evaluations: one every ``dt`` (book changes), the delay profile's re-evaluations
    when due, a tick a second; ``script`` maps a time (s) to an action before that evaluation."""
    n = int(round(seconds / dt))
    for i in range(1, n + 1):
        step(env, dt)
        now_s = round(start + i * dt, 6)
        nudge(env, i)
        if script and now_s in script:
            script[now_s]()
        env.obs.observe("rel", env.books, now_mono=env.clock(), now_ms=env.now)
        for rid in env.obs.due_rechecks(env.now):
            env.obs.observe(rid, env.books, now_mono=env.clock(), now_ms=env.now)
        if abs(now_s - round(now_s)) < 1e-9:
            tick(env)


def probe_s(env):
    return env.obs._plan["probe"][1] / 1000.0


def suspensions(env):
    env.store.flush()
    return [(r["start_ms"] - NOW_MS, r["detected_ms"] - NOW_MS, None if r["end_ms"] is None else r["end_ms"] - NOW_MS,
             r["reason"], r["outcome"])
            for r in env.store.query("SELECT * FROM obs_window_suspensions ORDER BY id")]


def closes(env):
    return [(w["opened_ms"] - NOW_MS, None if w["closed_ms"] is None else w["closed_ms"] - NOW_MS, w["close_reason"],
             w["interruptions"]) for w in windows(env)]


# ----------------------------------------------------------------------------- (a) the back-off holds


def test_a_three_slow_fruitless_probes_then_an_unusable_book_the_wait_holds_and_the_row_survives(tmp_path):
    env = lag_env(tmp_path, **MAC)
    thin_a(env, 3)
    probes = slow(env, 300.0)
    env.obs.observe("rel", env.books, now_mono=env.clock(), now_ms=env.now)
    drive(env, 2.0, dt=1.0)  # fruitless at 0, 1, 2 s: waits (300 - 20) / 0.02 = 14 s
    assert probes == [0, 1000, 2000]
    down(env, "D-N")  # a needed book unusable: no gap (the solver would still run on the others)
    drive(env, 11.0, dt=0.1, start=2.0)  # 110 evaluations without a gap until 13 s
    assert probes == [0, 1000, 2000]  # best_plan not called again
    st = env.obs._backoff["rel"]
    assert st[0] == pytest.approx([300.0] * 3) and st[2] == pytest.approx(14_000.0)  # the row survives
    c = env.obs.counters()
    assert c["probe_backed_off_nogap"] == c["probe_backed_off"] == 110
    drive(env, 4.0, dt=0.1, start=13.0)
    assert probes == [0, 1000, 2000, 16_000]  # the wait passed: one probe, a wait again
    p = env.obs.plan_costs()
    assert p["probe_backed_off_nogap"] == c["probe_backed_off_nogap"] + 39 and p["probe_recovery"] == 0


def test_a_recovery_probe_once_a_wait_when_the_books_come_back(tmp_path):
    env = lag_env(tmp_path, **MAC)
    thin_a(env, 3)
    probes = slow(env, 300.0)
    env.obs.observe("rel", env.books, now_mono=env.clock(), now_ms=env.now)
    drive(env, 2.0, dt=1.0)
    drive(env, 8.0, dt=1.0, start=2.0, script={4.0: lambda: down(env, "D-N"), 6.0: lambda: up(env, "D-N"),
                                               7.0: lambda: down(env, "D-N"), 8.0: lambda: up(env, "D-N")})
    assert probes == [0, 1000, 2000, 6000]  # back at 6 s: one probe at once; back again at 8 s: waits
    assert env.obs.counters()["probe_recovery"] == 1


# ----------------------------------------------------------------------------- (b) flapping books


def flapping_probe(env, minutes=10):
    """No window (A thin: every probe fruitless), a needed book (D-N) unusable 2 s, usable 2 s, ...;
    an evaluation every 0.5 s."""
    thin_a(env, 3)
    probes = slow(env, 300.0)
    script = {}
    for k in range(0, minutes * 60, 2):
        script[float(k)] = (lambda: down(env, "D-N")) if (k // 2) % 2 == 0 else (lambda: up(env, "D-N"))
    env.obs.observe("rel", env.books, now_mono=env.clock(), now_ms=env.now)
    drive(env, minutes * 60.0, dt=0.5, script=script)
    return probes


def test_b_books_flapping_for_ten_minutes_cost_at_most_two_probes_a_wait(tmp_path):
    env = lag_env(tmp_path, **MAC)
    probes = flapping_probe(env)
    # The bound: three probes start the row; then at most two a wait (one the wait lets through, one
    # at the books' return), the wait (300 - 20) / 0.02 = 14 s: n <= 3 + 2 x (600 / 14 + 1) = 90.7,
    # 0.3 s each: 27.2 s = 2.27 x 0.02 x 600 s (2 c / (c - free) x fraction x T + 5 c).
    # Without the back-off the same script costs 1,046 probes, 313.8 s (52% of a core); with it 78, 23.4 s.
    assert len(probes) <= 3 + 2 * (600 / 14 + 1)
    assert probe_s(env) <= 0.3 * (3 + 2 * (600 / 14 + 1))
    assert probe_s(env) < 2.3 * 0.02 * 600
    gaps = [b - a for a, b in zip(probes[3:], probes[4:], strict=False)]
    assert all(g >= 14_000 for g in gaps[1::2]) or all(g >= 14_000 for g in gaps[0::2])  # two a wait at most


# ----------------------------------------------------------------------------- (c) a suspended window


def suspended_script(env, cost_ms):
    """A window opens at 0 (C cheap enough for a plan); C-N (a basket token) lagging from 20 s to
    33 s (resumed, the same basket), from 50 s to 52 s while the plan goes away (a "gone"
    suspension), the window reopens; from 80 s to 150 s (beyond window_resume_s = 60: closed "lag" at its
    last sighting); an evaluation every 0.5 s."""
    probes = slow(env, cost_ms)
    d_tempting(env)
    env.obs.observe("rel", env.books, now_mono=env.clock(), now_ms=env.now)

    def gone():
        down(env, "C-N")
        thin_a(env, 3)

    def back_plan():
        thin_a(env, 50)

    drive(env, 170.0, dt=0.5, script={20.0: lambda: down(env, "C-N"), 33.0: lambda: up(env, "C-N"),
                                      50.0: gone, 52.0: lambda: up(env, "C-N"), 55.0: back_plan,
                                      80.0: lambda: down(env, "C-N"), 150.0: lambda: up(env, "C-N")})
    return probes


def test_c_a_suspended_heavy_window_is_bounded_and_resumes_and_closes_as_before(tmp_path):
    old = lag_env(tmp_path / "old", gap_skip_threshold=0.05, window_resume_s=60.0)  # (no duty cycle: the reference)
    suspended_script(old, 300.0)
    env = lag_env(tmp_path / "new", gap_skip_threshold=0.05, **MAC)  # (the gap lets the solver run on C-N's loss)
    suspended_script(env, 300.0)
    assert suspensions(env) == suspensions(old)  # the same rows: start, detected, end, reason, outcome
    assert [s[4] for s in suspensions(env)] == ["resumed", "gone", "lost"]
    # The same closes (time, reason, interruptions); the window that reopens after the "gone" one
    # waits for the probe back-off (A thin again 50-55 s: three fruitless probes 52-53 s, a wait of
    # 14 s; the plan's return at 55 s does not end the wait by the slow-solve guard): a solve at
    # every evaluation with the same settings opens it at 67.0 s, the duty cycle at 67.5 s (the fake
    # clock's 300 ms rounds to a wait of 14,000.00000003 ms); without the back-off at 55 s. Within one wait.
    new, before = closes(env), closes(old)
    assert [(c[1], c[2], c[3]) for c in new] == [(c[1], c[2], c[3]) for c in before]
    assert new[0][0] == before[0][0] and new[2][0] == before[2][0]
    assert before[1][0] == 55_000 and 55_000 <= new[1][0] <= 53_000 + 14_000 + 500
    # probe solves (budget = the probe's): a solve at every evaluation without the fractions 341
    # (102.3 s), with them 297 (89.1 s), the duty cycle 23 (6.9 s); without the duty cycle every
    # evaluation of the suspended window solves
    c = env.obs.counters()
    assert c["suspended_deferred"] > 0 and c["suspended_unsolved"] >= 1
    assert probe_s(env) < 0.25 * probe_s(old), (probe_s(env), probe_s(old))


def test_c_a_flapping_basket_costs_at_most_two_solves_a_wait(tmp_path):
    env = lag_env(tmp_path, gap_skip_threshold=0.05, **MAC)
    probes = slow(env, 300.0)
    d_tempting(env)
    env.obs.observe("rel", env.books, now_mono=env.clock(), now_ms=env.now)
    script = {}
    for k in range(20, 620, 2):
        script[float(k)] = (lambda: down(env, "C-N")) if (k // 2) % 2 == 0 else (lambda: up(env, "C-N"))
    drive(env, 620.0, dt=0.5, script=script)
    after = [p for p in probes if p > 20_000]
    # wait 300 / 0.02 = 15 s; two solves a wait: <= 2 x (600 / 15 + 1) = 82 (24.6 s); without the duty cycle: 1,200
    assert len(after) <= 2 * (600 / 15 + 1), len(after)
    (w,) = windows(env)
    assert w["closed_ms"] is None and w["interruptions"] >= 1  # still the same window


# ----------------------------------------------------------------------------- (d) a young window


def test_d_a_window_reopened_young_after_a_lag_close_keeps_its_delay_profile(tmp_path):
    env = lag_env(tmp_path, gap_skip_threshold=0.05, window_resolve_min_age_s=30.0, **MAC)
    probes = slow(env, 300.0)
    env.obs.observe("rel", env.books, now_mono=env.clock(), now_ms=env.now)
    drive(env, 100.0, dt=0.5, script={10.0: lambda: down(env, "C-N"), 75.0: lambda: up(env, "C-N")})
    first, second = windows(env)
    assert first["close_reason"] == "lag" and second["opened_ms"] == NOW_MS + 75_000
    assert None not in (second["p_100ms"], second["p_1s"], second["p_10s"])  # the delay profile is there
    young = [p - 75_000 for p in probes if 75_000 <= p < 105_000]
    assert {500, 1000, 10_000} <= set(young)  # the delay points (opened + 100 ms at the next evaluation)
    # others of the young window (30 s, an evaluation every 0.5 s: 60 without the duty cycle): the duty cycle, a
    # solve every 15 s at most beside the delay points
    assert len(young) <= 1 + 3 + 2, young
    assert env.obs.counters()["duty_deferred"] > 0


# ----------------------------------------------------------------------------- (e) cheap: unchanged


def cheap_script(env):
    probes = slow(env, 1.0)
    env.obs.observe("rel", env.books, now_mono=env.clock(), now_ms=env.now)
    script = {5.0: lambda: thin_a(env, 3), 12.0: lambda: down(env, "D-N"), 14.0: lambda: up(env, "D-N"),
              16.0: lambda: down(env, "D-N"), 18.0: lambda: up(env, "D-N"), 20.0: lambda: thin_a(env, 50),
              30.0: lambda: down(env, "C-N"), 32.0: lambda: up(env, "C-N"), 33.0: lambda: down(env, "C-N"),
              34.0: lambda: up(env, "C-N"), 40.0: lambda: down(env, "C-N"), 50.0: lambda: thin_a(env, 3),
              51.0: lambda: up(env, "C-N"), 60.0: lambda: thin_a(env, 50)}
    drive(env, 90.0, dt=0.5, script=script)
    return probes


# What cheap_script records - every probe solve's time, the windows (opened, closed, reason,
# interruptions, observations) and the suspensions - by an observer without the duty cycle with the
# same settings (fractions on), pinned from its run: 148 probe solves, windows closed "gone" at 5 s and
# "lag" at 39.5 s (two resumed suspensions, one "gone"), one open from 60 s.
CHEAP_BEFORE = "65e780796d01df27"


def test_e_cheap_relationships_solve_for_solve_as_before(tmp_path):
    env = lag_env(tmp_path, gap_skip_threshold=0.05, **MAC)
    probes = cheap_script(env)
    rec = [probes, closes(env), suspensions(env), sorted(w["observations"] for w in windows(env))]
    assert len(probes) == 148
    assert hashlib.sha256(json.dumps(rec).encode()).hexdigest()[:16] == CHEAP_BEFORE, rec
    c = env.obs.counters()
    assert (c["probe_backed_off"], c["duty_deferred"], c["suspended_unsolved"], c["suspended_deferred"],
            c["resume_solves"], c["probe_recovery"]) == (0, 0, 0, 0, 0, 0)


# ----------------------------------------------------------------------------- (f) found within one wait


def test_f_a_plan_that_appears_while_backed_off_on_unusable_books_is_found_within_one_wait(tmp_path):
    env = lag_env(tmp_path, **MAC)
    thin_a(env, 3)
    probes = slow(env, 300.0)
    down(env, "D-N")  # unusable from the start: no gap, no guard; only the wait
    env.obs.observe("rel", env.books, now_mono=env.clock(), now_ms=env.now)
    drive(env, 40.0, dt=0.5, script={5.0: lambda: thin_a(env, 50)})  # a plan from 5 s
    (w,) = windows(env)
    assert probes[:3] == [0, 500, 1000]
    assert NOW_MS + 5000 <= w["opened_ms"] <= NOW_MS + 1000 + 14_000  # at the end of the wait at most
    assert w["opened_ms"] == NOW_MS + 15_000


def test_off_nothing_changes_and_no_new_counters(tmp_path):
    env = lag_env(tmp_path)
    thin_a(env, 3)
    probes = slow(env, 300.0)
    env.obs.observe("rel", env.books, now_mono=env.clock(), now_ms=env.now)
    drive(env, 10.0, dt=0.5, script={2.0: lambda: down(env, "D-N")})
    assert len(probes) == 21  # every evaluation
    assert "probe_backed_off_nogap" not in env.obs.counters()  # (the session's counters as before)
    assert env.obs.plan_costs()["suspended_deferred"] == 0
