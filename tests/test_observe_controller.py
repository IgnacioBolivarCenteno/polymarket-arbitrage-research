"""The load controller's decision core (apab.observe.controller), tested by simulation: a fake
world where the tracked set produces CPU demand and demand produces lag, and hand-made signals
for the state machine. No network, no clock."""

from __future__ import annotations

import math
import random
import sqlite3
from collections import Counter
from dataclasses import dataclass, field, replace

import pytest
from pydantic import ValidationError

from apab.config import ControllerSettings, Settings
from apab.observe.controller import (
    PRE_S2_RULES,
    Controller,
    ControllerPolicy,
    GapMovement,
    RelInput,
    Signals,
    decision_rows,
)
from apab.observe.panel import Candidate, TrackerState
from apab.observe.store import SCHEMA_VERSION, ObservationStore

P = 5_000  # period, ms


def sig(ts: int, wait: float) -> Signals:
    """A period whose only load signal is the frames' wait in this process (``wait_ms``: the
    ``*_lag_ms`` marks apply to it; the feed lag alone sheds nothing)."""
    return Signals(ts_ms=ts, wait_ms=wait)


HIGH, BAND, LOW, EMERG = 1200.0, 700.0, 100.0, 2000.0  # default marks: wait 500 low, 1000 high


def rel(rid: str, tokens: str, **kw) -> RelInput:
    return RelInput(rid=rid, tokens=frozenset(tokens.split()), **kw)


def run(c: Controller, rels, rates, lags, t0: int = 0):
    """Feed one signal per period; return the decisions."""
    out = []
    for i, lag in enumerate(lags):
        out.append(c.step(sig(t0 + i * P, lag), rels, rates))
    return out


def sheds(decisions, reason: str | None = None):
    return [a for d in decisions for a in d.actions if a.kind == "shed" and (reason is None or a.reason == reason)]


def readds(decisions, reason: str | None = None):
    return [a for d in decisions for a in d.actions if a.kind == "readd" and (reason is None or a.reason == reason)]


# five non-panel relationships with their own token each (load = rate x coefficient) and a panel
# member; the value is closeness x log1p(size): gap 0 -> log1p(size)
SMALL_RATES = {"pa": 100.0, "a": 100.0, "b": 100.0, "c": 100.0, "d": 100.0, "e": 100.0}


def small_world(**over) -> list[RelInput]:
    sizes = {"A": 10.0, "B": 1000.0, "C": 100.0, "D": 5.0, "E": 50.0}
    rels = [rel("P", "pa", panel=True, gap=0.5, size_usd=1.0)]
    rels += [rel(r, r.lower(), gap=0.0, size_usd=s, stratum="x") for r, s in sizes.items()]
    return [replace(r, **over.get(r.rid, {})) for r in rels]


def controller(**cfg) -> Controller:
    """Under the dry run's eager rules (PRE_S2_RULES: the mechanics these tests are about); the
    stricter rule set S2_DEFAULTS: tests/test_observe_controller_rules.py."""
    return Controller(ControllerSettings(**{**PRE_S2_RULES, **cfg}), cpu_per_msg=1e-3)


# ------------------------------------------------------------------------------- levels and shedding


def test_overload_sheds_lowest_score_first_and_never_the_panel():
    c = controller(shed_step=0.15)
    rels = small_world()
    ds = run(c, rels, SMALL_RATES, [HIGH, HIGH])
    assert ds[0].level == "ok" and not ds[0].actions  # one period above: not yet
    assert ds[1].level == "overloaded"
    # load 0.6 (6 tokens x 0.1); 15% = 0.09: one relationship (0.1) is enough - the lowest value (D)
    assert [a.rid for a in ds[1].actions] == ["D"]
    a = ds[1].actions[0]
    assert a.reason == "overload" and a.load == pytest.approx(0.1) and a.value == pytest.approx(math.log1p(5.0))
    assert a.score == pytest.approx(a.value / a.load)
    # sustained overload: one step every confirm_periods periods, in score order, never P
    ds = run(c, rels, SMALL_RATES, [HIGH] * 20, t0=2 * P)
    order = [a.rid for a in sheds(ds)]
    assert order == ["A", "E", "C", "B"]
    assert "P" not in order and c.is_tracked("P")
    steps = [i for i, d in enumerate(ds) if d.actions]
    assert steps == [1, 3, 5, 7]


def test_a_shed_step_removes_at_least_the_step_counting_shared_tokens_exactly():
    # B and C share token "s" with the panel: shedding them removes only their own token
    rates = {"p": 100.0, "s": 400.0, "b": 10.0, "c": 10.0, "d": 300.0}
    rels = [rel("P", "p s", panel=True), rel("B", "s b", gap=0.0, size_usd=1.0),
            rel("C", "s c", gap=0.0, size_usd=1.0), rel("D", "d", gap=0.0, size_usd=1e6)]
    c = controller(shed_step=0.3)
    run(c, rels, rates, [HIGH])
    before = c.status()["load"]
    d = run(c, rels, rates, [HIGH], t0=P)[0]
    after = c.status()["load"]
    # B and C rank lowest (split share of "s"), but remove only 0.01 each: D must go too
    assert [a.rid for a in d.actions] == ["B", "C", "D"]
    assert before - after >= 0.3 * before - 1e-12
    assert after == pytest.approx(0.5)  # p + s stay (the panel needs them)


def test_single_spikes_and_the_band_never_shed_hysteresis():
    c = controller()
    rels = small_world()
    lags = [HIGH if i % 2 == 0 else BAND for i in range(200)]  # never two in a row
    ds = run(c, rels, SMALL_RATES, lags)
    assert not sheds(ds) and {d.level for d in ds} == {"ok"}
    ds = run(c, rels, SMALL_RATES, [BAND] * 200, t0=200 * P)
    assert not [a for d in ds for a in d.actions]


def test_recovery_waits_readd_after_and_respects_min_shed():
    c = controller(readd_after_s=300, min_shed_s=300, readd_step=0.05)
    rels = small_world()
    run(c, rels, SMALL_RATES, [HIGH, HIGH])  # D shed at 5 s
    assert not c.is_tracked("D")
    ds = run(c, rels, SMALL_RATES, [LOW] * 70, t0=2 * P)  # recovering from 10 s
    added = [(i, a.rid) for i, d in enumerate(ds) for a in d.actions]
    # due 300 s after the stretch began (10 s + 300 s = period 62 of this run)
    assert added == [(60, "D")]
    assert ds[60].actions[0].reason == "recover"


def test_min_shed_blocks_an_early_readd():
    c = controller(readd_after_s=10, min_shed_s=300, probation_s=0)
    rels = small_world()
    run(c, rels, SMALL_RATES, [HIGH, HIGH])  # D out at 5 s
    ds = run(c, rels, SMALL_RATES, [LOW] * 70, t0=2 * P)
    first = next(i for i, d in enumerate(ds) if d.actions)
    assert (2 + first) * P - 5_000 >= 300_000


def test_min_tracked_protects_a_readded_relationship():
    c = controller(readd_after_s=10, min_shed_s=0, min_tracked_s=600, probation_s=0, shed_step=0.15)
    rels = small_world()
    run(c, rels, SMALL_RATES, [HIGH, HIGH])  # D out
    ds = run(c, rels, SMALL_RATES, [LOW] * 3, t0=2 * P)
    assert [a.rid for a in readds(ds)] == ["D"]
    readd_ts = next(d.ts_ms for d in ds if d.actions)
    ds = run(c, rels, SMALL_RATES, [HIGH] * 6, t0=5 * P)
    order = [(d.ts_ms, a.rid) for d in ds for a in d.actions]
    assert "D" not in [r for ts, r in order if ts - readd_ts < 600_000]
    assert [r for _ts, r in order][:1] == ["A"]


def run_paused(c: Controller, rels, rates, script, t0: int = 0):
    """Like :func:`run` with ``(lag, pause)`` pairs: ``pause`` is what the wiring reports."""
    return [c.step(sig(t0 + i * P, lag), rels, rates, pause=pause) for i, (lag, pause) in enumerate(script)]


def test_a_pause_and_its_catch_up_lag_shed_nothing_and_are_recorded_as_a_hold():
    c = controller()  # grace_after_gap_s = 60
    rels = small_world()
    ds = run(c, rels, SMALL_RATES, [LOW] * 10)
    # a 40 s SIGSTOP / sleep: one period late (pause "sleep"), then every socket lags for 14 s
    # with the catch-up (4.7 s, above the emergency mark), then the lag drains through the band
    script = [(4700.0, "sleep")] + [(4700.0, "lag")] * 3 + [(2000.0, None), (1200.0, None), (1200.0, None),
                                                            (700.0, None)] + [(LOW, None)] * 30
    ds = run_paused(c, rels, SMALL_RATES, script, t0=10 * P)
    assert not sheds(ds) and all(c.is_tracked(r) for r in "ABCDE")
    holds = [d.hold for d in ds]
    assert holds[:4] == ["sleep", "lag", "lag", "lag"]
    # grace: less than 60 s after the last period that saw the pause (index 3): periods 4..14
    assert holds[4:15] == ["grace:lag"] * 11 and holds[15] is None
    assert {d.level for d in ds[:15]} == {"hold"} and ds[15].level == "ok"
    rows = [r for d in ds for r in decision_rows(d, sig(d.ts_ms, 0.0)) if r["action"] == "level"]
    assert [(r["level"], r["components"]["hold"]) for r in rows if r["level"] == "hold"] == [
        ("hold", "sleep"), ("hold", "lag"), ("hold", "grace:lag")]
    assert c.status()["hold"] is None


def test_an_overload_that_starts_in_the_grace_time_sheds_once_it_is_over():
    c = controller()
    rels = small_world()
    run(c, rels, SMALL_RATES, [LOW] * 4)
    script = [(LOW, "feed_down")] + [(HIGH, None)] * 30  # the overload starts with the grace time
    ds = run_paused(c, rels, SMALL_RATES, script, t0=4 * P)
    first = next(i for i, d in enumerate(ds) if d.actions)
    # grace: periods 1-11 (less than 60 s after the pause); then confirm_periods (2) of its own
    assert all(d.level == "hold" for d in ds[:12]) and first == 13 and sheds(ds)[0].reason == "overload"
    # an emergency likewise needs emergency_s of its own after the grace time
    c = controller()
    run(c, rels, SMALL_RATES, [LOW] * 4)
    ds = run_paused(c, rels, SMALL_RATES, [(EMERG, "startup")] * 3 + [(EMERG, None)] * 30, t0=4 * P)
    em = next(i for i, d in enumerate(ds) if sheds([d], "emergency"))
    assert (em - 2) * P - 60_000 >= 20_000  # grace from index 2; 20 s of emergency after it
    assert all(c.is_tracked(r) == (r == "P") for r in "PABCDE")


def test_readd_tolerates_blips_into_the_band_but_not_a_touch_of_the_high_mark():
    rels = small_world()
    # the live lag swinging around a low mark: 9 periods of 10 below it, one in the band
    c = controller(readd_after_s=300, min_shed_s=0)
    run(c, rels, SMALL_RATES, [HIGH, HIGH])  # D out
    swing = ([LOW] * 9 + [BAND]) * 10
    ds = run(c, rels, SMALL_RATES, swing, t0=2 * P)
    got = [(i, a.rid) for i, d in enumerate(ds) for a in d.actions]
    assert got and got[0] == (60, "D")  # 300 s after the stretch began, as without blips
    # one period above the high mark every 250 s: never quiet for 300 s
    c = controller(readd_after_s=300, min_shed_s=0)
    run(c, rels, SMALL_RATES, [HIGH, HIGH])
    touch = ([LOW] * 49 + [HIGH]) * 6
    assert not readds(run(c, rels, SMALL_RATES, touch, t0=2 * P))
    # below the share: 3 of 10 in the band
    c = controller(readd_after_s=300, min_shed_s=0)
    run(c, rels, SMALL_RATES, [HIGH, HIGH])
    assert not readds(run(c, rels, SMALL_RATES, ([LOW] * 7 + [BAND] * 3) * 20, t0=2 * P))


def test_probation_undoes_a_readd_and_backs_off_doubling_to_the_cap():
    c = controller(readd_after_s=300, readd_after_max_s=1000, min_shed_s=0, probation_s=120)
    rels = small_world()
    t = 0
    for expected in (600, 1000, 1000):
        run(c, rels, SMALL_RATES, [HIGH, HIGH], t0=t)
        t += 2 * P
        n = 0
        while not readds(ds := run(c, rels, SMALL_RATES, [LOW], t0=t)):
            t += P
            n += 1
        t += P
        rid = readds(ds)[0].rid
        und = run(c, rels, SMALL_RATES, [HIGH, HIGH], t0=t)  # overloaded within 120 s
        t += 2 * P
        assert [a.rid for a in sheds(und, "probation")] == [rid]
        assert not sheds(und, "overload")  # the undo is this period's step
        assert c.readd_after_s == expected
    # a re-add that passes probation halves the wait back towards the configured value
    run(c, rels, SMALL_RATES, [HIGH, HIGH], t0=t)
    t += 2 * P
    while not readds(run(c, rels, SMALL_RATES, [LOW], t0=t)):
        t += P
    run(c, rels, SMALL_RATES, [LOW] * 30, t0=t + P)
    assert c.readd_after_s == 500


def test_emergency_needs_20_s_then_sheds_everything_but_the_panel_open_windows_too():
    c = controller(emergency_s=20)
    rels = small_world(A={"open_window": True})
    ds = run(c, rels, SMALL_RATES, [EMERG, EMERG, EMERG, EMERG, LOW])  # 15 s: not an emergency
    assert "emergency" not in {d.level for d in ds}
    assert "A" not in [a.rid for a in sheds(ds)]  # open window: never on an overload
    c = controller(emergency_s=20)
    ds = run(c, rels, SMALL_RATES, [EMERG] * 6)
    assert [d.level for d in ds] == ["ok", "overloaded", "overloaded", "overloaded", "emergency", "emergency"]
    em = sheds(ds, "emergency")
    assert {a.rid for a in em} | {a.rid for a in sheds(ds, "overload")} == set("ABCDE")
    assert "A" in {a.rid for a in em} and c.is_tracked("P")
    assert not ds[5].actions  # nothing left to shed
    # backlog alone too
    c = controller(emergency_s=20)
    ds = [c.step(Signals(ts_ms=i * P, backlog_age_ms=6000), rels, SMALL_RATES) for i in range(5)]
    assert ds[-1].level == "emergency"


def test_open_windows_are_shed_last_only_in_an_emergency():
    c = controller(shed_step=1.0)
    rels = small_world(B={"open_window": True}, D={"open_window": True})
    ds = run(c, rels, SMALL_RATES, [HIGH] * 10)
    assert {a.rid for a in sheds(ds)} == {"A", "C", "E"}
    assert c.is_tracked("B") and c.is_tracked("D")


def test_unknown_gap_takes_its_stratum_median_and_bonuses_add():
    rels = [rel("P", "p", panel=True),
            rel("A", "a", gap=0.0, size_usd=math.e - 1, stratum="s1"),
            rel("B", "b", gap=0.0, size_usd=math.e ** 3 - 1, stratum="s1"),
            rel("C", "c", gap=None, stratum="s1"),
            rel("D", "d", gap=None, stratum="other", bonuses=frozenset({"verify_pending", "nonsense"})),
            rel("E", "e", gap=math.inf, size_usd=100.0, stratum="s1")]
    rates = dict.fromkeys("pabcde", 100.0)
    c = controller(shed_step=1.0)
    ds = run(c, rels, rates, [HIGH, HIGH])
    by = {a.rid: a for a in sheds(ds)}
    assert by["E"].value == 0.0 and by["E"].components["closeness"] == 0.0
    assert by["C"].value == pytest.approx(1.0)  # median of 1, 3, 0 over s1
    assert by["C"].components["value_source"] == "stratum_median"
    assert by["D"].value == pytest.approx(1.0 + 2.0)  # overall median + verify_pending
    assert by["D"].components["bonus"] == {"verify_pending": 2.0}
    assert by["A"].components["s"] == 0.005 and by["A"].components["tokens"] == 1


def test_gap_closeness_uses_the_relationships_own_movement():
    c = controller(shed_step=1.0)
    rels = [rel("P", "p", panel=True), rel("A", "a", gap=0.02, gap_std=0.02, size_usd=10.0),
            rel("B", "b", gap=0.02, size_usd=10.0)]
    c.gaps = GapMovement(half_life=2)
    for i in range(20):
        c.gaps.add("B", 0.02 + 0.03 * (-1) ** i)
    ds = run(c, rels, dict.fromkeys("pab", 100.0), [HIGH, HIGH])
    by = {a.rid: a for a in sheds(ds)}
    assert by["A"].components["closeness"] == pytest.approx(math.exp(-1.0))
    assert c.gaps.std("B") > 0.005 and by["B"].components["s"] == pytest.approx(c.gaps.std("B"))


def test_gap_movement():
    g = GapMovement(half_life=10)
    assert g.std("x") is None
    g.add("x", None)
    g.add("x", math.inf)
    g.add("x", 0.1)
    assert g.std("x") is None
    for i in range(200):
        g.add("x", 0.1 + (0.02 if i % 2 else -0.02))
    assert 0.015 < g.std("x") < 0.025
    g.forget(["x"])
    assert g.std("x") is None


def test_cpu_coefficient_is_fitted_and_an_untracked_token_takes_its_tier_median():
    c = Controller(ControllerSettings(**PRE_S2_RULES), cpu_per_msg=1e-3)
    rels = [rel("A", "a", tier="10k+", eval_cost=0.1), rel("B", "b", tier="10k+")]
    for i in range(60):  # 50% CPU, evaluations 0.1 core, 200 msgs/s -> 0.002 s per message
        c.step(Signals(ts_ms=i * P, cpu_pct=50.0, lag_ms=LOW), rels, {"a": 100.0, "b": 100.0})
    assert c.cpu_per_msg == pytest.approx(0.002, rel=1e-3)
    # a third relationship, never tracked, its token never measured: the median of its tier
    rels.append(rel("C", "c", tier="10k+"))
    view = c._view(Signals(ts_ms=0), rels, {"a": 100.0, "b": 300.0})
    assert view.token_load["c"] == pytest.approx(200.0 * c.cpu_per_msg)


def test_decisions_are_deterministic_whatever_the_input_order():
    w1, w2 = World.build(seed=3), World.build(seed=3)
    w2.rels = list(reversed(w2.rels))
    a = [(d.ts_ms, [(x.kind, x.rid, x.reason) for x in d.actions]) for d in w1.run(Controller(w1.cfg), 300)]
    b = [(d.ts_ms, [(x.kind, x.rid, x.reason) for x in d.actions]) for d in w2.run(Controller(w2.cfg), 300)]
    assert a == b and any(acts for _ts, acts in a)


# ------------------------------------------------------------------------------- promotion and the cap


def test_promotion_with_headroom_bypasses_min_shed():
    c = controller(min_shed_s=300, readd_after_s=3600)
    rels = small_world()
    run(c, rels, SMALL_RATES, [HIGH, HIGH])  # D out
    c.promote([("D", 0.01, 500.0), ("A", 0.0, 1.0)])  # A is tracked: ignored
    d = c.step(sig(2 * P, LOW), rels, SMALL_RATES)
    assert [(a.kind, a.rid, a.reason) for a in d.actions] == [("readd", "D", "promote")]
    assert d.actions[0].components["value_source"] == "sweep"
    assert c.added["D"] == 2 * P


def test_promotion_without_headroom_swaps_out_a_lower_score_or_waits():
    c = controller(min_tracked_s=0)
    rels = small_world()
    run(c, rels, SMALL_RATES, [HIGH, HIGH])  # D out
    c.promote([("D", -0.01, 1e6)])  # level ok (band): no headroom, swap
    d = c.step(sig(2 * P, BAND), rels, SMALL_RATES)
    assert [(a.kind, a.rid, a.reason) for a in d.actions] == [("shed", "A", "swap"), ("readd", "D", "promote")]
    # a promotion worse than everything tracked does not get in
    run(c, rels, SMALL_RATES, [HIGH, HIGH], t0=3 * P)
    out = c.shed_ids()
    c.promote([(out[0], 0.029, 0.0)])  # value 0
    d = c.step(sig(10 * P, BAND), rels, SMALL_RATES)
    assert not d.actions
    # never while overloaded
    c.promote([(out[0], -0.5, 1e9)])
    ds = run(c, rels, SMALL_RATES, [HIGH, HIGH], t0=11 * P)
    assert not readds(ds)


def test_max_tracked_tokens_is_a_permanent_limit():
    c = controller(max_tracked_tokens=4, readd_after_s=10, min_shed_s=0, probation_s=0)
    rels = small_world()
    d = c.step(sig(0, LOW), rels, SMALL_RATES)  # 6 tokens: shed to 4 at once, lowest first
    assert [(a.rid, a.reason) for a in d.actions] == [("D", "cap"), ("A", "cap")]
    ds = run(c, rels, SMALL_RATES, [LOW] * 20, t0=P)
    assert not readds(ds)  # nothing fits under the cap
    assert c.status()["tokens"] == 4
    c.promote([("D", -0.1, 1e6)])
    d = c.step(sig(30 * P, LOW), rels, SMALL_RATES)
    assert [(a.kind, a.rid) for a in d.actions] == [("shed", "E"), ("readd", "D")]
    assert c.status()["tokens"] == 4
    # the cap raised: re-adds fill up to it
    c.cfg = c.cfg.model_copy(update={"max_tracked_tokens": 5})
    ds = run(c, rels, SMALL_RATES, [LOW] * 5, t0=31 * P)
    assert len(readds(ds)) == 1 and c.status()["tokens"] == 5


# ------------------------------------------------------------------------------- the tracker policy


def test_policy_keeps_out_relationships_in_the_universe_and_fills_tracked_ones_first():
    c = controller()
    pol = ControllerPolicy(c)
    cands = [Candidate(r, frozenset({r.lower() + "1", r.lower() + "2"}), u) for r, u in
             (("A", 0.1), ("B", 0.2), ("C", 0.3), ("D", 0.4))]
    st = TrackerState(base_tokens=frozenset({"p1", "p2"}))
    assert pol.choose(cands, 1000, st) == {"A", "B", "C", "D"}  # out ones stay (held, swept, re-addable)
    assert c.out == {}  # read-only: it runs in the universe worker thread
    c.out["A"] = type("O", (), {})()  # the controller shed A
    # the capacity binds: tracked ones first, the out one leaves the universe first
    assert pol.choose(cands, 6, st) == {"B", "C", "D"}
    assert pol.choose(cands, 4, st) == {"B", "C"}
    # a reload forgets what left the universe
    c.reconcile(["B", "C", "D"])
    assert c.shed_ids() == []


# ------------------------------------------------------------------------------- decision log


def test_decision_rows_go_to_obs_controller(tmp_path):
    c = controller()
    rels = small_world()
    run(c, rels, SMALL_RATES, [HIGH])
    s = sig(P, HIGH)
    d = c.step(s, rels, SMALL_RATES)
    rows = decision_rows(d, s, {"D": "pair:x,y"})
    assert [r["action"] for r in rows] == ["level", "shed"]
    assert rows[0]["level"] == "overloaded" and rows[0]["reason"] == "ok" and rows[0]["rid"] is None
    store = ObservationStore(tmp_path / "observe.db")
    assert store.record_controller(7, rows) == 2
    store.flush()
    got = store.query("SELECT * FROM obs_controller ORDER BY id")
    assert [r["action"] for r in got] == ["level", "shed"]
    shed = got[1]
    assert shed["rid"] == "D" and shed["panel_key"] == "pair:x,y" and shed["session_id"] == 7
    assert shed["level"] == "overloaded" and shed["reason"] == "overload" and shed["ts_ms"] == P
    assert shed["score"] == pytest.approx(d.actions[0].score) and shed["load"] == pytest.approx(0.1)
    assert '"closeness"' in shed["components"] and '"wait_ms":1200.0' in shed["signals"]
    store.close()


def test_controller_tables_are_added_if_missing(tmp_path):
    path = tmp_path / "observe.db"
    ObservationStore(path).close()
    conn = sqlite3.connect(path)
    conn.execute("DROP TABLE obs_controller")
    conn.execute("DROP TABLE obs_sweep")
    conn.execute("UPDATE obs_meta SET value = '4' WHERE key = 'schema_version'")
    conn.commit()
    conn.close()
    store = ObservationStore(path)  # reopened: added again, version bumped
    assert {"obs_controller", "obs_sweep"} <= set(store.columns)
    assert store.query("SELECT value FROM obs_meta WHERE key = 'schema_version'")[0][0] == str(SCHEMA_VERSION)
    store.record_sweep(1, 10, "R", math.inf, 0.0, 5)
    store.flush()
    assert tuple(store.query("SELECT rid, gap, size, book_age_ms FROM obs_sweep")[0]) == ("R", None, 0.0, 5)
    store.close()
    ObservationStore(path).close()  # idempotent


def test_settings_section_and_its_checks():
    s = Settings.model_validate({"observe": {"controller": {"shed_step": 0.2, "max_tracked_tokens": 100}}})
    assert s.observe.controller.shed_step == 0.2 and s.observe.controller.max_tracked_tokens == 100
    with pytest.raises(ValidationError):
        ControllerSettings(low_lag_ms=3100)  # above the high mark (3000 by default)
    with pytest.raises(ValidationError):
        ControllerSettings(readd_after_max_s=10)
    assert Controller.from_settings(Settings()).emergency_lag_ms == 15000.0  # the default
    c = Controller.from_settings(Settings.model_validate({"observe": {"controller": {"emergency_lag_ms": 0}}}))
    assert c.emergency_lag_ms == 1500.0  # 0: polymarket.max_feed_lag_ms
    assert Controller(ControllerSettings(emergency_lag_ms=900)).emergency_lag_ms == 900.0


def test_status():
    c = controller()
    rels = small_world()
    assert c.status()["level"] == "ok" and c.status()["signals"] is None
    run(c, rels, SMALL_RATES, [HIGH, HIGH])
    st = c.status()
    assert st["level"] == "overloaded" and st["tracked"] == 5 and st["shed"] == 1 and st["panel"] == 1
    assert st["share_tracked"] == pytest.approx(5 / 6) and st["share_load_tracked"] == pytest.approx(5 / 6)
    assert st["last_actions"][0]["rid"] == "D" and st["signals"]["wait_ms"] == HIGH


# ------------------------------------------------------------------------------- the simulated world


@dataclass
class World:
    """Relationships with tokens, message rates, gaps; a CPU-demand -> lag function. The process
    has at most one core (``capacity``, less when throttled or shared); the market's activity
    scales every rate (``mult``). The feed is whatever the controller tracks (actions apply at
    once, their effect shows the next period)."""

    rels: list[RelInput]
    rates: dict[str, float]
    cfg: ControllerSettings = field(default_factory=lambda: ControllerSettings(**PRE_S2_RULES))
    capacity: float = 1.0  # cores available to the process
    mult: float = 1.0  # market activity
    coef: float = 3e-5  # true CPU seconds per message
    base: float = 0.05
    t: int = 0
    log: list = field(default_factory=list)

    @classmethod
    def build(cls, seed: int = 1, n: int = 200, panel: int = 20, pool: int = 300, **kw) -> World:
        rng = random.Random(seed)
        rates = {f"t{i}": rng.uniform(10.0, 290.0) for i in range(pool)}
        rels = []
        for i in range(n):
            # panel members on the first 40 tokens, the others anywhere (some share the panel's)
            toks = frozenset(f"t{rng.randrange(0, 40) if i < panel else rng.randrange(0, pool)}" for _ in range(2))
            rels.append(RelInput(rid=f"r{i:03d}", tokens=toks, panel=i < panel, panel_key=f"k{i}",
                                 stratum=rng.choice(["a", "b"]), tier="10k+",
                                 gap=rng.uniform(0.0, 0.2), gap_std=0.01, size_usd=rng.uniform(10, 10_000),
                                 eval_cost=rng.uniform(0.0, 0.002)))
        return cls(rels, rates, **kw)

    def tracked(self, c: Controller) -> set[str]:
        return {r.rid for r in self.rels if r.panel or c.is_tracked(r.rid)}

    def demand(self, c: Controller, tracked: set[str] | None = None) -> float:
        tr = self.tracked(c) if tracked is None else tracked
        toks = {t for r in self.rels if r.rid in tr for t in r.tokens}
        return (self.base + self.coef * self.mult * sum(self.rates[t] for t in toks)
                + sum(r.eval_cost or 0.0 for r in self.rels if r.rid in tr))

    def signals(self, c: Controller) -> Signals:
        d = self.demand(c)
        over = max(0.0, d / self.capacity - 0.75)
        return Signals(ts_ms=self.t, wait_ms=40 + 4000 * over, loop_delay_p95_ms=10 + 1000 * over,
                       backlog_age_ms=50 + 10_000 * max(0.0, d / self.capacity - 0.8),
                       cpu_pct=100.0 * min(d, self.capacity), frames_s=None)

    def run(self, c: Controller, periods: int, capacity=None, mult=None, signals=None):
        out = []
        for _ in range(periods):
            if capacity is not None:
                self.capacity = capacity(self.t)
            if mult is not None:
                self.mult = mult(self.t)
            s = signals(self) if signals is not None else self.signals(c)
            self.log.append(s)
            rates = {t: r * self.mult for t, r in self.rates.items()}
            out.append(c.step(s, self.rels, rates))
            self.t += P
        return out


def flips(decisions) -> Counter:
    return Counter(a.rid for d in decisions for a in d.actions)


def steps(decisions, kind: str) -> list[int]:
    return [d.ts_ms for d in decisions if any(a.kind == kind for a in d.actions)]


def test_simulation_overload_converges_without_flapping_then_recovers_everything():
    w = World.build(seed=1)
    c = Controller(w.cfg)
    assert w.demand(c) > 1.2  # everything needs 1.2+ cores; one core is available
    ds = w.run(c, 720)  # one hour
    acts = [a for d in ds for a in d.actions]
    assert not [a for a in acts if a.rid < "r020"]  # the panel is never shed
    assert "emergency" not in {d.level for d in ds}
    assert any(a.reason == "overload" for a in acts)
    # converged: on time, and no action in the last half hour
    assert not [a for d in ds[360:] for a in d.actions]
    last = w.log[-1]
    assert last.wait_ms < 600 and last.cpu_pct < 85 and last.backlog_age_ms < 1000
    assert len(steps(ds, "shed")) <= 6
    # no flapping: each relationship changes state at most 3 times in the hour
    assert max(flips(ds).values()) <= 3
    assert 0.3 < c.status()["share_tracked"] < 0.95
    # the market quietens: everything comes back, one step per readd_after_s at most
    ds2 = w.run(c, 12 * 720, mult=lambda t: 0.3)
    assert c.status()["shed"] == 0 and c.status()["share_tracked"] == 1.0
    assert not sheds(ds2)
    st = steps(ds2, "readd")
    assert st and min(b - a for a, b in zip(st, st[1:], strict=False)) >= 300_000
    assert max(flips(ds + ds2).values()) <= 4


def test_simulation_load_oscillating_around_the_threshold_does_not_flap():
    w = World.build(seed=2)
    c = Controller(w.cfg)
    full = w.demand(c)
    # the market's activity swings so that the whole set needs 0.72 .. 0.98 cores, every 2 minutes
    centre, swing = 0.85 / full, 0.13 / full

    def mult(t: int) -> float:
        return centre + swing * math.sin(2 * math.pi * t / 120_000)

    ds = w.run(c, 4 * 720, mult=mult)  # four hours
    acts = [a for d in ds for a in d.actions]
    assert not [a for a in acts if a.rid < "r020"]
    assert max(flips(ds).values(), default=0) <= 3
    assert len(steps(ds, "shed")) <= 6  # a few steps until the peaks fit
    late = [a for d in ds[720:] for a in d.actions]
    assert len(late) <= 6  # then (almost) nothing
    tail = w.log[-720:]
    assert max(s.wait_ms for s in tail) < 600 and max(s.cpu_pct for s in tail) < 85


def test_simulation_probation_backs_off_when_readds_keep_failing():
    w = World.build(seed=4)
    c = Controller(w.cfg)
    w.run(c, 360)  # sheds to fit one core
    fits = w.tracked(c)

    def signals(world: World) -> Signals:  # any relationship beyond today's set overloads the machine
        over = bool(world.tracked(c) - fits)
        return Signals(ts_ms=world.t, wait_ms=1200.0 if over else 100.0, cpu_pct=90.0 if over else 50.0)

    ds = w.run(c, 8 * 720, signals=signals)
    undo = sheds(ds, "probation")
    assert undo and c.readd_after_s == w.cfg.readd_after_max_s
    assert not sheds(ds, "overload")  # an undo is the whole response; nothing else goes
    tries = steps(ds, "readd")
    gaps = [b - a for a, b in zip(tries, tries[1:], strict=False)]
    assert gaps == sorted(gaps) and gaps[0] >= 600_000  # each wait longer than the one before
    assert len(tries) <= 10 and max(gaps) <= 3_700_000  # 600, 1200, 2400, then hourly
    assert w.tracked(c) == fits
