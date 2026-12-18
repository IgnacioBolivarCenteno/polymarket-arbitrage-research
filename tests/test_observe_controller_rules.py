"""The load controller's stricter rule set (apab.observe.controller with S2_DEFAULTS; the shipped
defaults relax some of them, see tests/test_controller_c1.py): shed only
on sustained lateness, one shed then watch, a stepwise emergency, a quiet stretch that survives a
spike, a growing re-add step, the back-off ceiling, probation undoing only the last step, the
CPU not shedding by itself, the operator's sentence; the backlog median of the wiring; the
simulator on its fixture (tests/fixtures/controller_periods.csv, cut from the dry run)."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from apab.config import ControllerSettings
from apab.observe.controller import PRE_S2_RULES, S2_DEFAULTS, Controller, RelInput, Signals, _Out

P = 5_000
LATE, BAND, LOW = 1500.0, 600.0, 50.0  # backlog ms: above the high mark (1000), the band, below the low (200)


def world(n: int = 40, panel: int = 4) -> tuple[list[RelInput], dict[str, float]]:
    """n relationships with two tokens of their own each, the first ``panel`` panel members: a
    share of the load is a share of the relationships."""
    rels = [RelInput(rid=f"r{i:02d}", tokens=frozenset({f"t{i}a", f"t{i}b"}), panel=i < panel, gap=0.01 * i,
                     gap_std=0.01, size_usd=100.0, eval_cost=0.0) for i in range(n)]
    return rels, {t: 100.0 for r in rels for t in r.tokens}


def ctl(**over) -> Controller:
    return Controller(ControllerSettings(**{**S2_DEFAULTS, **over}), cpu_per_msg=1e-4)


class Run:
    def __init__(self, c: Controller, n: int = 40, panel: int = 4):
        self.c, self.t = c, 0
        self.rels, self.rates = world(n, panel)
        self.decisions = []

    def periods(self, backlogs, **sig):
        out = []
        for b in backlogs:
            d = self.c.step(Signals(ts_ms=self.t, backlog_age_ms=b, wait_ms=5.0, loop_delay_p95_ms=5.0,
                                    cpu_pct=sig.get("cpu", 40.0)), self.rels, self.rates)
            out.append(d)
            self.decisions.append(d)
            self.t += P
        return out

    def out(self) -> int:
        return len(self.c.out)


def shed_periods(ds, reason=None):
    return [i for i, d in enumerate(ds) if any(a.kind == "shed" and (reason is None or a.reason == reason)
                                              for a in d.actions)]


def test_one_stall_or_a_backlog_that_clears_in_seconds_sheds_nothing():
    r = Run(ctl())
    # a stall once a minute (one period late), two late periods in a row now and then: 2 hours
    pattern = [LATE] + [LOW] * 11
    ds = r.periods(pattern * 60 + [LATE, LATE] + [LOW] * 10 + [LATE, LOW, LATE] + [LOW] * 20)
    assert not shed_periods(ds) and r.out() == 0
    assert all(d.level in ("ok", "recovering") for d in ds)
    # the dry run's rules (PRE_S2_RULES) shed at the first two late periods in a row
    r0 = Run(ctl(**PRE_S2_RULES))
    ds0 = r0.periods([LOW] * 5 + [LATE, LATE] + [LOW] * 5)
    assert shed_periods(ds0) == [6]


def test_sustained_lateness_sheds_one_step_and_says_how_long_it_was_late():
    r = Run(ctl())
    ds = r.periods([LATE, LATE, LATE])
    assert not shed_periods(ds)  # 3 of the last 6: not yet
    assert "not shedding unless 4 of 6" in r.c.explain() and "late for 15 s" in r.c.explain()
    ds = r.periods([LATE])
    assert shed_periods(ds) == [0] and ds[0].level == "overloaded"
    # 10% of the load (36 sheddable, equal loads): 4 relationships, never a panel member
    shed = [a.rid for a in ds[0].actions if a.kind == "shed"]
    assert len(shed) == 4 and all(int(x[1:]) >= 4 for x in shed)
    assert "watching its effect for 30 s more" in r.c.explain()


def test_one_shed_then_watch_the_settle_time_and_a_growing_step():
    r = Run(ctl())
    ds = r.periods([LATE] * 4)
    assert shed_periods(ds) == [3] and r.out() == 4
    # still late: nothing during the 30 s settle time (5 periods not counted), then 4 late periods
    # of its own: the next shed 45 s after the first
    ds = r.periods([LATE] * 6)
    assert not shed_periods(ds) and all(d.level == "overloaded" for d in ds)
    ds = r.periods([LATE] * 4)
    assert shed_periods(ds) == [2]
    assert r.out() == 4 + 5  # the second step of the episode: 15% (x1.5), at most 15% of the 32 sheddable
    st = r.c.status()
    assert st["shed_step"] == pytest.approx(0.225) and st["settling"]


def test_a_shed_step_is_capped_by_the_share_of_relationships_too():
    # one relationship carries most of the load: 10% of the load is that one alone; with many
    # cheap ones ranked first the cap stops the step at 10% of the relationships
    rels = [RelInput(rid=f"r{i:02d}", tokens=frozenset({f"t{i}"}), gap=0.0, size_usd=1000.0 if i else 1.0,
                     eval_cost=0.0) for i in range(30)]
    rates = {f"t{i}": (1.0 if i else 1000.0) for i in range(30)}
    rates["t0"] = 1.0
    c = ctl(shed_step=0.5, shed_step_max=0.5)
    ds = [c.step(Signals(ts_ms=i * P, backlog_age_ms=LATE), rels, rates) for i in range(4)]
    shed = [a for d in ds for a in d.actions if a.kind == "shed"]
    assert len(shed) == 15  # half the load = half of 30 equal ones
    c2 = ctl(shed_step=0.5, shed_step_max=0.5, shed_step_rels=0.2)
    ds2 = [c2.step(Signals(ts_ms=i * P, backlog_age_ms=LATE), rels, rates) for i in range(4)]
    assert len([a for d in ds2 for a in d.actions if a.kind == "shed"]) == 3  # 0.5 x 0.2 of 30


def test_the_cpu_alone_does_not_shed_but_keeps_re_adds_back():
    r = Run(ctl())
    ds = r.periods([LOW] * 10, cpu=95.0)
    assert not shed_periods(ds)
    r0 = Run(ctl(**PRE_S2_RULES))
    assert shed_periods(r0.periods([LOW] * 3, cpu=95.0))  # the dry run's rules do
    # something out: a CPU above the low mark (70) is not "keeping up"
    r.c.out["r30"] = _Out(-10**9, "overload")
    ds = r.periods([LOW] * 30, cpu=75.0)
    assert not any(a.kind == "readd" for d in ds for a in d.actions)
    ds = r.periods([LOW] * 30, cpu=50.0)
    assert any(a.kind == "readd" for d in ds for a in d.actions)


def _shed_half(r: Run) -> None:
    for rel in r.rels[r.rels.index(next(x for x in r.rels if not x.panel)):][:18]:
        r.c.out[rel.rid] = _Out(-10**9, "overload")


def test_a_quiet_stretch_survives_one_spike_and_the_re_add_step_grows():
    r = Run(ctl())
    _shed_half(r)
    assert r.out() == 18
    ds = r.periods([LOW] * 10 + [LATE] + [LOW] * 14)  # 120 s with one late period inside
    readd_at = [i for i, d in enumerate(ds) if any(a.kind == "readd" for a in d.actions)]
    assert readd_at == [24]  # at 120 s: the spike counted against the share (1 of 25), not a reset
    sizes = [18 - r.out()]  # 5% of the load (22 tracked: about one, two when they fit the step)
    # the steps grow while they pass: 5%, 10%, 20%, 25%, 25% ... one every 120 s
    for _ in range(8):
        before = r.out()
        r.periods([LOW] * 24)
        sizes.append(before - r.out())
        if not r.out():
            break
    assert r.out() == 0 and sizes[0] < sizes[1] < sizes[2]
    minutes = (r.t - 0) / 60_000
    assert minutes < 15  # from 18 of 36 out (50%) back to everything in under 15 minutes of calm
    # with the dry run's rules a single spike empties the stretch: 300 s more before the next
    r0 = Run(ctl(**PRE_S2_RULES))
    _shed_half(r0)
    ds0 = r0.periods([LOW] * 50 + [LATE] + [LOW] * 70)
    assert [i for i, d in enumerate(ds0) if any(a.kind == "readd" for a in d.actions)] == [111]  # 51 + 60


def test_probation_undoes_only_the_last_step_and_the_back_off_is_capped_at_15_minutes():
    r = Run(ctl())
    _shed_half(r)
    r.periods([LOW] * 25)  # first re-add
    r.periods([LOW] * 24)  # second (the step grew)
    last = set(r.c._probation[1])
    first_step = {a.rid for d in r.decisions[:25] for a in d.actions if a.kind == "readd"}
    assert last and first_step and not last & first_step
    ds = r.periods([LATE] * 4)  # sustained, within probation (120 s) of the second step
    undo = {a.rid for d in ds for a in d.actions if a.reason == "probation"}
    assert undo == last  # only the last step is undone; the first stays
    assert r.c.readd_after_s == 240.0 and r.c.status()["readd_step"] == pytest.approx(0.05)
    for _ in range(6):  # every re-add fails: the wait doubles up to readd_after_max_s (900 s)
        r.periods([LOW] * (int(r.c.readd_after_s * 1000 / P) + 1))  # a re-add at the end of it
        r.periods([LATE] * 4)  # ... undone within its probation
    assert r.c.readd_after_s == 900.0


def test_the_emergency_is_stepwise_and_the_panel_is_never_shed():
    r = Run(ctl())
    ds = r.periods([6000.0] * 7)  # above the emergency mark (5,000 ms) for 30 s
    emerg = [i for i, d in enumerate(ds) if any(a.reason == "emergency" for a in d.actions)]
    assert emerg == [6] and ds[6].level == "emergency"
    assert shed_periods(ds, "overload") == [3]  # (late before: one overload step of 4 first)
    assert r.out() == 4 + 18  # then half of the load left (36 tracked: 18)
    assert "half of the load shed" in r.c.explain()
    ds = r.periods([6000.0] * 7)  # it lasts another 30 s: everything but the core panel
    assert any(a.reason == "emergency" for d in ds for a in d.actions)
    assert r.out() == 36 and all(rid not in r.c.out for rid in ("r00", "r01", "r02", "r03"))
    # an emergency_step of 1.0 sheds down to the panel at once (the dry run's rule)
    r1 = Run(ctl(emergency_step=1.0))
    r1.periods([6000.0] * 7)
    assert r1.out() == 36


def test_the_sentence_for_the_operator():
    r = Run(ctl())
    r.periods([LOW])
    assert r.c.explain() == "keeping up"
    _shed_half(r)
    r.periods([LOW] * 2)
    text = r.c.explain()
    assert text.startswith("taking back: ") and "next step (5% of the load) in" in text
    st = r.c.status()
    assert st["state"] == text and st["level_since_ms"] is not None and st["readd_in_s"] > 0
    r.c.step(Signals(ts_ms=r.t, backlog_age_ms=LOW), r.rels, r.rates, pause="sleep")
    assert r.c.explain().startswith("holding (sleep)")


def test_the_backlog_median_decides_when_the_period_has_one():
    c = ctl()
    rels, rates = world()
    for i in range(6):  # the tick samples are late, the period's median is not: no shed
        c.step(Signals(ts_ms=i * P, backlog_age_ms=LATE, backlog_p50_ms=100.0), rels, rates)
    assert not c.out
    s = Signals(ts_ms=0, backlog_age_ms=LATE, backlog_p50_ms=100.0, backlog_max_ms=2000.0)
    assert s.as_dict()["backlog_p50_ms"] == 100.0 and "backlog_p50_ms" not in Signals(ts_ms=0).as_dict()


def test_settings_that_must_be_ordered_are_checked():
    with pytest.raises(ValidationError):
        ControllerSettings(shed_late_periods=5, shed_window_periods=4)
    with pytest.raises(ValidationError):
        ControllerSettings(shed_step=0.4, shed_step_max=0.3)
    with pytest.raises(ValidationError):
        ControllerSettings(readd_step=0.3, readd_step_max=0.2)
    ControllerSettings(**PRE_S2_RULES)


# ------------------------------------------------------------------------------- the wiring's median
def test_the_time_weighted_median_counts_a_late_sample_for_the_whole_stall():
    from types import SimpleNamespace

    from apab.observe.controller_wiring import ControllerWiring, weighted_median

    assert weighted_median([(1.0, 1.0), (100.0, 3.0)]) == 100.0
    assert weighted_median([(1.0, 3.0), (100.0, 1.0)]) == 1.0
    w = ControllerWiring.__new__(ControllerWiring)
    w.cfg = SimpleNamespace(backlog_sample_s=0.5)
    w._backlog, w._backlog_from = [], 0.0
    assert w.take_backlog(5.0, 10.0) is None  # no sampler: the rows stay as they were
    # samples every 0.5 s, one taken 1.5 s late after a stall (it stands for 2 s of the period)
    w._backlog = [(5.5, 50.0), (6.0, 60.0), (8.0, 2100.0), (8.5, 400.0), (9.0, 80.0), (9.5, 70.0)]
    p50, worst = w.take_backlog(10.0, 60.0)
    assert worst == 2100.0 and p50 == 80.0
    w._backlog = [(10.5, 50.0), (13.5, 2600.0), (14.0, 900.0), (14.5, 70.0)]  # a 2.5 s stall: most of it
    p50, worst = w.take_backlog(15.0, 60.0)
    assert p50 == 2600.0


# ------------------------------------------------------------------------------- the simulator
FIXTURE = Path(__file__).parent / "fixtures" / "controller_periods.csv"


def test_the_simulator_rebuilds_the_recorded_periods_and_compares_rule_sets():
    from apab.observe.controller_sim import (
        RULE_SETS,
        compare,
        quiet_completion,
        read_rows,
        rebuild,
        run_lengths,
    )

    rows = read_rows(FIXTURE)
    assert set(rows) == {"2"} and len(rows["2"]) == 243
    periods = rebuild(rows["2"])
    assert len(periods) == (rows["2"][-1].ts_ms - rows["2"][0].ts_ms) // 5000 + 1
    classes = {p.cls for p in periods}
    assert {"B", "N", "H"} <= classes
    # an overloaded row: its period and the one before it are above a high mark (two were needed)
    t_over = [r.ts_ms for r in rows["2"] if r.action == "level" and r.level == "overloaded"][1]
    i = (t_over - rows["2"][0].ts_ms) // 5000
    assert periods[i].cls == "H" and periods[i - 1].cls == "H"
    rl = run_lengths(periods)
    assert max(rl["H"]) <= 4
    res = {r["rules"]: r for r in compare({"2": periods}, RULE_SETS)}
    r0, r1 = res["R0 dry run"], res["R1 S2 defaults"]
    assert r0["sheds"] >= 4  # the recorded rule, on its own series: the 5 recorded sheds, about
    assert r1["sheds"] < r0["sheds"] and r1["never_back"] == 0
    assert quiet_completion(periods, 120, 0.8, False)
    old = quiet_completion(periods, 300, 0.9, True)
    new = quiet_completion(periods, 120, 0.8, False)
    assert len(new) > len(old)


def test_the_toy_model_is_marked_a_model_and_takes_back_half_in_about_ten_minutes():
    from apab.observe.controller_sim import toy_model

    res = toy_model({}, hours=0.5, stall_s=0.3, start_share=0.5)
    assert res["model"] is True and res["end_share"] == 1.0 and res["full_after_min"] <= 15
    old = toy_model(PRE_S2_RULES, hours=0.5, stall_s=0.3, start_share=0.5)
    assert old["end_share"] < 1.0


# ------------------------------------------------------------------------------- seen by the operator
def test_the_status_screen_says_what_the_controller_does_and_since_when():
    from apab.observe.status import controller_lines

    one = controller_lines({"level": "recovering", "level_since_ms": 1_800_000_000_000,
                            "state": "taking back: 85% tracked, next step (10% of the load) in 60 s"})
    assert one == ["controller: recovering since 08:00 UTC: taking back: 85% tracked, next step (10% of the load)"
                   " in 60 s"]
    many = controller_lines({"level": "overloaded", "levels": {0: "ok", 1: "overloaded"},
                             "states": {0: "keeping up", 1: "late for 40 s: shedding 10% (100% tracked)"},
                             "since_ms": {0: 1_800_000_000_000, 1: 1_800_000_060_000}})
    assert many[0] == "controller: worst level overloaded"
    assert many[2] == "  w1 overloaded since 08:01 UTC: late for 40 s: shedding 10% (100% tracked)"
    assert controller_lines({"enabled": False}) == ["controller: off"]


def test_the_controllers_log_lines_carry_a_controller_event():
    """Each line names its event (``controller_shed`` / ``controller_readd`` / ``controller_level``),
    not the generic ``...controller_wiring:s`` that the message template "%s" would give."""
    import logging

    from apab.observe.controller import Action, Decision
    from apab.observe.controller_wiring import log_extra
    from apab.observe.logs import format_record

    d = Decision(0, "overloaded", "ok", (Action("shed", "a", 0, 0, 0, "overload"),
                                         Action("shed", "b", 0, 0, 0, "overload")))
    extra = log_extra(d, "late for 20 s: shedding 10%")
    assert extra["event"] == "controller_shed" and extra["actions"] == {"shed_overload": 2}
    rec = logging.LogRecord("apab.observe.controller_wiring", logging.WARNING, "", 0, "%s", ("controller: ...",), None)
    for k, v in extra.items():
        setattr(rec, k, v)
    out = format_record(rec)
    assert out["event"] == "controller_shed" and out["state"] == "late for 20 s: shedding 10%"
    assert log_extra(Decision(0, "recovering", "ok", ()), "")["event"] == "controller_level"
