"""With the DEFAULT settings the load controller sets relationships aside only as a last
resort (seconds of backlog for minutes, no gap around) and takes them back within minutes. The
real controller class, a fake clock (one Signals per 5 s period) and hand-made signal series."""

from __future__ import annotations

import random

from apab.config import ControllerSettings
from apab.observe.controller import Controller, RelInput, Signals

P = 5_000  # the default period, ms
N = 40  # non-panel relationships, one token each, equal load


def world() -> tuple[list[RelInput], dict[str, float]]:
    rels = [RelInput(rid="P", tokens=frozenset({"p"}), panel=True, gap=0.5, size_usd=1.0)]
    rels += [RelInput(rid=f"R{i:02d}", tokens=frozenset({f"t{i}"}), gap=0.01 * i, size_usd=100.0, stratum="x")
             for i in range(N)]
    rates = {"p": 100.0, **{f"t{i}": 100.0 for i in range(N)}}
    return rels, rates


class Sim:
    """The default controller, driven one period at a time."""

    def __init__(self) -> None:
        self.c = Controller(ControllerSettings(), cpu_per_msg=1e-4)
        self.rels, self.rates = world()
        self.t = 0
        self.decisions = []

    def tick(self, *, loop: float = 100.0, backlog: float = 50.0, wait: float = 4.0, pause: str | None = None):
        s = Signals(ts_ms=self.t, loop_delay_p95_ms=loop, backlog_age_ms=backlog, wait_ms=wait, cpu_pct=45.0)
        d = self.c.step(s, self.rels, self.rates, pause=pause)
        self.decisions.append(d)
        self.t += P
        return d

    def run(self, seconds: float, **kw) -> None:
        for _ in range(int(seconds * 1000 // P)):
            self.tick(**kw)

    def sheds(self, reason: str | None = None) -> list:
        return [(d.ts_ms, a) for d in self.decisions for a in d.actions
                if a.kind == "shed" and (reason is None or a.reason == reason)]

    def tracked_share(self) -> float:
        return 1.0 - len(self.c.out) / N


def test_a_two_hours_of_loop_delay_in_the_hundreds_never_sheds():
    rnd = random.Random(1)
    sim = Sim()
    for _ in range(2 * 3600 * 1000 // P):
        sim.tick(loop=rnd.uniform(150.0, 400.0), backlog=rnd.uniform(40.0, 300.0))
    assert sim.sheds() == []
    assert {d.level for d in sim.decisions} == {"ok"}


def test_b_one_period_stalls_of_three_seconds_every_minute_never_shed():
    sim = Sim()
    for i in range(2 * 3600 * 1000 // P):
        stalled = i % 12 == 0
        sim.tick(loop=3000.0 if stalled else 150.0, backlog=3000.0 if stalled else 60.0)
    assert sim.sheds() == []


def test_c_the_catch_up_after_a_process_wide_outage_never_sheds():
    sim = Sim()
    sim.run(300)
    sim.run(600, pause="feed_down", backlog=0.0)  # every socket down for 10 minutes
    for i in range(48):  # 4 minutes: backlog 8 s, falling to normal
        sim.tick(backlog=max(50.0, 8000.0 * (1 - i / 48)), loop=600.0, wait=2000.0)
    sim.run(1800)
    assert sim.sheds() == []
    assert "emergency" not in {d.level for d in sim.decisions}


def test_d_a_true_overload_sheds_after_about_100_seconds():
    sim = Sim()
    sim.run(600)
    start = sim.t
    sim.run(300, backlog=6000.0)
    first = sim.sheds()
    assert first and all(a.reason == "overload" for _t, a in first)
    after_s = (first[0][0] - start) / 1000.0
    assert after_s == 95.0  # the 20th late period (late in 20 of the last 24)
    assert "emergency" not in {d.level for d in sim.decisions}


def test_e_a_backlog_of_30_s_for_4_minutes_is_an_emergency_after_2_minutes():
    sim = Sim()
    sim.run(600)
    start = sim.t
    sim.run(240, backlog=30_000.0)
    emerg = [d.ts_ms for d in sim.decisions if d.level == "emergency"]
    assert emerg and (emerg[0] - start) / 1000.0 == 120.0
    assert sim.sheds("emergency") and sim.tracked_share() <= 0.5  # emergency_step: half of the load
    sim.run(120, backlog=30_000.0)
    assert sim.tracked_share() == 0.0  # down to the core panel after another emergency_s


def test_e_the_frames_wait_of_the_reconnect_burst_is_no_emergency():
    sim = Sim()
    sim.run(600)
    sim.run(90, wait=5000.0)  # seconds of wait for 90 s (no gap: partial reconnects)
    assert "emergency" not in {d.level for d in sim.decisions}
    assert sim.sheds() == []


def overloaded_then_shed(sim: Sim, share: float) -> None:
    """Shed about ``share`` of the relationships by a true overload, then stop it."""
    sim.run(600)
    while sim.tracked_share() > 1.0 - share:
        sim.tick(backlog=6000.0)
        assert sim.t < 3 * 3600 * 1000


def test_f_after_a_shed_of_30_percent_everything_is_back_within_5_minutes():
    sim = Sim()
    overloaded_then_shed(sim, 0.30)
    assert 0.5 <= sim.tracked_share() <= 0.7  # (the steps 10%, 15%, 22.5% of the load: 42.5% out)
    normal = sim.t
    back = None
    for _ in range(300 * 1000 // P):
        sim.tick(loop=150.0, backlog=50.0)
        if sim.tracked_share() == 1.0:
            back = sim.t - P
            break
    assert back is not None, f"only {sim.tracked_share():.0%} back after 5 minutes"
    assert (back - normal) / 1000.0 <= 150.0
    assert sim.c.explain() == "keeping up"


def test_g_a_readd_that_brings_the_overload_back_is_undone_and_the_next_waits_longer():
    sim = Sim()
    overloaded_then_shed(sim, 0.30)
    readd_at = None
    for _ in range(600 * 1000 // P):  # normal until the first re-add
        d = sim.tick()
        if any(a.kind == "readd" for a in d.actions):
            readd_at = d.ts_ms
            readded = {a.rid for a in d.actions if a.kind == "readd"}
            break
    assert readd_at is not None
    assert sim.c.readd_after_s == 60.0
    undone = []
    for _ in range(180 * 1000 // P):  # the re-add brings the overload back
        d = sim.tick(backlog=6000.0)
        undone = [a for a in d.actions if a.reason == "probation"]
        if undone:
            break
    assert undone and {a.rid for a in undone} == readded
    assert (d.ts_ms - readd_at) / 1000.0 <= sim.c.cfg.probation_s
    assert sim.c.readd_after_s == 120.0  # the next try waits twice as long
    last_shed = d.ts_ms
    nxt = None
    for _ in range(600 * 1000 // P):
        d = sim.tick()
        if any(a.kind == "readd" for a in d.actions):
            nxt = d.ts_ms
            break
    assert nxt is not None and (nxt - last_shed) / 1000.0 >= 120.0
