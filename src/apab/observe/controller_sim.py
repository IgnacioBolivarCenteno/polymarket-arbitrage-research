"""Offline simulator of the load controller's rules, over the controller periods a run
recorded (``obs_controller`` exported as ``controller.csv``), and a closed-loop toy model.

**What the recorded series is.** ``obs_controller`` has a row per level CHANGE and per action
(with the period's signals), not one per period. The series is rebuilt on the 5-s grid
(:func:`rebuild`): a period with a row has its exact signals; a period without one is what its
level implies, and that is known more often than it looks:

* ``recovering`` lasts only while every signal is below its low mark: the row's (low) values
  are held (class ``B``, "kept up");
* ``ok`` with something out lasts only while NOT every signal is below its low mark (one
  period below would be a row: ``recovering``), and no two consecutive periods above a high
  mark (that would be ``overloaded``): the last row's values clipped into the band (class ``N``);
  a single period above a high mark inside such a stretch would not leave a row: such spikes
  are NOT in the rebuilt series (the old rule's quiet stretch is therefore judged optimistically);
* ``overloaded`` lasts while a signal is above its high mark (class ``H``), and the period
  before its row was above too (the old rule needed two);
* ``ok`` with nothing out (before the first shed): unknown (``?``): no signal at all, the
  controller decides nothing there; ``hold``: a hold.

**Open loop.** The recorded signals already contain the effect of the sheds that happened (a
shed lowers the load; its own work on the loop raised the backlog). Replaying another rule over
them shows when THAT rule would have started a shed episode on the same signals, how long the
series stays above / below each mark, and how long a quiet stretch takes to complete by each
definition; it cannot show what the signals would have been after a different decision. The
share tracked over time it reports is the rule's own bookkeeping on recorded signals, not a
prediction. :func:`toy_model` closes the loop with made-up dynamics (marked MODEL).

    python -m apab.observe.controller_sim controller.csv [--dashboard dashboard_history.jsonl] [--json out.json]
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from apab.config import ControllerSettings
from apab.observe.controller import PRE_S2_RULES, S2_DEFAULTS, Controller, RelInput, Signals, _Out

PERIOD_MS = 5_000
SIGNAL_KEYS = ("lag_ms", "wait_ms", "loop_delay_p95_ms", "backlog_age_ms", "cpu_pct", "frames_s")

# The rule sets compared (overrides of ControllerSettings; R0 = the dry run's rules; R1-R5 on the
# stricter values S2_DEFAULTS, see apab.observe.controller).
RULE_SETS: dict[str, dict[str, Any]] = {
    "R0 dry run": dict(PRE_S2_RULES),
    "R1 S2 defaults": dict(S2_DEFAULTS),
    "R2 S2, 3 of 4 late": {**S2_DEFAULTS, "shed_late_periods": 3, "shed_window_periods": 4},
    "R3 S2, 6 of 8 late": {**S2_DEFAULTS, "shed_late_periods": 6, "shed_window_periods": 8},
    "R4 S2 shed rule, old quiet": {**S2_DEFAULTS, "readd_after_s": 300.0, "readd_quiet_share": 0.9,
                                   "quiet_resets_on_spike": True, "readd_step": 0.05, "readd_step_max": 0.05, "readd_after_max_s": 3600.0,
                                   "min_shed_s": 300.0},
    "R5 old shed rule, S2 quiet": {**S2_DEFAULTS, "confirm_periods": 2, "shed_late_periods": 1,
                                   "shed_window_periods": 1, "settle_s": 0.0, "shed_step": 0.15, "shed_step_max": 0.15},
}


@dataclass
class Row:
    worker: str
    ts_ms: int
    action: str
    level: str
    reason: str
    n: int
    signals: dict[str, Any]


@dataclass
class Period:
    ts_ms: int
    cls: str  # B kept up, N band, H above a high mark, ? unknown, P hold
    signals: Signals | None
    pause: str | None = None
    exact: bool = False  # a recorded row's own signals


def read_rows(path: str | Path) -> dict[str, list[Row]]:
    """``controller.csv`` (session_id, worker, ts_ms, action, level, reason, n, signals) by worker."""
    out: dict[str, list[Row]] = {}
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            sig = json.loads(r.get("signals") or "{}") or {}
            out.setdefault(str(r.get("worker") or ""), []).append(
                Row(str(r.get("worker") or ""), int(r["ts_ms"]), r["action"], r["level"], r["reason"],
                    int(r.get("n") or 1), sig))
    for rows in out.values():
        rows.sort(key=lambda x: (x.ts_ms, x.action != "level"))
    return out


def _signals(ts: int, d: Mapping[str, Any]) -> Signals:
    return Signals(ts_ms=ts, **{k: (float(d[k]) if d.get(k) is not None else None) for k in SIGNAL_KEYS})


def _marks(cfg: ControllerSettings) -> dict[str, tuple[float, float]]:
    return {"wait_ms": (cfg.low_lag_ms, cfg.high_lag_ms), "loop_delay_p95_ms": (cfg.low_loop_ms, cfg.high_loop_ms),
            "backlog_age_ms": (cfg.low_backlog_ms, cfg.high_backlog_ms), "cpu_pct": (cfg.low_cpu_pct, cfg.high_cpu_pct)}


def classify(d: Mapping[str, Any], cfg: ControllerSettings) -> str:
    """H: a signal above its high mark; B: every known one below its low mark; N: the band."""
    marks = _marks(cfg)
    vals = [(d.get(k), lo, hi) for k, (lo, hi) in marks.items()]
    if any(v is not None and v > hi for v, _lo, hi in vals):
        return "H"
    if all(v is None or v < lo for v, lo, _hi in vals):
        return "B"
    return "N"


def _band(d: Mapping[str, Any], cfg: ControllerSettings) -> dict[str, Any]:
    """``d`` clipped into the band (below every high mark, not below every low one)."""
    out = dict(d)
    marks = _marks(cfg)
    for k, (_lo, hi) in marks.items():
        if out.get(k) is not None and out[k] > hi:
            out[k] = 0.99 * hi
    if classify(out, cfg) == "B":
        out["backlog_age_ms"] = marks["backlog_age_ms"][0]  # (at the low mark: not below it)
    return out


def rebuild(rows: Sequence[Row], cfg: ControllerSettings | None = None, period_ms: int = PERIOD_MS,
            spikes: float = 0.0, seed: int = 0) -> list[Period]:
    """One worker's periods on the grid (see the module docstring), the recorded rule's marks
    (``cfg``, default the dry run's) deciding the classes. ``spikes`` > 0: a sensitivity check
    for what the rows cannot show - each imputed band period becomes a single period above the
    high backlog mark with this probability (never two in a row: those would be rows)."""
    rng = random.Random(seed)
    cfg = cfg or ControllerSettings(**PRE_S2_RULES)
    if not rows:
        return []
    t0, t1 = rows[0].ts_ms, rows[-1].ts_ms
    n = (t1 - t0) // period_ms + 1
    exact: dict[int, Row] = {}
    for r in rows:
        exact.setdefault((r.ts_ms - t0) // period_ms, r)
    level, last, out_any = "ok", None, False
    shed_seen = 0
    periods: list[Period] = []
    by_i = {}
    for r in rows:
        by_i.setdefault((r.ts_ms - t0) // period_ms, []).append(r)
    for i in range(n):
        ts = t0 + i * period_ms
        for r in by_i.get(i, ()):
            if r.action == "level":
                level = r.level
            if r.action == "shed":
                out_any = True
                shed_seen += 1
            last = r
        row = exact.get(i)
        if level == "hold" and (row is None or row.level == "hold"):
            periods.append(Period(ts, "P", None, pause="hold", exact=row is not None))
            continue
        if row is not None:
            periods.append(Period(ts, classify(row.signals, cfg), _signals(ts, row.signals), exact=True))
            if row.action == "level" and row.level == "overloaded" and periods[-2:-1] and not periods[-2].exact:
                periods[-2] = Period(periods[-2].ts_ms, "H", _signals(periods[-2].ts_ms, row.signals))
            continue
        d = last.signals if last is not None else {}
        if level == "recovering":
            periods.append(Period(ts, "B", _signals(ts, d)))
        elif level in ("overloaded", "emergency"):
            periods.append(Period(ts, "H", _signals(ts, d)))
        elif out_any:
            band = _band(d, cfg)
            if spikes > 0 and periods and periods[-1].cls != "H" and rng.random() < spikes:
                periods.append(Period(ts, "H", _signals(ts, {**band, "backlog_age_ms": 1.5 * cfg.high_backlog_ms})))
            else:
                periods.append(Period(ts, "N", _signals(ts, band)))
        else:
            periods.append(Period(ts, "?", None))
    return periods


def run_lengths(periods: Sequence[Period]) -> dict[str, list[int]]:
    """Run lengths (periods) of each class."""
    out: dict[str, list[int]] = {}
    cur, k = None, 0
    for p in periods:
        if p.cls == cur:
            k += 1
            continue
        if cur is not None:
            out.setdefault(cur, []).append(k)
        cur, k = p.cls, 1
    if cur is not None:
        out.setdefault(cur, []).append(k)
    return out


def _world(n: int = 200, panel: int = 20) -> tuple[list[RelInput], dict[str, float]]:
    """n relationships, ``panel`` of them panel members, each its own two tokens of equal rate:
    a share of the load is a share of the relationships."""
    rels = [RelInput(rid=f"r{i:03d}", tokens=frozenset({f"t{i}a", f"t{i}b"}), panel=i < panel, gap=0.05,
                     gap_std=0.01, size_usd=100.0, eval_cost=0.0) for i in range(n)]
    return rels, {t: 100.0 for r in rels for t in r.tokens}


@dataclass
class SimResult:
    name: str
    periods: int = 0
    known: int = 0
    episodes: int = 0  # shed episodes started (first shed after a full or recovering state)
    sheds: int = 0
    emergencies: int = 0
    readds: int = 0
    undone: int = 0
    min_share: float = 1.0
    share_hours: float = 0.0  # tracked-share x hours (of the known periods)
    back_to_full_s: list[float] = field(default_factory=list)  # first shed of an episode -> share 1.0
    episode_starts_ms: list[int] = field(default_factory=list)
    share_series: list[tuple[int, float]] = field(default_factory=list)  # (ms, share) at each change

    def summary(self) -> dict[str, Any]:
        b = sorted(self.back_to_full_s)
        return {"rules": self.name, "episodes": self.episodes, "sheds": self.sheds, "emergencies": self.emergencies,
                "readds": self.readds, "undone": self.undone, "min_share": round(self.min_share, 3),
                "mean_share": round(self.share_hours / max(1e-9, self.known * PERIOD_MS / 3.6e6), 3),
                "back_to_full_median_min": round(b[len(b) // 2] / 60, 1) if b else None,
                "back_to_full_max_min": round(b[-1] / 60, 1) if b else None,
                "never_back": self.episodes - len(b)}


def simulate(periods: Sequence[Period], overrides: Mapping[str, Any], name: str = "",
             n: int = 200, panel: int = 20) -> SimResult:
    """Replay a rule set (``ControllerSettings`` overrides) over one worker's rebuilt periods."""
    cfg = ControllerSettings(**dict(overrides))
    c = Controller(cfg, cpu_per_msg=1e-4)
    rels, rates = _world(n, panel)
    res = SimResult(name)
    others = n - panel
    episode_start: int | None = None
    prev_share = 1.0
    for p in periods:
        res.periods += 1
        if p.cls == "?":
            continue
        res.known += 1
        sig = p.signals if p.signals is not None else Signals(ts_ms=p.ts_ms)
        sig = Signals(**{**{k: getattr(sig, k) for k in ("ts_ms", *SIGNAL_KEYS)}, "ts_ms": p.ts_ms})
        d = c.step(sig, inputs=lambda: (rels, rates), pause=p.pause)
        sh = [a for a in d.actions if a.kind == "shed" and a.reason in ("overload", "emergency", "probation")]
        if sh:
            res.sheds += 1
            res.emergencies += any(a.reason == "emergency" for a in sh)
            res.undone += any(a.reason == "probation" for a in sh)
            if episode_start is None:
                episode_start = p.ts_ms
                res.episodes += 1
                res.episode_starts_ms.append(p.ts_ms)
        res.readds += any(a.kind == "readd" for a in d.actions)
        share = (others - len(c.out)) / others
        res.min_share = min(res.min_share, share)
        res.share_hours += share * PERIOD_MS / 3.6e6
        if share != prev_share:
            res.share_series.append((p.ts_ms, round(share, 4)))
            prev_share = share
        if episode_start is not None and not c.out:
            res.back_to_full_s.append((p.ts_ms - episode_start) / 1000.0)
            episode_start = None
    return res


def compare(by_worker: Mapping[str, Sequence[Period]], rule_sets: Mapping[str, Mapping[str, Any]] | None = None,
            starts: dict[str, list[int]] | None = None) -> list[dict[str, Any]]:
    """Every rule set over every worker: the sums (episodes, sheds...) and the recovery times
    (``starts``: filled with each rule set's episode starts)."""
    out = []
    for name, over in (rule_sets or RULE_SETS).items():
        tot: dict[str, Any] = {"rules": name, "episodes": 0, "sheds": 0, "emergencies": 0, "readds": 0, "undone": 0}
        backs: list[float] = []
        never = 0
        shares = []
        for _w, periods in sorted(by_worker.items()):
            r = simulate(periods, over, name)
            if starts is not None:
                starts.setdefault(name, []).extend(r.episode_starts_ms)
            s = r.summary()
            for k in ("episodes", "sheds", "emergencies", "readds", "undone"):
                tot[k] += s[k]
            backs += r.back_to_full_s
            never += s["never_back"]
            shares.append(s["mean_share"])
        backs.sort()
        tot.update(back_to_full_median_min=round(backs[len(backs) // 2] / 60, 1) if backs else None,
                   back_to_full_p90_min=round(backs[int(0.9 * (len(backs) - 1))] / 60, 1) if backs else None,
                   never_back=never, mean_share=round(sum(shares) / len(shares), 3) if shares else None)
        out.append(tot)
    return out


def quiet_completion(periods: Sequence[Period], window_s: float, share: float, resets_on_spike: bool
                     ) -> list[float]:
    """For each stretch while something is out (classes B / N / H): seconds from its start
    until a quiet stretch by this definition completes (open loop: no re-add changes the
    series); stretches that never complete are left out (counted by the caller)."""
    w = int(window_s * 1000 / PERIOD_MS)
    out: list[float] = []
    start: int | None = None
    win: list[bool] = []
    for p in periods:
        if p.cls in ("?", "P"):
            start, win = None, []
            continue
        if start is None:
            start, win = p.ts_ms, []
        if p.cls == "H" and resets_on_spike:
            win = []
            continue
        win.append(p.cls == "B")
        if len(win) >= w and sum(win[-w:]) >= share * w:
            out.append((p.ts_ms - start) / 1000.0)
            start, win = p.ts_ms, []
    return out


# ------------------------------------------------------------------------- the toy model (MODEL)
def toy_model(overrides: Mapping[str, Any], *, hours: float = 6.0, seed: int = 1, util: float = 0.55,
              stall_s: float = 1.0, stall_every_s: float = 60.0, busy: Sequence[tuple[float, float, float]] = (),
              clear_factor: float = 1.0, start_share: float = 1.0) -> dict[str, Any]:
    """MODEL, not a measurement: a worker whose loop utilisation is ``util`` x the tracked
    share / speed, a stall of ``stall_s`` (x 1/speed) every ``stall_every_s`` (+-20%), outside
    load ``busy`` = [(from h, to h, speed)] (other programs taking the cores: the worker runs at
    ``speed`` of its usual pace). The work that arrives during a stall queues up and drains at
    the spare capacity (1 - u), ``clear_factor`` times slower (1 = the sliced evaluation loop; the dry run's loop
    about 2-4, from the bench); u >= 1 is a real overload (the queue grows). The backlog age is
    the queued work over the arrival rate (a stall of d: an age of d).
    The backlog is sampled every 0.5 s as the runtime does; the controller sees the
    period's time-weighted median or the tick sample (``backlog_sample_s`` 0)."""
    cfg = ControllerSettings(**dict(overrides))
    c = Controller(cfg, cpu_per_msg=1e-4)
    rels, rates = _world()
    others = len(rels) - sum(r.panel for r in rels)
    rng = random.Random(seed)
    if start_share < 1.0:  # (a shed state to start from: these out since the start)
        for r in [r for r in rels if not r.panel][: int(round((1 - start_share) * others))]:
            c.out[r.rid] = _Out(-10**9, "overload")
    dt = 0.5
    t = 0.0
    next_stall = rng.uniform(0.0, stall_every_s)
    queue = 0.0  # seconds of evaluation work waiting (at the usual pace)
    samples: list[float] = []
    series: list[tuple[float, float]] = []
    sheds = readds = 0
    end = hours * 3600.0
    while t < end:
        speed = next((s for a, b, s in busy if a * 3600 <= t < b * 3600), 1.0)
        share = (others - len(c.out)) / others
        u = util * (0.1 + 0.9 * share) / speed  # the loop's utilisation now
        if t >= next_stall:  # the work arriving during the stall queues up
            queue += stall_s / speed * u
            next_stall = t + stall_every_s * rng.uniform(0.8, 1.2)
        # the queue drains at the spare capacity (the dry run's loop: clear_factor times slower)
        queue = max(0.0, queue + dt * ((u - 1.0) if u >= 1.0 else -(1.0 - u) / clear_factor))
        backlog = 0.06 + rng.uniform(0, 0.04) + queue / max(u, 1e-3)  # age of the oldest: its wait
        samples.append(backlog * 1000.0)
        t += dt
        if int(t / dt) % int(cfg.period_s / dt) == 0:
            if cfg.backlog_sample_s > 0:
                p50 = sorted(samples)[len(samples) // 2]
                sig = Signals(ts_ms=int(t * 1000), backlog_age_ms=samples[-1], backlog_p50_ms=p50,
                              cpu_pct=min(100.0, 100 * u), wait_ms=5.0, loop_delay_p95_ms=5.0)
            else:
                sig = Signals(ts_ms=int(t * 1000), backlog_age_ms=samples[-1], cpu_pct=min(100.0, 100 * u),
                              wait_ms=5.0, loop_delay_p95_ms=5.0)
            samples = []
            d = c.step(sig, inputs=lambda: (rels, rates))
            sheds += any(a.kind == "shed" for a in d.actions)
            readds += any(a.kind == "readd" for a in d.actions)
            series.append((t, (others - len(c.out)) / others))
    shares = [s for _t, s in series]
    full_at = next((tt for tt, s in series if s >= 1.0), None)
    below: list[float] = []  # each stretch below full: its length (min)
    began: float | None = 0.0 if shares and shares[0] < 1.0 else None
    for tt, sh in series:
        if sh < 1.0 and began is None:
            began = tt
        elif sh >= 1.0 and began is not None:
            below.append((tt - began) / 60.0)
            began = None
    below.sort()
    return {"model": True, "sheds": sheds, "readds": readds, "min_share": round(min(shares), 3),
            "mean_share": round(sum(shares) / len(shares), 3), "end_share": round(shares[-1], 3),
            "full_after_min": None if full_at is None else round(full_at / 60, 1),
            "below_full_min": {"n": len(below), "median": round(below[len(below) // 2], 1) if below else None,
                               "max": round(below[-1], 1) if below else None, "unfinished": began is not None},
            "series": [(round(tt / 60, 1), round(s, 3)) for tt, s in series[:: max(1, len(series) // 120)]]}


def single_spike_rate(rows: Mapping[str, Sequence[Row]], cfg: ControllerSettings | None = None) -> float:
    """Of the rows that END a kept-up stretch (``ok`` after ``recovering``), the share above a
    high mark: how often a period that is not kept up is a single spike."""
    cfg = cfg or ControllerSettings(**PRE_S2_RULES)
    ends = [r for rs in rows.values() for r in rs if r.action == "level" and r.level == "ok" and r.reason == "recovering"]
    return sum(classify(r.signals, cfg) == "H" for r in ends) / len(ends) if ends else 0.0


def model_scenarios(hours: float = 6.0) -> dict[str, Any]:
    """The toy model's scenarios (MODEL), each under R0 (with the dry run's slower clearing:
    ``clear_factor`` 3, the bench's 8,500-relationship ratio) and R1 (the sliced evaluation loop)."""
    every2h_busy = [(h + 1.0, h + 1.5, 0.7) for h in range(0, int(hours), 2)]  # 30 min of 2+ cores
    bursts = [(m / 60, m / 60 + 30 / 3600, 0.6) for m in range(5, int(hours * 60), 10)]  # 30 s, every 10 min
    scen = {
        "calm, from 50% tracked (stall 0.3 s/min)": dict(stall_s=0.3, start_share=0.5),
        "dry-run stall 1 s/min, laptop busy 30 min every 2 h": dict(stall_s=1.0, busy=every2h_busy),
        "30 s bursts of other programs every 10 min (pace 0.6)": dict(stall_s=0.3, busy=bursts),
        "30 s bursts every 10 min, pace 0.45 (an overload while they last)": dict(
            stall_s=0.3, busy=[(a, b, 0.45) for a, b, _s in bursts]),
        "a real overload for 40 min (hour 1, pace 0.45)": dict(stall_s=0.3, busy=[(1.0, 1.67, 0.45)]),
    }
    out: dict[str, Any] = {}
    for name, kw in scen.items():
        out[name] = {}
        for rules, over in RULE_SETS.items():
            if not rules.startswith(("R0", "R1", "R2", "R3")):
                continue
            cf = 3.0 if rules.startswith("R0") else 1.0
            res = toy_model(over, hours=hours, clear_factor=cf, **kw)
            out[name][rules.split()[0]] = {k: v for k, v in res.items() if k != "series"}
    return out


# ------------------------------------------------------------------------- the dashboard history
def outside_cpu(path: str | Path) -> list[tuple[int, float]]:
    """(ms, other programs' CPU in cores) from the dashboard's history (``xc``)."""
    out = []
    with open(path) as f:
        for line in f:
            d = json.loads(line)
            if d.get("xc") is not None:
                out.append((int(d["t"]), float(d["xc"])))
    return out


def by_outside_cpu(starts_ms: Iterable[int], xc: Sequence[tuple[int, float]],
                   bands: Sequence[float] = (0.75, 1.25, 2.0)) -> dict[str, dict[str, float]]:
    """Episode starts per hour by the outside CPU band (the dashboard sample before each start)."""
    import bisect  # noqa: PLC0415

    ts = [t for t, _x in xc]
    names = [f"<{bands[0]}"] + [f"{a}-{b}" for a, b in zip(bands, bands[1:], strict=False)] + [f">={bands[-1]}"]

    def band(x: float) -> str:
        return names[bisect.bisect_right(list(bands), x)]

    hours: dict[str, float] = dict.fromkeys(names, 0.0)
    for (t, x), (t2, _x2) in zip(xc, xc[1:], strict=False):
        hours[band(x)] += min(60_000, t2 - t) / 3.6e6
    n: dict[str, int] = dict.fromkeys(names, 0)
    for s in starts_ms:
        i = bisect.bisect_right(ts, s) - 1
        if i >= 0:
            n[band(xc[i][1])] += 1
    return {k: {"starts": n[k], "hours": round(hours[k], 1),
                "per_hour": round(n[k] / hours[k], 2) if hours[k] > 0 else None} for k in names}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m apab.observe.controller_sim", description=__doc__.split("\n\n")[0])
    ap.add_argument("controller_csv")
    ap.add_argument("--dashboard", default=None, help="dashboard_history.jsonl (outside CPU per sample)")
    ap.add_argument("--json", default=None)
    a = ap.parse_args(argv)
    rows = read_rows(a.controller_csv)
    by_worker = {w: rebuild(r) for w, r in rows.items()}
    rep: dict[str, Any] = {"workers": {}}
    for w, ps in sorted(by_worker.items()):
        classes: dict[str, int] = {}
        for p in ps:
            classes[p.cls] = classes.get(p.cls, 0) + 1
        rl = run_lengths(ps)
        rep["workers"][w] = {"periods": len(ps), "classes": classes,
                             "H_runs": _dist(rl.get("H", [])), "B_runs": _dist(rl.get("B", [])),
                             "N_runs": _dist(rl.get("N", []))}
    starts: dict[str, list[int]] = {}
    rep["compare"] = compare(by_worker, starts=starts)
    q: dict[str, Any] = {}
    for label, (win, share, resets) in {"old 300 s 90% reset": (300, 0.9, True), "S2 120 s 80%": (120, 0.8, False),
                                        "S2 120 s 90%": (120, 0.9, False), "180 s 80%": (180, 0.8, False)}.items():
        times = [x for ps in by_worker.values() for x in quiet_completion(ps, win, share, resets)]
        times.sort()
        q[label] = {"completed": len(times), "median_s": times[len(times) // 2] if times else None,
                    "p90_s": times[int(0.9 * (len(times) - 1))] if times else None}
    rep["quiet_completion"] = q
    if a.dashboard:
        xc = outside_cpu(a.dashboard)
        rep["by_outside_cpu"] = {}
        for name, st in starts.items():
            rep["by_outside_cpu"][name] = by_outside_cpu(st, xc)
    # sensitivity: single spikes the rows cannot show, at the rate seen where rows show them
    spike_rate = single_spike_rate(rows)
    rep["hidden_spikes"] = {"rate": round(spike_rate, 3), "compare": compare(
        {w: rebuild(r, spikes=spike_rate, seed=1) for w, r in rows.items()},
        {k: v for k, v in RULE_SETS.items() if k.startswith(("R0", "R1", "R2"))})}
    rep["model"] = model_scenarios()
    text = json.dumps(rep, indent=1, default=str)
    if a.json:
        Path(a.json).write_text(text + "\n")
    print(text)
    return 0


def _dist(xs: Sequence[int]) -> dict[str, Any]:
    if not xs:
        return {"n": 0}
    s = sorted(xs)
    return {"n": len(s), "p50": s[len(s) // 2], "p90": s[int(0.9 * (len(s) - 1))], "max": s[-1]}


if __name__ == "__main__":
    sys.exit(main())
