"""Plans, the stage planner and the saturation rule of the capacity probe (pure functions)."""

from __future__ import annotations

import dataclasses
import math
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

DEFAULT_SHARES = (2, 5, 10, 20, 35, 50, 70, 100)  # percent of the universe


@dataclass
class Rule:
    """When a stage counts as not keeping up (see ``judge``)."""

    lag_p95_ms: float = 2000.0  # two consecutive intervals above this AND rising ...
    loop_p95_ms: float = 500.0  # ... or event-loop delay p95 above this ...
    cpu_pct: float = 95.0  # ... or CPU above this share of one core ...
    cpu_lag_p50_ms: float = 1000.0  # ... with lag p50 above this
    network_cpu_pct: float = 60.0  # lag rising while CPU stays below this: the network is the limit


@dataclass
class Plan:
    name: str
    shares: tuple[float, ...] = DEFAULT_SHARES
    stage_minutes: float = 8.0
    warmup_s: float = 30.0  # judged only after the subscriptions settled this long
    interval_s: float = 10.0
    max_tokens: int | None = None  # cap the universe (a stratified sample of the catalog)
    max_workers: int | None = None  # None: performance cores, else physical cores
    hold_hours: float = 0.0
    experiment_s: float = 180.0  # length of each live side experiment
    mirror_markets: int = 300
    oneside_markets: int = 300
    readd_batches: int = 5
    readd_batch_tokens: int = 100
    custom_tokens: int = 2000
    parse_capture_s: float = 60.0
    solver_evals: int = 200
    experiments: bool = True
    workers: bool = True
    max_outage_minutes: float = 60.0
    per_socket: int = 200
    rule: Rule = field(default_factory=Rule)

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


PLANS: dict[str, Plan] = {
    # ~3 minutes, 1,000 tokens: checks that everything works end to end
    "smoke": Plan("smoke", shares=(25, 50, 100), stage_minutes=0.5, warmup_s=5.0, interval_s=5.0,
                  max_tokens=1000, max_workers=2, hold_hours=0.25 / 60, experiment_s=12.0, mirror_markets=50,
                  oneside_markets=50, readd_batches=2, readd_batch_tokens=20, custom_tokens=400,
                  parse_capture_s=10.0, solver_evals=30, workers=False, max_outage_minutes=2.0),
    # ramp, workers and side experiments; no long hold
    "ramp": Plan("ramp"),
    # everything, then the long hold under heat
    "hold": Plan("hold", hold_hours=6.0),
}


def next_share(shares: Sequence[float], current: float) -> float | None:
    later = [s for s in shares if s > current + 1e-9]
    return min(later) if later else None


def worker_start_share(shares: Sequence[float], single_best: float | None, k: int) -> float:
    """Where the K-worker ramp starts: the largest planned share not above K times what one
    process sustained, but at least the step above it."""
    if single_best is None:
        return min(shares)
    target = single_best * k
    floor = next_share(shares, single_best) or single_best
    below = [s for s in shares if s <= target + 1e-9]
    return max(max(below) if below else min(shares), floor)


def default_max_workers(machine: dict[str, Any]) -> int:
    cpu = machine.get("cpu", {})
    for key in ("performance_cores", "physical_cores", "logical_cores"):
        v = cpu.get(key)
        if isinstance(v, int) and v > 0:
            return v
    return 2


def hold_config(stages: Sequence[dict[str, Any]], shares: Sequence[float]) -> tuple[int, float] | None:
    """(workers, share) for the hold: the largest configuration that kept up (by share, then
    fewer workers), minus one share step at the same worker count."""
    ok = [s for s in stages if s.get("verdict") == "kept_up" and s.get("phase") in ("ramp", "workers")]
    if not ok:
        return None
    best = max(ok, key=lambda s: (s["share"], -s["workers"]))
    lower = [x for x in shares if x < best["share"] - 1e-9]
    return best["workers"], (max(lower) if lower else best["share"])


def estimate_seconds(plan: Plan, max_workers: int) -> dict[str, float]:
    """Upper bound of each phase's duration (stages may end early)."""
    stage = plan.stage_minutes * 60 + plan.warmup_s + 20
    ramp = len(plan.shares) * stage
    workers = (max(0, max_workers - 1) * len(plan.shares) * stage) if plan.workers else 0.0
    exp = 0.0
    if plan.experiments:
        exp = plan.experiment_s * 4 + plan.parse_capture_s + 60 + plan.readd_batches * 20 + 6 * 15  # + settling
    return {"ramp": ramp, "workers": workers, "experiments": exp, "hold": plan.hold_hours * 3600}


def fmt_duration(seconds: float) -> str:
    m = int(round(seconds / 60))
    return f"{m // 60} h {m % 60:02d} min" if m >= 60 else f"{max(m, 1) if seconds > 0 else 0} min"


# ------------------------------------------------------------------------------ the rule


def _g(sample: dict[str, Any], *path: str) -> float | None:
    v: Any = sample
    for p in path:
        if not isinstance(v, dict):
            return None
        v = v.get(p)
    return v if isinstance(v, int | float) and math.isfinite(v) else None


def judge(samples: Sequence[dict[str, Any]], rule: Rule) -> tuple[str, str]:
    """Verdict over a worker's judged intervals so far: ("ok" | "saturated" | "network_limited",
    reason). Each sample needs ``lag_ms.p50/p95``, ``loop_ms.p95`` and ``cpu_pct``.

    Saturated: two consecutive intervals with lag p95 above the limit and rising, or event-loop
    delay p95 above its limit, or CPU above its limit with lag p50 above its limit. When the lag
    rule fires while CPU stayed below ``network_cpu_pct`` in both intervals the process was not
    the bottleneck: the network is (a failed stage, reported separately)."""
    prev: dict[str, Any] | None = None
    for s in samples:
        loop95 = _g(s, "loop_ms", "p95")
        if loop95 is not None and loop95 > rule.loop_p95_ms:
            return "saturated", f"event-loop delay p95 {loop95:.0f} ms > {rule.loop_p95_ms:.0f} ms"
        cpu, p50 = _g(s, "cpu_pct"), _g(s, "lag_ms", "p50")
        if cpu is not None and p50 is not None and cpu > rule.cpu_pct and p50 > rule.cpu_lag_p50_ms:
            return "saturated", f"CPU {cpu:.0f}% of a core with lag p50 {p50:.0f} ms"
        if prev is not None:
            a, b = _g(prev, "lag_ms", "p95"), _g(s, "lag_ms", "p95")
            if a is not None and b is not None and a > rule.lag_p95_ms and b > rule.lag_p95_ms and b > a:
                ca, cb = _g(prev, "cpu_pct"), _g(s, "cpu_pct")
                why = f"lag p95 {a:.0f} -> {b:.0f} ms (rising, above {rule.lag_p95_ms:.0f} ms)"
                if ca is not None and cb is not None and ca < rule.network_cpu_pct and cb < rule.network_cpu_pct:
                    return "network_limited", f"{why} while CPU stayed at {ca:.0f}-{cb:.0f}% of a core"
                return "saturated", why
        prev = s
    return "ok", ""
