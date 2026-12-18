"""Simulation with a known truth: the estimators of ``apab study estimates`` are unbiased and their
95% intervals cover (docs/observe_estimators.md, section 11).

Each replicate of the main test draws a NEW population from a known process and a new panel from it
(the interval is for the process-level quantity: section 2 of the document), writes the rows the
recorder would write, and runs :func:`apab.observe.estimate_report.build_estimates` on them:

* 120 clusters of 1-6 relationships; two strata ``pa`` / ``pb`` with onset rates 3 and 1 per day;
  panel rates 0.5 (``pa``) and 0.2 raised to 0.45 after day 2 (``pb``: members join mid-test);
* cluster effects: Gamma(2, 1/2) on the onset rate, log-normal(0, 0.4) on the median duration;
* coverage per cluster: up ~ Exp(8 h), outage ~ Exp(15 min), independent of the opportunities, and
  30 short outages an hour (0.5-4.5 s, under ``observe.window_resume_s``) that suspend windows;
* opportunities: alternating renewal (between ~ Exp(1 / (lambda c)), duration log-normal with
  median 60 s x m and sigma 1.5) started two days before the period; windows written as the
  recorder writes them (opening at the first covered instant outside a short outage,
  ``left_censored`` at a coverage start or after a short outage, suspended through a short outage
  they survive, closed "stale" at the last sighting when they end inside one, "gone" at the end or
  "stale" at the coverage end), so episodes span outages; a profit at onset ~ Exp(mean 2) and a
  liquidity bucket per relationship and day, both independent of the rest.

Also here: three populations of 2000 clusters for a tight duration check, the tail rule at 20
clusters, the verification sample (late arrivals, re-definitions, errors, answers in u order under a
daily cap) and the cumulative incidence of competing outcomes with a cluster frailty.

Measured (the whole file about 60 s alone): see section 11 of the document.
"""

from __future__ import annotations

import math

import numpy as np
from scipy.optimize import brentq
from scipy.special import roots_genlaguerre, roots_hermitenorm
from scipy.stats import norm

from apab.observe.estimate_report import Inputs, build_estimates

DAY = 86_400_000
T = 5 * DAY
N_CLUSTERS = 120
LAMBDA = {"pa": 3.0, "pb": 1.0}  # onsets per day (off state), times the cluster effect
PI = {"pa": [(0, 0.5)], "pb": [(0, 0.2), (2 * DAY, 0.45)]}
MEDIAN_S, SIGMA = 60.0, 1.5
UP_MS, DOWN_MS = 8 * 3_600_000, 15 * 60_000
REPLICATES = 200
CHECK_S = (10, 60, 600, 3600)
BLIPS_PER_H, BLIP_MS = 30, (500, 4500)  # short outages under observe.window_resume_s (5 s)
PROFIT_MEAN = 2.0  # profit at onset ~ Exp(mean 2 USDC), independent of everything else


def _coverage(rng: np.random.Generator) -> list[tuple[int, int]]:
    out, t = [], 0.0
    while t < T:
        up = rng.exponential(UP_MS)
        out.append((int(t), int(min(T, t + up))))
        t += up + rng.exponential(DOWN_MS)
    return [(a, b) for a, b in out if b > a]


def _spells(rng: np.random.Generator, rate_per_day: float, median_s: float) -> tuple[np.ndarray, np.ndarray]:
    start, n = -2 * DAY, int(rate_per_day * 8 * 2 + 30)
    while True:
        off = rng.exponential(DAY / rate_per_day, n)
        on = np.exp(rng.normal(math.log(median_s * 1000), SIGMA, n))
        s = start + np.cumsum(off) + np.concatenate([[0.0], np.cumsum(on)[:-1]])
        if s[-1] >= T:
            e = s + on
            keep = (s < T) & (e > 0)
            return s[keep], e[keep]
        n *= 2


def _blips(rng: np.random.Generator) -> np.ndarray:
    """Short outages of a cluster's books (coverage goes on: blips), as (start, end) rows."""
    n = rng.poisson(BLIPS_PER_H * T / 3_600_000)
    st = np.sort(rng.uniform(0, T, n))
    if not n:
        return np.zeros((0, 2))
    reach = np.maximum.accumulate(st + rng.uniform(BLIP_MS[0], BLIP_MS[1], n))
    new = np.concatenate([[True], st[1:] > reach[:-1]])  # overlapping outages are one (as the tracker sees them)
    last = np.concatenate([np.nonzero(new)[0][1:] - 1, [n - 1]])
    return np.stack([st[new], reach[last]], axis=1)


def _window(rid: str, wid: int, s: float, e: float, a: int, b: int, blips: np.ndarray, rng: np.random.Generator
            ) -> dict | None:
    """The window the recorder writes for an opportunity [s, e) seen in the coverage interval [a, b):
    it opens at the first covered instant outside a blip (left-censored when the opportunity was
    already there), is SUSPENDED by a blip it survives, closes "stale" at its last sighting when it
    ends inside a blip (coverage goes on: an end seen within the suspension), "gone" at its end, or
    at the coverage end."""
    opened, lc = max(int(s), a), int(s < a)
    k = int(np.searchsorted(blips[:, 0], opened, side="right"))  # blips are sorted and disjoint
    if k and blips[k - 1, 1] > opened:
        opened, lc = int(blips[k - 1, 1]), 1
    if opened >= min(e, b):
        return None
    reason, end, susp = None, None, 0
    hi = int(np.searchsorted(blips[:, 0], min(e, b), side="left"))
    for bs, be in blips[k:hi].tolist():
        if bs <= opened:
            continue
        if e <= be or b <= be:  # ended (or tracking stopped) inside the blip: closed at its last sighting
            reason, end = "stale", int(bs)
            break
        susp += int(be - bs)
    if reason is None:
        reason, end = ("gone", int(e)) if e <= b else ("stale" if b < T else "stopped", b)
    end = max(end, opened + 1)
    return {"id": wid, "relationship_id": rid, "opened_ms": opened, "last_seen_ms": end, "closed_ms": end,
            "close_reason": reason, "left_censored": lc, "tracking_since_ms": a, "observations": 2,
            "suspended_ms": susp, "open_profit": float(rng.exponential(PROFIT_MEAN)), "open_payout": 100.0,
            "basket_sig": f"tok{rid}"}


def _replicate(rng: np.random.Generator) -> Inputs:
    inp = Inputs(sessions=[{"id": 1, "started_ms": 0, "ended_ms": T}], has_rate_history=True)
    inp.rate_history = [{"stratum": f"{s}|code|<1k", "pi": p, "set_ms": t} for s, steps in PI.items() for t, p in steps]
    wid = 0
    for c in range(N_CLUSTERS):
        size = min(6, 1 + int(rng.poisson(2.0)))
        effect, dur = rng.gamma(2.0, 0.5), math.exp(rng.normal(0.0, 0.4))
        cov = _coverage(rng)
        blips = _blips(rng)
        cov_a = np.asarray([a for a, _b in cov], float)
        cov_b = np.asarray([b for _a, b in cov], float)
        blip_ms = [int(np.sum(np.clip(np.minimum(blips[:, 1], b) - np.maximum(blips[:, 0], a), 0, None)))
                   for a, b in cov]
        for j in range(size):
            shape = "pa" if rng.random() < 0.5 else "pb"
            u = rng.random()
            if u >= max(p for _t, p in PI[shape]):
                continue  # never a member: what it does is never read
            rid = f"r{c}_{j}"
            inp.panel.append({"relationship_id": rid, "stratum": f"{shape}|code|<1k", "u": u, "panel_key": rid})
            inp.markets[rid] = {f"m{c}", f"m{c}_{j}"}
            inp.universe.append({"relationship_id": rid, "kind": "pair", "loaded_ms": 0})
            liq = rng.random(T // DAY) < 0.5  # a liquidity bucket per day, independent of everything else
            inp.daily.extend({"relationship_id": rid, "day_ms": d * DAY, "event_liquidity_min": 500.0 if lo else 5000.0}
                             for d, lo in enumerate(liq))
            s, e = _spells(rng, LAMBDA[shape] * effect, MEDIAN_S * dur)
            for (a, b), bl in zip(cov, blip_ms, strict=True):
                inp.coverage.append({"relationship_id": rid, "start_ms": a, "end_ms": b, "blip_ms": bl,
                                     "end_reason": "feed_down" if b < T else "session_end"})
            ia, ib = np.nonzero((s[:, None] < cov_b[None, :]) & (e[:, None] > cov_a[None, :]))
            for i, k in zip(ia.tolist(), ib.tolist(), strict=True):
                a, b = cov[k]
                w = _window(rid, wid + 1, float(s[i]), float(e[i]), a, b, blips, rng)
                if w is not None:
                    wid += 1
                    inp.windows.append(w)
    return inp


def _truths() -> dict[str, float]:
    """The process-level truths, by Gauss quadrature over the cluster effects (generalised Laguerre
    for the Gamma(2, 1/2) rate effect, Hermite for the log-normal duration effect)."""
    x, wx = roots_genlaguerre(80, 1.0)  # weight x e^-x: Gamma(2, 1) up to Gamma(2) = 1
    c, wc = 0.5 * x, wx / wx.sum()
    z, wz = roots_hermitenorm(60)  # weight exp(-z^2 / 2): standard normal up to sqrt(2 pi)
    m, wm = np.exp(0.4 * z), wz / wz.sum()
    W = wc[:, None] * wm[None, :]
    mean_days = MEDIAN_S * m[None, :] * math.exp(SIGMA**2 / 2) / 86_400
    out: dict[str, float] = {}
    rates = {s: 1.0 / (1.0 / (lam * c[:, None]) + mean_days) for s, lam in LAMBDA.items()}
    for s, r in rates.items():
        out[f"rate_{s}"] = float(np.sum(W * r))
        out[f"share_{s}"] = float(np.sum(W * r * mean_days))
    out["rate_all"] = (out["rate_pa"] + out["rate_pb"]) / 2
    out["share_all"] = (out["share_pa"] + out["share_pb"]) / 2
    per_m = np.sum(W * (rates["pa"] + rates["pb"]), axis=0)  # episode weight of each duration effect

    def surv(t_s: float) -> float:
        return float(np.sum(per_m * norm.sf((math.log(t_s) - np.log(MEDIAN_S * m)) / SIGMA)) / per_m.sum())

    for t in CHECK_S:
        out[f"S_{t}"] = surv(t)
    out["median_ms"] = brentq(lambda t: surv(t) - 0.5, 1.0, 1e5) * 1000
    out["profit_all"] = out["rate_all"] * PROFIT_MEAN
    for bucket in ("<1k", "1k-10k"):
        out[f"rate_{bucket}"] = out["rate_all"]
    return out


def _pick(rep: dict, table: str, cell: str) -> dict:
    name = "all" if cell == "all" else ("liquidity" if cell in ("<1k", "1k-10k") else "shape")
    for c in rep["tables"][name][table]:
        if ("x".join(c["cell"]) or "all") == cell:
            return c
    raise AssertionError(f"no cell {cell} in {table}")


def run_simulation(seed: int, replicates: int) -> tuple[list[str], list[str], int]:
    """(one line per estimate, failures, episodes spanning an outage) over ``replicates``. An
    estimate printed without an interval (section 5.3's tail rule) counts for the bias, not for
    the coverage; the share printed with an interval is in the line."""
    truth = _truths()
    rng = np.random.default_rng(seed)
    est: dict[str, list[float]] = {}
    cover: dict[str, list[bool]] = {}
    merged = 0

    def record(key: str, value: float | None, ci: list[float] | None) -> None:
        assert value is not None, key
        est.setdefault(key, []).append(value)
        if ci is not None:
            cover.setdefault(key, []).append(ci[0] <= truth[key] <= ci[1])

    for _ in range(replicates):
        rep = build_estimates(_replicate(rng), since_ms=0, until_ms=T, sets=[("shape",), ("liquidity",)])
        merged += rep["episodes"]["floor"]["spans_outage"]
        for cell in ("all", "pa", "pb"):
            c = _pick(rep, "onset_rate_per_day", cell)
            record(f"rate_{cell}", c["estimate"], c["ci95"])
            c = _pick(rep, "time_share", cell)
            record(f"share_{cell}", c["estimate"], c["ci95"])
        for cell in ("<1k", "1k-10k"):
            c = _pick(rep, "onset_rate_per_day", cell)
            record(f"rate_{cell}", c["estimate"], c["ci95"])
        c = _pick(rep, "profit_onset_per_day", "all")
        record("profit_all", c["estimate"], c["ci95"])
        km = rep["tables"]["all"]["duration"][0]
        for t in CHECK_S:
            s = km["survival"][f"{t * 1000:g}"]
            record(f"S_{t}", s["s"], s["ci95"])
        q = km["quantiles"]["0.5"]
        record("median_ms", q["ms"], q["ci95"])
    lines, failures = [], []
    for key, values in est.items():
        v = np.asarray(values)
        mc_se = v.std(ddof=1) / math.sqrt(len(v))
        bias = v.mean() - truth[key]
        cv = cover.get(key, [])
        cov = float(np.mean(cv)) if cv else float("nan")
        lines.append(f"{key:<10} truth {truth[key]:.5g} mean {v.mean():.5g} bias/se {bias / mc_se:+.2f} coverage {cov:.3f}"
                     f" (interval in {len(cv) / len(v):.0%})")
        if abs(bias) > 3.5 * mc_se:
            failures.append(f"{key}: biased ({bias:+.4g}, {bias / mc_se:+.1f} MC se)")
        if len(cv) >= 0.5 * len(v) and not 0.88 <= cov <= 0.99:
            failures.append(f"{key}: coverage {cov:.3f}")
    return lines, failures, merged


def test_estimators_unbiased_and_cover_in_simulation() -> None:
    lines, failures, merged = run_simulation(20261123, REPLICATES)
    print("\n" + "\n".join(lines))
    assert merged > 50  # episodes spanning outages are exercised
    assert not failures, "\n".join(failures + lines)


def test_durations_unbiased_in_large_samples() -> None:
    """The tight check the replicate test cannot make (3.5 Monte Carlo standard errors at 200
    replicates hide a 5% bias): three populations of 2000 clusters, suspensions included; the mean
    of S(t) and of the median must be within 3 standard errors of the truth (from the jackknife)."""
    global N_CLUSTERS
    truth = _truths()
    rng = np.random.default_rng(777)
    keep, N_CLUSTERS = N_CLUSTERS, 2000
    try:
        reps = [build_estimates(_replicate(rng), since_ms=0, until_ms=T)["tables"]["all"]["duration"][0]
                for _ in range(3)]
    finally:
        N_CLUSTERS = keep
    lines = []
    for t in (10, 60, 600):
        vals = [r["survival"][f"{t * 1000:g}"] for r in reps]
        mean = float(np.mean([v["s"] for v in vals]))
        # the log-scale half width over t975 is se / S
        se = float(np.mean([v["s"] * math.log(v["ci95"][1] / v["s"]) / 1.96 for v in vals])) / math.sqrt(3)
        lines.append(f"S_{t}: truth {truth[f'S_{t}']:.4f} mean {mean:.4f} se {se:.4f} ({(mean / truth[f'S_{t}'] - 1):+.2%})")
        assert abs(mean - truth[f"S_{t}"]) < 3 * se, lines
    med = float(np.mean([r["quantiles"]["0.5"]["ms"] for r in reps]))
    lines.append(f"median: truth {truth['median_ms']:.0f} mean {med:.0f} ({med / truth['median_ms'] - 1:+.2%})")
    print("\n" + "\n".join(lines))
    assert abs(med / truth["median_ms"] - 1) < 0.02, lines


def test_survival_tail_rule_at_20_clusters() -> None:
    """At 20 clusters the S(1 h) band covered the truth in 0.65 of runs (misses on the low side):
    the tail rule (section 5.3) withholds it; the intervals still printed cover."""
    global N_CLUSTERS
    truth = _truths()
    rng = np.random.default_rng(3)
    keep, N_CLUSTERS = N_CLUSTERS, 20
    printed: dict[int, list[bool]] = {600: [], 3600: []}
    n = 150
    try:
        for _ in range(n):
            km = build_estimates(_replicate(rng), since_ms=0, until_ms=T)["tables"]["all"]["duration"][0]
            for t in printed:
                s = km["survival"][f"{t * 1000:g}"]
                if s["ci95"] is not None:
                    printed[t].append(s["ci95"][0] <= truth[f"S_{t}"] <= s["ci95"][1])
    finally:
        N_CLUSTERS = keep
    print(f"\nS(10 min): interval in {len(printed[600])}/{n}, coverage {np.mean(printed[600]):.3f}; "
          f"S(1 h): interval in {len(printed[3600])}/{n}")
    assert len(printed[600]) > 0.8 * n and np.mean(printed[600]) >= 0.88
    assert len(printed[3600]) < 0.1 * n


def _validity_replicate(rng: np.random.Generator) -> tuple[Inputs, float]:
    """Two LLM groups (validity 0.8 and 0.5, a Beta cluster effect) and a seed group; the panel
    (pi 0.5) is drawn, keys arrive over 10 days, the verification sample (q = 40 / members) is
    answered once a day in increasing u (6 per group a day), 5% of answers error, 5% of
    relationships are re-defined and asked again (the new verdict counts), and keys arriving after
    the last pick stay unanswered."""
    inp = Inputs(sessions=[{"id": 1, "started_ms": 0, "ended_ms": 10 * DAY}], has_rate_history=False)
    T1 = 10 * DAY
    req_id = 0
    for grp, mean in (("llm_a", 0.8), ("llm_b", 0.5), ("import:seed", 0.95)):
        stratum = f"pair|{grp}|<1k"
        inp.current_rates[stratum] = 0.5
        rows = []
        for c in range(80):
            p_c = rng.beta(4 * mean, 4 * (1 - mean))
            for j in range(3):
                rid = f"{grp}-{c}-{j}"
                u_panel = rng.random()
                inp.panel.append({"relationship_id": rid, "stratum": stratum, "u": u_panel, "panel_key": rid})
                inp.markets[rid] = {f"{grp}-m{c}"}
                inp.coverage.append({"relationship_id": rid, "start_ms": 0, "end_ms": T1})
                if u_panel < 0.5:
                    rows.append((rid, float(rng.random() < p_c), p_c))
        q = min(1.0, 40 / max(1, len(rows)))
        pending = []
        for rid, valid, p_c in rows:
            u = rng.random()
            if u >= q:
                continue
            req_id += 1
            arrive = int(rng.uniform(0, T1))
            inp.requests.append({"req_id": req_id, "rid": rid, "trigger": "sample", "requested_ms": arrive, "u": u,
                                 "q": q, "sample_group": grp, "stratum": stratum, "pi": 0.5})
            pending.append((arrive, u, req_id, valid, p_c, rid))
            if rng.random() < 0.05:  # re-defined later: the new definition's verdict counts
                req_id += 1
                inp.requests.append({"req_id": req_id, "rid": rid, "trigger": "sample", "requested_ms": arrive + DAY // 2,
                                     "u": u, "q": q, "sample_group": grp, "stratum": stratum, "pi": 0.5})
                pending.append((arrive + DAY // 2, u, req_id, valid, p_c, rid))
        for day in range(10):
            pick = day * DAY + DAY // 2
            ready = sorted((p for p in pending if p[0] <= pick and p[2] not in inp.answers), key=lambda p: p[1])
            for k, (_a, _u, rq, valid, p_c, _rid) in enumerate(ready[:6]):
                v = None if rng.random() < 0.05 else ("valid" if valid else "invalid")
                if rq != max(p[2] for p in pending if p[5] == _rid):  # an older definition: its own verdict
                    v = "valid" if rng.random() < p_c else "invalid"
                inp.answers[rq] = {"verdict": v, "error": None if v else "timeout", "picked_ms": pick + k,
                                   "done_ms": pick + k + 1000}
    return inp, (0.8 + 0.5) / 2


def test_validity_unbiased_and_covers_in_simulation() -> None:
    rng = np.random.default_rng(99)
    est_, cover, groups = [], [], {"llm_a": [], "llm_b": []}
    for _ in range(150):
        inp, truth = _validity_replicate(rng)
        v = build_estimates(inp, since_ms=0, until_ms=10 * DAY)["validity"]
        p = v["pooled_without_seed"]
        est_.append(p["share"])
        cover.append(p["ci95"][0] <= truth <= p["ci95"][1])
        for g, m in (("llm_a", 0.8), ("llm_b", 0.5)):
            ci = v["groups"][g]["valid"]["ci95"]
            groups[g].append(ci[0] <= m <= ci[1])
    se = np.std(est_, ddof=1) / math.sqrt(len(est_))
    print(f"\nvalidity pooled: truth 0.65 mean {np.mean(est_):.4f} bias/se {(np.mean(est_) - 0.65) / se:+.2f} "
          f"coverage {np.mean(cover):.3f}; per group coverage " + ", ".join(f"{g} {np.mean(c):.3f}" for g, c in groups.items()))
    assert abs(np.mean(est_) - 0.65) < 3.5 * se
    assert 0.88 <= np.mean(cover) <= 0.995
    assert all(np.mean(c) >= 0.88 for c in groups.values())


def _cif_replicate(rng: np.random.Generator) -> Inputs:
    """Competing outcomes violated / held with a Gamma(2, 1/2) cluster frailty, first seen over 30
    days, followed to day 120; panel rates 0.5 and 0.25."""
    T1 = 120 * DAY
    inp = Inputs(sessions=[{"id": 1, "started_ms": 0, "ended_ms": T1}], has_rate_history=False,
                 current_rates={"pair|a|<1k": 0.5, "pair|b|<1k": 0.25})
    for c in range(150):
        z = rng.gamma(2.0, 0.5)
        for j in range(3):
            rid = f"r{c}_{j}"
            stratum = "pair|a|<1k" if j < 2 else "pair|b|<1k"
            u = rng.random()
            if u >= 0.5:
                continue
            inp.panel.append({"relationship_id": rid, "stratum": stratum, "u": u, "panel_key": rid})
            inp.markets[rid] = {f"m{c}"}
            first = int(rng.uniform(0, 30 * DAY))
            tv, th = rng.exponential(1 / (CIF_V * z)), rng.exponential(1 / (CIF_H * z))
            row = {"rid": rid, "first_seen_ms": first, "state": "consistent_so_far", "resolved_members": 0,
                   "total_members": 2, "last_in_universe_ms": T1 - 1}
            t_end = first + int(min(tv, th) * DAY)
            if t_end < T1:
                if tv < th:
                    row.update(state="violated", first_violation_ms=t_end, resolved_members=1)
                else:
                    row.update(state="held", learned_ms=t_end, resolved_members=2)
            inp.truth.append(row)
    return inp


CIF_V, CIF_H = 0.01, 0.03  # per day, times the frailty


def test_cumulative_incidence_unbiased_and_covers_in_simulation() -> None:
    lam = CIF_V + CIF_H
    truth = {d: {k: rate / lam * (1 - (1 + lam * 0.5 * d) ** -2.0) for k, rate in (("violated", CIF_V), ("held", CIF_H))}
             for d in (30, 90)}
    rng = np.random.default_rng(5)
    vals: dict[str, list[float]] = {}
    cov: dict[str, list[bool]] = {}
    for _ in range(150):
        cif = build_estimates(_cif_replicate(rng), since_ms=0, until_ms=120 * DAY)["truth"]["cif_by_provenance"]["all"]
        for d in (30, 90):
            for k in ("violated", "held"):
                s = cif["cif"][k][f"{d:g}"]
                vals.setdefault(f"{k}_{d}", []).append(s["cif"])
                cov.setdefault(f"{k}_{d}", []).append(s["ci95"][0] <= truth[d][k] <= s["ci95"][1])
    lines = []
    for key, v in vals.items():
        k, d = key.split("_")
        tr = truth[int(d)][k]
        se = np.std(v, ddof=1) / math.sqrt(len(v))
        lines.append(f"{key}: truth {tr:.4f} mean {np.mean(v):.4f} bias/se {(np.mean(v) - tr) / se:+.2f} "
                     f"coverage {np.mean(cov[key]):.3f}")
        assert abs(np.mean(v) - tr) < 3.5 * se, lines
        assert 0.88 <= np.mean(cov[key]) <= 0.99, lines
    print("\n" + "\n".join(lines))
