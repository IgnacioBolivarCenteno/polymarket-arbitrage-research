"""Aggregation and output files of the capacity probe (pure functions over plain dicts, so the
report writer can be tested on a canned result)."""

from __future__ import annotations

import json
import math
import os
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from apab.observe.probe_catalog import TIERS
from apab.observe.probe_metrics import LagHistogram, percentile
from apab.observe.probe_plan import fmt_duration

SUM_KEYS = ("frames_s", "entries_s", "books_s", "bytes_s", "mbit_s", "pongs_s", "tokens", "usable", "sockets",
            "connected", "reconnects_total", "opens", "closes", "rss_mb", "cpu_pct")
VERDICT_TEXT = {
    "kept_up": "kept up",
    "saturated": "SATURATED (process could not keep up)",
    "network_limited": "NETWORK-LIMITED (lag rose while CPU was low)",
    "outage": "network outage (not judged)",
    "worker_crashed": "a worker crashed",
    "interrupted": "interrupted",
    "too_short": "too short to judge",
}


def _machine_label(m: Mapping[str, Any]) -> str:
    """The machine's neutral label (``label``; older results: from the platform), never a host name."""
    label = m.get("label")
    if label:
        return str(label)
    return "mac" if str(m.get("platform") or "").startswith("macOS") else "pc"


def _mean(values: Iterable[float | None]) -> float | None:
    v = [x for x in values if isinstance(x, int | float) and math.isfinite(x)]
    return sum(v) / len(v) if v else None


def _r(v: float | None, nd: int = 1) -> float | None:
    return None if v is None else round(v, nd)


def total_sample(per_worker: dict[int, dict[str, Any]]) -> dict[str, Any]:
    """One interval over all workers: rates and counts summed, lag merged, loop delay and CPU
    of the worst worker kept as well."""
    samples = list(per_worker.values())
    out: dict[str, Any] = {k: round(sum(s.get(k) or 0 for s in samples), 3) for k in SUM_KEYS}
    out["workers"] = len(samples)
    out["cpu_pct_max_worker"] = max((s.get("cpu_pct") or 0 for s in samples), default=0)
    n_t = len(TIERS)
    out["tier_bytes_s"] = [sum((s.get("tier_bytes_s") or [0] * n_t)[i] for s in samples) for i in range(n_t)]
    out["tier_entries_s"] = [round(sum((s.get("tier_entries_s") or [0] * n_t)[i] for s in samples), 1)
                             for i in range(n_t)]
    kinds: dict[str, float] = {}
    for s in samples:
        for k, v in (s.get("kind_bytes_s") or {}).items():
            kinds[k] = kinds.get(k, 0) + v
    out["kind_bytes_s"] = kinds
    h = LagHistogram()
    for s in samples:
        if s.get("lag_hist"):
            h.merge(LagHistogram.from_dict(s["lag_hist"]))
    out["lag_ms"] = h.summary()
    out["lag_hist"] = h.to_dict()
    out["loop_ms"] = {
        "p50": max((s.get("loop_ms", {}).get("p50") or 0 for s in samples), default=None),
        "p95": max((s.get("loop_ms", {}).get("p95") or 0 for s in samples), default=None),
        "max": max((s.get("loop_ms", {}).get("max") or 0 for s in samples), default=None),
    }
    reasons: dict[str, int] = {}
    for s in samples:
        for k, v in (s.get("close_reasons") or {}).items():
            reasons[k] = reasons.get(k, 0) + v
    out["close_reasons"] = reasons
    return out


def stage_row(meta: dict[str, Any], totals: Sequence[dict[str, Any]], worker_samples: dict[int, list[dict]],
              catalog_tokens: int) -> dict[str, Any]:
    """One stages.json row: configuration, verdict (in ``meta``) and the averages over the
    stage's judged intervals."""
    row = dict(meta)
    row["judged_intervals"] = len(totals)
    if catalog_tokens and row.get("tokens") is not None:
        row["market_share_pct"] = round(100.0 * row["tokens"] / catalog_tokens, 2)
    if not totals:
        return row
    h = LagHistogram()
    for t in totals:
        if t.get("lag_hist"):
            h.merge(LagHistogram.from_dict(t["lag_hist"]))
    lag = h.summary()
    row.update({
        "frames_s": _r(_mean(t["frames_s"] for t in totals)),
        "entries_s": _r(_mean(t["entries_s"] for t in totals)),
        "bytes_s": _r(_mean(t["bytes_s"] for t in totals), 0),
        "mbit_s": _r(_mean(t["mbit_s"] for t in totals), 2),
        "tier_mbit_s": [_r(_mean(t["tier_bytes_s"][i] for t in totals) * 8 / 1e6, 2) for i in range(len(TIERS))],
        "custom_mbit_s": _r((_mean(t["kind_bytes_s"].get("custom", 0) for t in totals) or 0) * 8 / 1e6, 3),
        "lag_p50_ms": lag.get("p50"), "lag_p95_ms": lag.get("p95"), "lag_p99_ms": lag.get("p99"),
        "lag_max_ms": lag.get("max"), "lag_min_ms": lag.get("min"),
        "lag_floor_ms_median": _r(percentile([t["lag_ms"]["min"] for t in totals if t["lag_ms"].get("min") is not None],
                                             0.5)),
        "loop_p95_ms": _r(_mean(t["loop_ms"]["p95"] for t in totals)),
        "loop_max_ms": _r(max((t["loop_ms"]["max"] or 0) for t in totals)),
        "cpu_pct_total": _r(_mean(t["cpu_pct"] for t in totals)),
        "cpu_pct_max_worker": _r(max(_mean(s.get("cpu_pct") for s in ws) or 0 for ws in worker_samples.values())
                                 if worker_samples else None),
        "rss_mb_total": _r(max(t["rss_mb"] for t in totals)),
        "usable_pct": _r(100.0 * _mean(t["usable"] / t["tokens"] for t in totals if t["tokens"]) if any(
            t["tokens"] for t in totals) else None),
        "sockets": max(t["sockets"] for t in totals),
        "reconnects": int(totals[-1]["reconnects_total"] - totals[0]["reconnects_total"]),
    })
    reasons: dict[str, int] = {}
    for t in totals:
        for k, v in t.get("close_reasons", {}).items():
            reasons[k] = reasons.get(k, 0) + v
    row["close_reasons"] = reasons
    frames = row["frames_s"] or 0
    if frames > 0 and row["cpu_pct_total"] is not None:
        # cpu_pct % of a core = cpu_pct * 10 ms of CPU per second
        row["cpu_ms_per_1k_frames"] = round(row["cpu_pct_total"] * 10.0 / frames * 1000, 2)
    return row


def hold_summary(blocks: Sequence[dict[str, Any]], verdict: str, reason: str, first_bad_h: float | None) -> dict:
    """``blocks``: one stage_row-like dict per hour (or shorter block) of the hold."""
    out: dict[str, Any] = {"verdict": verdict, "reason": reason, "first_trouble_after_h": first_bad_h,
                           "blocks": list(blocks)}
    costs = [b.get("cpu_ms_per_1k_frames") for b in blocks if b.get("cpu_ms_per_1k_frames")]
    if len(costs) >= 2:
        out["cpu_cost_change"] = round(costs[-1] / costs[0] - 1, 3)  # >0: each frame costs more (throttling)
    return out


def token_load_summary(rows: Iterable[tuple[str, int, float, float, int]], top_rows: int = 2000) -> dict[str, Any]:
    """Distribution of per-token load (messages/s and bytes/s while subscribed)."""
    data = [(t, m / s, b / s, tier, m, s) for t, m, b, s, tier in rows if s > 0]
    out: dict[str, Any] = {"tokens": len(data), "tiers": {}}
    if not data:
        return out
    for i, name in enumerate(TIERS):
        msgs = [d[1] for d in data if d[3] == i]
        byts = [d[2] for d in data if d[3] == i]
        out["tiers"][name] = {
            "tokens": len(msgs),
            "msgs_s": {f"p{int(q * 100)}": _r(percentile(msgs, q), 4) for q in (0.5, 0.9, 0.99)} if msgs else {},
            "bytes_s": {f"p{int(q * 100)}": _r(percentile(byts, q), 1) for q in (0.5, 0.9, 0.99)} if byts else {},
            "share_of_bytes": None,
            "silent_share": round(sum(1 for d in data if d[3] == i and d[4] == 0) / len(msgs), 3) if msgs else None,
        }
    total_b = sum(d[2] for d in data) or 1.0
    for i, name in enumerate(TIERS):
        out["tiers"][name]["share_of_bytes"] = round(sum(d[2] for d in data if d[3] == i) / total_b, 3)
    ranked = sorted(data, key=lambda d: -d[2])
    total_m = sum(d[1] for d in data) or 1.0
    for frac, key in ((0.01, "top_1pct"), (0.10, "top_10pct")):
        n = max(1, round(frac * len(ranked)))
        out[f"{key}_share_of_bytes"] = round(sum(d[2] for d in ranked[:n]) / total_b, 3)
        out[f"{key}_share_of_msgs"] = round(sum(d[1] for d in sorted(data, key=lambda d: -d[1])[:n]) / total_m, 3)
    out["heaviest"] = [{"token": d[0], "tier": TIERS[d[3]] if 0 <= d[3] < len(TIERS) else "?",
                        "msgs_s": round(d[1], 4), "bytes_s": round(d[2], 1), "seconds": round(d[5])}
                       for d in ranked[:top_rows]]
    return out


def merge_load_rows(parts: Iterable[Iterable[tuple[str, int, float, float, int]]]) -> list[tuple]:
    acc: dict[str, list] = {}
    for rows in parts:
        for t, m, b, s, tier in rows:
            a = acc.get(t)
            if a is None:
                acc[t] = [m, b, s, tier]
            else:
                a[0] += m
                a[1] += b
                a[2] += s
    return [(t, a[0], a[1], a[2], a[3]) for t, a in acc.items()]


def thin_jsonl(path: Path, cap_bytes: int) -> dict[str, Any]:
    """Keep ``samples.jsonl`` under ``cap_bytes``: hold-phase interval rows are thinned first
    (every n-th per worker), then every interval row; other rows are kept."""
    if not path.exists() or path.stat().st_size <= cap_bytes:
        return {"thinned": False}
    lines = path.read_text().splitlines()
    size = path.stat().st_size

    def keep(n_hold: int, n_all: int) -> list[str]:
        out, counters = [], {}
        for line in lines:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("kind") != "interval":
                out.append(line)
                continue
            key = (row.get("phase"), row.get("worker"))
            c = counters[key] = counters.get(key, -1) + 1
            n = n_hold if row.get("phase") == "hold" else n_all
            if c % n == 0:
                out.append(line)
        return out

    hold_bytes = sum(len(x) + 1 for x in lines if '"phase": "hold"' in x)
    other = size - hold_bytes
    n_hold, n_all = 1, 1
    if hold_bytes and other < cap_bytes * 0.8:
        n_hold = max(1, math.ceil(hold_bytes / (cap_bytes * 0.9 - other)))
        kept = keep(n_hold, 1)
    else:
        n_all = max(1, math.ceil(size / (cap_bytes * 0.9)))
        n_hold = n_all
        kept = keep(n_hold, n_all)
    tmp = path.with_suffix(".tmp")
    tmp.write_text("\n".join(kept) + "\n")
    os.replace(tmp, path)
    return {"thinned": True, "every_nth_hold": n_hold, "every_nth_other": n_all, "bytes_before": size,
            "bytes_after": path.stat().st_size}


# ------------------------------------------------------------------------------ REPORT.md


def _fmt(v: Any, nd: int = 1, unit: str = "") -> str:
    if v is None:
        return "n/a"
    if isinstance(v, float):
        v = round(v, nd)
        if nd == 0:
            v = int(v)
    return f"{v:,}{unit}" if isinstance(v, int) else f"{v}{unit}"


def best_stage(stages: Sequence[dict[str, Any]], phase: str, workers: int | None = None) -> dict | None:
    ok = [s for s in stages if s.get("phase") == phase and s.get("verdict") == "kept_up"
          and (workers is None or s.get("workers") == workers)]
    return max(ok, key=lambda s: s.get("share", 0)) if ok else None


def write_report(result: dict[str, Any]) -> str:
    """The one-page plain summary (``REPORT.md``)."""
    m = result.get("machine", {})
    cpu = m.get("cpu", {})
    lines: list[str] = []
    title = "Capacity probe report"
    if result.get("partial"):
        title += " (PARTIAL: the run was stopped early; numbers cover only what ran)"
    lines += [f"# {title}", ""]
    cores = ", ".join(f"{k.replace('_', ' ')} {v}" for k, v in cpu.items() if k.endswith("cores") and v)
    lines += [
        f"- Machine: {_machine_label(m)} - {cpu.get('model', '?')} ({cores}), "
        f"{_fmt(m.get('memory_gb'))} GB, {m.get('platform', '?')}, Python {m.get('python', '?')}",
        f"- Power: {m.get('power', {}).get('source', 'unknown')}",
        f"- Plan: {result.get('plan', {}).get('name', '?')}, seed {result.get('seed')}; "
        f"started {result.get('started_utc', '?')}, finished {result.get('finished_utc', '?')} "
        f"({fmt_duration(result.get('elapsed_s') or 0)})",
    ]
    cat = result.get("catalog", {})
    lines.append(f"- Market: {_fmt(cat.get('tokens'))} tokens in {_fmt(cat.get('markets'))} open markets "
                 f"(tiers by event liquidity <1k / 1k-10k / >=10k USD: "
                 f"{' / '.join(_fmt(x) for x in cat.get('tier_tokens', []))} tokens); "
                 f"this run's universe: {_fmt(result.get('universe_tokens'))} tokens. "
                 "\"Share of the market\" below is of all catalog tokens.")
    off = result.get("offset", {})
    lines.append(f"- Clock offset against the exchange: {_fmt(off.get('offset_ms'))} ms "
                 f"(+- {_fmt(off.get('uncertainty_ms'))} ms, {off.get('method', 'n/a')}); lags below are corrected by it.")
    lines.append("")

    warnings = list(result.get("warnings", []))
    if warnings:
        lines += ["## Warnings", ""] + [f"- **{w}**" for w in warnings] + [""]

    stages = result.get("stages", [])
    lines += ["## Answer in one paragraph", ""]
    one = best_stage(stages, "ramp")
    ramp_stop = next((s for s in stages if s.get("phase") == "ramp" and s.get("verdict") != "kept_up"), None)
    para = []
    if one:
        para.append(f"One process kept up with **{_fmt(one.get('market_share_pct'))}% of the market** "
                    f"({_fmt(one.get('tokens'))} tokens, {_fmt(one.get('frames_s'))} frames/s, "
                    f"{_fmt(one.get('mbit_s'), 2)} Mbit/s, {_fmt(one.get('cpu_pct_total'))}% of a core).")
    else:
        para.append("One process did not keep up even at the first stage (or the ramp did not run).")
    if ramp_stop:
        para.append(f"At {_fmt(ramp_stop.get('market_share_pct'))}% it stopped: "
                    f"{VERDICT_TEXT.get(ramp_stop.get('verdict'), ramp_stop.get('verdict'))}"
                    f"{' - ' + ramp_stop['reason'] if ramp_stop.get('reason') else ''}.")
    elif one and one.get("share") == max((s.get("share", 0) for s in stages if s.get("phase") == "ramp"), default=0):
        para.append("It never saturated: the whole universe of this run fits in one process.")
    for k in sorted({s.get("workers") for s in stages if s.get("phase") == "workers"}):
        b = best_stage(stages, "workers", k)
        para.append(f"With {k} processes: " + (f"**{_fmt(b.get('market_share_pct'))}%** "
                                                f"({_fmt(b.get('mbit_s'), 2)} Mbit/s)." if b else "no stage kept up."))
    hold = result.get("hold")
    if hold:
        para.append(f"Hold of {_fmt(hold.get('hours'), 2)} h at {hold.get('workers')} process(es), "
                    f"{_fmt(hold.get('market_share_pct'))}% of the market: "
                    f"{VERDICT_TEXT.get(hold.get('verdict'), hold.get('verdict'))}"
                    + (f" (first trouble after {_fmt(hold.get('first_trouble_after_h'), 2)} h)"
                       if hold.get("first_trouble_after_h") is not None else "")
                    + (f"; CPU cost per frame changed by {_fmt(100 * hold['cpu_cost_change'])}% from the first to "
                       "the last block (a rise means heat throttling)" if hold.get("cpu_cost_change") is not None else "")
                    + ".")
    lines += [" ".join(para), ""]

    if stages:
        lines += ["## Stages", "",
                  "| phase | procs | share of market | tokens | verdict | frames/s | Mbit/s | lag p50 / p95 / max (ms) "
                  "| loop p95 (ms) | CPU % (busiest proc) | usable books |",
                  "|---|---|---|---|---|---|---|---|---|---|---|"]
        for s in stages:
            lines.append(
                f"| {s.get('phase')} | {s.get('workers')} | {_fmt(s.get('market_share_pct'))}% | {_fmt(s.get('tokens'))} "
                f"| {s.get('verdict')} | {_fmt(s.get('frames_s'), 0)} | {_fmt(s.get('mbit_s'), 2)} "
                f"| {_fmt(s.get('lag_p50_ms'), 0)} / {_fmt(s.get('lag_p95_ms'), 0)} / {_fmt(s.get('lag_max_ms'), 0)} "
                f"| {_fmt(s.get('loop_p95_ms'), 0)} | {_fmt(s.get('cpu_pct_total'), 0)} "
                f"({_fmt(s.get('cpu_pct_max_worker'), 0)}) | {_fmt(s.get('usable_pct'))}% |")
        lines.append("")
        lines.append("Lag = when our process got to a frame (clock corrected) minus the exchange timestamp in it. "
                     "\"kept up\" = none of the saturation rules fired (see docs/probe.md).")
        lines.append("")

    exp = result.get("experiments", {})
    if exp:
        lines += ["## Side experiments", ""]
        mir = exp.get("mirror")
        if isinstance(mir, dict) and "by_time" in mir:
            bt, bu = mir["by_time"], mir["by_update"]
            lines.append(f"- **Mirror (YES book == mirrored NO book)**, {mir['markets']} top-tier markets: top of book "
                         f"agrees {_pct(bt.get('top_agree'))} of the time and after {_pct(bu.get('top_agree'))} of "
                         f"updates; every level agrees {_pct(bt.get('full_agree'))} of the time; "
                         f"{mir.get('markets_mostly_disagreeing')} markets disagree most of the time. "
                         f"Verdict: {mir.get('verdict')}.")
        one_side = exp.get("one_side")
        if isinstance(one_side, dict) and "saving" in one_side:
            sv = one_side["saving"]
            lines.append(f"- **One token per market instead of two** saves {_pct(sv.get('bytes'))} of bytes, "
                         f"{_pct(sv.get('frames'))} of frames, {_pct(sv.get('entries'))} of book entries per market "
                         f"(two random sets of {_fmt((one_side.get('both_tokens') or {}).get('markets'))} markets: "
                         f"noisy); within the same markets the NO tokens carried "
                         f"{_pct(one_side.get('paired_no_token_byte_share'))} of the bytes.")
        ra = exp.get("readd")
        if isinstance(ra, dict) and "ms_p50" in ra:
            lines.append(f"- **Re-adding a token** (unsubscribe, subscribe again): fresh book after "
                         f"{_fmt(ra.get('ms_p50'), 0)} ms (p50) / {_fmt(ra.get('ms_p95'), 0)} ms (p95), about "
                         f"{_fmt(ra.get('bytes_p50'), 0)} bytes each; {ra.get('missing')} of {ra.get('re_added')} got "
                         f"no book within {_fmt(ra.get('no_book_within_s'), 0)} s.")
        cu = exp.get("custom")
        if isinstance(cu, dict) and "all_sockets_on" in cu:
            on = cu["all_sockets_on"]
            if not on.get("custom_bytes_s"):
                lines.append(f"- **custom_feature_enabled**: no new_market / market_resolved event arrived in "
                             f"{_fmt(cu.get('seconds'), 0)} s on {on.get('sockets')} sockets: no share to report.")
            else:
                lines.append(f"- **custom_feature_enabled** (new_market etc. on every socket): "
                             f"{_pct(on.get('custom_byte_share'))} of bytes and {_pct(on.get('custom_frame_share'))} "
                             f"of frames with {on.get('sockets')} sockets; with the flag on one socket only, total "
                             f"bytes changed by {_signed(cu.get('byte_saving'))} (measured one after the other, "
                             "so market activity also differs).")
        pa = exp.get("parsing")
        if isinstance(pa, dict) and "parse_frame_ms_per_1k" in pa:
            z = pa.get("zstd") or {}
            lines.append(f"- **Parsing cost** per 1,000 frames ({_fmt(pa.get('frames'))} captured): json.loads "
                         f"{_fmt(pa.get('json_loads_ms_per_1k'), 2)} ms, parse_frame {_fmt(pa.get('parse_frame_ms_per_1k'), 2)}"
                         f" ms, full book update {_fmt(pa.get('full_update_ms_per_1k'), 2)} ms"
                         + (f", orjson {_fmt(pa.get('orjson_ms_per_1k'), 2)} ms" if pa.get("orjson_ms_per_1k") else "")
                         + (f"; zstd-3 {z['level_3']['ratio']}x at {z['level_3']['mb_s']} MB/s, zstd-9 "
                            f"{z['level_9']['ratio']}x at {z['level_9']['mb_s']} MB/s" if z else "") + ".")
        so = exp.get("solver")
        if isinstance(so, dict) and so and all(isinstance(v, dict) for v in so.values()):
            parts = []
            for name, v in so.items():
                if "none" in v:
                    parts.append(f"{name} {_fmt(v['none'].get('ms_p50'), 2)} / {_fmt(v['opportunity'].get('ms_p50'), 2)}")
            lines.append("- **Solver** ms per evaluation, p50, no opportunity / opportunity: " + "; ".join(parts) + ".")
        for name, v in exp.items():
            if isinstance(v, dict) and v.get("error"):
                lines.append(f"- {name}: FAILED - {v['error']}")
        lines.append("")

    tl = result.get("token_load", {})
    if tl.get("tokens"):
        lines += ["## Load per token", "",
                  f"- The heaviest 1% of tokens carry {_pct(tl.get('top_1pct_share_of_bytes'))} of the bytes, the "
                  f"heaviest 10% carry {_pct(tl.get('top_10pct_share_of_bytes'))}.",
                  "- Share of bytes by tier: " + ", ".join(
                      f"{name} {_pct(v.get('share_of_bytes'))} ({_fmt(v.get('tokens'))} tokens, "
                      f"{_pct(v.get('silent_share'))} silent)" for name, v in tl.get("tiers", {}).items()), ""]

    for key, title in (("crashes", "Worker crashes"), ("outages", "Network outages")):
        if result.get(key):
            lines += [f"## {title}", ""] + [f"- {json.dumps(x)[:300]}" for x in result[key]] + [""]
    lines += ["Files: machine.json, stages.json, samples.jsonl (every interval), token_load.json, experiments.json. "
              "Meaning of every field: docs/probe.md.", ""]
    return "\n".join(lines)


def _signed(saving: float | None) -> str:
    return "n/a" if saving is None else f"{-100 * saving:+.1f}%"


def _pct(v: float | None) -> str:
    return "n/a" if v is None else f"{100 * v:.1f}%"


def write_json(path: Path, data: Any) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, indent=1, default=str) + "\n")
    os.replace(tmp, path)
