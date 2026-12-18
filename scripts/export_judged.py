"""Read-only export: the relationships the judge rejected (or doubted), with what a reader needs to
check each verdict against the basket its windows actually trade.

    python scripts/export_judged.py --config CONFIG --out FILE.jsonl
        [--verdicts invalid,uncertain] [--kind cross_event] [--min-windows 1] [--ids ID,ID,...]

One JSON line per relationship whose LATEST stored verdict (``verification_results``, by
``done_ms``) is among ``--verdicts``, of ``--kind`` (any when empty), with at least
``--min-windows`` recorded windows: its constraints, its markets (alias, question, event, end
date), the verdict (category, confidence, issues in full), and its windows in short (count, first
and last opening, open now, the longest, and the one with the largest peak profit with its legs:
alias, outcome bought, shares, cost). Opens the catalog and observe.db read-only; writes only
``--out``.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path

from apab.config import load_settings
from apab.observe.runtime import observe_db_path
from apab.storage.db import Database


def ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    conn.row_factory = sqlite3.Row
    return conn


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--verdicts", default="invalid,uncertain")
    ap.add_argument("--kind", default="cross_event")
    ap.add_argument("--min-windows", type=int, default=1)
    ap.add_argument("--ids", default="")
    args = ap.parse_args()
    settings = load_settings(args.config)
    db = Database.reader(settings.general.db_path)
    obs = ro(Path(observe_db_path(settings)))
    wanted = {v.strip() for v in args.verdicts.split(",") if v.strip()}
    ids = {v.strip() for v in args.ids.split(",") if v.strip()}
    latest: dict[str, sqlite3.Row] = {}
    for r in db._query("SELECT rid, verdict, failure_category, confidence, issues, done_ms, source_trigger, model "
                       "FROM verification_results WHERE verdict IS NOT NULL ORDER BY done_ms"):
        latest[str(r["rid"])] = r
    n = 0
    counts: dict[str, int] = {}
    with open(args.out, "w", encoding="utf-8") as out:
        for rid, v in sorted(latest.items()):
            if ids:
                if rid not in ids:
                    continue
            elif str(v["verdict"]) not in wanted:
                continue
            rel = db._query("SELECT id, kind, title, constraints, reasoning, status, source FROM relationships WHERE id = ?",
                            (rid,))
            if not rel or (args.kind and not ids and str(rel[0]["kind"]) != args.kind):
                continue
            wins = obs.execute(
                "SELECT id, opened_ms, last_seen_ms, closed_ms, close_reason, deadline_ms, open_cost, open_payout, "
                "open_profit, open_roi, peak_profit, peak_roi, traits FROM obs_windows WHERE relationship_id = ? "
                "ORDER BY opened_ms", (rid,)).fetchall()
            if len(wins) < args.min_windows and not ids:
                continue
            markets = []
            for m in db._query("SELECT alias, condition_id FROM relationship_markets WHERE relationship_id = ? "
                               "ORDER BY position", (rid,)):
                mk = db.get_market(str(m["condition_id"]))
                markets.append({"alias": m["alias"], "condition_id": m["condition_id"],
                                "question": mk.question if mk else None, "event": mk.event_title if mk else None,
                                "end_date": (mk.end_date or "")[:10] if mk else None,
                                "neg_risk": bool(mk.neg_risk) if mk else None})
            row = {"id": rid, "kind": rel[0]["kind"], "status": rel[0]["status"], "source": rel[0]["source"],
                   "title": rel[0]["title"], "constraints": json.loads(rel[0]["constraints"] or "[]"),
                   "reasoning": str(rel[0]["reasoning"] or "")[:600], "markets": markets,
                   "verdict": {"verdict": v["verdict"], "category": v["failure_category"], "confidence": v["confidence"],
                               "issues": json.loads(v["issues"] or "[]"), "done_ms": v["done_ms"],
                               "source_trigger": v["source_trigger"], "model": v["model"]}}
            if wins:
                best = max(wins, key=lambda w: w["peak_profit"] or 0.0)
                longest = max(wins, key=lambda w: (w["last_seen_ms"] or 0) - (w["opened_ms"] or 0))
                legs = {}
                try:
                    t = json.loads(best["traits"] or "{}").get("legs") or {}
                    legs = {k: t.get(k) for k in ("alias", "outcome", "shares", "cost", "limit_price") if k in t}
                except (ValueError, AttributeError):
                    pass
                row["windows"] = {
                    "count": len(wins), "first_opened_ms": wins[0]["opened_ms"], "last_opened_ms": wins[-1]["opened_ms"],
                    "open_now": sum(1 for w in wins if w["closed_ms"] is None),
                    "peak_profit_sum": round(sum(w["peak_profit"] or 0.0 for w in wins), 2),
                    "open_roi_max": max((w["open_roi"] or 0.0) for w in wins),
                    "longest_s": round(((longest["last_seen_ms"] or 0) - (longest["opened_ms"] or 0)) / 1000.0, 1),
                    "largest": {"window_id": best["id"], "opened_ms": best["opened_ms"], "deadline_ms": best["deadline_ms"],
                                "open_cost": best["open_cost"], "open_payout": best["open_payout"],
                                "open_roi": best["open_roi"], "peak_profit": best["peak_profit"],
                                "peak_roi": best["peak_roi"], "legs": legs}}
            out.write(json.dumps(row, ensure_ascii=False) + "\n")
            n += 1
            key = f"{v['verdict']}/{v['failure_category']}"
            counts[key] = counts.get(key, 0) + 1
    print(f"{n} relationship(s) written to {args.out}: " + ", ".join(f"{k} {c}" for k, c in sorted(counts.items())))
    db.close()
    obs.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
