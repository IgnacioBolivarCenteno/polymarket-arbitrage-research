"""apab.observe.analysis: the study report, the CSV export and the portfolio replay, on synthetic
observe.db files written by the real ObservationStore."""

from __future__ import annotations

import csv
import hashlib
import json
import random
import sqlite3
from pathlib import Path

import pytest
from rich.console import Console

from apab.models import Event, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.observe.analysis import (
    RULES,
    ReplayParams,
    StudyError,
    build_report,
    export_tables,
    parse_time,
    render_replay,
    render_report,
    replay,
)
from apab.observe.store import ObservationStore
from apab.storage.db import Database

S = 1_000
MIN = 60_000
H = 3_600_000
D = 86_400_000
T0 = 20_765 * D  # a UTC midnight (2026-11-08)


# ---------------------------------------------------------------------------------------- fixture


def ladder(entries):
    """[(budget, cost, payout)] -> the obs_ladders JSON (None cost: no plan at that budget)."""
    out = []
    for budget, cost, payout in entries:
        if cost is None:
            out.append({"budget": budget, "cost": None, "payout": None, "profit": None, "roi": None, "legs": 0})
        else:
            out.append({"budget": budget, "cost": cost, "payout": payout, "profit": round(payout - cost, 6),
                        "roi": round((payout - cost) / cost, 6), "legs": 3})
    return out


def traits(*, liq=None, event_tags=None, tags=None, fees=None, days=None):
    t = {"event_liquidity": liq, "tags": sorted(tags or event_tags or []), "days_to_resolution": days}
    if event_tags is not None:
        t["events"] = [{"id": "E", "liquidity": liq, "volume": None, "tags": list(event_tags)}]
    if fees is not None:
        aliases = [f"M{i}" for i in range(len(fees))]
        t["members"] = {"alias": aliases, "fees_enabled": list(fees)}
        t["legs"] = {"alias": aliases}
    return t


def add_window(store, wid, rid, opened, *, closed=None, reason=None, stratum="top", k=3, session=1, ok=None,
               gates=None, why=None, tr=None, vp=None, deadline=None, profit=1.0, roi=0.01, ladders=()):
    store.insert("obs_windows", {
        "id": wid, "session_id": session, "relationship_id": rid, "kind": "negrisk_partition", "stratum": stratum,
        "k": k, "opened_ms": opened, "last_seen_ms": closed if closed is not None else opened, "closed_ms": closed,
        "close_reason": reason, "basket_sig": f"{rid}-NO", "deadline_ms": deadline, "open_cost": 99.0,
        "open_payout": 99.0 + profit, "open_profit": profit, "open_roi": roi, "peak_profit": profit, "peak_roi": roi,
        "peak_ms": opened, "gate_failures": gates, "strategy_ok": ok, "strategy_reason": why,
        "traits": tr if tr is not None else {}, "vp_id": vp,
    })
    store.insert("obs_samples", {"window_id": wid, "ts_ms": opened, "cost": 99.0, "payout": 99.0 + profit,
                                 "profit": profit, "roi": roi, "book_age_ms": 10.0})
    for ts, entries in ladders:
        store.insert("obs_ladders", {"window_id": wid, "ts_ms": ts, "ladder": ladder(entries)})


def add_vp(store, vid, rid, opened, window, *, entry=97.0, payout=100.0, ms=None, closed=None, reason=None,
           final=None, resolved=None, max_exit=None):
    row = {"id": vid, "session_id": 1, "relationship_id": rid, "basket_sig": f"{rid}-NO", "opened_ms": opened,
           "window_id": window, "holdings": {"t": 100.0}, "entry_cost": entry, "guaranteed_payout": payout,
           "max_exit_value": max_exit, "closed_ms": closed, "close_reason": reason, "final_payout": final,
           "resolved_ms": resolved}
    for key, value in (ms or {}).items():
        row[f"ms_to_{key}"] = value
    store.insert("obs_vpositions", row)


UNIVERSE = [
    {"relationship_id": "R1", "kind": "negrisk_partition", "stratum": "top", "k": 3, "event_id": "E1",
     "event_liquidity": 2e6, "event_volume": 1e7},
    {"relationship_id": "R2", "kind": "negrisk_partition", "stratum": "sample", "k": 12, "event_id": "E2",
     "event_liquidity": 5e3, "event_volume": 1e4},
    {"relationship_id": "R3", "kind": "cross_event", "stratum": "ai", "k": 2, "event_id": None,
     "event_liquidity": None, "event_volume": None},
]


def build_study(data_dir: Path) -> tuple[Path, Path]:
    """observe.db + apab.db (catalog) in ``data_dir``: two sessions (the second never ended),
    gaps of every kind (overlapping overload / stall, a suspend, an open feed_down, an archive
    gap), five windows, three virtual positions and landscape rows (two for one relationship-hour)."""
    obs = data_dir / "observe.db"
    store = ObservationStore(obs)
    s1 = store.start_session(apab_version="test", settings={"observe": {}}, started_ms=T0)
    store.record_universe(s1, UNIVERSE, T0)
    g = store.open_gap(s1, "feed_down", T0 + H, {"connections": 30, "down": 3, "assets_down": 600})
    store.close_gap(g, T0 + H + 10 * MIN)
    g = store.open_gap(s1, "sleep", T0 + 2 * H, {"wall_s": 1800.0, "monotonic_s": 2.0})  # a laptop suspend
    store.close_gap(g, T0 + 2 * H + 30 * MIN)
    t1 = traits(liq=2e6, event_tags=["Politics", "Elections"], fees=[True, True, True], days=20.0)
    add_window(store, 1, "R1", T0 + 3 * H, closed=T0 + 3 * H + 30 * S, reason="gone", ok=1, gates=[], tr=t1, vp=1,
               profit=1.5, roi=0.015, ladders=[
                   (T0 + 3 * H, [(10, None, None), (25, 24.0, 24.5), (50, 48.0, 49.0), (100, 97.0, 99.5)]),
                   (T0 + 3 * H + 20 * S, [(10, None, None), (25, 23.8, 24.5), (50, 48.0, 49.0), (100, 97.0, 99.5)])])
    add_window(store, 2, "R2", T0 + 3 * H + 300, closed=T0 + 3 * H + 700, reason="gone", stratum="sample", k=12,
               ok=0, gates=["min_profit", "min_roi"], why="profit below min_profit", vp=2, profit=0.1, roi=0.001,
               tr=traits(liq=5e3, event_tags=["Sports"], fees=[False] * 12, days=2.0),
               ladders=[(T0 + 3 * H + 300, [(10, 9.9, 10.0), (25, 24.7, 25.0), (50, 24.7, 25.0), (100, 24.7, 25.0)])])
    add_window(store, 3, "R1", T0 + 4 * H, closed=T0 + 4 * H + 2 * S, reason="stale", ok=0, gates=["min_roi"],
               why="roi below min_roi", tr=t1, vp=1, profit=0.8, roi=0.008)  # no ladder; linked to VP 1
    add_vp(store, 1, "R1", T0 + 3 * H, 1, ms={"breakeven": 500, "25": 2_000, "50": 30_000, "75": H, "90": 90 * MIN},
           closed=T0 + 5 * H, reason="resolved", final=101.0, resolved=T0 + 5 * H, max_exit=99.6)
    add_vp(store, 2, "R2", T0 + 3 * H + 300, 2, entry=99.0, ms={"breakeven": 100}, closed=T0 + 3 * H + 300 + 40 * MIN,
           reason="unloaded")
    store.end_session(s1, ended_ms=T0 + 10 * H, reason="stopped", counters={})

    s2 = store.start_session(apab_version="test", settings={"observe": {}}, started_ms=T0 + 11 * H)
    store.record_universe(s2, UNIVERSE, T0 + 11 * H)
    g = store.open_gap(s2, "overload", T0 + 12 * H, {"lag_p95_ms": 2500.0})
    store.close_gap(g, T0 + 13 * H)
    g = store.open_gap(s2, "sleep", T0 + 12 * H + 10 * MIN, {"wall_s": 15.0, "monotonic_s": 15.0})  # a stall
    store.close_gap(g, T0 + 12 * H + 10 * MIN + 15 * S)
    g = store.open_gap(s2, "archive_drop", T0 + 15 * H, {"records": 5})
    store.close_gap(g, T0 + 15 * H + 5 * MIN)
    store.open_gap(s2, "feed_down", T0 + 25 * H, {"connections": 30, "down": 1})  # still open at the end
    add_window(store, 5, "R2", T0 + 12 * H, closed=T0 + 12 * H + 5 * S, reason="gone", stratum="sample", k=12,
               session=s2, ok=1, gates=[], vp=3, deadline=T0 + 12 * H + D // 2, profit=4.0, roi=0.04,
               ladders=[(T0 + 12 * H, [(10, 9.5, 10.0), (25, 24.0, 25.0), (50, 48.0, 50.0), (100, 96.0, 100.0)])])
    add_vp(store, 3, "R2", T0 + 12 * H, 5, entry=96.0, ms={"breakeven": 1_000, "25": 20 * H})  # 25 % after the end
    add_window(store, 4, "R3", T0 + 25 * H, stratum="ai", k=2, session=s2, tr={"tags": ["Crypto"]},
               ladders=[(T0 + 25 * H, [(10, None, None), (25, None, None), (50, None, None), (100, None, None)])])
    for rid, hour, ev, bu, opp, best, yes, no in (
        ("R1", T0 + 3 * H, 100, 500, 30_000, 1.5, (0.05, 0.08, 100), (-0.02, 0.01, 100)),
        ("R1", T0 + 3 * H, 50, 200, 2_000, 1.7, (None, None, 0), (-0.03, 0.04, 50)),  # restart within the hour
        ("R2", T0 + 3 * H, 30, 90, 400, 0.3, (None, None, 0), (0.004, 0.02, 30)),
        ("R2", T0 + 12 * H, 40, 100, 5_000, 1.0, (None, None, 0), (0.001, 0.015, 40)),
        ("R3", T0 + 14 * H, 10, 20, 0, None, (None, None, 0), (None, None, 0)),
    ):
        store.insert("obs_landscape", {
            "relationship_id": rid, "hour_ms": hour, "evaluations": ev, "book_updates": bu, "opportunity_ms": opp,
            "best_profit": best, "min_gap_yes": yes[0], "med_gap_yes": yes[1], "n_gap_yes": yes[2],
            "min_gap_no": no[0], "med_gap_no": no[1], "n_gap_no": no[2]})
    store.record_universe(s2, UNIVERSE, T0 + 26 * H)  # the open session's last record
    store.close()

    catalog = data_dir / "apab.db"
    db = Database(catalog)
    db.upsert_events([Event("E1", "e1", "Event one", tags=("Politics", "Elections")),
                      Event("E2", "e2", "Event two", tags=("Sports",))])
    # The study counts only relationships verified or active NOW: the fixture's three all are.
    for rid, status in (("R1", RelationshipStatus.ACTIVE), ("R2", RelationshipStatus.VERIFIED),
                        ("R3", RelationshipStatus.VERIFIED)):
        db.save_relationship(Relationship(
            id=rid, kind=RelationshipKind.NEGRISK_PARTITION, title=rid, status=status,
            markets=[RelationshipMarket("a", f"{rid}-a"), RelationshipMarket("b", f"{rid}-b")],
            constraints=["at_most_one(a, b)"]))
    db.close()
    return obs, catalog


@pytest.fixture
def study(tmp_path):
    return build_study(tmp_path)


def by_key(rows, key="key"):
    return {r[key]: r for r in rows}


# ---------------------------------------------------------------------------------------- report


def test_report_coverage_subtracts_the_union_of_observation_gaps(study):
    obs, catalog = study
    cov = build_report(obs, catalog_path=catalog)["coverage"]
    assert cov["sessions"] == 2 and cov["open_sessions"] == 1
    assert cov["end_reasons"] == {"open (no end recorded)": 1, "stopped": 1}
    assert cov["observed_h"] == pytest.approx(25.0)  # 10 h + the open session up to its last record (15 h)
    # suspend 30 min + overload 1 h (the stall inside counts once); the two partial feed_down gaps
    # (3 and 1 of 30 connections down) take their share: 10 min x 3/30 + 1 h x 1/30 = 3 min
    assert cov["gap_h"] == pytest.approx(93 / 60) and cov["partial_lost_h"] == pytest.approx(3 / 60)
    assert cov["clean_h"] == pytest.approx(25.0 - 93 / 60)
    gaps = by_key(cov["gaps"], "kind")
    assert gaps["feed_down"]["gaps"] == 2 and gaps["feed_down"]["open_at_end"] == 1
    assert gaps["feed_down"]["hours"] == 0.0 and gaps["feed_down"]["partial_gaps"] == 2
    assert gaps["feed_down"]["partial_hours"] == pytest.approx(70 / 60)
    assert gaps["feed_down"]["partial_lost_hours"] == pytest.approx(3 / 60)
    assert gaps["sleep"]["suspends"] == 1 and gaps["sleep"]["stalls"] == 1
    assert gaps["overload"]["hours"] == pytest.approx(1.0)
    assert gaps["archive_drop"]["observation"] is False  # listed, not subtracted
    assert gaps["archive_drop"]["hours"] == pytest.approx(5 / 60)
    days = by_key(cov["days"], "day")
    assert days["2026-11-08"]["observed_h"] == pytest.approx(23.0)
    assert days["2026-11-08"]["clean_h"] == pytest.approx(23.0 - 91 / 60)
    assert days["2026-11-09"]["observed_h"] == pytest.approx(2.0) and days["2026-11-09"]["clean_h"] == pytest.approx(
        2 - 2 / 60)
    assert sum(d["clean_h"] for d in cov["days"]) == pytest.approx(cov["clean_h"])
    assert cov["universe"]["relationships"] == 3 and cov["universe"]["by_stratum"] == {"top": 1, "sample": 1, "ai": 1}


def test_report_windows_breakdowns_ladders_durations_and_gates(study):
    obs, catalog = study
    w = build_report(obs, catalog_path=catalog)["windows"]
    assert w["total"] == 5 and w["still_open"] == 1
    assert w["close_reasons"] == {"gone": 3, "stale": 1}
    assert w["linked_to_earlier_position"] == 1  # window 3 holds the basket of window 1's position
    per_day = by_key(w["per_day"], "day")
    assert per_day["2026-11-08"]["windows"] == 4 and per_day["2026-11-09"]["windows"] == 1
    assert per_day["2026-11-09"]["per_24h"] == pytest.approx(24 / (2 - 2 / 60))  # 1 window in 2 h less the
    # share (1/30 for 1 h) of the partial feed_down
    b = w["breakdowns"]
    stratum = by_key(b["stratum"])
    assert [r["key"] for r in b["stratum"]] == ["top", "sample", "ai"]
    assert (stratum["top"]["windows"], stratum["top"]["rel_hours"]) == (2, 1)
    assert (stratum["sample"]["windows"], stratum["sample"]["rel_hours"]) == (2, 2)
    assert stratum["sample"]["per_1k_rel_hours"] == pytest.approx(1000.0)
    assert stratum["top"]["strategy_ok_share"] == pytest.approx(0.5)
    assert {r["key"]: r["windows"] for r in b["k"]} == {"<=2": 1, "3-5": 2, "11-20": 2}
    assert {r["key"]: r["windows"] for r in b["liquidity"]} == {"1M+": 2, "1k-10k": 2, "unknown": 1}
    assert {r["key"]: r["windows"] for r in b["fees"]} == {"on": 2, "off": 1, "unknown": 2}
    # first tag: the event's own order; a window without one gets its relationship's catalog tag (window 5)
    tags = by_key(b["tag"])
    assert {k: r["windows"] for k, r in tags.items()} == {"Politics": 2, "Sports": 2, "Crypto": 1}
    assert tags["Sports"]["rel_hours"] == 2 and tags["Crypto"]["rel_hours"] == 1
    assert {r["key"]: r["windows"] for r in b["days_to_resolution"]} == {"<1 d": 1, "1-7 d": 1, "7-30 d": 2,
                                                                         "unknown": 1}
    lad = {x["budget"]: x for x in w["ladder"]}
    assert w["ladder_windows"] == 4
    assert lad[10]["windows"] == 2 and lad[10]["share"] == pytest.approx(0.5)
    assert lad[25]["windows"] == 3 and lad[25]["profit"]["p50"] == pytest.approx(0.5)
    assert lad[25]["profit"]["max"] == pytest.approx(1.0)
    assert lad[25]["best_profit_p50"] == pytest.approx(0.7)  # window 1's second ladder beat its first
    assert {x["budget"]: x["windows"] for x in w["min_capital"]} == {
        "10": 2, "25": 1, "no ladder recorded": 1, "no plan at any budget": 1}
    market = w["durations"]["market_closed"]  # 30 s, 0.4 s, 5 s
    assert market["n"] == 3 and market["p50_s"] == pytest.approx(5.0) and market["max_s"] == pytest.approx(30.0)
    assert market["share_at_least"] == {"0.25": 1.0, "1": pytest.approx(2 / 3), "5": pytest.approx(2 / 3), "60": 0.0}
    assert w["durations"]["all_closed"]["n"] == 4 and w["durations"]["all_closed"]["p50_s"] == pytest.approx(3.5)
    s = w["strategy"]
    assert (s["verdicts"], s["ok"], s["no_gate_failed"]) == (4, 2, 2)
    assert {g["gate"]: (g["windows"], g["only_gate"]) for g in s["gates"]} == {"min_roi": (2, 1), "min_profit": (1, 0)}
    assert {r["reason"] for r in s["reasons"]} == {"profit below min_profit", "roi below min_roi"}


def test_report_virtual_position_milestones(study):
    obs, catalog = study
    v = build_report(obs, catalog_path=catalog)["virtual_positions"]
    assert v["total"] == 3 and v["close_reasons"] == {"open": 1, "resolved": 1, "unloaded": 1}
    assert v["resolved"] == 1 and v["median_resolution_ms"] == 2 * H
    assert v["final_over_guaranteed"]["p50"] == pytest.approx(1.01)
    assert v["max_gain_share_p50"] == pytest.approx(2.6 / 3)
    m = by_key(v["milestones"], "milestone")

    def within(name):
        return tuple((m[name]["within"][h]["reached"], m[name]["within"][h]["eligible"]) for h in ("1 min", "1 h", "1 day"))

    assert within("break-even") == ((3, 3), (3, 3), (3, 3)) and m["break-even"]["median_ms"] == 500
    # 25 %: position 3 reaches it 20 h after opening, after the end of the data: not counted
    assert within("25%") == ((1, 3), (1, 2), (1, 1)) and m["25%"]["reached"] == 1
    assert within("75%") == ((0, 3), (1, 2), (1, 1))
    assert within("90%") == ((0, 3), (0, 2), (1, 1))
    assert within("full") == ((0, 3), (0, 2), (0, 0)) and m["full"]["within"]["1 day"]["share"] is None
    assert m["90%"]["before_resolution"] == {"reached": 1, "eligible": 1, "share": 1.0}
    assert m["full"]["before_resolution"]["share"] == 0.0
    assert "early resolutions" in v["note"]


def test_report_landscape_merges_restart_rows_and_lists_the_closest_hours(study):
    obs, catalog = study
    land = build_report(obs, catalog_path=catalog)["landscape"]
    assert (land["rows"], land["merged_rows"], land["rel_hours"]) == (5, 1, 4)
    assert land["evaluations"] == 230
    o = land["overall"]
    assert (o["with_gap"], o["negative"]) == (3, 1) and o["share_negative"] == pytest.approx(1 / 3)
    assert o["min"] == pytest.approx(-0.03) and o["p50"] == pytest.approx(0.001)
    assert land["gap_no"]["rel_hours"] == 3 and land["gap_yes"]["rel_hours"] == 1
    assert land["best_profit_max"] == pytest.approx(1.7)
    assert land["opportunity_hours"] == pytest.approx(37_400 / H)
    closest = land["closest"]
    assert [(c["relationship_id"], c["hour_ms"]) for c in closest] == [
        ("R1", T0 + 3 * H), ("R2", T0 + 12 * H), ("R2", T0 + 3 * H)]
    first = closest[0]
    assert first["side"] == "no" and first["gap_min"] == pytest.approx(-0.03)
    assert first["gap_med"] == pytest.approx(0.02)  # (0.01 x 100 + 0.04 x 50) / 150, below the YES median
    assert first["evaluations"] == 150 and first["tag"] == "Politics" and first["stratum"] == "top"
    groups = {dim: by_key(rows) for dim, rows in land["groups"].items()}
    assert groups["stratum"]["ai"]["with_gap"] == 0 and groups["stratum"]["top"]["negative"] == 1
    assert groups["tag"]["Crypto"]["rel_hours"] == 1  # no event: the tag of the relationship's window
    assert groups["k"]["11-20"]["p10"] == pytest.approx(0.0013)
    assert groups["liquidity"]["1k-10k"]["relationships"] == 1
    assert land["tag_source"].startswith("catalog")


def test_report_without_catalog_and_text_render(study, tmp_path):
    obs, _ = study
    rep = build_report(obs, catalog_path=tmp_path / "missing.db")
    assert "not found" in rep["landscape"]["tag_source"]
    assert by_key(rep["landscape"]["groups"]["tag"])["Crypto"]["rel_hours"] == 1  # windows still name it
    json.dumps(rep)  # JSON-ready
    con = Console(record=True, width=220)
    render_report(rep, con)
    text = con.export_text()
    for needle in ("5 opportunity windows", "gaps by kind", "archive only: not subtracted", "1 suspends, 1 event-loop",
                   "by first tag", "minimum capital", "blocking gates", "milestones", "closest relationship-hours",
                   "per UTC day", "early resolutions", "1 duplicate rows merged"):
        assert needle in text, needle


def test_report_range_filters_windows_positions_and_coverage(study):
    obs, catalog = study
    rep = build_report(obs, catalog_path=catalog, since_ms=T0 + 11 * H, until_ms=T0 + 24 * H)
    assert rep["windows"]["total"] == 1  # window 5 only
    assert rep["virtual_positions"]["total"] == 1
    assert rep["coverage"]["observed_h"] == pytest.approx(13.0)
    assert rep["coverage"]["gap_h"] == pytest.approx(1.0)  # the overload; the open feed_down starts later
    assert rep["landscape"]["rel_hours"] == 2  # R2 at 12 h and R3 at 14 h
    assert rep["range"]["end_ms"] == T0 + 24 * H


def test_report_with_zero_windows_is_the_near_miss_picture(tmp_path):
    store = ObservationStore(tmp_path / "observe.db")
    sid = store.start_session(apab_version="test", settings={}, started_ms=T0)
    store.record_universe(sid, UNIVERSE[:2], T0)
    for rid, gap in (("R1", 0.004), ("R2", 0.02)):
        store.insert("obs_landscape", {"relationship_id": rid, "hour_ms": T0, "evaluations": 10, "book_updates": 30,
                                       "opportunity_ms": 0, "min_gap_no": gap, "med_gap_no": gap * 2, "n_gap_no": 10})
    store.end_session(sid, ended_ms=T0 + H, reason="duration", counters={})
    store.close()
    rep = build_report(tmp_path / "observe.db")
    assert rep["windows"]["total"] == 0 and rep["virtual_positions"]["total"] == 0
    assert rep["windows"]["per_clean_hour"] == 0.0 and rep["windows"]["durations"]["all_closed"]["n"] == 0
    assert rep["landscape"]["closest"][0]["relationship_id"] == "R1"
    assert rep["landscape"]["groups"]["tag"][0]["key"] == "unknown"  # no catalog, no windows: no tag
    con = Console(record=True, width=200)
    render_report(rep, con)
    text = con.export_text()
    assert "0 opportunity windows" in text and "near-miss picture" in text
    assert "no opportunity windows in this range" in text and "no virtual positions" in text
    assert "hourly minimum gap by stratum" in text and "0.0040" in text


def test_report_on_an_empty_study_and_bad_files(tmp_path):
    store = ObservationStore(tmp_path / "observe.db")
    store.close()
    rep = build_report(tmp_path / "observe.db")
    assert rep["coverage"]["sessions"] == 0 and rep["windows"]["total"] == 0 and rep["landscape"]["rel_hours"] == 0
    render_report(rep, Console(record=True))
    with pytest.raises(StudyError, match="no observation database"):
        build_report(tmp_path / "nothing.db")
    other = tmp_path / "other.db"
    sqlite3.connect(other).execute("CREATE TABLE t (x)").connection.close()
    with pytest.raises(StudyError, match="not an observation database"):
        build_report(other)
    (tmp_path / "junk.db").write_bytes(b"not a database at all" * 100)
    with pytest.raises(StudyError):
        build_report(tmp_path / "junk.db")


def test_reading_never_writes_and_works_while_observe_writes(study):
    obs, catalog = study
    digest = hashlib.sha256(obs.read_bytes()).hexdigest()
    build_report(obs, catalog_path=catalog)
    replay(obs, ReplayParams())
    assert hashlib.sha256(obs.read_bytes()).hexdigest() == digest
    writer = ObservationStore(obs)  # observe running: WAL, a writer holding the file open
    writer.insert("obs_landscape", {"relationship_id": "R9", "hour_ms": T0 + 20 * H, "evaluations": 1})
    writer.flush()
    assert build_report(obs)["landscape"]["rel_hours"] == 5  # committed rows are visible
    writer.insert("obs_landscape", {"relationship_id": "R9", "hour_ms": T0 + 21 * H, "evaluations": 1})
    writer.flush()  # the reader is gone: nothing blocks the writer
    writer.close()


def test_parse_time():
    assert parse_time("2026-11-08") == T0
    assert parse_time("2026-11-08T03:00") == T0 + 3 * H
    assert parse_time("2026-11-08T03:00Z") == T0 + 3 * H
    assert parse_time("2026-11-08T05:00+02:00") == T0 + 3 * H
    assert parse_time(str(T0 + 5)) == T0 + 5
    with pytest.raises(ValueError, match="ISO 8601"):
        parse_time("yesterday")


# ---------------------------------------------------------------------------------------- export


def test_export_writes_one_csv_per_table_and_a_readme(study, tmp_path):
    obs, _ = study
    out = tmp_path / "export"
    written = export_tables(obs, out)
    tables = {w["table"]: w for w in written}
    assert set(tables) == {"obs_meta", "obs_sessions", "obs_universe", "obs_windows", "obs_samples", "obs_ladders",
                           "obs_vpositions", "obs_vp_marks", "obs_landscape", "obs_gaps", "market_info",
                           # panel and coverage (schema 3): exported like every other table
                           "obs_panel", "obs_panel_rates", "obs_coverage", "obs_rel_daily", "obs_landscape_daily",
                           # verification requests and ground truth (schema 5); load controller and sweep (schema 6)
                           "obs_verify_requests", "obs_rel_truth", "obs_controller", "obs_sweep",
                           # statistics (schema 7): panel rate history, verification sample rates
                           "obs_panel_rate_history", "obs_verify_sample_rates",
                           # the time resolution (schema 8)
                           "obs_eval_timing",
                           # the recording gaps (schema 9)
                           "obs_window_suspensions",
                           # worker processes (schemas 11 and 12)
                           "obs_assignment", "obs_worker_stats",
                           "obs_detail_days",  # (schema 13)
                               "obs_coverage_days"}  # (schema 14)
    assert tables["obs_windows"]["rows"] == 5 and tables["obs_landscape"]["rows"] == 5
    assert tables["obs_gaps"]["rows"] == 6 and tables["obs_vp_marks"]["rows"] == 0
    with (out / "obs_windows.csv").open(newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 5 and rows[0]["relationship_id"] == "R1"
    assert json.loads(rows[0]["traits"])["events"][0]["tags"] == ["Politics", "Elections"]
    assert rows[3]["closed_ms"] == ""  # NULL (window 4 is still open)
    with (out / "obs_vp_marks.csv").open(encoding="utf-8") as f:
        assert f.read().strip() == "vp_id,ts_ms,exit_value,sellable_fraction"
    readme = (out / "README.txt").read_text(encoding="utf-8")
    assert "epoch milliseconds" in readme
    for table, info in tables.items():
        assert f"{table}.csv - {info['rows']} rows" in readme
    assert "ms_to_breakeven" in readme and "ms from opening to exit value >= entry cost" in readme
    assert "two rows can exist for one relationship-hour" in readme
    export_tables(obs, out)  # again: files replaced, not appended
    with (out / "obs_windows.csv").open(newline="", encoding="utf-8") as f:
        assert len(list(csv.DictReader(f))) == 5


# ---------------------------------------------------------------------------------------- replay

L3 = [(10, 9.8, 10.0), (25, 24.5, 25.0), (50, 49.0, 50.0)]


def replay_db(tmp_path, wins, vps=(), marks=(), *, end=T0 + 10 * H, name="replay.db") -> Path:
    """Windows {id, rid, opened, closed?, ladder? | ladders?, deadline?, vp?, stratum?, k?}; positions
    {id, opened, window?, entry?, payout?, ms?, resolved?, final?, closed?, reason?}; marks (vp, ts, value)."""
    path = tmp_path / name
    store = ObservationStore(path)
    sid = store.start_session(apab_version="test", settings={}, started_ms=T0)
    for w in wins:
        closed = w.get("closed")
        store.insert("obs_windows", {
            "id": w["id"], "session_id": sid, "relationship_id": w["rid"], "stratum": w.get("stratum", "top"),
            "k": w.get("k", 3), "opened_ms": w["opened"], "last_seen_ms": closed or w["opened"], "closed_ms": closed,
            "close_reason": "gone" if closed else None, "deadline_ms": w.get("deadline"), "vp_id": w.get("vp")})
        ladders = w.get("ladders", [(w["opened"], w["ladder"])] if w.get("ladder") else [])
        for ts, entries in ladders:
            store.insert("obs_ladders", {"window_id": w["id"], "ts_ms": ts, "ladder": ladder(entries)})
    for v in vps:
        resolved = v.get("resolved")
        row = {"id": v["id"], "session_id": sid, "relationship_id": v.get("rid", "R"), "opened_ms": v["opened"],
               "window_id": v.get("window"), "entry_cost": v.get("entry", 97.0),
               "guaranteed_payout": v.get("payout", 100.0), "resolved_ms": resolved, "final_payout": v.get("final"),
               "closed_ms": v.get("closed", resolved), "close_reason": v.get("reason", "resolved" if resolved else None)}
        for key, ms in v.get("ms", {}).items():
            row[f"ms_to_{key}"] = ms
        store.insert("obs_vpositions", row)
    for vp_id, ts, value in marks:
        store.insert("obs_vp_marks", {"vp_id": vp_id, "ts_ms": ts, "exit_value": value, "sellable_fraction": 1.0})
    store.end_session(sid, ended_ms=end, reason="stopped", counters={})
    store.close()
    return path


def taken(result, rule):
    return [t["window_id"] for t in result["rules"][rule]["trade_list"]]


def test_replay_rules_pick_among_the_windows_decided_together(tmp_path):
    # two windows 200 ms apart in one second: both known at the first one's decision (opened + 500 ms)
    db = replay_db(tmp_path, [
        {"id": 1, "rid": "R1", "opened": T0 + 100, "closed": T0 + MIN, "deadline": T0 + 2 * D,
         "ladder": [(10, 9.8, 10.0), (25, 24.5, 25.0)]},  # profit 0.5, roi 2.0 %, 2 days
        {"id": 2, "rid": "R2", "opened": T0 + 300, "closed": T0 + MIN, "deadline": T0 + 100 * D, "stratum": "sample",
         "ladder": [(10, 9.9, 10.0), (25, 24.0, 25.0)]},  # profit 1.0, roi 4.2 %, 100 days
    ])
    res = replay(db, ReplayParams(capital=30, per_trade=25, delay_ms=500), rules=RULES)
    assert {rule: taken(res, rule) for rule in RULES} == {
        "first": [1], "profit": [2], "roi": [2], "annualized": [1], "fastest": [1]}
    for rule in RULES:
        r = res["rules"][rule]
        assert (r["trades"], r["missed_capital"], r["still_locked"], r["still_locked_no_vp"]) == (1, 1, 1, 1)
        assert r["realized_pnl"] == 0.0
    assert res["rules"]["profit"]["locked_pnl"] == pytest.approx(1.0)
    assert res["rules"]["first"]["locked_pnl"] == pytest.approx(0.5)
    assert res["rules"]["first"]["trade_list"][0]["budget"] == 25
    assert res["rules"]["first"]["trade_list"][0]["filled_ms"] == T0 + 600


def test_replay_fastest_uses_the_milestone_history_of_the_same_stratum_and_k(tmp_path):
    db = replay_db(tmp_path, [
        {"id": 10, "rid": "R10", "opened": T0, "closed": T0 + 500, "vp": 10},  # history (no ladder: never traded)
        {"id": 11, "rid": "R11", "opened": T0 + S, "closed": T0 + 1_500, "vp": 11, "stratum": "sample", "k": 12},
        {"id": 1, "rid": "R1", "opened": T0 + 2 * H + 100, "closed": T0 + 3 * H, "ladder": [(25, 24.5, 25.0)]},
        {"id": 2, "rid": "R2", "opened": T0 + 2 * H + 200, "closed": T0 + 3 * H, "stratum": "sample", "k": 12,
         "ladder": [(25, 24.0, 25.0)]},
    ], vps=[{"id": 10, "opened": T0, "window": 10, "ms": {"90": MIN}},
            {"id": 11, "opened": T0 + S, "window": 11, "ms": {"90": H}}])
    params = ReplayParams(capital=30, per_trade=25, delay_ms=500, exit_at=0.9)
    res = replay(db, params, rules=("fastest", "profit"))
    assert taken(res, "fastest") == [1]  # top / k 3 positions reached 90 % in 1 min, sample / k 12 in 1 h
    assert taken(res, "profit") == [2]
    assert res["rules"]["fastest"]["no_plan"] == 2


def test_replay_fastest_ignores_milestones_reached_after_the_decision(tmp_path):
    t = T0 + H + 600  # the decision: window 1 opened + 500 ms
    db = replay_db(tmp_path, [
        {"id": 20, "rid": "R20", "opened": T0 + H - 10 * MIN, "closed": T0 + H - 9 * MIN, "vp": 20},
        {"id": 21, "rid": "R21", "opened": T0 + H - 2 * S, "closed": T0 + H - S, "vp": 21, "stratum": "sample", "k": 12},
        {"id": 22, "rid": "R22", "opened": T0 + H - 10 * MIN + 5 * S, "closed": T0 + H - 9 * MIN, "vp": 22,
         "stratum": "sample", "k": 12},
        {"id": 1, "rid": "R1", "opened": T0 + H + 100, "closed": T0 + 2 * H, "ladder": [(25, 24.5, 25.0)]},
        {"id": 2, "rid": "R2", "opened": T0 + H + 200, "closed": T0 + 2 * H, "stratum": "sample", "k": 12,
         "ladder": [(25, 24.5, 25.0)]},
    ], vps=[
        {"id": 20, "opened": T0 + H - 10 * MIN, "window": 20, "ms": {"90": 5 * MIN}},  # known at t
        {"id": 21, "opened": T0 + H - 2 * S, "window": 21, "ms": {"90": 3 * S}},  # reached at t + 400 ms: unknown
        {"id": 22, "opened": T0 + H - 10 * MIN + 5 * S, "window": 22, "ms": {"90": 20 * MIN}},  # reached later
    ])
    assert t < T0 + H - 2 * S + 3 * S  # position 21 reaches 90 % after the decision
    res = replay(db, ReplayParams(capital=30, per_trade=25, delay_ms=500, exit_at=0.9), rules=("fastest",))
    # At t both groups' median is 5 min (sample has no event yet: all positions); a tie goes to the first
    # arrival. Using position 21's 3-second milestone (recorded after t) would pick window 2.
    assert taken(res, "fastest") == [1]


def test_replay_decisions_only_see_data_recorded_before_them(tmp_path):
    db = replay_db(tmp_path, [
        {"id": 1, "rid": "R1", "opened": T0 + 100, "closed": T0 + MIN, "ladder": [(25, 24.5, 25.0)]},  # profit 0.5
        {"id": 2, "rid": "R2", "opened": T0 + 300, "closed": T0 + MIN, "ladders": [
            (T0 + 300, [(25, 24.8, 25.0)]),  # profit 0.2 when decided ...
            (T0 + 5 * S, [(25, 20.0, 25.0)])]},  # ... 5.0 recorded later
        {"id": 3, "rid": "R3", "opened": T0 + 800, "closed": T0 + MIN, "ladder": [(25, 15.0, 25.0)]},  # same second,
    ])  # but it opens after the first decision (T0 + 600)
    res = replay(db, ReplayParams(capital=25, per_trade=25, delay_ms=500), rules=("profit",), keep_log=True)
    r = res["rules"]["profit"]
    assert taken(res, "profit") == [1]
    assert r["missed_capital"] == 2
    decided = [(e["t"], e["window_id"], e["action"]) for e in r["log"] if e["action"] != "filled"]
    assert decided == [(T0 + 600, 1, "ordered"), (T0 + 600, 2, "missed_capital"), (T0 + 1_300, 3, "missed_capital")]


def random_study(tmp_path, seed=7) -> Path:
    rng = random.Random(seed)
    wins, vps, marks = [], [], []
    last_vp: dict[str, int] = {}
    t = T0
    for i in range(1, 91):
        t += rng.choice([150, 300, 450, 900, 2_500, 40_000, 200_000])
        rid = f"R{rng.randrange(10)}"
        stratum, k = rng.choice([("top", 3), ("top", 8), ("sample", 12)])
        closed = t + rng.choice([200, 600, 3_000, 90_000, 900_000])
        entries = [(25, round(24.9 - rng.random(), 4), 25.0), (50, round(49.8 - 2 * rng.random(), 4), 50.0)]
        if rng.random() < 0.6:
            entries.insert(0, (10, round(9.97 - 0.3 * rng.random(), 4), 10.0))
        ladders = [(t, entries)]
        if closed - t > 30_000:
            ladders.append((t + 30_000, [(b, round(c - 0.1, 4), p) for b, c, p in entries]))
        vp = None
        if rid in last_vp and rng.random() < 0.3:
            vp = last_vp[rid]
        elif rng.random() < 0.7:
            vp = last_vp[rid] = i
            ms = {key: rng.choice([None, 800, 4_000, 120_000, 2 * H]) for key in ("50", "90")}
            resolved = rng.choice([None, None, t + 30 * MIN, t + 3 * H])
            vps.append({"id": i, "opened": t, "window": i, "ms": ms, "resolved": resolved,
                        "final": rng.choice([100.0, 101.0, 103.0]) if resolved else None})
            for _ in range(rng.randrange(6)):
                marks.append((i, t + rng.randrange(1, 4 * H), 97.0 + 3.5 * rng.random()))
        wins.append({"id": i, "rid": rid, "opened": t, "closed": closed, "ladders": ladders, "vp": vp,
                     "stratum": stratum, "k": k, "deadline": rng.choice([None, t + D, t + 40 * D])})
    return replay_db(tmp_path, wins, vps, marks, end=T0 + 6 * H, name=f"random{seed}.db")


@pytest.mark.parametrize("exit_at", [None, 0.5])
def test_replay_no_look_ahead_a_run_cut_at_any_time_decides_the_same_before_it(tmp_path, exit_at):
    db = random_study(tmp_path)
    params = ReplayParams(capital=60, per_trade=25, delay_ms=700, exit_at=exit_at)
    full = replay(db, params, keep_log=True)
    assert sum(full["rules"]["first"][k] for k in ("trades", "missed_capital", "missed_delay", "missed_busy")) > 20
    # fixed cuts, and cuts just after decisions (their windows' later ladders and milestones fall after it)
    decisions = [e["t"] for e in full["rules"]["first"]["log"] if e["action"] == "ordered"]
    cuts = [T0 + 20 * MIN, T0 + H, T0 + 150 * MIN] + [d + params.delay_ms + 1 for d in decisions[:48:4]]
    for cut in cuts:
        part = replay(db, params, until_ms=cut, keep_log=True)
        assert part["end_ms"] == cut
        for rule in RULES:
            before = [e for e in full["rules"][rule]["log"] if e["t"] < cut - params.delay_ms]
            assert before, rule
            assert [e for e in part["rules"][rule]["log"] if e["t"] < cut - params.delay_ms] == before, (rule, cut)


def test_replay_exit_at_returns_capital_at_the_milestone(tmp_path):
    db = replay_db(tmp_path, [
        {"id": 1, "rid": "R1", "opened": T0 + 100, "closed": T0 + 10 * MIN, "ladder": [(25, 24.5, 25.0)], "vp": 1},
        {"id": 2, "rid": "R2", "opened": T0 + MIN, "closed": T0 + 10 * MIN, "ladder": [(25, 24.0, 25.0)], "vp": 2},
    ], vps=[{"id": 1, "opened": T0 + 100, "window": 1, "entry": 98.0, "ms": {"50": 5 * S, "90": 10 * S}},
            {"id": 2, "opened": T0 + MIN, "window": 2}])
    hold = replay(db, ReplayParams(capital=25, per_trade=25, delay_ms=500), rules=("first",))["rules"]["first"]
    assert (hold["trades"], hold["missed_capital"], hold["still_locked"]) == (1, 1, 1)
    assert hold["locked_pnl"] == pytest.approx(0.5) and hold["realized_pnl"] == 0.0
    sold = replay(db, ReplayParams(capital=25, per_trade=25, delay_ms=500, exit_at=0.9),
                  rules=("first",))["rules"]["first"]
    assert (sold["trades"], sold["exits_early"], sold["missed_capital"], sold["still_locked"]) == (2, 1, 0, 1)
    assert sold["realized_pnl"] == pytest.approx(0.45)  # 0.9 of the 0.5 locked
    assert sold["trade_list"][0]["returned_ms"] == T0 + 100 + 10 * S
    assert sold["end_capital"] == pytest.approx(25.45) and sold["locked_pnl"] == pytest.approx(1.0)


def test_replay_resolution_returns_the_recorded_final_payout(tmp_path):
    db = replay_db(tmp_path, [
        {"id": 1, "rid": "R1", "opened": T0 + 100, "closed": T0 + MIN, "ladder": [(25, 24.5, 25.0)], "vp": 1},
        {"id": 2, "rid": "R2", "opened": T0 + 2 * H, "closed": T0 + 3 * H, "ladder": [(25, 24.0, 25.0)]},
    ], vps=[{"id": 1, "opened": T0 + 100, "window": 1, "resolved": T0 + H, "final": 102.0}])
    r = replay(db, ReplayParams(capital=25, per_trade=25, delay_ms=500, exit_at=0.9),
               rules=("first",))["rules"]["first"]
    assert (r["trades"], r["resolved"], r["exits_early"], r["still_locked"], r["still_locked_no_vp"]) == (2, 1, 0, 1, 1)
    assert r["realized_pnl"] == pytest.approx(25 * 1.02 - 24.5)
    assert r["mean_hold_h"] == pytest.approx((H - 600) / H)
    # cut before the resolution: the position is still locked at the end
    cut = replay(db, ReplayParams(capital=25, per_trade=25), rules=("first",),
                 until_ms=T0 + 30 * MIN)["rules"]["first"]
    assert (cut["trades"], cut["resolved"], cut["still_locked"], cut["realized_pnl"]) == (1, 0, 1, 0.0)
    assert cut["locked_capital"] == pytest.approx(24.5)


def test_replay_delay_misses_windows_that_close_before_the_fill(tmp_path):
    db = replay_db(tmp_path, [
        {"id": 1, "rid": "R1", "opened": T0 + 100, "closed": T0 + 400, "ladder": [(10, 9.8, 10.0)]},  # 300 ms
        {"id": 2, "rid": "R2", "opened": T0 + 5 * S, "closed": T0 + MIN, "ladder": [(10, 9.8, 10.0)]},
    ])
    slow = replay(db, ReplayParams(capital=10, per_trade=10, delay_ms=500), rules=("first",))["rules"]["first"]
    assert (slow["missed_delay"], slow["trades"], slow["missed_capital"]) == (1, 1, 0)  # capital came back
    assert taken({"rules": {"first": slow}}, "first") == [2]
    fast = replay(db, ReplayParams(capital=10, per_trade=10, delay_ms=200), rules=("first",))["rules"]["first"]
    assert (fast["missed_delay"], fast["trades"], fast["missed_capital"]) == (0, 1, 1)
    assert fast["trade_list"][0]["window_id"] == 1 and fast["trade_list"][0]["filled_ms"] == T0 + 300


def test_replay_capital_and_size_limits(tmp_path):
    db = replay_db(tmp_path, [
        {"id": 1, "rid": "R1", "opened": T0 + S, "closed": T0 + 6 * S, "ladder": L3},
        {"id": 2, "rid": "R2", "opened": T0 + 3 * S, "closed": T0 + H, "ladder": L3},
        {"id": 3, "rid": "R3", "opened": T0 + 5 * S, "closed": T0 + H, "ladder": L3},
        {"id": 4, "rid": "R1", "opened": T0 + 7 * S, "closed": T0 + H, "ladder": L3},  # R1 still held
        {"id": 5, "rid": "R5", "opened": T0 + 9 * S, "closed": T0 + H, "ladder": [(100, 98.0, 100.0)]},
        {"id": 6, "rid": "R6", "opened": T0 + 11 * S, "closed": T0 + H, "ladder": [(10, None, None)]},
        {"id": 7, "rid": "R7", "opened": T0 + 10 * H - 200, "closed": T0 + 11 * H, "ladder": L3},  # after the end
    ])
    r = replay(db, ReplayParams(capital=40, per_trade=30, delay_ms=500), rules=("first",))["rules"]["first"]
    assert [(t["window_id"], t["budget"], t["cost"]) for t in r["trade_list"]] == [(1, 25, 24.5), (2, 10, 9.8)]
    assert (r["missed_capital"], r["missed_busy"], r["missed_size"], r["no_plan"], r["beyond_end"]) == (1, 1, 1, 1, 1)
    assert r["windows"] == 7
    assert r["locked_capital"] == pytest.approx(34.3) and r["locked_pnl"] == pytest.approx(0.7)
    span = 10 * H
    expected = (24.5 * (span - 1_500) + 9.8 * (span - 3_500)) / (40 * span)
    assert r["capital_utilization"] == pytest.approx(expected)


def test_replay_window_linked_to_an_earlier_position_exits_on_its_marks(tmp_path):
    db = replay_db(tmp_path, [
        {"id": 1, "rid": "R1", "opened": T0 + 100, "closed": T0 + S, "ladder": [(25, 24.5, 25.0)], "vp": 1},
        {"id": 2, "rid": "R1", "opened": T0 + MIN, "closed": T0 + 2 * MIN, "ladder": [(25, 24.0, 25.0)], "vp": 1},
    ], vps=[{"id": 1, "opened": T0 + 100, "window": 1, "entry": 98.0, "ms": {"50": 5 * S}}],
        marks=[(1, T0 + 5 * S, 99.0), (1, T0 + 70 * S, 97.9), (1, T0 + 80 * S, 98.0), (1, T0 + 90 * S, 99.5)])
    r = replay(db, ReplayParams(capital=100, per_trade=25, delay_ms=500, exit_at=0.5),
               rules=("first",))["rules"]["first"]
    assert r["exits_early"] == 2 and r["missed_busy"] == 0
    first, second = r["trade_list"]
    assert first["returned_ms"] == T0 + 100 + 5 * S  # its own position's milestone
    # the linked window's target, in position units: (24.0 + 0.5 x 1.0) x 100 / 25 = 98.0; the 99.0
    # mark came before its fill
    assert second["returned_ms"] == T0 + 80 * S
    assert r["realized_pnl"] == pytest.approx(0.25 + 0.5)


def test_replay_parameters_and_output(tmp_path, study):
    obs, _ = study
    for bad, match in ((ReplayParams(capital=0), "capital"), (ReplayParams(per_trade=-1), "per-trade"),
                       (ReplayParams(delay_ms=-5), "delay"), (ReplayParams(exit_at=0.8), "exit-at")):
        with pytest.raises(ValueError, match=match):
            replay(obs, bad)
    with pytest.raises(ValueError, match="unknown rule"):
        replay(obs, ReplayParams(), rules=("best",))
    res = replay(obs, ReplayParams(capital=100, per_trade=25, exit_at=1.0))
    json.dumps(res)
    assert set(res["rules"]) == set(RULES) and res["windows"] == 5
    con = Console(record=True, width=200)
    render_replay(res, con)
    text = con.export_text()
    assert "replay by rule" in text and "missed for capital" in text and "annualized" in text
    assert "sell at 1 of the locked profit" in text
