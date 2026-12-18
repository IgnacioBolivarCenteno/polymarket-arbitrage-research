"""``apab study economics``: what the recorded windows are worth to a trader (read-only).

The fixture's figures are worked out by hand in the comments; the tests pin them."""

import hashlib
import json
import math
import random
import sqlite3

import pytest
from test_v1c_judge_study import DAY, T0, UID, _verdict

from apab.observe import detail
from apab.observe import economics_study as es
from apab.observe.economics_study import (
    Cand,
    Marks,
    SimParams,
    binomial_upper,
    capacity,
    economics_study,
    format_economics,
    km_quantiles,
    parse_band,
    parse_exits,
    parse_floats,
    quantiles,
    simulate,
)
from apab.observe.store import ObservationStore
from apab.observe.verify_requests import UID_KEY
from apab.storage.db import Database

SETTINGS = {"observe": {"ladder_usd": [10.0, 100.0, 1000.0], "probe_budget_usd": 1000.0, "vp_budget_usd": 100.0}}
SINCE, UNTIL = T0, T0 + 2 * DAY  # a 2-day period: x 15 to a month
H = 3_600_000
D2 = 2 * H  # the settle delay D when nothing can be measured (the fixture's only resolution is before its deadline)


def _ladder(*plans):
    """[(budget, cost, payout) or (budget, None, None)] -> obs_ladders entries."""
    return [{"budget": b, "cost": c, "payout": p, "profit": None if c is None else round(p - c, 6),
             "roi": None if c is None else round((p - c) / c, 6), "legs": 2 if c else 0} for b, c, p in plans]


def _win(store, wid, rid, opened, last_seen, *, cost, payout, peak=None, peak_roi=None, closed=True, deadline_days=10,
         basket="t1,t2", vp_id=None, traits=None, ladder=None, reason="gone"):
    profit = payout - cost
    store.insert("obs_windows", {
        "id": wid, "session_id": 1, "relationship_id": rid, "kind": "implication", "stratum": "s", "k": 2,
        "opened_ms": opened, "last_seen_ms": last_seen, "closed_ms": last_seen if closed else None,
        "close_reason": reason if closed else None, "basket_sig": basket,
        "deadline_ms": opened + deadline_days * DAY if deadline_days is not None else None,
        "open_cost": cost, "open_payout": payout, "open_profit": profit, "open_roi": profit / cost,
        "open_edge": profit / payout, "peak_profit": profit if peak is None else peak,
        "peak_roi": profit / cost if peak_roi is None else peak_roi, "peak_ms": opened,
        "tw_profit": profit, "profit_usd_s": profit * (last_seen - opened) / 1000, "observed_ms": last_seen - opened,
        "vp_id": vp_id, "traits": traits})
    if ladder is not None:
        store.insert("obs_ladders", {"window_id": wid, "ts_ms": opened, "ladder": _ladder(*ladder)})


def _vp(store, vid, rid, wid, opened, *, cost=100.0, payout=102.0, ms=None, resolved=None, final=None, deadline_days=10):
    ms = ms or {}
    store.insert("obs_vpositions", {
        "id": vid, "session_id": 1, "relationship_id": rid, "basket_sig": "x", "opened_ms": opened, "window_id": wid,
        "holdings": {}, "entry_cost": cost, "guaranteed_payout": payout, "deadline_ms": opened + deadline_days * DAY,
        **{c: ms.get(x) for x, c in es.MILESTONES.items()},
        "closed_ms": resolved, "close_reason": "resolved" if resolved else None, "final_payout": final,
        "resolved_ms": resolved})


def build(tmp_path, *, truth=True, vps=True, ladders=True, verdicts=True):
    """va (valid, event E1): w1 [T0, +60 s] cost 1000 -> 1020 (roi 2 %, peak 30), basket t1,t2, vp 1;
    w2 [+120 s, +130 s] cost 100 -> 101 (1 %), same basket, no vp.  vb (valid, event E1): w3 [+30 s,
    +90 s, still open] cost 500 -> 525 (5 %), basket t3, vp 2.  inv (invalid): w4 [+40 s, +100 s] cost
    100 -> 200 (100 %), basket t1,t9 (one opportunity with w1).  un (not judged): w5 the next day,
    10 -> 10.05 (0.5 %), no ladder."""
    obs = tmp_path / "observe.db"
    store = ObservationStore(obs)
    store.conn.execute("INSERT OR REPLACE INTO obs_meta (key, value) VALUES (?, ?)", (UID_KEY, UID))
    store.insert("obs_sessions", {"id": 1, "started_ms": T0 - DAY, "settings": SETTINGS})
    for rid, st, ev in (("va", "pair|llm_4of4|10k+", "E1"), ("vb", "pair|code|10k+", "E1"),
                        ("inv", "pair|llm_4of4|10k+", "E2"), ("un", "ladder|code|<1k", "E3")):
        store.insert("obs_panel", {"relationship_id": rid, "stratum": st, "u": 0.1, "panel_key": rid,
                                   "first_ms": T0 - DAY, "session_id": 1})
        store.insert("obs_universe", {"session_id": 1, "relationship_id": rid, "kind": "implication", "stratum": st,
                                      "event_id": ev, "loaded_ms": T0 - DAY, "provenance": st.split("|")[1]})
    lad = ladders
    _win(store, 1, "va", T0, T0 + 60_000, cost=1000.0, payout=1020.0, peak=30.0, vp_id=1 if vps else None,
         traits={"legs": {"alias": ["A", "B"], "outcome": ["YES", "YES"], "shares": [1020.0, 1020.0]}},
         ladder=[(10, 10.0, 10.3), (100, 100.0, 102.0), (1000, 1000.0, 1020.0)] if lad else None)
    _win(store, 2, "va", T0 + 120_000, T0 + 130_000, cost=100.0, payout=101.0,
         ladder=[(10, 10.0, 10.1), (100, 100.0, 101.0), (1000, None, None)] if lad else None)
    _win(store, 3, "vb", T0 + 30_000, T0 + 90_000, cost=500.0, payout=525.0, closed=False, deadline_days=30,
         basket="t3", vp_id=2 if vps else None,
         traits={"legs": {"alias": ["A", "B"], "outcome": ["NO", "NO"], "shares": [250.0, 250.0]}},
         ladder=[(10, 10.0, 10.5), (100, 100.0, 105.0), (1000, 500.0, 525.0)] if lad else None)
    _win(store, 4, "inv", T0 + 40_000, T0 + 100_000, cost=100.0, payout=200.0, basket="t1,t9",
         ladder=[(10, 10.0, 20.0), (100, 100.0, 200.0), (1000, None, None)] if lad else None)
    _win(store, 5, "un", T0 + DAY, T0 + DAY + 1000, cost=10.0, payout=10.05, basket="t5")
    if vps:
        _vp(store, 1, "va", 1, T0, ms={0.0: 2000, 0.25: 10_000, 0.5: 20_000})
        _vp(store, 2, "vb", 3, T0 + 30_000, payout=105.0, resolved=T0 + DAY, final=50.0, deadline_days=30)
        for ts, v in ((T0, 99.0), (T0 + 3000, 100.1), (T0 + 8000, 100.3), (T0 + 20_000, 101.0)):
            store.insert("obs_vp_marks", {"vp_id": 1, "ts_ms": ts, "exit_value": v, "sellable_fraction": 1.0})
        store.insert("obs_vp_marks", {"vp_id": 2, "ts_ms": T0 + DAY + 5, "exit_value": 50.0, "sellable_fraction": 1.0})
    if ladders:  # (the table's largest rowid never leaves with a file)
        store.insert("obs_ladders", {"window_id": 5, "ts_ms": T0 + DAY + 5, "ladder": []})
    if truth:
        for rid, state, out in (
                ("va", "held", {"c1": {"alias": "A", "yes": 1.0, "no": 0.0}, "c2": {"alias": "B", "yes": 0.0, "no": 1.0}}),
                ("vb", "violated", {"c1": {"alias": "A", "yes": 1.0, "no": 0.0},
                                    "c2": {"alias": "B", "yes": 0.0, "no": 1.0}}),
                ("inv", "held", {})):
            store.insert("obs_rel_truth", {"rid": rid, "state": state, "resolved_members": 2, "total_members": 2,
                                           "outcomes": out})
    store.flush()
    store.close()
    cat = tmp_path / "apab.db"
    db = Database(cat)
    if verdicts:
        db.save_verification_results([
            _verdict("va", 1, "valid", picked=T0 + 1000, done=T0 + 2000),
            _verdict("vb", 2, "valid", picked=T0 + 1000, done=T0 + 2000),
            _verdict("inv", 3, "invalid", picked=T0 + 1000, done=T0 + 2000),
        ])
    db.close()
    return obs, cat


def study(obs, cat, **kw):
    kw.setdefault("since_ms", SINCE)
    kw.setdefault("until_ms", UNTIL)
    return economics_study(obs, cat, **kw)


# ------------------------------------------------------------------------------- pure functions
def test_parsers_and_small_statistics():
    assert parse_floats("0.02, 0.01,0.02", (), "x") == [0.01, 0.02]
    assert parse_floats(None, (1.0,), "x") == [1.0]
    assert parse_floats("1000,inf", (), "k", allow_inf=True)[-1] == math.inf
    with pytest.raises(ValueError):
        parse_floats("inf", (), "x")
    with pytest.raises(ValueError):
        parse_floats("-1", (), "x")
    assert parse_band("0.005:0.1") == (0.005, 0.1) and parse_band("0.01:") == (0.01, math.inf)
    with pytest.raises(ValueError):
        parse_band("0.1:0.05")
    assert parse_exits("hold, narrow:0.5,hold") == [("hold", None), ("narrow", 0.5)]
    with pytest.raises(ValueError):
        parse_exits("sell")
    # nearest rank: of 1..10, p25 is the 3rd value, p50 the 5th, p99 and max the 10th
    q = quantiles([float(i) for i in range(10, 0, -1)])
    assert (q["p25"], q["p50"], q["p99"], q["max"], q["p1"]) == (3.0, 5.0, 10.0, 10.0, 1.0)
    # Kaplan-Meier: 10 (event), 60 (event), 60 (censored): S = 2/3 after 10, 1/3 after 60
    km = km_quantiles([(60.0, True), (10.0, False), (60.0, False)])
    assert km["p25"] == 10.0 and km["p50"] == 60.0
    assert km_quantiles([(5.0, True), (6.0, True)])["p50"] is None  # all censored: unknown
    rng = random.Random(2)  # the split form the study uses (no tuple per window) gives the same
    xs = [(float(rng.randint(1, 30)), rng.random() < 0.3) for _ in range(500)]
    assert es.km_split(sorted(t for t, c in xs if not c), sorted(t for t, c in xs if c)) == km_quantiles(xs)
    # one-sided Clopper-Pearson: 1 of 2 -> 1 - p^2 = 0.05; 0 of n -> 1 - 0.05^(1/n)
    assert binomial_upper(1, 2) == pytest.approx(math.sqrt(0.95), abs=1e-5)
    assert binomial_upper(0, 10) == pytest.approx(1 - 0.05 ** 0.1, abs=1e-5)
    assert binomial_upper(0, 0) is None
    # capacity: the largest budget whose return is >= the floor, its cost, the next budget
    plans = ((10, 10.0, 10.3), (100, 100.0, 102.0), (1000, 1000.0, 1015.0))
    assert capacity(plans, 0.02, (10, 100, 1000)) == (100, 100.0, 1000)
    assert capacity(plans, 0.01, (10, 100, 1000)) == (1000, 1000.0, None)  # the top budget: open-ended
    assert capacity(plans, 0.05, (10, 100, 1000)) == (0.0, 0.0, 10)


# ------------------------------------------------------------------------------- parts 1-3
def test_counts_sums_and_opportunities(tmp_path):
    obs, cat = build(tmp_path)
    s = study(obs, cat)
    p1 = s["part1"]
    assert (p1["windows"], p1["relationships"]) == (5, 4)
    # w1 and w4 share token t1 and overlap in time: one opportunity, won by w4 (peak 100): invalid
    assert p1["opportunities"] == 4
    assert p1["by_class"]["valid"] == {"windows": 3, "relationships": 2, "opportunities": 2}
    assert p1["by_class"]["invalid"] == {"windows": 1, "relationships": 1, "opportunities": 1}
    day0, day1 = sorted(p1["by_day"])
    assert p1["by_day"][day0]["valid"] == {"windows": 3, "relationships": 2, "opportunities": 2}
    assert p1["by_day"][day1] == {"not_judged": {"windows": 1, "relationships": 1, "opportunities": 1}}
    p2 = s["part2"]
    assert p2["every_window"]["valid"]["open_profit"] == pytest.approx(46.0)  # 20 + 1 + 25
    assert p2["every_window"]["valid"]["peak_profit"] == pytest.approx(56.0)  # 30 + 1 + 25
    assert p2["each_relationship_once_at_its_best"]["valid"] == {"open_profit": 45.0, "peak_profit": 55.0}
    assert p2["each_opportunity_once"]["valid"] == {"open_profit": 26.0, "peak_profit": 26.0}  # w2 + w3
    assert p2["each_opportunity_once"]["invalid"]["peak_profit"] == 100.0


def test_distributions_and_capacity(tmp_path):
    obs, cat = build(tmp_path)
    s = study(obs, cat)
    p3 = s["part3"]
    roi = p3["valid"]["per_window"]["open_roi"]
    assert roi["n"] == 3 and roi["quantiles"]["p50"] == 0.02 and roi["quantiles"]["max"] == 0.05
    assert roi["histogram"]["1-2%"] == 1 and roi["histogram"]["2-5%"] == 1 and roi["histogram"]["5-10%"] == 1
    # per relationship: va's window with the largest peak is w1 (2 %), vb's w3 (5 %)
    assert p3["valid"]["per_relationship"]["open_roi"]["quantiles"]["p50"] == 0.02
    assert p3["valid"]["ladders_per_window"]["profit@1000"]["missing"] == 1  # w2 had no plan at 1000
    # floor 2 %: w1 -> 1000 (cost 1000, top budget), w2 -> none (next: 10), w3 -> 1000 (cost 500, top)
    c2 = p3["capacity"]["by_class"]["valid"]["0.02"]
    assert c2 == {"sum_cost": 1500.0, "sum_next_budget": 10.0, "windows_at_top_budget": 2}
    # floor 1 %: w2 -> 100 (cost 100; 1000 had no plan): 1000 + 100 + 500
    assert p3["capacity"]["by_class"]["valid"]["0.01"]["sum_cost"] == 1600.0
    assert p3["capacity"]["windows_without_ladder"] == {"not_judged": 1}  # w5
    assert p3["valid"]["ladders_per_window"]["capacity@0.02"]["quantiles"]["p50"] == 500.0  # costs 1000, 0, 500


# ------------------------------------------------------------------------------- part 4
def test_durations_time_to_pocket_and_days(tmp_path):
    obs, cat = build(tmp_path)
    s = study(obs, cat, pocket_shares=[0.1, 0.5])
    d = s["part4"]["durations"]["by_class"]["valid"]
    assert d["windows"] == 3 and d["censored"] == 1  # w3 is still open
    assert d["km_s"]["p25"] == 10.0 and d["km_s"]["p50"] == 60.0
    tp = s["part4"]["time_to_pocket"]
    assert tp["positions"] == 2 and tp["positions_by_class"] == {"valid": 2}
    half = tp["by_class"]["valid"]["0.5"]  # vp 1 reached 50 % at 20 s; vp 2 resolved first
    assert half["reached"] == 1 and half["never"] == 1 and half["never_why"] == {"resolved first": 1}
    assert half["quantiles_s"]["p50"] == 20.0 and half["share_never"] == 0.5
    tenth = tp["by_class"]["valid"]["0.1"]  # from the marks: 100 + 0.1 * 2 = 100.2 first at +8 s
    assert tenth["reached"] == 1 and tenth["quantiles_s"]["p50"] == 8.0
    days = s["part4"]["days_to_resolution"]["valid"]["days_to_resolution"]
    assert days["quantiles"]["p50"] == pytest.approx(10.0)
    sb = s["part4"]["side_by_side"]["by_class"]["valid"]
    # hold: (2 + 5) / (100 * 10 + 100 * 30) per day; narrow 0.5: vp1 sold (1 after 20 s), vp2 held (5 over 30 d)
    assert sb["hold"]["aggregate_per_day"] == pytest.approx(7 / 4000, abs=1e-6)
    want = (1 + 5) / (100 * 20_000 / DAY + 100 * 30)
    assert sb["narrow:0.5"]["aggregate_per_day"] == pytest.approx(want, abs=1e-6)
    assert sb["narrow:0.5"]["sold"] == 1


# ------------------------------------------------------------------------------- parts 5, 6
def test_bands(tmp_path):
    obs, cat = build(tmp_path)
    bands = {b["band"]: b for b in study(obs, cat)["part5"]["bands"]}
    assert bands["2-5%"]["windows"] == 1 and bands["2-5%"]["peak_profit"] == 30.0  # w1 (2 % is inclusive below)
    assert bands["1-2%"]["windows"] == 1 and bands["5-10%"]["truth"] == {"violated": 1}
    top = bands[">50%"]
    assert top["windows"] == 1 and top["class_share_windows"] == {"invalid": 1.0} and top["truth"] == {"held": 1}
    assert bands["0.5-1%"]["class_share_windows"] == {"not_judged": 1.0}
    assert bands["2-5%"]["capacity_sum"]["0.02"] == 1000.0


def test_judge_against_truth(tmp_path):
    obs, cat = build(tmp_path)
    p6 = study(obs, cat)["part6"]
    assert p6["every_judged"]["valid"]["held"] == 1 and p6["every_judged"]["valid"]["violated"] == 1
    assert p6["every_judged"]["invalid"]["held"] == 1
    assert [e["rid"] for e in p6["valid_but_violated"]] == ["vb"]
    e = p6["valid_but_violated"][0]
    assert e["confidence"] == "high" and e["best_open_edge"] == pytest.approx(25 / 525, abs=1e-4)
    assert p6["error_bound"]["upper95"] == pytest.approx(math.sqrt(0.95), abs=1e-5)
    # virtual positions: vp 2 (vb, violated) paid 50 for 100; vp 1 (va, held) has no payout yet
    vp = p6["realised_virtual_positions"]["valid"]
    assert vp["positions"] == 2 and vp["with_final_payout"] == 1 and vp["realised_profit"] == -50.0
    assert vp["losing"] == 1 and vp["promised_profit"] == 5.0
    # windows: w1 (A yes, B no): 1020 * 1 + 1020 * 0 = 1020 for 1000; w3: 250 * 0 + 250 * 1 = 250 for 500;
    # w2 has no traits: could not
    w = p6["realised_windows"]["valid"]
    assert (w["windows"], w["computed"], w["could_not"]) == (3, 2, 1)
    assert w["cost"] == 1500.0 and w["paid"] == 1270.0 and w["realised_profit"] == -230.0 and w["losing"] == 1


# ------------------------------------------------------------------------------- part 7
def test_capital_model_on_paper(tmp_path):
    """Entries (first delay 0): w1 at 0 s, w3 at +30 s, w2 at +125 s (the 5 s below are within the tolerance). K = 1000, cap 2 % = 20 per
    relationship, 4 % = 40 per event (va and vb are both of E1). Period 2 days. The release of a held
    trade: vb's position (vp 2, w3's own) was seen resolved at T0 + 1 d (before its deadline): w3's
    money is back then. va's resolution was not seen: deadline + D, with D = 2 h assumed (the only
    measured delay, vb's, is negative).
    hold: w1 takes the 10 budget (cost 10, gain 0.3, released at T0 + 10 d + 2 h), w3 the 10 budget
    (gain 0.5, released at T0 + 1 d); w2: va still held. Booked 0.8. Accrued (K finite, the
    headline): 0.3 * (2 d - 5 s) / (10 d + 2 h - 5 s) + 0.5 (wholly inside the period) = 0.5578.
    narrow:0.5: w1 sold at +20 s (vp 1's milestone) for 0.15 (whole); w2 then enters (10 -> 10.1,
    no vp: held, 0.1 booked); w3's vp never got there: held, 0.5 booked. Booked 0.75.
    K = inf (booked, the headline): hold w1 1000 -> 1020 (20), w3 500 -> 525 (25); narrow 10 + 1 + 25."""
    obs, cat = build(tmp_path)
    s = study(obs, cat, first_delay_s=0, capitals=[1000.0, math.inf], caps=[0.02], error_rates=[0.0, 1.0],
              exits=[("hold", None), ("narrow", 0.5)])
    p7 = s["part7"]
    assert p7["candidates"] == 3 and p7["period_days"] == 2.0
    hold = {str(r["capital"]): r for r in p7["by_capital"]["hold"]}
    h = hold["1000.0"]
    acc_w1 = 0.3 * (2 * DAY - 5000) / (10 * DAY + D2 - 5000)
    acc_w3 = 0.5
    assert h["basis"] == "accrued" and h["trades"] == 2 and h["profit_booked"] == pytest.approx(0.8)
    assert h["profit_booked_30d"] == pytest.approx(12.0)
    assert h["profit_accrued"] == pytest.approx(acc_w1 + acc_w3, abs=1e-4) and h["profit"] == h["profit_accrued"]
    assert h["profit_30d"] == pytest.approx(15 * (acc_w1 + acc_w3), abs=1e-3)
    assert h["return_on_capital_30d"] == pytest.approx(15 * (acc_w1 + acc_w3) / 1000, abs=1e-6)
    assert h["counts"]["busy"] == 1 and h["capital_locked_at_end"] == 10.0 and h["capital_locked_at_end_share"] == 0.01
    assert h["mean_lock_days"] == pytest.approx((10 * (10 * DAY + D2 - 5000) + 10 * (DAY - 35_000)) / 20 / DAY, abs=1e-3)
    assert h["release"] == {"held_trades": 2, "resolution_seen": 1, "deadline_plus_settle": 1,
                            "past_deadline_unresolved": 0, "no_resolution_date": 0, "seen_from": {"own_position": 1},
                            "locked_at_end": 1, "settle_h": 2.0}
    assert p7["settle_h"] == 2.0 and p7["settle_basis"].startswith("assumed")
    avg = (10 * (2 * DAY - 5000) + 10 * (DAY - 35_000)) / (2 * DAY)
    assert h["capital_in_use_avg"] == pytest.approx(avg, abs=0.01)
    assert h["capital_in_use_peak"] == 20.0 and h["largest_loss_usd"] == 10.0
    # largest loss in days of (accrued) profit: 10 / (accrued / 2 days)
    assert h["largest_loss_days_of_profit"] == pytest.approx(10 / ((acc_w1 + acc_w3) / 2), rel=1e-3)
    assert hold["inf"]["basis"] == "booked" and hold["inf"]["profit"] == pytest.approx(45.0)
    assert hold["inf"]["capital_locked_at_end"] == 1000.0  # w3's 500 came back at T0 + 1 d
    narrow = {str(r["capital"]): r for r in p7["by_capital"]["narrow:0.5"]}
    nk = narrow["1000.0"]
    acc_w2 = 0.1 * (2 * DAY - 125_000) / (10 * DAY + D2 - 5000)
    assert nk["trades"] == 3 and nk["profit_booked"] == pytest.approx(0.75)
    assert nk["profit_accrued"] == pytest.approx(0.15 + acc_w2 + acc_w3, abs=1e-4)
    assert nk["counts"]["narrowed"] == 1 and nk["counts"]["no_virtual_position"] == 1
    assert narrow["inf"]["profit"] == pytest.approx(36.0)
    # both loss models with every trade wrong (e = 1): worst = -(10 + 10); fair = -(10 * 0.3/10.3 + 10 * 0.5/10.5)
    err = next(k for k in p7["judge_error"]["hold"] if k["capital"] == 1000.0)["rows"]
    assert err[0]["worst_case_profit"] == pytest.approx(acc_w1 + acc_w3, abs=1e-4) and err[0]["wrong_trades"] == 0
    assert err[1]["worst_case_profit"] == pytest.approx(-20.0)
    assert err[1]["fair_bet_profit"] == pytest.approx(-(10 * 0.3 / 10.3 + 10 * 0.5 / 10.5), abs=1e-4)
    # the seed-free expectation at e = 1 is the same loss, x 15 to a month
    assert err[1]["expected_worst_case_30d"] == pytest.approx(-300.0)
    assert err[1]["expected_fair_bet_30d"] == pytest.approx(-15 * (10 * 0.3 / 10.3 + 10 * 0.5 / 10.5), abs=1e-3)
    sat = p7["saturation"]["hold"]
    assert sat["growth_per_month_small_k"] == h["return_on_capital_30d"]
    assert sat["profit_30d_at_saturation"] == pytest.approx(675.0) and sat["capital_in_use_at_end_k_inf"] == 1000.0
    # the strategy table at K = 1000: resolution dates 10 and 30 days out, so max days 1, 3, 7: no trade;
    # 30 takes all; narrow:0.5 returns most (it frees w1 at 20 s); ties (30, 90, none): the first row
    st = p7["strategy"]["1,000"]
    assert [r["trades"] for r in st["rows"]["hold"]] == [0, 0, 0, 2, 2, 2]
    assert st["rows"]["hold"][0]["counts"]["beyond_max_days"] == 3  # w1, w3, and w2 (va no longer busy)
    assert st["best_exit"] == "narrow:0.5"
    assert st["best"]["max_days"] == "30" and st["best"]["cap_per_rel"] == 0.02
    assert st["best"]["return_on_capital_30d"] == pytest.approx(nk["return_on_capital_30d"])


def test_hold_locked_past_the_period_accrues():
    """K = 1000, one trade of cost 1000 and gain 10 whose payout arrives 30 days after entry (deadline
    30 d - 2 h, D = 2 h), 7 days of data: booked 10 * 30 / 7 = 42.86 a month (what the capital cannot
    repeat); accrued 10 * 7 / 30 over 7 days, x 30 / 7 = 10 a month: the true steady rate."""
    c = Cand(1, "a", 0, 10_000, 30 * DAY - D2, None, ("t1",), [], "E", "code", entry=0,
             plans=es.pack([(1000, 1000, 1010)]))
    r = simulate([c], {}, SimParams(1000.0, 1.0, 1.0, ("hold", None), 0, 7 * DAY, settle_ms=D2), Marks(None, {}))
    assert r["profit_booked_30d"] == pytest.approx(10 * 30 / 7, abs=1e-3)
    assert r["profit_accrued_30d"] == pytest.approx(10.0) and r["profit_30d"] == pytest.approx(10.0)
    assert r["return_on_capital_30d"] == pytest.approx(0.01)
    assert r["capital_locked_at_end"] == 1000.0 and r["capital_locked_at_end_share"] == 1.0
    assert r["mean_lock_days"] == 30.0 and r["days_of_data"] == 7.0
    # without a resolution date nothing accrues (and it is counted)
    c2 = Cand(1, "a", 0, 10_000, None, None, ("t1",), [], "E", "code", entry=0, plans=es.pack([(1000, 1000, 1010)]))
    r2 = simulate([c2], {}, SimParams(1000.0, 1.0, 1.0, ("hold", None), 0, 7 * DAY), Marks(None, {}))
    assert r2["profit_accrued"] == 0.0 and r2["trades_without_release"] == 1 and r2["mean_lock_days"] is None


def test_sizing_takes_the_largest_plan_inside_the_band():
    """Two plans: 100 at 2 %, 1000 at 0.3 %; band from 0.5 %: the 100 plan, not ten times the capital
    for 1 more USDC. Only the 0.3 % plan: not taken (below_band_at_entry)."""
    two = es.pack([(100, 100.0, 102.0), (1000, 1000.0, 1003.0)])
    c = Cand(1, "a", 0, 10_000, 5 * DAY, None, ("t1",), [], "E", "code", entry=0, plans=two)
    r = simulate([c], {}, SimParams(math.inf, 1.0, 1.0, ("hold", None), 0, DAY, 0.005), Marks(None, {}))
    assert r["_trades"][0]["cost"] == 100.0 and r["profit_booked"] == 2.0
    c.plans = es.pack([(1000, 1000.0, 1003.0)])
    r = simulate([c], {}, SimParams(math.inf, 1.0, 1.0, ("hold", None), 0, DAY, 0.005), Marks(None, {}))
    assert r["trades"] == 0 and r["counts"] == {"below_band_at_entry": 1}


def test_max_days():
    """--max-days 7: a trade resolving 2 days after entry is taken; 20 days and no date: skipped."""
    def cand(i, deadline):
        return Cand(i, f"r{i}", 0, 10_000, deadline, None, (f"t{i}",), [], f"E{i}", "code", entry=0,
                    plans=es.pack([(10, 10.0, 10.2)]))
    cands = [cand(1, 2 * DAY), cand(2, 20 * DAY), cand(3, None)]
    r = simulate(cands, {}, SimParams(1000.0, 0.02, 0.04, ("hold", None), 0, DAY, 0.005, 7.0), Marks(None, {}))
    assert r["trades"] == 1 and r["counts"]["beyond_max_days"] == 2
    # its payout arrives at the deadline + D (2 h, the default): 1 day of its 2 d 2 h lock lies in the period
    assert r["profit_accrued"] == pytest.approx(0.2 * DAY / (2 * DAY + D2))
    assert es.parse_max_days("none") is None and es.parse_max_days("7") == 7.0
    assert es.parse_max_days_sweep("1,none,1") == [1.0, None]
    with pytest.raises(ValueError):
        es.parse_max_days("0")


def test_capital_model_event_cap_and_seeded_errors(tmp_path):
    obs, cat = build(tmp_path)
    # per event 1.5 %: after w1 (10), E1 has 15 - 10 = 5 left: w3's smallest plan (10) does not fit
    s = study(obs, cat, first_delay_s=0, capitals=[1000.0], caps=[0.02], cap_per_event=0.015, exits=[("hold", None)],
              error_rates=[0.5])
    r = s["part7"]["by_capital"]["hold"][0]
    assert r["trades"] == 1 and r["counts"]["missed_cap"] == 1
    # the default first delay (300 s): w1 and w3 closed before entry, w2 (not a first window) enters at +125 s
    s = study(obs, cat, capitals=[1000.0], caps=[0.02], exits=[("hold", None)], error_rates=[0.5], seed=7)
    r = s["part7"]["by_capital"]["hold"][0]
    acc_w2 = 0.1 * (2 * DAY - 125_000) / (10 * DAY + D2 - 5000)
    assert r["trades"] == 1 and r["counts"]["closed_before_entry"] == 2 and r["profit_booked"] == pytest.approx(0.1)
    assert r["profit"] == pytest.approx(acc_w2, abs=1e-4)
    row = s["part7"]["judge_error"]["hold"][0]["rows"][0]  # round(0.5 * 1) = 0 wrong trades (banker's rounding)
    assert row["wrong_trades"] == round(0.5) and row["worst_case_profit"] == pytest.approx(acc_w2, abs=1e-4)


def test_simulate_seeded_worst_case_draw():
    """Two trades, e = 0.5: one trade wrong, the one random.Random(seed).sample picks."""
    def cand(i, rid, t):
        return Cand(i, rid, t, t + 10_000, t + DAY, None, (f"t{i}",), [], "E" + rid, "code", entry=t,
                    plans=es.pack([(10.0, 10.0, 10.0 + i)]))
    cands = [cand(1, "a", 0), cand(2, "b", 1000)]
    marks = Marks(None, {})
    res = simulate(cands, {}, SimParams(1000.0, 0.02, 0.04, ("hold", None), 0, DAY), marks)
    assert res["profit_booked"] == 3.0
    rows = es.error_rows(res["_trades"], [0.5], 3, 1.0)
    i = random.Random(3).sample(range(2), 1)[0]
    gone = res["_trades"][i]
    assert rows[0]["worst_case_profit"] == pytest.approx(3.0 - gone["profit"] - gone["cost"])
    want = 3.0 - gone["profit"] - gone["cost"] * gone["profit"] / gone["payout"]
    assert rows[0]["fair_bet_profit"] == pytest.approx(want, abs=1e-4)


# ------------------------------------------------------------------------------- classes, no data, read-only
def test_verdicts_from_a_file_change_classes(tmp_path):
    obs, cat = build(tmp_path)
    f = tmp_path / "judge.json"
    f.write_text(json.dumps([{"id": "inv", "verdict": "valid", "failure_category": "none"},
                             {"id": "un", "verdict": "valid", "failure_category": "none"}]), encoding="utf-8")
    s = study(obs, cat, verdicts_from=[f])
    # inv's largest window returns 100 % (> 0.5): valid_doubtful; un (0.5 %) becomes plain valid
    assert s["part1"]["by_class"]["valid_doubtful"]["windows"] == 1
    assert s["part1"]["by_class"]["valid"]["relationships"] == 3
    assert s["verdicts_from_files"]["changed"] == {"invalid -> valid": 1, "none -> valid": 1}
    off = study(obs, cat, verdicts_from=[f], doubtful_roi=None)
    assert "valid_doubtful" not in off["part1"]["by_class"] and off["part1"]["by_class"]["valid"]["relationships"] == 4


def test_no_ladders_no_positions_no_truth_no_verdicts(tmp_path):
    obs, cat = build(tmp_path, truth=False, vps=False, ladders=False, verdicts=False)
    s = study(obs, cat)
    assert s["part1"]["by_class"]["not_judged"]["windows"] == 5
    assert s["part3"]["capacity"]["windows_without_ladder"] == {"not_judged": 5}
    assert s["part4"]["time_to_pocket"]["positions"] == 0
    assert s["part6"]["every_judged"] == {} and s["part6"]["realised_windows"] == {}
    assert s["part7"]["candidates"] == 0
    assert all(r["trades"] == 0 for r in s["part7"]["by_capital"]["hold"])
    text = format_economics(s)
    for want in ("no virtual position", "no verdict", "no resolved relationship", "LIMITS OF THE MODEL"):
        assert want in text
    # no catalog at all: everything not judged, no crash
    assert economics_study(obs, tmp_path / "none.db")["relationships_judged"] == 0


def _digest(path):
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in path.parent.glob(path.name + "*")
            if not p.name.endswith("-shm") and p.stat().st_size}


def test_read_only(tmp_path):
    obs, cat = build(tmp_path)
    before = (_digest(obs), _digest(cat))
    study(obs, cat, pocket_shares=[0.1, 0.5], first_delay_s=0)
    assert (_digest(obs), _digest(cat)) == before


def test_streamed_pass_keeps_memory_flat(tmp_path, monkeypatch):
    """The windows are read CHUNK at a time; only the capital model's candidates and the windows of
    resolved relationships are kept whole: none here (200 windows of a relationship not judged)."""
    obs = tmp_path / "observe.db"
    store = ObservationStore(obs)
    store.insert("obs_sessions", {"id": 1, "started_ms": T0, "settings": SETTINGS})
    for i in range(1, 201):
        _win(store, i, f"r{i % 7}", T0 + i * 1000, T0 + i * 1000 + 500, cost=10.0, payout=10.1, basket=f"t{i % 7}",
             ladder=[(10, 10.0, 10.1)])
    store.flush()
    store.close()
    monkeypatch.setattr(es, "CHUNK", 16)
    s = economics_study(obs, None)
    assert s["period"]["windows_read"] == 200
    m = s["memory"]
    assert m["window_rows_held_max"] <= 16 and m["candidates_kept"] == 0 and m["resolved_windows_kept"] == 0
    assert m["relationships_kept"] == 7
    cut = economics_study(obs, None, max_windows=50)["period"]
    assert (cut["windows_read"], cut["truncated"], cut["max_windows"]) == (50, True, 50)


def test_rolled_off_detail_from_files(tmp_path):
    """The day's ladders and marks leave observe.db; the capital model reads them from the files."""
    obs, cat = build(tmp_path)
    want = study(obs, cat, first_delay_s=0, capitals=[1000.0], caps=[0.02], pocket_shares=[0.1])
    archive = tmp_path / "archive"
    conn = sqlite3.connect(obs, isolation_level=None)
    entry = detail.export_day(conn, archive, T0 - T0 % DAY, now_ms=T0 + 3 * DAY)
    assert entry is not None
    conn.execute("DELETE FROM obs_ladders WHERE ts_ms < ?", (T0 - T0 % DAY + DAY,))
    conn.execute("DELETE FROM obs_vp_marks WHERE ts_ms < ?", (T0 - T0 % DAY + DAY,))
    conn.execute("UPDATE obs_detail_days SET deleted_ms = ?, deleted_rows = 1", (T0 + 3 * DAY,))
    conn.close()
    got = study(obs, cat, first_delay_s=0, capitals=[1000.0], caps=[0.02], pocket_shares=[0.1], detail_dirs=[archive])
    day = detail._day_text(T0)
    assert got["detail"]["days"][day] == "file" and got["detail"]["files_read"] == 1
    assert got["part7"]["by_capital"] == want["part7"]["by_capital"]
    assert got["part7"]["ladder_at_entry_from"] == {"detail file ladder": 3}
    assert got["part4"]["time_to_pocket"]["by_class"]["valid"]["0.1"]["reached"] == 1
    gone = study(obs, cat, first_delay_s=0, capitals=[1000.0], caps=[0.02], pocket_shares=[0.1], detail_dirs=[])
    assert gone["detail"]["days"][day] == "missing"
    assert gone["part7"]["ladder_at_entry_from"] == {"none": 3}  # no delay ladders in this fixture: said, not guessed
    assert gone["part7"]["by_capital"]["hold"][0]["counts"]["no_plan_at_entry"] == 3
    assert "missing" in format_economics(gone)


def test_cli_text_and_json(tmp_path):
    from typer.testing import CliRunner

    from apab.cli import app

    obs, cat = build(tmp_path)
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndb_path = "{cat}"\ndata_dir = "{tmp_path}"\n', encoding="utf-8")
    base = ["--config", str(cfg), "study", "economics", "--db", str(obs), "--since", "2026-12-01"]
    r = CliRunner().invoke(app, base)
    assert r.exit_code == 0, r.output
    assert "1. COUNTS" in r.output and "7. CAPITAL MODEL" in r.output and "8. BY FINDER" in r.output
    r = CliRunner().invoke(app, [*base, "--json", "--capitals", "1000,inf", "--exits", "narrow:0.5"])
    assert r.exit_code == 0, r.output
    assert list(json.loads(r.output)["part7"]["by_capital"]) == ["narrow:0.5"]
    r = CliRunner().invoke(app, [*base, "--band", "0.1:0.05"])
    assert r.exit_code != 0
