"""``study economics``: a held trade's capital comes back when its payout arrives, and what the
headline rests on. The figures are worked out by hand in the comments."""

import json
import math
from array import array

import pytest
from test_e1_study_economics import build, study
from test_v1c_judge_study import DAY, T0

from apab.observe import economics_study as es
from apab.observe.economics_study import (
    VP,
    Cand,
    Marks,
    Rel,
    SimParams,
    format_economics,
    hold_release,
    simulate,
)

H = 3_600_000
MIN = 60_000


def _cand(i, rid, opened, *, deadline, seen=None, vp_id=None, end=None, gain=0.2, tokens=None):
    c = Cand(i, rid, opened, opened + 30_000 if end is None else end, deadline, vp_id, tokens or (f"t{rid}",), [],
             f"E{rid}", "code", entry=opened + 5000, plans=es.pack([(10, 10.0, 10.0 + gain)]), roi=gain / 10)
    if seen is not None and seen > c.entry:
        c.seen, c.seen_from = seen, "truth"
    return c


# ------------------------------------------------------------------------------- the release rule
def test_hold_release_rule():
    p = SimParams(1000.0, 1.0, 1.0, ("hold", None), 0, 10 * DAY, settle_ms=2 * H)
    # seen after the entry: then (even before the deadline: resolved early)
    c = _cand(1, "a", DAY, deadline=5 * DAY, seen=2 * DAY)
    assert hold_release(c, p) == (2 * DAY, "resolution_seen")
    # not seen, deadline in the future of the data: deadline + D
    c = _cand(2, "b", DAY, deadline=20 * DAY)
    assert hold_release(c, p) == (20 * DAY + 2 * H, "deadline_plus_settle")
    # entered after the end date: the entry + D, never the entry itself
    c = _cand(3, "c", 10 * DAY - H, deadline=DAY)
    assert hold_release(c, p) == (c.entry + 2 * H, "deadline_plus_settle")
    # deadline + D already past at the end of the data, nothing seen: still locked at the end
    c = _cand(4, "d", DAY, deadline=2 * DAY)
    assert hold_release(c, p) == (10 * DAY + 2 * H, "past_deadline_unresolved")
    # no date, nothing seen: never
    c = _cand(5, "e", DAY, deadline=None)
    assert hold_release(c, p) == (math.inf, "no_resolution_date")
    # a resolution seen at or before the entry is not this trade's: ignored (the candidate keeps none)
    c = _cand(6, "f", DAY, deadline=20 * DAY, seen=DAY + 1000)
    assert c.seen is None and hold_release(c, p)[1] == "deadline_plus_settle"


def test_the_artefact_is_gone():
    """A relationship whose end date passed re-opens a window every minute for an hour; its
    resolution is seen 3 h after the end date. Holding "to resolution" must not mean booking and
    freeing the capital at the (past) end date, which would give 60 trades in the hour: the
    capital is locked until the payout arrives, so one trade. Without a seen resolution the entry + D (2 h) lies inside
    the data and nothing was seen by its end: the money had not come, locked until the end + D."""
    dl = T0 - DAY  # the end date passed a day before the data
    seen = dl + DAY + 3 * H
    cands = [_cand(i, "a", T0 + i * MIN, deadline=dl, seen=seen) for i in range(60)]
    p = SimParams(1000.0, 0.02, 0.04, ("hold", None), T0, T0 + DAY, settle_ms=2 * H)
    r = simulate(cands, {}, p, Marks(None, {}))
    assert r["trades"] == 1 and r["counts"]["busy"] == 59
    assert r["release"]["resolution_seen"] == 1 and r["release"]["locked_at_end"] == 0
    assert r["_trades"][0]["release"] == seen
    assert r["mean_lock_days"] == pytest.approx((seen - T0 - 5000) / DAY, abs=1e-3)
    # nothing seen: still locked at the end of the data, the hour's other 59 windows busy too
    for c in cands:
        c.seen, c.seen_from = None, "none"
    r2 = simulate(cands, {}, p, Marks(None, {}))
    assert r2["trades"] == 1 and r2["release"]["past_deadline_unresolved"] == 1 and r2["release"]["locked_at_end"] == 1
    assert r2["_trades"][0]["release"] == T0 + DAY + 2 * H and r2["capital_locked_at_end"] == 10.0
    # with a longer period the end of the data does not come into it: the entry + D
    p3 = SimParams(1000.0, 0.02, 0.04, ("hold", None), T0, T0 + H, settle_ms=2 * H)
    r3 = simulate(cands, {}, p3, Marks(None, {}))
    assert r3["trades"] == 1 and r3["_trades"][0]["release"] == T0 + 5000 + 2 * H
    assert r3["release"]["deadline_plus_settle"] == 1


def test_narrow_never_takes_fewer_trades_than_hold_because_of_the_release():
    """Relationship a, end date passed (resolution seen 1 h after its first window's entry): windows
    at 0, 30 min, 61 min, 2 h. Its virtual position (opened by the first window) reaches half the gain
    only at +3 h, after the payout. A sale at +3 h would free the capital LATER than holding
    does, so a sale is looked for only before the hold release: narrow
    falls back to hold there and takes the same trades; when the sale comes before the payout
    (relationship b: +10 min), narrow frees the capital earlier and takes more."""
    dl = T0 - H
    a = [_cand(i, "a", T0 + m * MIN, deadline=dl, seen=T0 + 5000 + H, vp_id=1 if i == 1 else None)
         for i, m in ((1, 0), (2, 30), (3, 61), (4, 120))]
    b = [_cand(i, "b", T0 + m * MIN, deadline=dl, seen=T0 + 5000 + 2 * H, vp_id=2 if i == 11 else None)
         for i, m in ((11, 0), (12, 15), (13, 30))]
    cands = sorted(a + b, key=lambda c: (c.entry, c.opened, c.id))
    vps = {1: VP(1, "a", T0, 1, 10.0, 10.2, dl, {0.5: 3 * H}, None, None, None),
           2: VP(2, "b", T0, 11, 10.0, 10.2, dl, {0.5: 10 * MIN}, None, None, None)}
    marks = Marks(None, {1: (array("d", [T0 + 3 * H]), array("d", [10.1])),
                         2: (array("d", [T0 + 10 * MIN]), array("d", [10.1]))})
    hi = T0 + DAY
    for k in (1000.0, math.inf):
        hold = simulate(cands, vps, SimParams(k, 0.02, 0.04, ("hold", None), T0, hi, settle_ms=2 * H), marks)
        nar = simulate(cands, vps, SimParams(k, 0.02, 0.04, ("narrow", 0.5), T0, hi, settle_ms=2 * H), marks)
        # hold: a at 0 (released at +1 h), a at 61 min (released... seen is before its entry: entry + D),
        # b at 0 (released at +2 h); narrow: a the same, b sold at +10 min, b again at 15 min
        assert [t["window_id"] for t in hold["_trades"]] == [1, 11, 3]
        assert [t["window_id"] for t in nar["_trades"]] == [1, 11, 12, 3]
        assert nar["trades"] >= hold["trades"]
        assert nar["counts"]["narrowed"] == 1 and nar["_trades"][0]["how"] == "hold"  # a's sale came too late
        h_rel = {t["window_id"]: t["release"] for t in hold["_trades"]}
        assert all(t["release"] <= h_rel[t["window_id"]] for t in nar["_trades"] if t["window_id"] in h_rel)


# ------------------------------------------------------------------------------- the settle delay
def _rel(deadline, first):
    return Rel("valid", "code", first_opened=first, deadline=deadline)


def test_settle_table_and_delay():
    hi = T0 + 10 * DAY
    rels = {"a": _rel(T0, T0 - DAY), "b": _rel(T0, T0 - 2 * H), "c": _rel(T0, T0 - DAY), "d": _rel(T0 + DAY, T0),
            "e": _rel(T0 + 5 * DAY, T0), "f": _rel(T0 + 30 * DAY, T0), "g": _rel(None, T0)}
    seen = {"a": (T0 + H, "truth"), "b": (T0 + 3 * H, "relationship_positions"), "c": (T0 + 7 * H, "truth"),
            "d": (T0, "truth"),  # resolved a day before its end date: negative, not in D
            "g": (T0, "truth")}
    t = es.settle_table(rels, seen, hi)
    assert t["n"] == 3 and t["median_h"] == 3.0 and t["quantiles_h"]["max"] == 7.0 and t["negative"] == 1
    assert t["resolved_without_deadline"] == 1
    assert t["unresolved_past_deadline"] == {"n": 1, "waited_h_p50": 120.0, "waited_h_max": 120.0}  # e: 5 days
    # first window 2 h before the deadline: b; a day before: a and c
    assert t["by_days_to_deadline"]["1-24 h"] == {"n": 1, "p50_h": 3.0, "negative": 0, "unresolved_past_deadline": 0}
    assert t["by_days_to_deadline"]["1-7 d"]["n"] == 2 and t["by_days_to_deadline"]["1-7 d"]["p50_h"] == 4.0
    assert "under 1 h" not in t["by_days_to_deadline"] and "over 30 d" not in t["by_days_to_deadline"]
    assert es.settle_delay(t, None) == (3 * H, "measured median of 3")
    assert es.settle_delay(t, 0.5) == (H // 2, "option --settle-h")
    none = es.settle_table({}, {}, hi)
    assert es.settle_delay(none, None) == (es.DEFAULT_SETTLE_MS, "assumed (nothing measured)")
    ms, basis = es.settle_delay(t, 0.0)
    assert ms == es.MIN_SETTLE_MS and "raised to the minimum" in basis
    assert [es.ttd_bucket(d, 0) for d in (-1, 0, H - 1, H, 23 * H, 3 * DAY, 10 * DAY, 31 * DAY, None)] == \
        [0, 0, 1, 2, 2, 3, 4, 5, 6]


# ------------------------------------------------------------------------------- the study
def _with_resolutions(tmp_path):
    """The fixture of test_e1_study_economics plus: va's truth row held, learned 3 h after va's deadline (its latest window's,
    w2's: T0 + 120 s + 10 d); the catalog knows va's two legs."""
    obs, cat = build(tmp_path)
    import sqlite3

    conn = sqlite3.connect(obs)
    conn.execute("UPDATE obs_rel_truth SET learned_ms = ? WHERE rid = 'va'", (T0 + 120_000 + 10 * DAY + 3 * H,))
    conn.commit()
    conn.close()
    conn = sqlite3.connect(cat)
    conn.execute("INSERT INTO relationships (id, kind, title, constraints, status, created_at, updated_at) "
                 "VALUES ('va', 'implication', 't', '[]', 'proposed', 'x', 'x')")
    for pos, (alias, cid, q) in enumerate((("A", "c1", "Will the first thing happen by the end of the year, "
                                                              "and is this question longer than seventy characters?"),
                                           ("B", "c2", None))):
        conn.execute("INSERT INTO relationship_markets (relationship_id, position, alias, condition_id) "
                     "VALUES ('va', ?, ?, ?)", (pos, alias, cid))
        if q:
            conn.execute("INSERT INTO markets (condition_id, data, yes_token_id, no_token_id, active, closed, "
                         "updated_at) VALUES (?, ?, 'y', 'n', 1, 0, 'x')", (cid, json.dumps({"question": q})))
    conn.commit()
    conn.close()
    return obs, cat


def test_study_release_sources_settle_table_and_headline(tmp_path):
    obs, cat = _with_resolutions(tmp_path)
    s = study(obs, cat, until_ms=T0 + 20 * DAY, first_delay_s=0, capitals=[1000.0, math.inf], caps=[0.02, 0.05],
              exits=[("hold", None), ("narrow", 0.5)], error_rates=[0.0])
    # 4e: va resolved 3 h after its deadline (truth), vb before its deadline (its position): D = 3 h measured
    st = s["part4"]["settle_delay"]
    assert st["n"] == 1 and st["median_h"] == 3.0 and st["negative"] == 1
    assert st["settle_h_used"] == 3.0 and st["settle_basis"] == "measured median of 1"
    p7 = s["part7"]
    assert p7["settle_h"] == 3.0
    hold = {str(r["capital"]): r for r in p7["by_capital"]["hold"]}
    h = hold["1000.0"]
    # w1 (va) released at va's truth (T0 + 10 d + 3 h), w3 (vb) at its own position (T0 + 1 d); w2 busy
    assert h["release"]["resolution_seen"] == 2 and h["release"]["seen_from"] == {"own_position": 1, "truth": 1}
    assert h["counts"]["busy"] == 1 and h["release"]["locked_at_end"] == 0
    # the ten relationships (two here) the headline rests on: vb's 0.5 first, then va's 0.3
    top = h["top_relationships"]
    assert [t["rid"] for t in top] == ["vb", "va"]
    assert top[0]["profit"] == 0.5 and top[0]["share"] == pytest.approx(0.5 / 0.8, abs=1e-4)
    assert top[0]["mean_lock_days"] == pytest.approx((DAY - 30_000) / DAY, abs=1e-4)
    assert top[1]["hours_to_deadline_median"] == pytest.approx(240.0)  # w1 entered at its opening (first delay 0)
    assert top[0]["shape"] == "pair" and top[0]["provenance"] == "code" and top[0]["open_roi_median"] == 0.05
    assert top[1]["questions"] == ["Will the first thing happen by the end of the year, and is this questi",  # 70 characters
                                   "(c2: not in the catalog)"]
    assert top[0]["questions"] == []
    assert all(("top_relationships" in r) == (r["capital"] in (1000.0, "inf")) for r in p7["by_capital"]["hold"])
    # the caps table runs at the max days of each K's best line (here 30: w1's and w3's deadlines are 10 and 30 d)
    assert p7["by_cap_max_days"]["hold"]["1,000"] == p7["strategy"]["1,000"]["rows"]["hold"][
        max(range(6), key=lambda i: p7["strategy"]["1,000"]["rows"]["hold"][i]["return_on_capital_30d"])]["max_days"]
    assert {r["max_days"] for r in p7["by_cap"]["hold"] if r["capital"] == 1000.0} == \
        {p7["by_cap_max_days"]["hold"]["1,000"]}
    explicit = study(obs, cat, until_ms=T0 + 20 * DAY, first_delay_s=0, capitals=[1000.0], caps=[0.02],
                     exits=[("hold", None)], error_rates=[0.0], max_days=90.0)["part7"]
    assert explicit["by_cap_max_days"]["hold"]["1,000"] == "90" and explicit["by_cap_rule"] == "at --max-days 90"
    # --settle-h overrides the measured D
    opt = study(obs, cat, until_ms=T0 + 20 * DAY, first_delay_s=0, capitals=[1000.0], caps=[0.02],
                exits=[("hold", None)], error_rates=[0.0], settle_h=1.0)
    assert opt["part7"]["settle_h"] == 1.0 and opt["part7"]["settle_basis"] == "option --settle-h"
    text = format_economics(s)
    for want in ("4e. SETTLE DELAY", "D (settle delay used by part 7) = 3 h: measured median of 1", "5b. plain valid",
                 "what K 1,000 rests on", "what K inf rests on", "Will the first thing happen", "held trades released",
                 "max days by K: 1,000 "):
        assert want in text, want


def test_part5b_in_band_windows_by_time_to_deadline(tmp_path):
    obs, cat = build(tmp_path)
    s = study(obs, cat, first_delay_s=0)
    rows = {r["bucket"]: r for r in s["part5"]["in_band_by_time_to_deadline"]["rows"]}
    # the band 0.5-10 %: w1 (2 %), w2 (1 %), w3 (5 %); deadlines 10, 10 and 30 days after opening
    assert rows["7-30 d"]["windows"] == 2 and rows["7-30 d"]["relationships"] == 1
    assert rows["7-30 d"]["open_profit"] == 21.0 and rows["7-30 d"]["peak_profit"] == 31.0
    assert rows["7-30 d"]["open_roi_median"] == pytest.approx(0.015) and rows["7-30 d"]["duration_s_median"] == 35.0
    assert rows["over 30 d"]["windows"] == 1 and rows["over 30 d"]["open_at_entry"] == 1
    assert rows["7-30 d"]["open_at_entry"] == 2
    # the default first delay (300 s): w1 and w3 closed before their entry
    s = study(obs, cat)
    rows = {r["bucket"]: r for r in s["part5"]["in_band_by_time_to_deadline"]["rows"]}
    assert rows["7-30 d"]["open_at_entry"] == 1 and rows["over 30 d"]["open_at_entry"] == 0
    assert sum(r["windows"] for r in rows.values()) == s["part7"]["candidates"] == 3


def test_cli_settle_option(tmp_path):
    from typer.testing import CliRunner

    from apab.cli import app

    obs, cat = build(tmp_path)
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndb_path = "{cat}"\ndata_dir = "{tmp_path}"\n', encoding="utf-8")
    base = ["--config", str(cfg), "study", "economics", "--db", str(obs), "--since", "2026-12-01", "--json",
            "--capitals", "1000", "--exits", "hold"]
    r = CliRunner().invoke(app, [*base, "--settle-h", "6"])
    assert r.exit_code == 0, r.output
    p7 = json.loads(r.output)["part7"]
    assert p7["settle_h"] == 6.0 and p7["settle_basis"] == "option --settle-h"


def test_locked_at_end_is_never_minus_zero():
    """Costs that do not sum exactly must not print "locked at end -0.00"."""
    cands = [Cand(i, f"r{i}", i * 1000, i * 1000 + 30_000, 2 * H, None, (f"t{i}",), [], f"E{i}", "code",
                  entry=i * 1000, plans=es.pack([(c, c, c * 1.01)]), seen=2 * H)
             for i, c in ((1, 0.1), (2, 0.3), (3, 0.7), (4, 0.2))]  # in and out in this order: -5.6e-17
    r = simulate(cands, {}, SimParams(100.0, 1.0, 1.0, ("hold", None), 0, DAY, settle_ms=H), Marks(None, {}))
    assert r["trades"] == 4 and r["capital_locked_at_end"] == 0.0
    assert math.copysign(1.0, r["capital_locked_at_end"]) == 1.0
