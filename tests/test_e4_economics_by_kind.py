"""``study economics`` part 9 (the plain valid class by kind and shape of the relationship) and
``--only`` (parts 3, 4, 5, 7, 8 for some groups). The figures are worked out by hand in the comments."""

import json
import sqlite3

import pytest
from test_e1_study_economics import SETTINGS, _win, study
from test_v1c_judge_study import DAY, T0, UID, _verdict

from apab.observe import economics_study as es
from apab.observe.economics_study import UnknownGroup, format_economics, parse_only
from apab.observe.store import ObservationStore
from apab.observe.verify_requests import UID_KEY
from apab.storage.db import Database

S = 1000


def build(tmp_path):
    """Period T0 .. T0 + 2 d. Plain valid:
    cx (cross_event, pair): w1 [0, 700 s] gone, 100 -> 102 (2 %); w2 [1000 s, 1030 s] still open
      (censored), 100 -> 101 (1 %);
    ix (intra_event, ladder): w3 [100 s, 102 s] gone, 100 -> 103 (3 %); w4 [200 s, 270 s] gone,
      1000 -> 1010 (1 %);
    iy (intra_event, pair): w7 [300 s, 303 s] gone, 1000 -> 1002 (0.2 %: below the band).
    Others: inv (cross_event, other; invalid): w6 [10 s, 20 s], 100 -> 150, basket shares t_cx1 with
    w1 and overlaps it: one opportunity, won by w6 (peak 50); nr (negRisk partition, never judged):
    w5 [400 s, 401 s], 10 -> 10.1."""
    obs = tmp_path / "observe.db"
    store = ObservationStore(obs)
    store.conn.execute("INSERT OR REPLACE INTO obs_meta (key, value) VALUES (?, ?)", (UID_KEY, UID))
    store.insert("obs_sessions", {"id": 1, "started_ms": T0 - DAY, "settings": SETTINGS})
    kinds = {"cx": "cross_event", "ix": "intra_event", "iy": "intra_event", "inv": "cross_event",
             "nr": "negrisk_partition"}
    for rid, st in (("cx", "pair|llm_4of4|10k+"), ("ix", "ladder|code|10k+"), ("iy", "pair|code|10k+"),
                    ("inv", "other|llm_4of4|10k+"), ("nr", "partition|code|10k+")):
        store.insert("obs_panel", {"relationship_id": rid, "stratum": st, "u": 0.1, "panel_key": rid,
                                   "first_ms": T0 - DAY, "session_id": 1})
        store.insert("obs_universe", {"session_id": 1, "relationship_id": rid, "kind": kinds[rid], "stratum": st,
                                      "event_id": f"E{rid}", "loaded_ms": T0 - DAY, "provenance": st.split("|")[1]})
    _win(store, 1, "cx", T0, T0 + 700 * S, cost=100.0, payout=102.0, basket="t_cx1,t_cx2",
         ladder=[(10, 10.0, 10.2), (100, 100.0, 102.0)])
    _win(store, 2, "cx", T0 + 1000 * S, T0 + 1030 * S, cost=100.0, payout=101.0, closed=False, basket="t_cx1,t_cx2",
         ladder=[(10, 10.0, 10.1), (100, 100.0, 101.0)])
    _win(store, 3, "ix", T0 + 100 * S, T0 + 102 * S, cost=100.0, payout=103.0, basket="t_ix",
         ladder=[(10, 10.0, 10.3), (100, 100.0, 103.0)])
    _win(store, 4, "ix", T0 + 200 * S, T0 + 270 * S, cost=1000.0, payout=1010.0, basket="t_ix",
         ladder=[(10, 10.0, 10.1), (1000, 1000.0, 1010.0)])
    _win(store, 7, "iy", T0 + 300 * S, T0 + 303 * S, cost=1000.0, payout=1002.0, basket="t_iy",
         ladder=[(1000, 1000.0, 1002.0)])
    _win(store, 6, "inv", T0 + 10 * S, T0 + 20 * S, cost=100.0, payout=150.0, basket="t_cx1,t_inv",
         ladder=[(100, 100.0, 150.0)])
    _win(store, 5, "nr", T0 + 400 * S, T0 + 401 * S, cost=10.0, payout=10.1, basket="t_nr")
    store.flush()
    store.close()
    conn = sqlite3.connect(obs)
    for rid, k in kinds.items():
        conn.execute("UPDATE obs_windows SET kind = ? WHERE relationship_id = ?", (k, rid))
    conn.commit()
    conn.close()
    cat = tmp_path / "apab.db"
    db = Database(cat)
    db.save_verification_results([_verdict(r, i, v, picked=T0 - 2000, done=T0 - 1000) for i, (r, v) in enumerate(
        (("cx", "valid"), ("ix", "valid"), ("iy", "valid"), ("inv", "invalid")), 1)])
    db.close()
    return obs, cat


def test_parse_only():
    assert parse_only(None) is None and parse_only(" ") is None
    assert parse_only("cross_event, intra_event:ladder,CROSS_EVENT") == ("cross_event", "intra_event|ladder")
    assert parse_only("negrisk_partition|partition") == ("negrisk_partition|partition",)
    for bad in ("cross", "cross_event:pairs", "a:b:c", ","):
        with pytest.raises(UnknownGroup):
            parse_only(bad)
    assert sorted(["unknown|pair", "cross_event|other", "cross_event|pair", "intra_event|ladder"],
                  key=es.group_key) == ["cross_event|pair", "cross_event|other", "intra_event|ladder", "unknown|pair"]


def test_part9_split_and_counts(tmp_path):
    obs, cat = build(tmp_path)
    p9 = study(obs, cat)["part9"]
    assert list(p9["groups"]) == ["cross_event|pair", "intra_event|ladder", "intra_event|pair"]
    assert p9["exits"] == ["hold", "narrow:0.5"]
    cx, ix, iy = (p9["groups"][g] for g in p9["groups"])
    assert (cx["relationships"], cx["windows"], ix["windows"], iy["windows"]) == (1, 2, 2, 1)
    # w1's opportunity is won by inv's w6 (shared token, overlapping, peak 50): cx keeps w2's only
    assert (cx["opportunities"], ix["opportunities"], iy["opportunities"]) == (1, 2, 1)
    assert cx["open_profit"] == 3.0 and cx["best_open_profit"] == 2.0 and ix["open_profit"] == 13.0
    assert ix["open_roi_p50"] == pytest.approx(0.01) and ix["open_roi_p90"] == pytest.approx(0.03)
    # durations: ix 2 s and 70 s, both gone: KM p50 2, p75 70; cx 700 s gone, 30 s censored
    assert ix["duration_km_s"] == {"p50": 2.0, "p75": 70.0, "p90": 70.0} and ix["censored"] == 0
    assert cx["censored"] == 1 and cx["duration_km_s"]["p50"] == 700.0
    # still open at t: cx's censored w2 (seen 30 s) is left out at 60 s and 600 s
    assert cx["still_open"]["5s"] == {"open": 2, "known": 2, "share": 1.0}
    assert cx["still_open"]["60s"] == {"open": 1, "known": 1, "share": 1.0}
    assert ix["still_open"]["5s"] == {"open": 1, "known": 2, "share": 0.5}
    assert ix["still_open"]["600s"] == {"open": 0, "known": 2, "share": 0.0}
    # in band (0.5-10 %): w1, w2 (cx); w3, w4 (ix); w7 is below. Entries: a first window ever at 300 s
    # (w1 still open then, w3 not), the others at 5 s
    assert cx["in_band"] == {"windows": 2, "open_profit": 3.0, "open_at_entry": 2}
    assert ix["in_band"] == {"windows": 2, "open_profit": 13.0, "open_at_entry": 1}
    assert iy["in_band"]["windows"] == 0
    # K = inf, booked: w4 at 205 s takes 1000 -> 1010 (10), w1 at 300 s 100 -> 102 (2); w2: cx busy.
    # No virtual position: narrow:0.5 holds as hold. 2 days -> x 15
    for name in ("hold", "narrow:0.5"):
        assert cx["saturation_30d"][name] == {"profit_30d": 30.0, "trades": 1}
        assert ix["saturation_30d"][name] == {"profit_30d": 150.0, "trades": 1}
    tot = p9["total"]
    assert (tot["relationships"], tot["windows"], tot["opportunities"]) == (3, 5, 4)
    assert tot["in_band"]["windows"] == 4 and tot["saturation_30d"]["hold"] == {"profit_30d": 180.0, "trades": 2}
    assert tot["still_open"]["5s"]["known"] == 5
    assert p9["rejects"] == {"invalid": {"cross_event|other": {"relationships": 1, "windows": 1, "peak_profit": 50.0},
                                         "total": {"relationships": 1, "windows": 1, "peak_profit": 50.0}}}
    text = format_economics(study(obs, cat))
    assert "\n9. BY KIND AND SHAPE (" in text and "  invalid (relationships / windows / peak USDC): cross_event|other 1" \
        in text
    assert not text.splitlines()[1].startswith("only:")


def test_only_restricts_parts_3_4_5_7_8(tmp_path):
    obs, cat = build(tmp_path)
    full = study(obs, cat)
    s = study(obs, cat, only=["cross_event"])
    # parts 1, 2, 6 and 9 whole
    for part in ("part1", "part2", "part6", "part9"):
        assert json.dumps(s[part], sort_keys=True) == json.dumps(full[part], sort_keys=True), part
    assert s["only"] == {"groups": ["cross_event"], "parts": "3, 4, 5, 7, 8 (parts 1, 2, 6, 9 whole)",
                         "valid_relationships": 1, "valid_relationships_all": 3, "valid_windows": 2,
                         "valid_windows_all": 5, "relationships": 2, "windows": 3}
    assert full["only"] is None
    # part 7's candidates: cx's w1 and w2 only (ix's w3, w4 left out); part 5b the same
    assert full["part7"]["candidates"] == 4 and s["part7"]["candidates"] == 2
    assert sum(r["windows"] for r in s["part5"]["in_band_by_time_to_deadline"]["rows"]) == 2
    inf = next(r for r in s["part7"]["by_capital"]["hold"] if r["capital"] == "inf")
    assert inf["trades"] == 1 and inf["profit_booked"] == 2.0
    # parts 3, 4, 5, 8 take cx and inv only
    assert s["part3"]["valid"]["per_window"]["open_roi"]["n"] == 2
    assert s["part4"]["durations"]["by_class"]["valid"]["windows"] == 2
    assert sum(b["windows"] for b in s["part5"]["bands"]) == 3
    assert set(s["part8"]["groups"]) == {"llm_4of4"} and s["part8"]["groups"]["llm_4of4"]["relationships"] == 2
    assert s["part8"]["groups"]["llm_4of4"]["saturation_profit_30d"] == 30.0
    text = format_economics(s)
    assert text.splitlines()[1] == ("only: cross_event in parts 3, 4, 5, 7, 8 (parts 1, 2, 6, 9 whole): plain valid "
                                    "relationships 1 of 3, windows 2 of 5")
    # kind:shape
    s2 = study(obs, cat, only=["intra_event:ladder"])
    assert s2["part7"]["candidates"] == 2 and s2["only"]["valid_windows"] == 2
    assert s2["part9"] == full["part9"]


def test_only_unknown_name(tmp_path):
    obs, cat = build(tmp_path)
    with pytest.raises(UnknownGroup) as e:
        study(obs, cat, only=["negrisk_partition:pair"])
    msg = str(e.value)
    assert "negrisk_partition|pair not in the period" in msg
    assert "cross_event|pair 1, cross_event|other 1, intra_event|ladder 1, intra_event|pair 1, " \
           "negrisk_partition|partition 1" in msg
    with pytest.raises(UnknownGroup):
        study(obs, cat, only=["cross"])


def test_cli_only(tmp_path):
    from typer.testing import CliRunner

    from apab.cli import app

    obs, cat = build(tmp_path)
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndb_path = "{cat}"\ndata_dir = "{tmp_path}"\n', encoding="utf-8")
    base = ["--config", str(cfg), "study", "economics", "--db", str(obs), "--since", "2026-12-01", "--capitals",
            "1000,inf"]
    r = CliRunner().invoke(app, [*base, "--json", "--only", "cross_event:pair,intra_event"])
    assert r.exit_code == 0, r.output
    out = json.loads(r.output)
    assert out["only"]["groups"] == ["cross_event|pair", "intra_event"] and "part9" in out
    r = CliRunner().invoke(app, [*base, "--only", "cross_event"])
    assert r.exit_code == 0, r.output
    assert "only: cross_event" in r.output and "9. BY KIND AND SHAPE" in r.output
    r = CliRunner().invoke(app, [*base, "--only", "intra_event:partition"])
    assert r.exit_code != 0 and "groups present" in r.output
    r = CliRunner().invoke(app, [*base, "--only", "sideways"])
    assert r.exit_code != 0 and "is not a group" in r.output
