"""``apab study judge``: verdicts against the recorded windows (read-only)."""

import hashlib
import json
import sqlite3

import pytest

from apab.observe import detail
from apab.observe.judge_study import (
    NO_VERDICTS,
    Win,
    format_judge_study,
    judge_study,
    parse_delays,
    window_after,
)
from apab.observe.store import ObservationStore
from apab.observe.verify_requests import UID_KEY
from apab.storage.db import Database

DAY = 86_400_000
T0 = 20790 * DAY + 3_600_000  # 01:00 UTC
UID = "obs-uid-1"


def _window(store, wid, rid, opened, last_seen, *, kind="implication", open_profit=1.0, peak=None, peak_ms=None,
            usd_s=0.0, observed=None, closed=None, strategy_ok=1, gates="[]", p_10s=None, delays=None):
    observed = last_seen - opened if observed is None else observed
    store.insert("obs_windows", {
        "id": wid, "session_id": 1, "relationship_id": rid, "kind": kind, "stratum": "sample", "k": 2,
        "opened_ms": opened, "last_seen_ms": last_seen, "closed_ms": closed if closed is not None else last_seen,
        "close_reason": "gone", "open_profit": open_profit, "peak_profit": open_profit if peak is None else peak,
        "peak_ms": opened if peak_ms is None else peak_ms, "tw_profit": usd_s * 1000 / max(1, observed),
        "profit_usd_s": usd_s, "observed_ms": observed,
        "strategy_ok": strategy_ok, "gate_failures": json.loads(gates), "p_10s": p_10s, "delays": delays})


def _sample(store, wid, ts, profit):
    store.insert("obs_samples", {"window_id": wid, "ts_ms": ts, "cost": 100.0, "payout": 100.0 + profit,
                                 "profit": profit, "roi": 0.0, "book_age_ms": 0.0})


def _verdict(rid, req_id, verdict, *, trigger="open", picked=None, done=None, failure=None, calls=1, reused=0):
    return {"obs_uid": UID, "req_id": req_id, "rid": rid, "trigger": trigger, "def_hash": "h", "requested_ms": T0,
            "picked_ms": picked, "done_ms": done, "model": "m", "verdict": verdict,
            "failure_category": failure or ("none" if verdict == "valid" else "wrong_direction"),
            "confidence": "high", "issues": "[]", "reused": reused, "calls": calls, "error": None,
            "status_after": "proposed", "source_trigger": trigger}


def build(tmp_path, *, verdicts=True):
    """valid1: window A (open 40 s: samples 10 -> 6 at +10 s -> 4 at +30 s; 260 USDC-s) and a later
    window B (+99 s); valid2: one window closed after 5 s; invalid: a big window; unjudged; a partition."""
    obs = tmp_path / "observe.db"
    store = ObservationStore(obs)
    store.conn.execute("INSERT OR REPLACE INTO obs_meta (key, value) VALUES (?, ?)", (UID_KEY, UID))
    for rid, st, u in (("valid1", "pair|llm_4of4|10k+", 0.1), ("valid2", "pair|code|10k+", 0.1),
                       ("invalid", "pair|llm_4of4|10k+", 0.9), ("unjudged", "ladder|code|<1k", 0.2),
                       ("part", "partition|code|10k+", 0.1), ("nowin", "pair|code|<1k", 0.3)):
        store.insert("obs_panel", {"relationship_id": rid, "stratum": st, "u": u, "panel_key": rid,
                                   "first_ms": T0 - DAY if rid != "nowin" else T0, "session_id": 1})
    for st in ("pair|llm_4of4|10k+", "pair|code|10k+", "ladder|code|<1k", "partition|code|10k+", "pair|code|<1k"):
        store.insert("obs_panel_rates", {"stratum": st, "pi": 0.5, "set_ms": T0, "session_id": 1})
    a = T0 + 1000
    _window(store, 1, "valid1", a, a + 40_000, open_profit=10.0, usd_s=260.0, observed=40_000,
            p_10s=6.0, delays={"10000": [10_000, "open"]})
    for ts, p in ((a, 10.0), (a + 10_000, 6.0), (a + 30_000, 4.0), (a + 40_000, 4.0)):
        _sample(store, 1, ts, p)
    _window(store, 2, "valid1", T0 + 100_000, T0 + 110_000, open_profit=5.0, usd_s=50.0)
    _window(store, 3, "valid2", T0 + 2000, T0 + 7000, open_profit=3.0, usd_s=15.0)
    _window(store, 4, "invalid", T0 + 3000, T0 + 63_000, open_profit=100.0, usd_s=1000.0, strategy_ok=0)
    _window(store, 5, "unjudged", T0 + 4000, T0 + 9000, open_profit=20.0, usd_s=20.0)
    _window(store, 6, "part", T0 + 5000, T0 + 6000, kind="negrisk_partition", open_profit=1.0, usd_s=1.0)
    _window(store, 7, "unjudged", T0 + DAY, T0 + DAY + 1000, open_profit=2.0, usd_s=2.0)  # the next UTC day
    _sample(store, 7, T0 + DAY + 1000, 2.0)  # (the table's largest rowid never leaves with a file)
    store.flush()
    store.close()
    cat = tmp_path / "apab.db"
    db = Database(cat)
    if verdicts:
        db.save_verification_results([
            _verdict("valid1", 1, "valid", picked=T0 + 38_000, done=T0 + 50_000),
            _verdict("valid2", 2, "valid", picked=T0 + 40_000, done=T0 + 55_000),
            _verdict("valid2", 3, "valid", trigger="sample", picked=T0 + 60_000, done=T0 + 61_000),
            _verdict("invalid", 4, "invalid", picked=T0 + 20_000, done=T0 + 34_000),
            _verdict("nowin", 5, "invalid", trigger="sample", picked=T0 + 70_000, done=T0 + 80_000),
        ])
        db.record_llm_call("claude_cli", "m", "verify", 100, 20, 0.0, True, api_cost_usd=0.5,
                        ts="2026-12-01T00:00:00.000000Z")  # outside every judgement: not counted
    db.close()
    return obs, cat


def line(study, name):
    return next(x for x in study["part2"]["lines"] if x["line"].startswith(name))


def test_split_by_verdict_invalid_share_and_coverage(tmp_path):
    obs, cat = build(tmp_path)
    s = judge_study(obs, cat)
    bv = s["part1"]["by_verdict"]
    assert bv["valid"]["relationships"] == 2 and bv["valid"]["windows"] == 3
    assert bv["invalid"]["sum"]["peak_profit"] == 100.0 and bv["invalid"]["strategy_ok_windows"] == 0
    assert bv["not_judged"]["windows"] == 2 and bv["partition"]["windows"] == 1
    assert bv["*"]["sum"]["peak_profit"] == pytest.approx(141.0)
    assert s["part1"]["invalid_share"]["peak_profit"] == pytest.approx(100 / 141, abs=1e-4)
    assert s["part1"]["invalid_share"]["profit_usd_s"] == pytest.approx(1000 / 1348, abs=1e-4)
    prov = s["part1"]["by"]["provenance"]
    assert prov["llm_4of4"]["invalid_share"]["peak_profit"] == pytest.approx(100 / 115, abs=1e-4)
    assert prov["code"]["invalid_share"]["peak_profit"] == 0.0
    assert s["part1"]["by"]["failure_category"]["wrong_direction"]["all"]["windows"] == 1
    assert s["part1"]["by"]["shape"]["partition"]["all"]["windows"] == 1
    # panel members (u < 0.5): all but "invalid" (u 0.9): its weighted share is 0
    assert s["part1"]["panel_weighted"]["invalid_share"]["peak_profit"] == 0.0
    cov = s["coverage"]
    assert cov["relationships_with_window"] == 5 and cov["judged_with_window"] == 3
    assert cov["share_by_measure"]["peak_profit"] == pytest.approx(118 / 141, abs=1e-4)
    assert cov["judged_without_window_in_period"] == 1
    sv = s["sample_validity"]
    assert sv["code"]["valid"] == 1 and sv["code"]["answered"] == 2  # valid2 and nowin, both code
    assert sv["all"]["ci95"][0] < 0.5 < sv["all"]["ci95"][1]


def test_delay_table(tmp_path):
    obs, cat = build(tmp_path)
    s = judge_study(obs, cat)
    p2 = s["part2"]
    assert p2["total"]["open_profit"] == 18.0 and p2["total"]["profit_usd_s"] == 325.0
    assert p2["judge_s_median"] == pytest.approx(6.5)  # valid1 12 s; valid2 1 s (its latest judgement)
    before = line(s, "beforehand")
    assert before["share"]["open_profit"] == 1.0 and before["share"]["profit_usd_s"] == 1.0
    d15 = line(s, "d = 15")
    # valid1 at +15 s: window A still open (25 s left), 6 USDC then, 130 USDC-s after; B whole; valid2 lost
    assert d15["first_window_open_at_t"] == 1 and d15["first_window_left_s_median"] == 25.0
    assert d15["kept"]["open_profit"] == pytest.approx(11.0)
    assert d15["kept"]["peak_profit"] == pytest.approx(11.0)
    assert d15["kept"]["profit_usd_s"] == pytest.approx(180.0)
    assert d15["value_age_s_median"] == 5.0 and d15["partial_windows_without_detail"] == 0
    d60 = line(s, "d = 60")
    assert d60["first_window_open_at_t"] == 0 and d60["kept"]["open_profit"] == 5.0
    later = line(s, "only later")
    assert later["kept"]["profit_usd_s"] == 50.0
    night = line(s, "next night")  # done 50 s / 55 s after T0: only window B
    assert night["kept"]["open_profit"] == 5.0 and night["share"]["open_profit"] == pytest.approx(5 / 18, abs=1e-4)
    measured = line(s, "as measured")  # valid1: judge time 12 s (the latest row with a call); valid2: 1 s
    assert measured["relationships"] == 2 and measured["first_window_open_at_t"] == 2
    text = format_judge_study(s)
    assert "next night" in text and "NOT a random sample" in text and "judge all beforehand" in text


def test_window_after_cases():
    w = Win(1, "r", 1000, 11_000, 11_000, 4.0, 8.0, 6000, None, 50.0, 10_000, ())
    assert window_after(w, 500, ()).sums["open_profit"] == 4.0  # opened after t: whole
    assert window_after(w, 12_000, ()).sums["profit_usd_s"] == 0.0  # closed before t
    k = window_after(w, 3000, [(5000, 8.0)])
    assert k.partial and k.sums["open_profit"] == 4.0 and k.sums["peak_profit"] == 8.0 and k.age_ms == 2000
    assert k.sums["profit_usd_s"] == pytest.approx(50.0 - 4.0 * 2)
    k = window_after(w, 3000, ())
    assert not k.detail


def test_detail_from_an_exported_file_and_a_missing_day(tmp_path):
    obs, cat = build(tmp_path)
    want = judge_study(obs, cat)
    archive = tmp_path / "archive"
    conn = sqlite3.connect(obs, isolation_level=None)
    entry = detail.export_day(conn, archive, T0 - T0 % DAY, now_ms=T0 + 3 * DAY)
    assert entry is not None and entry["rows"]["obs_samples"] == 4
    conn.execute("DELETE FROM obs_samples WHERE ts_ms < ?", (T0 - T0 % DAY + DAY,))
    conn.execute("UPDATE obs_detail_days SET deleted_ms = ?, deleted_rows = 4", (T0 + 3 * DAY,))
    conn.close()
    elsewhere = tmp_path / "share"
    (archive / entry["file"]).parent.rename(tmp_path / "moved")  # the files went to the other machine
    elsewhere.mkdir()
    (tmp_path / "moved").rename(elsewhere / "12")
    got = judge_study(obs, cat, detail_dirs=[archive, elsewhere])
    day = detail._day_text(T0 - T0 % DAY)
    assert got["detail"]["days"][day] == "file" and got["detail"]["files_read"] == 1
    assert line(got, "d = 15")["kept"] == line(want, "d = 15")["kept"]
    missing = judge_study(obs, cat, detail_dirs=[archive])  # not found: reported, not fatal
    assert missing["detail"]["days"][day] == "missing"
    d15 = line(missing, "d = 15")
    assert d15["partial_windows_without_detail"] == 1
    assert d15["kept"]["open_profit"] == pytest.approx(6.0 + 5.0)  # the delay column p_10s is the last value at t
    assert "missing" in format_judge_study(missing)


def _digest(path):
    """The database's bytes and its WAL's (SQLite may create an EMPTY -wal / -shm when a reader
    opens a WAL database whose writer has closed it: no data)."""
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in path.parent.glob(path.name + "*")
            if not p.name.endswith("-shm") and p.stat().st_size}


def test_read_only_while_another_connection_writes(tmp_path):
    obs, cat = build(tmp_path)
    before = (_digest(obs), _digest(cat))
    judge_study(obs, cat)
    assert (_digest(obs), _digest(cat)) == before
    writers = []
    for path in (obs, cat):
        c = sqlite3.connect(path, isolation_level=None)
        c.execute("BEGIN IMMEDIATE")
        writers.append(c)
    writers[0].execute("INSERT INTO obs_samples (window_id, ts_ms, profit) VALUES (99, 1, 1.0)")
    try:
        s = judge_study(obs, cat)
        assert s["relationships_judged"] == 4
    finally:
        for c in writers:
            c.execute("ROLLBACK")
            c.close()


def test_since_until_and_max_windows(tmp_path):
    obs, cat = build(tmp_path)
    s = judge_study(obs, cat, since_ms=T0 + DAY - 1)
    assert s["period"]["windows_read"] == 1 and list(s["part3"]["per_day"]) == [detail._day_text(T0 + DAY)]
    s = judge_study(obs, cat, until_ms=T0 + 3500)
    assert s["period"]["windows_read"] == 3 and s["part2"]["windows"] == 2  # valid1 A, valid2, invalid
    s = judge_study(obs, cat, max_windows=2)
    assert s["period"]["truncated"] and s["period"]["windows_read"] == 2


def test_json_keys_cost_and_part3(tmp_path):
    obs, cat = build(tmp_path)
    db = Database(cat)
    db.record_llm_call("claude_cli", "m", "verify", 1000, 200, 0.0, True, api_cost_usd=0.25,
                    ts=_iso(T0 + 45_000))
    db.close()
    s = judge_study(obs, cat)
    assert {"observe_uid", "period", "settings", "part1", "coverage", "sample_validity", "part2", "part3",
            "detail", "verdicts", "absent_columns"} <= set(s)
    p3 = s["part3"]
    assert p3["candidates"] == 6 and p3["candidates_partitions"] == 1 and p3["judge_all_beforehand_once"] == 5
    day = detail._day_text(T0)
    assert p3["per_day"][day]["first_windows"] == 5 and p3["per_day"][day]["new_candidates"] == 1
    assert p3["cost"]["calls"] == 1 and p3["cost"]["api_cost_usd_mean"] == 0.25
    json.dumps(s)


def _iso(ms):
    from datetime import UTC, datetime
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def test_no_verdicts_yet(tmp_path):
    obs, cat = build(tmp_path, verdicts=False)
    s = judge_study(obs, cat)
    assert s["message"] == NO_VERDICTS
    assert NO_VERDICTS in format_judge_study(s)
    assert judge_study(obs, None)["message"] == NO_VERDICTS


def test_parse_delays():
    assert parse_delays("60, 0,15") == [0, 15, 60]
    assert parse_delays(None) == [0, 15, 20, 60, 300]
    with pytest.raises(ValueError):
        parse_delays("-1")


def test_cli(tmp_path, monkeypatch):
    from test_cli_study import env as env_fixture

    _, run_cli = env_fixture.__wrapped__(tmp_path, monkeypatch)
    (tmp_path / "run").mkdir()
    obs, cat = build(tmp_path / "run")
    out = run_cli("study", "judge", "--db", str(obs), "--catalog", str(cat), "--json", "--delays", "0,30").output
    s = json.loads(out)
    assert [x["line"] for x in s["part2"]["lines"]][:2] == ["beforehand (d = 0)", "d = 30 s"]
    text = run_cli("study", "judge", "--db", str(obs), "--catalog", str(cat), "--since", "2026-01-01").output
    assert "judge study" in text
    run_cli("study", "judge", "--db", str(obs), "--catalog", str(cat), "--delays", "x", code=2)
    empty = Database(tmp_path / "empty.db")
    empty.close()
    assert NO_VERDICTS in run_cli("study", "judge", "--db", str(obs), "--catalog", str(tmp_path / "empty.db")).output
