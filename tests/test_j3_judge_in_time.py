"""``apab study judge`` part 4: the recorded verdict's time T_v, "judged in time" and the profit
left after the verdict, by the verdict's source; the recheck header's time."""

import json

import pytest
from test_v1c_judge_study import DAY, T0, UID, _sample, _verdict, _window, build

from apab.discovery.verify import RECHECK as VERIFY_RECHECK
from apab.discovery.verify import recheck_time_text
from apab.observe import judge_study as js
from apab.observe.judge_study import (
    RECHECK,
    format_judge_study,
    judge_study,
    parse_in_time,
    recheck_header,
    recheck_time_ms,
)
from apab.observe.store import ObservationStore
from apab.observe.verify_requests import UID_KEY
from apab.storage.db import Database

H = 3_600_000
OLD_KEYS = {"observe_uid", "catalog", "verdict_rows", "relationships_judged", "period", "settings", "absent_columns",
            "verdicts", "verdicts_conflicting", "doubtful", "verdicts_from_files", "part1", "coverage",
            "sample_validity", "part2", "part2_doubtful", "part3", "detail"}


def header(at_ms=None):
    at = f" at {recheck_time_text(at_ms)}" if at_ms is not None else ""
    return json.dumps([f"{RECHECK} (same_arrow:a:b){at}: first verdict valid / none / confidence high / model m; "
                       "the second verdict's issues follow, then the first's", "first verdict: x"])


def row(rid, req, verdict, done, *, source="open", trigger="open", calls=1, reused=0, issues="[]", uid=UID):
    r = _verdict(rid, req, verdict, trigger=trigger, picked=done - 10_000, done=done, calls=calls, reused=reused)
    r.update(source_trigger=source, issues=json.loads(issues), obs_uid=uid)
    return r


def build_tv(tmp_path):
    """One relationship per case; every window but samp's opens on T0's UTC day.

    day      open_day verdict 60 s after its first window (10 USDC for 600 s), a later window whole
    night    open verdict 3 h after: its first window lost, a later one whole
    samp     sample verdict an hour BEFORE its only window (the next UTC day)
    rech     open_day verdict 30 s after, rechecked at T0 + 1 h (header with the time)
    rech_old open verdict 100 s after, rechecked with an OLD header (no time)
    reused   answered by reuse at T0 + 6 h; the row that made the call (another observe.db) is open_day at T0 - 2 h
    tmpl     reused from a template (no row with calls anywhere) 5 s after its window opened
    bad      open_day verdict invalid 60 s after (50 USDC for 100 s): what it avoided
    """
    obs = tmp_path / "observe.db"
    store = ObservationStore(obs)
    store.conn.execute("INSERT OR REPLACE INTO obs_meta (key, value) VALUES (?, ?)", (UID_KEY, UID))
    wins = (  # id, rid, opened, seconds open, profit (constant over the window: USDC-s = profit x seconds)
        (1, "day", T0 + 1000, 600, 10.0), (2, "day", T0 + 2 * H, 10, 5.0),
        (3, "night", T0 + 2000, 10, 4.0), (4, "night", T0 + 5 * H, 10, 6.0),
        (5, "samp", T0 + DAY, 10, 2.0),
        (6, "rech", T0 + 4000, 7200, 1.0),
        (7, "rech_old", T0 + 5000, 10, 1.0),
        (8, "reused", T0 + 6000, 10, 3.0),
        (9, "tmpl", T0 + 8000, 10, 7.0),
        (10, "bad", T0 + 7000, 100, 50.0),
    )
    for wid, rid, opened, secs, p in wins:
        _window(store, wid, rid, opened, opened + secs * 1000, open_profit=p, usd_s=p * secs)
        _sample(store, wid, opened, p)
    store.flush()
    store.close()
    cat = tmp_path / "apab.db"
    db = Database(cat)
    db.save_verification_results([
        row("day", 1, "valid", T0 + 61_000, source="open_day"),
        row("night", 2, "valid", T0 + 3 * H),
        row("samp", 3, "valid", T0 - H, source="sample", trigger="sample"),
        row("rech", 4, "valid", T0 + 34_000, source="open_day", calls=2, issues=header(T0 + H)),
        row("rech_old", 5, "valid", T0 + 105_000, calls=2, issues=header()),
        row("reused", 1, "valid", T0 - 2 * H, source="open_day", uid="another-observe-db"),
        row("reused", 6, "valid", T0 + 6 * H, source="open_day", calls=0, reused=1),
        row("tmpl", 7, "valid", T0 + 13_000, source="template", calls=0, reused=1),
        row("bad", 8, "invalid", T0 + 67_000, source="open_day"),
    ])
    db.close()
    return obs, cat


def study(tmp_path, **kw):
    obs, cat = build_tv(tmp_path)
    return judge_study(obs, cat, doubtful_roi=None, **kw)


def by_line(table, name):
    return next(x for x in table["lines"] if x["line"] == name)


def test_header_time_round_trip_and_old_headers():
    assert RECHECK == VERIFY_RECHECK  # the study repeats the constant: keep the two alike
    assert recheck_time_text(T0 + H) == "2026-12-03T02:00:00Z"
    assert recheck_time_ms(json.loads(header(T0 + H))) == T0 + H
    assert recheck_time_ms(header(T0 + H)) == T0 + H  # the column's JSON text works too
    assert recheck_header(header()) == (True, None)  # an old header: a recheck, time unknown
    assert recheck_header(json.dumps(["counterexample: x"])) == (False, None)
    assert recheck_header(None) == (False, None) and recheck_header("not json") == (False, None)
    # a conflict id with a colon-rich time-like text does not confuse the parser
    assert recheck_time_ms([f"{RECHECK} (reversed_arrow:x:y, same_arrow:p:q) at 2026-12-03T02:00:00+00:00: z"]) \
        == T0 + H


def test_verdict_times_by_case(tmp_path):
    p4 = study(tmp_path)["part4"]
    assert p4["time_from"] == {"call": 4, "reused_source": 1, "reused_answer": 1, "recheck": 1,
                               "recheck_no_time": 1, "file": 0, "none": 0}
    assert p4["source_detail"] == {"open": 1, "open_day": 3, "recheck": 1, "recheck_no_time": 1, "sample": 1,
                                   "template": 1}


def test_in_time_by_source_and_day(tmp_path):
    it = study(tmp_path)["part4"]["in_time"]
    assert it["in_time_s"] == 300 and it["relationships"] == 7 and it["in_time"] == 5
    assert it["without_time"] == 1  # rech_old: an old recheck header, left out
    bs = it["by_source"]
    assert (bs["open_day"]["relationships"], bs["open_day"]["in_time"]) == (3, 3)  # day, reused, bad
    assert (bs["open"]["relationships"], bs["open"]["in_time"]) == (1, 0)  # night
    assert (bs["other"]["relationships"], bs["other"]["in_time"]) == (3, 2)  # samp, tmpl; not rech
    assert bs["open_day"]["lag_s_median"] == 60.0 and bs["open_day"]["lag_s_p90"] == 60.0
    assert bs["open"]["lag_s_median"] == pytest.approx(3 * 3600 - 2)
    assert it["by_source_detail"]["recheck"] == {"relationships": 1, "in_time": 0, "share": 0.0}
    assert "recheck_no_time" not in it["by_source_detail"]  # no time: in no count
    day1, day2 = js.day_text(T0), js.day_text(T0 + DAY)
    assert list(it["by_day"]) == [day1, day2]
    assert (it["by_day"][day1]["relationships"], it["by_day"][day1]["in_time"]) == (6, 4)
    assert it["by_day"][day1]["by_source"]["other"] == {"in_time": 1, "relationships": 2}
    assert it["by_day"][day2] == {"relationships": 1, "in_time": 1, "share": 1.0,
                                  "by_source": {"open_day": {"in_time": 0, "relationships": 0},
                                                "open": {"in_time": 0, "relationships": 0},
                                                "other": {"in_time": 1, "relationships": 1}}}


def test_in_time_at_other_limits(tmp_path):
    obs, cat = build_tv(tmp_path)
    wide = judge_study(obs, cat, doubtful_roi=None, in_time_s=3600)["part4"]["in_time"]
    assert wide["in_time"] == 6 and wide["by_source"]["other"]["in_time"] == 3  # rech (3596 s) now in time
    narrow = judge_study(obs, cat, doubtful_roi=None, in_time_s=30)["part4"]["in_time"]
    assert narrow["in_time"] == 3  # samp, reused (before the window), tmpl (5 s)
    assert narrow["share"] == pytest.approx(3 / 7, abs=1e-4)
    assert parse_in_time(None) == 300 and parse_in_time("45") == 45
    with pytest.raises(ValueError):
        parse_in_time("-1")


def test_after_the_verdict_sums(tmp_path):
    av = study(tmp_path)["part4"]["after_verdict"]
    valid = av["valid"]
    assert valid["relationships"] == 7 and valid["without_time"] == 1  # rech_old (old header): no time
    assert valid["without_time_peak"] == pytest.approx(1.0)
    od = by_line(valid, "open_day")  # day (10 at T_v, 5400 USDC-s after) + its later window + reused whole
    assert od["relationships"] == 2 and od["total"]["open_profit"] == pytest.approx(18.0)
    assert od["kept"]["open_profit"] == pytest.approx(18.0) and od["share"]["open_profit"] == 1.0
    assert od["kept"]["profit_usd_s"] == pytest.approx(5400 + 50 + 30)
    assert od["total"]["profit_usd_s"] == pytest.approx(6080) and od["first_window_open_at_t"] == 1
    night = by_line(valid, "open")  # the first window lost, the later one whole
    assert night["kept"]["open_profit"] == pytest.approx(6.0) and night["share"]["open_profit"] == pytest.approx(0.6)
    other = by_line(valid, "other")  # samp whole; rech from T0 + 1 h; tmpl from +5 s; rech_old left out
    assert other["relationships"] == 3
    assert other["kept"]["open_profit"] == pytest.approx(2 + 1 + 7)
    assert other["kept"]["profit_usd_s"] == pytest.approx(20 + (7200 - 3596) + 35)
    assert other["total"]["profit_usd_s"] == pytest.approx(20 + 7200 + 70)  # rech_old's 10 in no sum
    assert other["total"]["open_profit"] == pytest.approx(2 + 1 + 7)
    allv = by_line(valid, "all")
    assert allv["relationships"] == 6
    assert allv["kept"]["open_profit"] == pytest.approx(18 + 6 + 10)
    assert allv["total"]["open_profit"] == pytest.approx(18 + 10 + 10)
    assert all(x["relationships"] <= 6 for x in valid["lines"])
    bad = av["invalid_avoided"]
    assert bad["relationships"] == 1 and bad["without_time"] == 0 and bad["without_time_peak"] == 0
    a = by_line(bad, "open_day")
    assert a["kept"]["open_profit"] == 50.0 and a["kept"]["profit_usd_s"] == pytest.approx(5000 - 50 * 60)
    assert a["share"]["profit_usd_s"] == pytest.approx(0.4)
    assert av["valid_doubtful"] is None  # --doubtful-roi off


def test_verdicts_from_files_keep_the_catalog_time(tmp_path):
    obs, cat = build_tv(tmp_path)
    store = ObservationStore(obs)
    _window(store, 11, "fileonly", T0 + 9000, T0 + 19_000, open_profit=1.0, usd_s=10.0)
    store.flush()
    store.close()
    f = tmp_path / "second.json"
    f.write_text(json.dumps([{"id": "night", "verdict": "invalid", "failure_category": "wrong_direction"},
                             {"id": "fileonly", "verdict": "valid", "failure_category": "none"}]), encoding="utf-8")
    p4 = judge_study(obs, cat, doubtful_roi=None, verdicts_from=[f])["part4"]
    assert p4["time_from"]["file"] == 1 and p4["time_from"]["none"] == 1
    it = p4["in_time"]
    assert it["without_time"] == 2 and it["relationships"] == 7  # fileonly and rech_old left out
    assert it["by_source"]["open"]["relationships"] == 0 and it["by_source_detail"]["file"]["relationships"] == 1
    av = p4["after_verdict"]
    assert av["valid"]["without_time"] == 2 and av["valid"]["without_time_peak"] == pytest.approx(2.0)
    avoided = by_line(av["invalid_avoided"], "other")  # night, now invalid, at the catalog verdict's time
    assert avoided["kept"]["open_profit"] == pytest.approx(6.0)


def test_old_output_unchanged_and_text(tmp_path):
    obs, cat = build(tmp_path)
    s = judge_study(obs, cat)
    assert set(s) - {"part4"} == OLD_KEYS
    text = format_judge_study(s)
    old = format_judge_study({k: v for k, v in s.items() if k != "part4"})
    assert text.startswith(old + "\n\n4. ")  # the new part is appended; every earlier line as it was
    p4 = s["part4"]
    assert {"time_from", "source_detail", "after_verdict", "in_time", "detail"} <= set(p4)
    # the V1c fixture: night verdicts (source open) of the valid ones equal the "next night" line
    v1c_night = next(x for x in s["part2"]["lines"] if x["line"].startswith("next night"))
    assert by_line(p4["after_verdict"]["valid"], "open")["kept"] == v1c_night["kept"]
    json.dumps(s)


def test_text_of_part4(tmp_path):
    text = format_judge_study(study(tmp_path))
    part = text[text.index("\n4. "):]
    assert "judged in time (T_v <= first window opened + 300 s): 5 of 7" in part
    assert "recheck header WITHOUT time: 1, time unknown, left out" in part and "the recheck header's 1" in part
    assert "valid: 1 relationship(s) left out for lack of a time, recorded peak_profit 1.00 USDC" in part
    assert "1 without a time, left out" in part and "flatters" not in part
    assert "invalid avoided: open_day" in part and "valid: open_day" in part
    assert "doubtful" not in part  # off
    with_doubt = format_judge_study(judge_study(*build_tv(tmp_path / "d")))
    assert "doubtful: none with a window in the period" in with_doubt


def test_cli(tmp_path, monkeypatch):
    from test_cli_study import env as env_fixture

    _, run_cli = env_fixture.__wrapped__(tmp_path, monkeypatch)
    (tmp_path / "run").mkdir()
    obs, cat = build_tv(tmp_path / "run")
    base = ("study", "judge", "--db", str(obs), "--catalog", str(cat))
    s = json.loads(run_cli(*base, "--json", "--in-time-s", "3600").output)
    assert s["part4"]["in_time"]["in_time"] == 6
    assert "first window opened + 300 s" in run_cli(*base).output
    run_cli(*base, "--in-time-s", "x", code=2)
