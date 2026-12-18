"""V1e: ``apab study judge`` keeps doubtful "valid" verdicts apart and takes second verdicts from files."""

import json
import sqlite3

import pytest
from test_v1c_judge_study import DAY, T0, _verdict, _window, build, line

from apab.observe import judge_study as js
from apab.observe.judge_study import (
    format_judge_study,
    judge_study,
    parse_doubtful_roi,
    read_file_verdicts,
    with_doubt,
)
from apab.observe.store import ObservationStore
from apab.storage.db import Database


def _roi(obs, **by_id):
    conn = sqlite3.connect(obs, isolation_level=None)
    for wid, roi in by_id.items():
        conn.execute("UPDATE obs_windows SET peak_roi = ? WHERE id = ?", (roi, int(wid.removeprefix("w"))))
    conn.close()


def build_doubt(tmp_path, roi=2.0):
    """The V1c fixture plus "doubt": judged valid, one huge window (peak 5000, peak_roi ``roi``)
    that would carry every valid figure. valid1's smaller window has a high return, its largest
    (window 1) a low one: valid1 stays plain valid."""
    obs, cat = build(tmp_path)
    store = ObservationStore(obs)
    store.insert("obs_panel", {"relationship_id": "doubt", "stratum": "ladder|llm_4of4|10k+", "u": 0.1,
                               "panel_key": "doubt", "first_ms": T0 - DAY, "session_id": 1})
    store.insert("obs_panel_rates", {"stratum": "ladder|llm_4of4|10k+", "pi": 0.5, "set_ms": T0, "session_id": 1})
    _window(store, 8, "doubt", T0 + 6000, T0 + 66_000, open_profit=1000.0, peak=5000.0, peak_ms=T0 + 30_000,
            usd_s=50_000.0)
    store.flush()
    store.close()
    _roi(obs, w8=roi, w1=0.1, w2=3.0)
    db = Database(cat)
    db.save_verification_results([_verdict("doubt", 6, "valid", picked=T0 + 90_000, done=T0 + 99_000)])
    db.close()
    return obs, cat


def test_class_by_threshold(tmp_path):
    assert with_doubt("valid", 0.5, 0.5) == "valid"  # at the threshold: plain
    assert with_doubt("valid", 0.51, 0.5) == "valid_doubtful"
    assert with_doubt("valid", 9.0, None) == "valid" and with_doubt("invalid", 9.0, 0.5) == "invalid"
    assert with_doubt("valid", None, 0.5) == "valid"
    assert parse_doubtful_roi(None) == 0.5 and parse_doubtful_roi("0") is None and parse_doubtful_roi("none") is None
    assert parse_doubtful_roi("1.5") == 1.5
    with pytest.raises(ValueError):
        parse_doubtful_roi("-1")
    obs, cat = build_doubt(tmp_path, roi=0.5)
    assert "valid_doubtful" not in judge_study(obs, cat)["part1"]["by_verdict"]  # at: not above
    _roi(obs, w8=0.51)
    s = judge_study(obs, cat)
    assert s["part1"]["by_verdict"]["valid_doubtful"]["relationships"] == 1
    assert s["doubtful"]["relationships"] == 1 and s["doubtful"]["largest"][0]["rid"] == "doubt"
    assert "valid_doubtful" not in judge_study(obs, cat, doubtful_roi=None)["part1"]["by_verdict"]  # off
    # the return is that of the window with the largest peak_profit: valid1's window 2 (roi 3.0) does not count
    assert s["part1"]["by_verdict"]["valid"]["relationships"] == 2


def test_part1_and_part2_with_a_dominating_doubtful(tmp_path):
    ref_obs, ref_cat = build(tmp_path / "ref")
    ref = judge_study(ref_obs, ref_cat)
    obs, cat = build_doubt(tmp_path / "doubt")
    s = judge_study(obs, cat)
    p1 = s["part1"]
    assert p1["by_verdict"]["valid_doubtful"]["sum"]["peak_profit"] == 5000.0
    assert p1["doubtful_share"]["peak_profit"] == pytest.approx(5000 / 5141, abs=1e-4)
    assert p1["invalid_share"]["peak_profit"] == pytest.approx(100 / 5141, abs=1e-4)
    assert p1["valid_share"]["peak_profit"] == pytest.approx(18 / 5141, abs=1e-4)
    assert p1["by"]["provenance"]["llm_4of4"]["doubtful_share"]["peak_profit"] == pytest.approx(5000 / 5115, abs=1e-4)
    assert s["coverage"]["doubtful_with_window"] == 1
    # the plain-valid timing table is the one computed without it
    assert s["part2"] == ref["part2"]
    pd = s["part2_doubtful"]
    assert pd["relationships"] == 1 and pd["total"]["peak_profit"] == 5000.0
    assert line({"part2": pd}, "beforehand")["share"]["peak_profit"] == 1.0
    # switched off, it joins the valid ones and carries the table
    off = judge_study(obs, cat, doubtful_roi=None)
    assert off["part2"]["relationships"] == 3 and off["part2"]["total"]["peak_profit"] == 5018.0
    text = format_judge_study(s)
    assert "valid_doubtful" in text and "share on plain valid" in text and "same for the valid_doubtful" in text


def test_off_equals_the_old_output(tmp_path):
    obs, cat = build_doubt(tmp_path, roi=None)  # nothing doubtful: the figures as without the doubtful filter
    want = judge_study(obs, cat)
    _roi(obs, w8=2.0)
    got = judge_study(obs, cat, doubtful_roi=None)
    for k in ("part1", "coverage", "sample_validity", "part2", "part3", "detail", "verdicts", "period"):
        assert got[k] == want[k], k
    assert got["part2_doubtful"] is None and got["doubtful"]["threshold"] is None
    text = format_judge_study(got)
    assert "doubtful" not in text
    assert text.splitlines()[0] == format_judge_study(want).splitlines()[0].replace(", of which 0 doubtful", "")


def _rows(path, rows):
    path.write_text(json.dumps(rows), encoding="utf-8")
    return path


FILE_ROWS = [
    {"id": "doubt", "title": "t", "status": "proposed", "verdict": "invalid", "failure_category": "wrong_direction",
     "confidence": "high", "judge_s": 20.0, "calls": 1, "arrow_tests": [{"constraint": "A -> B", "holds": False}]},
    {"id": "valid2", "error": "usage limit", "calls": 0},  # ignored: the catalog's verdict stays
    {"id": "invalid", "verdict": "valid", "failure_category": "none", "confidence": "high", "judge_s": 3.0},
    {"id": "nothing", "title": "x"},  # no verdict: ignored
]


def test_verdicts_from_a_file(tmp_path):
    obs, cat = build_doubt(tmp_path)
    f = _rows(tmp_path / "second.json", FILE_ROWS)
    s = judge_study(obs, cat, verdicts_from=[f])
    fv = s["verdicts_from_files"]
    assert fv["files"] == [str(f)] and fv["rows"] == 4
    assert fv["relationships"] == 2 and fv["ignored_error"] == 1 and fv["ignored_no_verdict"] == 1
    assert fv["changed"] == 2 and fv["with_arrow_tests"] == 1 and fv["judge_time_from_file"] == 2
    ch = fv["changes"]
    assert ch["valid_doubtful -> invalid"] == {"relationships": 1, "peak_profit": 5000.0,
                                               "failure_categories": {"wrong_direction": 1}, "rids": ["doubt"]}
    assert ch["invalid -> valid"]["peak_profit"] == 100.0
    # replaced in every table
    bv = s["part1"]["by_verdict"]
    assert bv["invalid"]["relationships"] == 1 and bv["invalid"]["sum"]["peak_profit"] == 5000.0
    assert "valid_doubtful" not in bv and bv["valid"]["relationships"] == 3
    assert s["verdicts"]["valid"] == 3 and s["part2"]["relationships"] == 3
    assert s["part2"]["judge_time_from"] == {"catalog": 2, "file": 1}  # "invalid" timed by its file row (3 s)
    assert line(s, "as measured")["relationships"] == 3
    text = format_judge_study(s)
    assert "second verdicts from files" in text and "valid_doubtful -> invalid" in text and str(f) in text
    assert judge_study(obs, cat)["verdicts_from_files"] is None  # option absent: nothing changes


def test_verdicts_from_a_directory(tmp_path):
    obs, cat = build_doubt(tmp_path)
    d = tmp_path / "judged"
    d.mkdir()
    _rows(d / "a.json", FILE_ROWS[:2])
    _rows(d / "b.json", [{"id": "doubt", "verdict": "uncertain", "failure_category": "other"}])  # later: wins
    (d / "c.json").write_text("{not json", encoding="utf-8")
    (d / "notes.txt").write_text("x", encoding="utf-8")
    s = judge_study(obs, cat, verdicts_from=[d])
    fv = s["verdicts_from_files"]
    assert len(fv["files"]) == 2 and len(fv["errors"]) == 1 and fv["duplicates"] == 1
    assert list(fv["changes"]) == ["valid_doubtful -> uncertain"]
    assert s["part1"]["by_verdict"]["uncertain"]["relationships"] == 1
    got, info = read_file_verdicts([d / "a.json", d / "b.json"])
    assert got["doubt"].verdict == "uncertain" and info["rows"] == 3


def test_absolute_sums_and_small_panel(tmp_path, monkeypatch):
    obs, cat = build(tmp_path)
    s = judge_study(obs, cat)
    text = format_judge_study(s)
    assert "recorded total (= 100%): open_profit 18.00, peak_profit 18.00" in text
    assert "profit_usd_s 325 USDC-s" in text and "peak USDC" in text
    pw = s["part1"]["panel_weighted"]
    assert pw["relationships_with_window"] == 4 and pw["too_few"]  # valid1, valid2, unjudged, part
    assert "4 panel relationships with a window: too few to say" in text
    monkeypatch.setattr(js, "PANEL_FEW", 3)
    s = judge_study(obs, cat)
    assert not s["part1"]["panel_weighted"]["too_few"]
    assert "weighted 1/pi: share on invalid open_profit 0.0%" in format_judge_study(s)


def test_json_keys(tmp_path):
    obs, cat = build_doubt(tmp_path)
    s = judge_study(obs, cat, verdicts_from=[_rows(tmp_path / "r.json", FILE_ROWS)])
    assert {"doubtful", "verdicts_from_files", "part2_doubtful"} <= set(s)
    assert {"threshold", "return", "relationships", "largest"} <= set(s["doubtful"])
    assert {"invalid_share", "doubtful_share", "valid_share", "panel_weighted"} <= set(s["part1"])
    assert {"relationships_with_window", "too_few", "doubtful_share"} <= set(s["part1"]["panel_weighted"])
    assert {"doubtful_with_window", "doubtful_share_by_measure"} <= set(s["coverage"])
    assert {"judge_time_from", "total", "total_window_s"} <= set(s["part2"])
    assert {"changes", "changed", "unchanged", "files", "errors", "ignored_error"} <= set(s["verdicts_from_files"])
    json.dumps(s)


def test_cli(tmp_path, monkeypatch):
    from test_cli_study import env as env_fixture

    _, run_cli = env_fixture.__wrapped__(tmp_path, monkeypatch)
    (tmp_path / "run").mkdir()
    obs, cat = build_doubt(tmp_path / "run")
    d = tmp_path / "files"
    d.mkdir()
    _rows(d / "x.json", FILE_ROWS)
    base = ("study", "judge", "--db", str(obs), "--catalog", str(cat))
    s = json.loads(run_cli(*base, "--json").output)
    assert s["doubtful"]["relationships"] == 1
    s = json.loads(run_cli(*base, "--json", "--doubtful-roi", "none", "--verdicts-from", str(d)).output)
    assert s["doubtful"]["threshold"] is None and s["verdicts_from_files"]["relationships"] == 2
    assert "valid_doubtful" in run_cli(*base, "--doubtful-roi", "1.5").output
    run_cli(*base, "--doubtful-roi", "x", code=2)
    run_cli(*base, "--verdicts-from", str(tmp_path / "nope.json"), code=2)
