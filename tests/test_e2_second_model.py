"""A second model's opinion on a sample of relationships (``discover judge --model``), the sample
writer (``study judge-sample``), the second-opinion and confidence tables of ``study judge`` and
the fixed test set (``--benchmark``). Offline: fake backends only, no model call, no network."""

import asyncio
import json

import pytest
from test_v1_nightly_verify import settings, snapshot
from test_v1d_judge_direction import RIGHT, WRONG, answer, catalog, config, stored
from typer.testing import CliRunner

import apab.cli as cli
from apab.discovery.llm import FakeBackend, UsageLimitReached
from apab.discovery.verify import judge_relationships, with_judge_model
from apab.storage.db import Database

SECOND = "second-model"


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "apab.db")
    yield d
    d.close()


def _results(path):
    import sqlite3

    conn = sqlite3.connect(path)
    try:
        return sorted(map(repr, conn.execute("SELECT * FROM verification_results").fetchall()))
    finally:
        conn.close()


# ====================================================================== 1. discover judge --model


async def test_model_and_effort_reach_the_backend_and_the_rows(db):
    catalog(db, WRONG, RIGHT)
    be = FakeBackend({"verify": [answer(), answer("invalid")]}, usage={"verify": (1000, 200)})
    rows = await judge_relationships(db, settings(), be, ["llm-wrong", "llm-right"], model=SECOND, effort="max")
    assert [c["model"] for c in be.calls] == [SECOND, SECOND] and {c["effort"] for c in be.calls} == {"max"}
    for r in rows:
        assert (r["judge_model"], r["judge_effort"], r["model"]) == (SECOND, "max", SECOND)
        assert (r["calls"], r["input_tokens"], r["output_tokens"], r["usage_known"]) == (1, 1000, 200, True)
        assert r["api_cost_usd"] > 0 and r["judge_s"] >= 0
    assert [r["verdict"] for r in rows] == ["valid", "invalid"]
    # without --model: the configured judge, the same keys
    be2 = FakeBackend({"verify": [answer()]})
    (row,) = await judge_relationships(db, settings(), be2, ["llm-wrong"])
    assert be2.calls[0]["model"] == settings().discovery.verifier_model == row["judge_model"]


def test_with_judge_model():
    s = settings()
    assert with_judge_model(s) is s
    d = with_judge_model(s, SECOND, "low").discovery
    assert (d.verifier_model, d.verifier_effort) == (SECOND, "low")
    assert s.discovery.verifier_model != SECOND  # the settings given are not changed
    for bad in ((None, "huge"), ("  ", None)):
        with pytest.raises(ValueError):
            with_judge_model(s, *bad)


async def test_a_model_run_leaves_the_stored_verdicts_statuses_and_templates_as_they_were(db, tmp_path):
    rels = catalog(db, WRONG, RIGHT)
    stored(db, "llm-wrong", "valid", "none", req=1)  # the nightly judge's verdict
    stored(db, "llm-right", "valid", "none", req=2)
    before = snapshot(tmp_path / "apab.db")  # every table but llm_calls
    table = _results(tmp_path / "apab.db")
    be = FakeBackend({"verify": [answer("invalid"), answer("invalid")]})
    rows = await judge_relationships(db, settings(), be, ["llm-wrong", "llm-right"], model=SECOND)
    assert [r["verdict"] for r in rows] == ["invalid", "invalid"]  # the second model disagrees...
    assert _results(tmp_path / "apab.db") == table  # ...and verification_results is as it was
    assert snapshot(tmp_path / "apab.db") == before  # no status, no template, nothing else
    assert {rid: db.get_relationship(rid).status for rid in rels} == {rid: r.status for rid, r in rels.items()}
    calls = db._query("SELECT model, purpose FROM llm_calls")
    assert [(c["model"], c["purpose"]) for c in calls] == [(SECOND, "verify")] * 2  # its calls are recorded


async def test_max_and_a_stop_leave_the_rest_not_judged(db):
    catalog(db, WRONG, RIGHT)
    seen = []
    be = FakeBackend({"verify": [answer(), answer()]})
    rows = await judge_relationships(db, settings(), be, ["llm-wrong", "llm-right"], max_judged=1, on_row=seen.append)
    assert len(be.calls) == 1 and [r["id"] for r in seen] == ["llm-wrong"]
    assert rows[1]["not_judged"] and "--max 1" in rows[1]["error"] and "verdict" not in rows[1]
    be = FakeBackend({"verify": [UsageLimitReached("limit"), answer()]})
    seen.clear()
    rows = await judge_relationships(db, settings(), be, ["llm-wrong", "llm-right"], on_row=seen.append)
    assert seen == [] and all(r["not_judged"] for r in rows) and len(be.calls) == 1


def _cli(tmp_path, *args):
    return CliRunner().invoke(cli.app, ["--config", str(config(tmp_path)), "discover", "judge", *args])


async def test_cli_model_max_resume_and_a_readable_file(db, tmp_path, monkeypatch):
    rels = catalog(db, WRONG, RIGHT)
    stored(db, "llm-wrong", "valid", "none", req=1)
    table = _results(tmp_path / "apab.db")
    ids = tmp_path / "ids.txt"
    ids.write_text("llm-wrong\ttop\nllm-right\trandom\n# a comment\n")
    out = tmp_path / "second.json"
    be = FakeBackend({"verify": [answer("invalid"), answer()]}, usage={"verify": (10, 5)})
    monkeypatch.setattr(cli, "_llm_backend", lambda settings, *a, **k: (be, settings))
    r = await asyncio.to_thread(_cli, tmp_path, "--from-file", str(ids), "--model", SECOND, "--effort", "low",
                                "--out", str(out), "--max", "1")
    assert r.exit_code == 0, r.output
    assert "1 row(s) written" in r.output and "1 not judged" in r.output and "not judged: not judged: --max 1" \
        in r.output
    rows = json.loads(out.read_text())  # the file after the stop: a whole JSON list
    assert [x["id"] for x in rows] == ["llm-wrong"] and rows[0]["judge_model"] == SECOND
    assert not (tmp_path / "second.json.part").exists()
    # without --resume an existing file is refused (a paid run is never overwritten)
    r = await asyncio.to_thread(_cli, tmp_path, "--from-file", str(ids), "--model", SECOND, "--out", str(out))
    assert r.exit_code == 2 and "--resume" in r.output and len(be.calls) == 1
    # another model on the same file: refused
    r = await asyncio.to_thread(_cli, tmp_path, "--from-file", str(ids), "--model", "third", "--out", str(out),
                                "--resume")
    assert r.exit_code == 2 and "another judge model" in r.output
    # --resume: the judged id is skipped, the other one judged once
    r = await asyncio.to_thread(_cli, tmp_path, "--from-file", str(ids), "--model", SECOND, "--effort", "low",
                                "--out", str(out), "--resume")
    assert r.exit_code == 0, r.output
    assert len(be.calls) == 2 and "1 of 2 id(s) already judged" in r.output
    rows = json.loads(out.read_text())
    assert [(x["id"], x["verdict"]) for x in rows] == [("llm-wrong", "invalid"), ("llm-right", "valid")]
    # once more: nothing left, no call
    r = await asyncio.to_thread(_cli, tmp_path, "--from-file", str(ids), "--model", SECOND, "--out", str(out),
                                "--resume")
    assert r.exit_code == 0 and "nothing left" in r.output and len(be.calls) == 2
    assert _results(tmp_path / "apab.db") == table
    assert {rid: db.get_relationship(rid).status for rid in rels} == {rid: x.status for rid, x in rels.items()}
    # an error row (a usage limit) is judged again on --resume
    out2 = tmp_path / "b.json"
    be.responses["verify"] = [UsageLimitReached("limit")]
    r = await asyncio.to_thread(_cli, tmp_path, "--id", "llm-right", "--model", SECOND, "--out", str(out2))
    assert r.exit_code == 0 and "0 row(s) written" in r.output and not out2.exists()
    for bad in (("--id", "x", "--resume"), ("--id", "x", "--effort", "huge")):
        assert (await asyncio.to_thread(_cli, tmp_path, *bad)).exit_code == 2


def test_from_file_ignores_the_reason_column():
    assert cli._id_of_line("rel-1\ttop") == "rel-1"
    assert cli._id_of_line("  rel-2  # note") == "rel-2"
    assert cli._id_of_line("# only a comment") == ""


# ====================================================================== the study fixture
# Dip ladders over dip50..dip35, one implication each. Right direction: lower -> higher threshold.
# rid: (prefix, levels, right direction?, stored verdict, its confidence, peak_profit, open_roi)
from test_v1c_judge_study import _window  # noqa: E402
from test_v1d_judge_direction import chain  # noqa: E402

from apab.discovery.verify import RECHECK  # noqa: E402
from apab.observe.judge_study import (  # noqa: E402
    format_judge_study,
    format_sample,
    judge_benchmark,
    judge_sample,
    judge_study,
    read_sample,
    sample_text,
)
from apab.observe.store import ObservationStore  # noqa: E402
from apab.observe.verify_requests import UID_KEY, definition_hash  # noqa: E402

UID = "obs-e2"
DAY = 86_400_000
T1 = 20792 * DAY + 3_600_000  # 2026-12-05 01:00 UTC
FIX = {
    "b1": ("B", (40, 35), False, "invalid", "high", 50.0, 0.30),  # overturned by a recheck (first: valid, low)
    "b2": ("E", (45, 40), True, "valid", "low", 40.0, 0.02),  # violated at resolution
    "b3": ("F", (40, 35), True, "valid", "high", 500.0, 0.03),  # the second model says invalid (top money)
    "g1": ("G", (45, 40), True, "valid", "high", 30.0, 0.02),
    "g2": ("H", (40, 35), True, "valid", "high", 20.0, 0.02),
    "g3": ("I", (50, 40), True, "valid", "high", 10.0, 0.04),
    "g4": ("J", (50, 35), True, "valid", "high", 8.0, 0.01),
    "g5": ("K", (50, 45), True, "valid", "high", 6.0, 0.005),  # in a reversed-arrow conflict with c1
    "g6": ("M", (45, 35), True, "valid", "low", 4.0, 0.02),
    "c1": ("C", (50, 45), False, "valid", "medium", 2.0, 0.8),  # the wrong ladder: in conflict, doubtful
    "x1": ("X", (50, 40), False, "invalid", "high", 1.0, 0.01),  # wrong_direction, no valid one shares its arrow
}


def build_e2(tmp_path):
    from test_v1d_judge_direction import catalog as make_catalog

    cat = tmp_path / "apab.db"
    db = Database(cat)
    rels = make_catalog(db, *[(rid, p, chain(p, lv, reverse=right)) for rid, (p, lv, right, *_r) in FIX.items()])
    # chain() over two levels: one implication; the markets are those two levels only
    rows = []
    for i, (rid, (_p, _lv, _right, verdict, conf, _peak, _roi)) in enumerate(FIX.items(), 1):
        issues = []
        if rid == "b1":
            issues = [f"{RECHECK} (same_arrow:b1:z9) at 2026-12-06T02:00:00Z: first verdict valid / none / "
                      "confidence low / model m; the second verdict's issues follow, then the first's"]
        rows.append({"obs_uid": UID, "req_id": i, "rid": rid, "trigger": "open", "def_hash": definition_hash(rels[rid]),
                     "requested_ms": T1, "picked_ms": T1 + 10_000, "done_ms": T1 + 20_000 + i, "model": "m",
                     "verdict": verdict, "failure_category": "none" if verdict == "valid" else "wrong_direction",
                     "confidence": conf, "issues": issues, "reused": 0, "calls": 1, "error": None,
                     "status_after": "proposed", "source_trigger": "open"})
    db.save_verification_results(rows)
    db.close()
    obs = tmp_path / "observe.db"
    store = ObservationStore(obs)
    store.conn.execute("INSERT OR REPLACE INTO obs_meta (key, value) VALUES (?, ?)", (UID_KEY, UID))
    for i, (rid, (*_x, peak, _roi)) in enumerate(FIX.items(), 1):
        store.insert("obs_panel", {"relationship_id": rid, "stratum": "ladder|llm_4of4|10k+", "u": 0.1,
                                   "panel_key": rid, "first_ms": T1 - DAY, "session_id": 1})
        _window(store, i, rid, T1 + i * 1000, T1 + i * 1000 + 5000, open_profit=peak, usd_s=peak)
    _window(store, 99, "g1", T1 - 3 * DAY, T1 - 3 * DAY + 5000, open_profit=1000.0)  # before the period
    store.insert("obs_panel_rates", {"stratum": "ladder|llm_4of4|10k+", "pi": 0.5, "set_ms": T1, "session_id": 1})
    for rid, state in (("b2", "violated"), ("g1", "held"), ("g5", "held"), ("g4", "consistent_so_far")):
        store.insert("obs_rel_truth", {"rid": rid, "state": state})
    store.flush()
    for i, (_rid, (*_x, roi)) in enumerate(FIX.items(), 1):
        store.conn.execute("UPDATE obs_windows SET open_roi = ?, peak_roi = ?, open_gap = ? WHERE id = ?",
                           (roi, roi, -roi, i))
    store.close()
    return obs, cat


SINCE = T1 - 3_600_000


# ====================================================================== 2. the sample writer


def test_the_sample_writer_three_groups(tmp_path):
    obs, cat = build_e2(tmp_path)
    s = judge_sample(obs, cat, since_ms=SINCE, top=2, random_n=3, seed=7, disputed=True)
    again = judge_sample(obs, cat, since_ms=SINCE, top=2, random_n=3, seed=7, disputed=True)
    assert s["items"] == again["items"]  # stable with the seed
    reasons = {x["id"]: x["reason"] for x in s["items"]}
    assert len(reasons) == len(s["items"])  # no id twice
    assert [x["id"] for x in s["items"] if x["reason"] == "top"] == ["b3", "b2"]  # the largest peak (period only)
    rnd = [r for r, g in reasons.items() if g == "random"]
    assert len(rnd) == 3 and not {"b3", "b2", "b1", "x1"} & set(rnd)  # from the rest of the valid class
    # disputed: rechecked b1 (invalid now), conflicting c1 / g5, doubtful c1; whatever is not drawn before
    assert {r for r, g in reasons.items() if g == "disputed"} == {"b1", "c1", "g5"} - set(rnd)
    assert "x1" not in reasons
    assert s["pool"] == 9 and s["groups"]["top"]["peak_profit"] == 540.0 and s["conflicts"] == 1
    other = judge_sample(obs, cat, since_ms=SINCE, verdict_class="invalid", top=5)
    assert [x["id"] for x in other["items"]] == ["b1", "x1"]
    text = sample_text(s)
    f = tmp_path / "ids.txt"
    f.write_text(text)
    assert read_sample(f) == reasons
    assert [cli._id_of_line(x) for x in text.splitlines() if cli._id_of_line(x)] == list(reasons)
    out = format_sample(s)
    assert "top" in out and "540" in out
    # without --since g1's old window counts: it takes a top place
    assert judge_sample(obs, cat, top=1)["items"][0]["id"] == "g1"


def test_cli_judge_sample(tmp_path, monkeypatch):
    from test_cli_study import env as env_fixture

    _, run_cli = env_fixture.__wrapped__(tmp_path, monkeypatch)
    (tmp_path / "run").mkdir()
    obs, cat = build_e2(tmp_path / "run")
    before = snapshot(cat, skip=())
    ids = tmp_path / "ids.txt"
    base = ("study", "judge-sample", "--db", str(obs), "--catalog", str(cat))
    r = run_cli(*base, "--out", str(ids), "--since", "2026-12-05", "--top-money", "2", "--random", "2",
                "--seed", "1", "--disputed")
    assert "id(s) written to" in r.output and "disputed" in r.output
    assert set(read_sample(ids).values()) == {"top", "random", "disputed"}
    s = json.loads(run_cli(*base, "--out", str(ids), "--top-money", "1", "--json").output)
    assert len(s["items"]) == 1
    run_cli(*base, code=2)  # neither --out nor --benchmark
    run_cli(*base, "--out", str(ids), "--class", "maybe", code=2)
    assert snapshot(cat, skip=()) == before  # read-only


# ====================================================================== 3. the second-opinion table


def _run_file(path, rows):
    path.write_text(json.dumps([{"judge_model": SECOND, "model": SECOND, "calls": 1, "input_tokens": 1000,
                                 "output_tokens": 100, "cost_usd": 0.0, "api_cost_usd": 0.25, "judge_s": 30.0,
                                 "confidence": "medium", "failure_category": "none" if v == "valid" else "wrong_direction",
                                 "id": rid, "verdict": v} for rid, v in rows]))
    return path


def test_the_second_opinion_table(tmp_path):
    obs, cat = build_e2(tmp_path)
    sample = tmp_path / "ids.txt"
    sample.write_text("# x\nb3\ttop\ng1\trandom\ng2\trandom\ng3\trandom\n")
    run = _run_file(tmp_path / "run.json", [("b3", "invalid"), ("g1", "uncertain"), ("g2", "valid"),
                                            ("g3", "valid")])
    s = judge_study(obs, cat, since_ms=SINCE, verdicts_from=[run], sample=sample)
    so = s["verdicts_from_files"]["second_opinion"]
    assert so["pairs"] == {"valid -> valid": 2, "valid -> invalid": 1, "valid -> uncertain": 1}
    flips = so["valid_to_not_valid"]
    assert [x["id"] for x in flips] == ["b3", "g1"]  # the largest peak first
    assert flips[0] == {"id": "b3", "second": "invalid", "reason": "top", "failure_first": "none",
                        "failure_second": "wrong_direction", "confidence_first": "high",
                        "confidence_second": "medium", "open_gap": -0.03, "peak_profit": 500.0}
    top, rnd = so["by_reason"]["top"], so["by_reason"]["random"]
    assert (top["first_valid"], top["not_valid"], top["money_rate"]) == (1, 1, 1.0)
    assert (rnd["first_valid"], rnd["not_valid"], rnd["in_sample"]) == (3, 1, 3)
    assert rnd["rate"] == pytest.approx(1 / 3, abs=1e-4) and rnd["too_few"]  # the interval is wider than the estimate
    assert rnd["money_rate"] == pytest.approx(30 / 60, abs=1e-4)
    c = so["cost"]
    assert c["api_cost_usd_per_relationship"] == 0.25 and c["models"] == [SECOND]
    assert c["valid_with_window"] == 9  # the nightly judge's valid ones with a window (c1 included; b1 invalid now)
    assert c["all_valid_with_window_usd"] == 2.25
    assert c["first_windows_per_day_usd"] == pytest.approx(0.25 * c["first_windows_per_day"])
    text = format_judge_study(s)
    assert "second opinion" in text and "too few to say" in text and "money rate" in text
    assert "valid -> invalid 1" in text
    # the old change table is still there, unchanged in its keys
    assert s["verdicts_from_files"]["changes"]["valid -> invalid"]["rids"] == ["b3"]
    # without --sample: one "all" group, said not to be a random sample
    s2 = judge_study(obs, cat, since_ms=SINCE, verdicts_from=[run])
    assert list(s2["verdicts_from_files"]["second_opinion"]["by_reason"]) == ["all"]
    assert "not a random sample" in format_judge_study(s2)


# ====================================================================== 4. does the judge know when it is unsure


def test_the_confidence_table(tmp_path):
    obs, cat = build_e2(tmp_path)
    run = _run_file(tmp_path / "run.json", [("b3", "invalid")])
    s = judge_study(obs, cat, since_ms=SINCE, verdicts_from=[run])
    t = s["part4"]["judge_confidence"]
    assert t["relationships"] == 10  # every first-valid one with a window: b1 by its recheck header's first verdict
    b = t["by_confidence"]
    assert list(b) == ["low", "medium", "high"]
    assert (b["low"]["relationships"], b["low"]["known_bad"]) == (3, 2)  # b1 overturned, b2 violated, g6
    assert b["low"]["by_evidence"]["overturned"] == 1 and b["low"]["by_evidence"]["violated"] == 1
    assert (b["medium"]["relationships"], b["medium"]["flagged"], b["medium"]["known_bad"]) == (1, 1, 0)  # c1
    assert b["medium"]["by_evidence"]["in_conflict"] == 1 and b["medium"]["by_evidence"]["doubtful"] == 1
    assert (b["high"]["relationships"], b["high"]["known_bad"], b["high"]["flagged"]) == (6, 1, 2)  # b3; g5
    low = t["send_below"][0]
    assert low["at_or_below"] == "low" and (low["known_bad_caught"], low["known_bad"]) == (2, 3)
    assert low["sent"] == 3 and low["sent_share"] == pytest.approx(0.3)
    assert t["send_below"][-1]["known_bad_caught_share"] == 1.0
    assert t["by_trait"]["shape"]["ladder"]["relationships"] == 10
    assert t["by_trait"]["implications"]["1"]["relationships"] == 10
    assert t["by_trait"]["open_roi"][">= 50%"]["relationships"] == 1  # c1
    text = format_judge_study(s)
    assert "5. does the judge know when it is unsure" in text
    assert "every valid at or below 'low' to a second model: 3 sent" in text and "catches 2/3 known bad" in text
    # no file: no "contradicted" evidence read, b3 is no longer known bad; doubtful off: never named
    s = judge_study(obs, cat, since_ms=SINCE, doubtful_roi=None)
    t = s["part4"]["judge_confidence"]
    assert t["by_confidence"]["high"]["known_bad"] == 0 and not t["evidence_read"]["contradicted"]
    assert "doubtful" not in format_judge_study(s)


# ====================================================================== 5. old output unchanged


def test_old_figures_and_lines_unchanged(tmp_path):
    from test_v1c_judge_study import build

    obs, cat = build(tmp_path)
    s = judge_study(obs, cat)
    text = format_judge_study(s)
    without = {k: v for k, v in s.items() if k != "part4"}
    old4 = {k: v for k, v in s["part4"].items() if k != "judge_confidence"}
    old_text = format_judge_study({**without, "part4": old4})
    assert text.startswith(old_text + "\n\n5. ")  # appended; every earlier line as it was
    assert "benchmark" not in s


# ====================================================================== 6. the fixed test set


def test_the_benchmark_and_its_score(tmp_path):
    obs, cat = build_e2(tmp_path)
    answers = tmp_path / "answers.txt"
    answers.write_text("# by hand\ng3\tinvalid\tthe rules differ\nb2\tvalid\toverride\n")
    from apab.observe.judge_study import read_answers

    bench = judge_benchmark(obs, cat, answers=read_answers(answers))
    got = {x["id"]: (x["expected"], x["reason"]) for x in bench["items"]}
    assert got == {"g3": ("invalid", "answers"), "b2": ("valid", "answers"), "b1": ("invalid", "overturned"),
                   "g1": ("valid", "held")}  # g5 held but in a conflict: left out
    assert bench["counts"] == {"answers": 2, "violated": 0, "overturned": 1, "held": 1}
    assert judge_benchmark(obs, cat)["counts"]["violated"] == 1
    assert judge_benchmark(obs, cat, held_max=0)["counts"]["held"] == 0
    bfile = tmp_path / "bench.json"
    bfile.write_text(json.dumps(bench))
    run = _run_file(tmp_path / "run.json", [("g3", "invalid"), ("b1", "valid"), ("g1", "uncertain")])
    s = judge_study(obs, cat, since_ms=SINCE, verdicts_from=[run], benchmark=bfile)
    sc = s["benchmark"]["second"]
    assert (sc["judged"], sc["not_judged"], sc["invalid_caught"], sc["invalid_missed"]) == (3, 1, 1, 1)
    assert (sc["valid_rejected"], sc["valid_rejected_as_uncertain"], sc["api_cost_usd"]) == (1, 1, 0.75)
    assert sc["missed_ids"] == ["b1"] and sc["rejected_ids"] == ["g1"]
    ni = s["benchmark"]["nightly"]  # the stored verdicts: b1 invalid now (caught), g3 valid (missed)
    assert (ni["invalid_caught"], ni["invalid_missed"], ni["valid_kept"]) == (1, 1, 2)
    text = format_judge_study(s)
    assert "benchmark" in text and "missed: b1" in text
    with pytest.raises(ValueError):
        judge_study(obs, cat, benchmark=run)  # not a benchmark file


def test_cli_benchmark_and_study_options(tmp_path, monkeypatch):
    from test_cli_study import env as env_fixture

    _, run_cli = env_fixture.__wrapped__(tmp_path, monkeypatch)
    (tmp_path / "run").mkdir()
    obs, cat = build_e2(tmp_path / "run")
    bench, ids = tmp_path / "bench.json", tmp_path / "bench.txt"
    r = run_cli("study", "judge-sample", "--db", str(obs), "--catalog", str(cat), "--benchmark", str(bench),
                "--out", str(ids))
    assert "benchmark: 3 relationships" in r.output
    assert read_sample(ids) == {"b2": "benchmark-violated", "b1": "benchmark-overturned", "g1": "benchmark-held"}
    bad = tmp_path / "bad.txt"
    bad.write_text("g1\tmaybe\n")
    run_cli("study", "judge-sample", "--db", str(obs), "--catalog", str(cat), "--benchmark", str(bench),
            "--answers", str(bad), code=2)
    run = _run_file(tmp_path / "run.json", [("b2", "invalid")])
    base = ("study", "judge", "--db", str(obs), "--catalog", str(cat), "--since", "2026-12-05")
    s = json.loads(run_cli(*base, "--json", "--verdicts-from", str(run), "--sample", str(ids), "--benchmark",
                           str(bench)).output)
    assert s["benchmark"]["second"]["invalid_caught"] == 1
    assert "benchmark-violated" in s["verdicts_from_files"]["second_opinion"]["by_reason"]
    run_cli(*base, "--sample", str(tmp_path / "nope.txt"), code=2)
    run_cli(*base, "--benchmark", str(run), code=2)
