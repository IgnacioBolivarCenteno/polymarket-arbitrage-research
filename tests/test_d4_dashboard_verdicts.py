"""The dashboard splits the profit it shows by the nightly judge's verdict, in its own process,
from what an older observer already writes (status.json, observe.db) and the catalog's
``verification_results``, all read-only. Databases are built by the real writers (the catalog's
``save_verification_results``, ``ObservationStore``); the status file is the shape the existing
dashboard tests use."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import time
from pathlib import Path

import pytest
from test_observe_dashboard import body, status_doc, write_status

from apab.observe import dashboard as dash
from apab.observe.dashboard import (
    DOUBTFUL_ROI,
    FOLD_MARGIN_MS,
    Dashboard,
    History,
    OpenWindow,
    Verdict,
    judge_split,
    opportunity_class,
    relationship_class,
    with_doubt,
)
from apab.observe.store import ObservationStore
from apab.storage.db import Database

NOW = 1_800_000_000_000
STARTED = NOW - 6 * 3_600_000
UID = "run-uid-1"
MIN = 60_000


@pytest.fixture(autouse=True)
def roomy(monkeypatch):
    monkeypatch.setattr(dash.shutil, "disk_usage", lambda path: type("Usage", (), {"free": 500 * 10**9})())


def V(verdict: str, category: str | None = None) -> Verdict:
    return Verdict(verdict, category, "high", NOW, "open")


def result(req_id: int, rid: str, verdict: str | None, *, done_ms: int, uid: str = UID, error: str | None = None,
           category: str | None = None, issues: list[str] | None = None, trigger: str = "open") -> dict:
    return {"obs_uid": uid, "req_id": req_id, "rid": rid, "trigger": trigger, "def_hash": "h", "requested_ms": done_ms - 1,
            "picked_ms": done_ms - 1, "done_ms": done_ms, "model": "judge-model", "verdict": verdict,
            "failure_category": category, "confidence": "high" if verdict else None, "issues": issues or [],
            "reused": 0, "calls": 1, "error": error}


def make_catalog(path: Path, rows: list[dict] | None) -> Path:
    """The catalog written by the real Database (``rows`` None: no ``verification_results`` table)."""
    db = Database(path)
    if rows:
        db.save_verification_results(rows)
    db.close()
    if rows is None:
        with sqlite3.connect(path) as conn:
            conn.execute("DROP TABLE verification_results")
    return path


# the run: six relationships with open windows (a and b hold the same trade), one closed window
OPEN = [
    # rid, tokens, opened, profit now, cost now, roi now
    ("a", "t1,t2", NOW - 10 * MIN, 5.0, 100.0, 0.05),
    ("b", "t2,t3", NOW - 9 * MIN, 4.0, 100.0, 0.04),
    ("c", "t4", NOW - 8 * MIN, 30.0, 10.0, 3.0),
    ("d", "t5", NOW - 7 * MIN, 2.0, 100.0, 0.02),
    ("e", "t6", NOW - 6 * MIN, 50.0, 20.0, 2.5),
    ("f", "t7", NOW - 5 * MIN, 1.0, 50.0, 0.02),
]
VERDICT_ROWS = [
    result(1, "a", "valid", done_ms=NOW - 3 * 3_600_000),
    result(2, "b", "invalid", done_ms=NOW - 3 * 3_600_000, category="wrong_direction"),
    result(3, "c", "valid", done_ms=NOW - 3 * 3_600_000),
    result(4, "d", "invalid", done_ms=NOW - 5 * 3_600_000, category="wrong_direction"),
    result(5, "d", "valid", done_ms=NOW - 3 * 3_600_000),  # the latest row wins
    result(6, "d", None, done_ms=NOW - 2 * 3_600_000, error="usage limit"),  # an error row is ignored
    result(7, "e", "invalid", done_ms=NOW - 3 * 3_600_000, category="wrong_direction",
           issues=["the ladder is reversed", "line 2", "line 3", "line 4"]),
    result(8, "f", "invalid", done_ms=NOW - 3 * 3_600_000, uid="another-run"),  # another observe.db's row
    result(9, "old", "invalid", done_ms=NOW - 3 * 3_600_000, category="wrong_direction"),
]


def make_observe(data: Path, *, uid: str | None = UID, closed: bool = True) -> Path:
    store = ObservationStore(data / "observe.db")
    if uid is not None:
        store.upsert("obs_meta", {"key": "verify_uid", "value": uid})
    store.insert("obs_sessions", {"started_ms": STARTED})
    for rid, sig, opened, profit, cost, roi in OPEN:
        wid = store.insert("obs_windows", {"session_id": 1, "relationship_id": rid, "kind": "pair", "opened_ms": opened,
                                           "last_seen_ms": NOW, "basket_sig": sig, "open_profit": 0.5, "open_cost": 10.0,
                                           "open_roi": 0.05, "peak_profit": max(profit, 0.5), "peak_roi": roi})
        store.insert("obs_samples", {"window_id": wid, "ts_ms": opened, "cost": 10.0, "profit": 0.5, "roi": 0.05})
        store.insert("obs_samples", {"window_id": wid, "ts_ms": NOW - MIN, "cost": cost, "profit": profit, "roi": roi})
    if closed:  # an old closed window of "old" (judged invalid): only in "recorded so far"
        store.insert("obs_windows", {"session_id": 1, "relationship_id": "old", "kind": "pair",
                                     "opened_ms": NOW - 3 * 86_400_000, "last_seen_ms": NOW - 3 * 86_400_000 + 1000,
                                     "closed_ms": NOW - 3 * 86_400_000 + 1000, "close_reason": "gone",
                                     "peak_profit": 7.0, "peak_roi": 0.9})
    store.flush()
    store.close()
    return data / "observe.db"


def top_rows() -> list[dict]:
    return [
        {"id": "e", "kind": "pair", "label": "E", "gap": -0.5, "window_open": True, "profit": 50.0, "size": 20.0,
         "age_s": 360.0, "group": "e", "group_size": 1},
        {"id": "c", "kind": "pair", "label": "C", "gap": -0.5, "window_open": True, "profit": 30.0, "size": 10.0,
         "age_s": 480.0, "group": "c", "group_size": 1},
        {"id": "a", "kind": "pair", "label": "A", "gap": -0.05, "window_open": True, "profit": 5.0, "size": 100.0,
         "age_s": 600.0, "group": "a", "group_size": 2, "group_others": [{"id": "b", "label": "B"}]},
        {"id": "b", "kind": "pair", "label": "B", "gap": -0.04, "window_open": True, "profit": 4.0, "size": 100.0,
         "age_s": 540.0, "group": "a", "group_size": 2},
        {"id": "x", "kind": "pair", "label": "X", "gap": 0.01, "window_open": False, "profit": None, "size": 3.0},
    ]


def run_status(**over) -> dict:
    doc = status_doc(top=top_rows(), windows={"open_now": 6, "profit_now_usd": 92.0, "distinct_now": 5,
                                              "profit_distinct_usd": 88.0, "opened_today_utc": 9,
                                              "opened_last_hour": 6}, **over)
    doc["process"]["started_ms"] = STARTED
    return doc


def setup(tmp_path: Path, rows: list[dict] | None = VERDICT_ROWS, **kw) -> Dashboard:
    data = tmp_path / "data"
    data.mkdir()
    make_observe(data, **kw)
    write_status(data, run_status())
    catalog = make_catalog(tmp_path / "apab.db", rows) if rows is not False else None
    return Dashboard(data, wall_ms=lambda: NOW, catalog=catalog)


# ------------------------------------------------------------------------------------- the classes


def test_the_class_of_a_relationship():
    assert relationship_class(None) == "unjudged"
    assert [relationship_class(V(v)) for v in ("valid", "invalid", "uncertain")] == ["valid", "invalid", "unclear"]


def test_the_class_of_an_opportunity_held_by_several_relationships():
    assert opportunity_class([V("invalid"), V("invalid"), None]) == "invalid"  # every judged holder invalid
    assert opportunity_class([V("valid"), None]) == "valid"
    assert opportunity_class([V("valid"), V("uncertain")]) == "valid"  # one valid, none invalid
    assert opportunity_class([V("valid"), V("invalid")]) == "unclear"  # the judge contradicts itself
    assert opportunity_class([V("uncertain"), None]) == "unclear"  # only uncertain
    assert opportunity_class([V("invalid"), V("uncertain")]) == "unclear"
    assert opportunity_class([None, None]) == "unjudged"
    assert opportunity_class([]) == "unjudged"


def test_doubtful_by_the_threshold():
    assert DOUBTFUL_ROI == 0.5
    assert with_doubt("valid", 0.5) == "valid" and with_doubt("valid", 0.51) == "valid_doubtful"
    assert with_doubt("valid", None) == "valid" and with_doubt("invalid", 4.0) == "invalid"
    assert with_doubt("valid", 0.2, threshold=0.1) == "valid_doubtful"


def test_the_latest_row_without_an_error_wins_and_only_this_runs_rows(tmp_path):
    app = setup(tmp_path)
    app.judge.ensure_verdicts(NOW)
    v = app.judge.verdicts
    assert app.judge.uid == UID and app.judge.verdicts_state == "ok"
    assert v["d"].verdict == "valid"  # the later row, not the error after it
    assert v["b"].category == "wrong_direction"
    assert "f" not in v  # a row of another observe.db


def test_without_a_verify_uid_every_row_counts(tmp_path):
    app = setup(tmp_path, uid=None)
    app.judge.ensure_verdicts(NOW)
    assert app.judge.uid is None and app.judge.verdicts["f"].verdict == "invalid"


def test_the_split_of_opportunities_held_by_several_relationships():
    ws = [OpenWindow(i, rid, opened, tuple(sig.split(",")), p, c, r) for i, (rid, sig, opened, p, c, r) in enumerate(OPEN)]
    verdicts = {"a": V("valid"), "b": V("invalid"), "c": V("valid"), "d": V("valid"), "e": V("invalid")}
    split, marks = judge_split(ws, verdicts)
    by = split["by_class"]
    assert split["opportunities"] == 5 and split["windows"] == 6
    # a (valid, t1+t2) and b (invalid, t2+t3) share t2: one trade, counted with a's profit; the
    # baskets differ, so b's verdict says nothing about a's basket
    assert by["unclear"] == {"count": 0, "profit_usd": 0.0}
    assert by["valid_doubtful"] == {"count": 1, "profit_usd": 30.0}  # c: return 300 %
    assert by["valid"] == {"count": 2, "profit_usd": 7.0}  # a and d
    assert by["invalid"] == {"count": 1, "profit_usd": 50.0}
    assert by["unjudged"] == {"count": 1, "profit_usd": 1.0}
    assert sum(b["profit_usd"] for b in by.values()) == split["profit_usd"] == 88.0
    assert sum(b["count"] for b in by.values()) == split["opportunities"]
    assert marks["a"] == {"class": "valid", "group": "a", "group_size": 2}
    assert marks["b"] == {"class": "invalid", "group": "a", "group_size": 2}  # its own basket's class


def test_a_verdict_speaks_only_for_its_own_basket():
    def w(i, rid, sig, profit):
        return OpenWindow(i, rid, NOW - MIN, tuple(sig.split(",")), profit, 100.0, profit / 100.0)

    # a small valid basket shares a token with a larger basket nobody judged: the trade counts with
    # the larger profit, and that profit is NOT judged valid
    split, marks = judge_split([w(1, "small", "t1,t2", 3.0), w(2, "big", "t2,t3", 40.0)], {"small": V("valid")})
    assert split["by_class"]["unjudged"] == {"count": 1, "profit_usd": 40.0}
    assert split["by_class"]["valid"] == {"count": 0, "profit_usd": 0.0}
    assert marks["big"]["class"] == "unjudged" and marks["small"]["class"] == "valid"
    # the same basket under two relationships (any token order): the verdicts are about one claim
    twins = [w(1, "x", "t1,t2", 5.0), w(2, "y", "t2,t1", 5.0)]
    assert judge_split(twins, {"y": V("valid")})[0]["by_class"]["valid"] == {"count": 1, "profit_usd": 5.0}
    split, marks = judge_split(twins, {"x": V("valid"), "y": V("invalid")})
    assert split["by_class"]["unclear"] == {"count": 1, "profit_usd": 5.0}  # the judge contradicts itself
    assert marks["x"]["class"] == marks["y"]["class"] == "unclear"
    # the larger basket judged invalid next to a valid smaller one: counted as invalid
    split, _ = judge_split([w(1, "small", "t1,t2", 3.0), w(2, "big", "t2,t3", 40.0)],
                           {"small": V("valid"), "big": V("invalid")})
    assert split["by_class"]["invalid"] == {"count": 1, "profit_usd": 40.0}


# ------------------------------------------------------------------------------------- the page's data


def test_the_tiles_split_adds_up_and_the_headline_keeps_its_meaning(tmp_path):
    app = setup(tmp_path)
    s = body(app.get("/api/status", {}))["summary"]
    assert s["profit_distinct_usd"] == 88.0 and s["profit_now_usd"] == 92.0  # the status file's, as before
    j = s["judge"]
    assert j["source"] == "observe.db (open windows)" and j["as_of_ms"] == NOW and j["doubtful_roi"] == 0.5
    by = j["by_class"]
    assert sum(b["profit_usd"] for b in by.values()) == j["profit_usd"]
    assert sum(b["count"] for b in by.values()) == j["opportunities"] == 5
    # f's verdict belongs to another run: not judged here
    assert by["valid"]["profit_usd"] == 7.0 and by["valid_doubtful"]["profit_usd"] == 30.0  # a (not b's basket) and d
    assert by["invalid"]["profit_usd"] == 50.0 and by["unjudged"]["profit_usd"] == 1.0
    assert j["relationships_by_verdict"] == {"valid": 3, "invalid": 3, "unclear": 0}
    assert j["verdicts"] == 6 and j["error"] is None


def test_the_row_marks_and_the_hide_toggles_data(tmp_path):
    app = setup(tmp_path)
    d = body(app.get("/api/status", {}))
    marks = {t["id"]: t["verdict"] for t in d["status"]["top"]}
    assert marks["e"]["class"] == "invalid" and marks["e"]["category"] == "wrong_direction"
    assert marks["c"]["class"] == "valid_doubtful" and marks["c"]["own"] == "valid"
    assert marks["a"]["class"] == "valid" and marks["b"]["class"] == "invalid"  # baskets differ: each its own
    assert marks["a"]["own"] == "valid" and marks["b"]["own"] == "invalid"
    assert marks["x"]["class"] == "unjudged"  # no window: its own verdict
    hidden = [t["id"] for t in d["status"]["top"] if t["verdict"]["class"] == "invalid"]  # what the toggle hides
    assert hidden == ["e", "b"]
    w = body(app.get("/api/windows", {}))["windows"]
    by = {r["relationship_id"]: r["verdict"] for r in w}
    assert by["c"]["class"] == "valid_doubtful"  # its peak_roi 3.0
    assert by["d"]["class"] == "valid" and by["old"]["class"] == "invalid" and by["f"]["class"] == "unjudged"


def test_a_window_newer_than_the_split_takes_its_own_verdict(tmp_path):
    app = setup(tmp_path)
    body(app.get("/api/status", {}))
    app.judge.marks.pop("a")
    top = top_rows()
    app.judge.mark_top(top)
    assert top[2]["verdict"]["class"] == "valid"  # a's own: the status does not say who holds the same basket


def test_the_relationship_view_lists_the_judges_rows(tmp_path):
    app = setup(tmp_path)
    d = body(app.get("/api/relationship", {"id": ["e"]}))
    assert d["verdict"]["class"] == "invalid" and d["verdicts_error"] is None
    (row,) = d["verdicts"]
    assert row["verdict"] == "invalid" and row["failure_category"] == "wrong_direction" and row["trigger"] == "open"
    assert row["confidence"] == "high" and row["done_ms"] == NOW - 3 * 3_600_000
    assert row["issues"] == ["the ladder is reversed", "line 2", "line 3"] and row["issues_more"] == 1
    d = body(app.get("/api/relationship", {"id": ["d"]}))
    assert [r["verdict"] for r in d["verdicts"]] == [None, "valid", "invalid"]  # newest first, the error row shown
    assert d["verdicts"][0]["error"] == "usage limit"


def _old_shape(tmp_path: Path, name: str, rows) -> tuple[dict, dict, dict]:
    base = tmp_path / name
    base.mkdir()
    app = setup(base, rows)
    app.sample_history()
    st = body(app.get("/api/status", {}))
    for k in ("now_ms", "machine", "workers"):
        st.pop(k)
    return st, body(app.get("/api/windows", {})), body(app.get("/api/relationship", {"id": ["e"]}))


@pytest.mark.parametrize("rows", [None, [], False], ids=["no table", "no rows", "no catalog"])
def test_without_verdicts_the_page_data_is_as_before(tmp_path, rows):
    st, win, rel = _old_shape(tmp_path, "x", rows)
    assert st["summary"]["judge"] is None and st["judge_recorded"] is None
    assert all("verdict" not in t for t in st["status"]["top"])
    assert all("verdict" not in w for w in win["windows"])
    assert not {"verdict", "verdicts", "verdicts_error"} & set(rel)
    # pinned: the summary's keys (the verdict one aside) and the top rows are those of the page without verdicts
    old_summary = {"state", "tone", "detail", "issues", "supervised", "healthy", "heartbeat_age_s", "uptime_s",
                   "restarts_today", "restarts_total", "job_restarts", "controller_level", "outages", "share_tracked",
                   "relationships_ended", "share_panel", "relationships_tracked", "relationships_total",
                   "panel_tracked", "panel_members", "tokens_subscribed", "mbit_s", "feed_lag_ms", "loop_delay_ms",
                   "eval_lag_p95_ms", "profitable_now", "profit_now_usd", "distinct_now", "profit_distinct_usd",
                   "opened_last_hour", "opened_today", "archive_gb", "observe_db_gb", "free_disk_gb", "written_ms"}
    assert set(st["summary"]) == old_summary | {"judge"}
    assert st["status"]["top"] == top_rows()
    assert set(win["windows"][0]) == set(dash.WINDOW_COLUMNS) | {"title"}
    h = History(tmp_path / "x" / "data" / "observe" / dash.HISTORY_FILENAME)
    h.load(NOW)
    line = (tmp_path / "x" / "data" / "observe" / dash.HISTORY_FILENAME).read_text()
    assert '"pjv"' not in line and '"pji"' not in line


def test_a_missing_observe_db_or_a_stopped_observer_gives_no_split(tmp_path):
    data = tmp_path / "nodb"
    write_status(data, run_status())
    app = Dashboard(data, wall_ms=lambda: NOW, catalog=make_catalog(tmp_path / "apab.db", VERDICT_ROWS))
    s = body(app.get("/api/status", {}))["summary"]
    assert s["judge"] is None and s["state"] == "running"
    (tmp_path / "s").mkdir()
    stopped = setup(tmp_path / "s")
    assert body(stopped.get("/api/status", {}))["summary"]["judge"] is not None
    write_status(stopped.data_dir, run_status(state="stopped"))
    assert body(stopped.get("/api/status", {}))["summary"]["judge"] is None


# ------------------------------------------------------------------------------------- recorded so far


def test_the_recorded_table_on_known_windows(tmp_path):
    app = setup(tmp_path)
    assert body(app.get("/api/status", {}))["judge_recorded"] is None  # never on the request path
    app.sample_history()
    rec = body(app.get("/api/status", {}))["judge_recorded"]
    assert rec["as_of_ms"] == NOW and rec["since_ms"] == NOW - 3 * 86_400_000
    day, every = rec["day"], rec["all"]
    assert day["relationships"] == 6 and day["windows"] == 6  # "old" opened 3 days ago
    assert every["relationships"] == 7 and every["windows"] == 7
    assert every["by_class"]["invalid"] == {"relationships": 3, "windows": 3, "peak_sum_usd": 61.0}  # b 4, e 50, old 7
    assert every["by_class"]["valid_doubtful"] == {"relationships": 1, "windows": 1, "peak_sum_usd": 30.0}
    assert every["by_class"]["valid"] == {"relationships": 2, "windows": 2, "peak_sum_usd": 7.0}  # a 5, d 2
    assert every["by_class"]["unjudged"]["peak_sum_usd"] == 1.0
    assert every["peak_sum_usd"] == 99.0 == sum(b["peak_sum_usd"] for b in every["by_class"].values())
    assert day["by_class"]["invalid"]["relationships"] == 2


def test_the_recorded_table_is_cached_and_incremental(tmp_path):
    now = [NOW]
    app = setup(tmp_path)
    app.wall_ms = lambda: now[0]
    app.sample_history()
    first = app.judge.recorded
    tracker = app.judge.recorder
    assert tracker.pending == set()  # every open window is newer than the fold margin
    # a larger window of "d" and a second window of "old"
    store = ObservationStore(app.db_path)
    wid = store.insert("obs_windows", {"session_id": 1, "relationship_id": "d", "kind": "pair", "opened_ms": NOW + MIN,
                                       "last_seen_ms": NOW + MIN, "peak_profit": 9.0, "peak_roi": 0.09})
    store.insert("obs_windows", {"session_id": 1, "relationship_id": "old", "kind": "pair", "opened_ms": NOW + MIN,
                                 "last_seen_ms": NOW + MIN, "closed_ms": NOW + 2 * MIN, "peak_profit": 1.0})
    store.flush()
    now[0] = NOW + 2 * MIN
    app.sample_history()
    assert app.judge.recorded is first  # cached: not recomputed before RECORDED_EVERY_S
    app.judge._recorded_mono = None
    now[0] = NOW + FOLD_MARGIN_MS + 5 * MIN  # the open windows are now folded: the open ones pending
    app.sample_history()
    every = app.judge.recorded["all"]
    assert every["by_class"]["valid"] == {"relationships": 2, "windows": 3, "peak_sum_usd": 14.0}  # a 5, d 9
    assert every["by_class"]["invalid"]["windows"] == 4
    assert wid in tracker.pending
    store.update("obs_windows", wid, {"closed_ms": NOW + 20 * MIN, "peak_profit": 12.0})
    store.flush()
    store.close()
    app.judge._recorded_mono = None
    app.sample_history()
    assert wid not in tracker.pending
    assert app.judge.recorded["all"]["by_class"]["valid"]["peak_sum_usd"] == 17.0


# ------------------------------------------------------------------------------------- history


def test_history_lines_old_and_new_both_ways(tmp_path, monkeypatch):
    app = setup(tmp_path)
    s = app.sample_history()
    assert s["profit_judged_valid_usd"] == 7.0 and s["profit_judged_invalid_usd"] == 50.0
    path = app.history.path
    line = path.read_text().splitlines()[-1]
    assert '"pjv":7.0' in line and '"pji":50.0' in line
    # a line without the verdict fields reads as null
    path.write_text(path.read_text() + json.dumps({"t": NOW - 20_000, "state": "running", "dt": 10.0, "pd": 3.0}) + "\n")
    h = History(path)
    h.load(NOW)
    old = next(r for r in h.samples if r["t"] == NOW - 20_000)
    assert old["profit_judged_valid_usd"] is None and old["profit_distinct_usd"] == 3.0
    pts = h.series(1, NOW)["points"]
    assert any(p["profit_judged_valid_usd"] == 7.0 for p in pts)
    # the older dashboard (its SERIES without the two) reads the new line, ignoring the new keys
    old_series = tuple(x for x in dash.SERIES if x.key not in ("pjv", "pji"))
    monkeypatch.setattr(dash, "SERIES", old_series)
    monkeypatch.setattr(dash, "SERIES_BY_NAME", {x.name: x for x in old_series})
    monkeypatch.setattr(dash, "KEY_TO_NAME", {x.key: x.name for x in old_series})
    h2 = History(path)
    h2.load(NOW)
    new = next(r for r in h2.samples if r["t"] == NOW)
    assert "profit_judged_valid_usd" not in new and new["profit_distinct_usd"] == pytest.approx(88.0)


# ------------------------------------------------------------------------------------- read-only, locks


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_nothing_is_written_to_either_database(tmp_path):
    app = setup(tmp_path)
    catalog = app.judge.catalog
    for p in (app.db_path, catalog):
        with sqlite3.connect(p) as conn:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    before = {p: digest(p) for p in (app.db_path, catalog)}
    app.sample_history()
    for path, q in [("/api/status", {}), ("/api/windows", {}), ("/api/relationship", {"id": ["e"]})]:
        assert app.get(path, q).status == 200
    assert {p: digest(p) for p in (app.db_path, catalog)} == before
    for p in (app.db_path, catalog):
        wal = Path(str(p) + "-wal")
        assert not wal.exists() or wal.stat().st_size == 0


def test_requests_work_while_a_writer_holds_each_database(tmp_path):
    app = setup(tmp_path)
    holders = []
    try:
        for p in (app.db_path, app.judge.catalog):  # both are WAL databases: a writer does not block a reader
            h = sqlite3.connect(p, isolation_level=None)
            h.execute("BEGIN IMMEDIATE")
            holders.append(h)
        holders[0].execute("INSERT INTO obs_gaps (session_id, kind, start_ms) VALUES (1, 'lag', 1)")
        holders[1].execute("DELETE FROM verification_results")
        app.sample_history()
        d = body(app.get("/api/status", {}))
        assert d["summary"]["judge"]["profit_usd"] == 88.0 and d["judge_recorded"] is not None
        assert body(app.get("/api/relationship", {"id": ["e"]}))["verdicts"]
    finally:
        for h in holders:
            h.execute("ROLLBACK")
            h.close()


def test_a_locked_catalog_keeps_the_last_verdicts_and_never_fails_a_request(tmp_path):
    app = setup(tmp_path)
    body(app.get("/api/status", {}))
    assert app.judge.active
    with sqlite3.connect(app.judge.catalog) as conn:  # rollback-journal mode: an exclusive writer blocks readers
        conn.execute("PRAGMA journal_mode = DELETE")
    holder = sqlite3.connect(app.judge.catalog, isolation_level=None)
    holder.execute("BEGIN EXCLUSIVE")
    try:
        app.judge._verdicts_mono = None
        d = app.get("/api/status", {})
        assert d.status == 200 and body(d)["summary"]["judge"]["profit_usd"] == 88.0
        assert app.judge.verdicts_state.startswith("error") and app.judge.active
        r = body(app.get("/api/relationship", {"id": ["e"]}))
        assert r["verdicts"] is None and r["verdicts_error"]
    finally:
        holder.execute("ROLLBACK")
        holder.close()


# ------------------------------------------------------------------------------------- the page


def test_the_page_shows_the_split_marks_toggle_and_table(tmp_path):
    page = Dashboard(tmp_path).page().body.decode()
    for needle in ("s.judge", "judged valid", "return over 50 %: probably a judge error", "not judged yet",
                   "includes unconfirmed and false profit", 'id="hide-invalid"', "apab.dashboard.hideInvalid",
                   "localStorage", "t.verdict", "w.verdict", 'id="judge-card"', "d.judge_recorded",
                   "a paper figure at probe size", "profit_judged_valid_usd", "profit_judged_invalid_usd",
                   "d.verdicts", "What the judge says"):
        assert needle in page, needle


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")
def test_the_pages_script_parses(tmp_path):
    page = Dashboard(tmp_path).page().body.decode()
    (script,) = re.findall(r"<script>(.*?)</script>", page, re.S)
    f = tmp_path / "page.js"
    f.write_text(script)
    r = subprocess.run(["node", "--check", str(f)], capture_output=True, text=True, env={**os.environ})
    assert r.returncode == 0, r.stderr


# ------------------------------------------------------------------------------------- long reads


def test_a_first_read_cut_by_its_deadline_resumes_and_completes(tmp_path, monkeypatch):
    app = setup(tmp_path)
    j = app.judge
    j.open.piece = 2
    monkeypatch.setattr(dash, "OPEN_BUDGET_S", 0.0)  # one piece per tick
    real = dash._deadline
    cut = {"n": 1}

    def deadline(conn, seconds):  # the first piece runs out of time
        if cut["n"]:
            cut["n"] -= 1
            conn.set_progress_handler(lambda: 1, 1)
            return
        real(conn, seconds)

    monkeypatch.setattr(dash, "_deadline", deadline)
    app.sample_history()
    assert j.split is None and j.split_error and j.reading and j.open.piece == dash.PIECE_MIN
    first = body(app.get("/api/status", {}))
    assert first["summary"]["judge"]["reading"]["rows_read"] == 0 and "by_class" not in first["summary"]["judge"]
    j.open.piece = 2
    seen = []
    for _ in range(10):
        app.sample_history()
        seen.append(j.open.read_rows)
        if j.open.complete:
            break
    assert j.open.complete and seen[0] == 2 and seen == sorted(seen)  # resumed from its cursor, never from zero
    assert j.open.read_rows == len(OPEN)  # each row since the start walked once (the older closed one: never)
    s = body(app.get("/api/status", {}))["summary"]["judge"]
    assert s["reading"] is None and s["profit_usd"] == 88.0 and s["opportunities"] == 5


def test_the_page_data_while_still_reading(tmp_path, monkeypatch):
    app = setup(tmp_path)
    app.judge.open.piece = 2
    monkeypatch.setattr(dash, "OPEN_BUDGET_S", 0.0)
    app.sample_history()
    d = body(app.get("/api/status", {}))
    j = d["summary"]["judge"]
    assert j["reading"] == {"complete": False, "rows_read": 2, "read_to_ms": NOW - 9 * MIN}
    assert j["error"] is None and j["verdicts"] == 6  # still reading: not an error
    assert all(t["verdict"]["class"] for t in d["status"]["top"])  # the marks fall back to the rows' groups
    assert d["judge_progress"]["open_windows"]["complete"] is False
    assert "by_class" not in j


def many_closed(db: Path, n: int) -> None:
    store = ObservationStore(db)
    for k in range(n):
        store.insert("obs_windows", {"session_id": 1, "relationship_id": f"r{k % 50}", "kind": "pair",
                                     "opened_ms": NOW - 5 * 86_400_000 + k * 1000, "last_seen_ms": NOW - 5 * 86_400_000,
                                     "closed_ms": NOW - 5 * 86_400_000 + k * 1000 + 500, "close_reason": "gone",
                                     "peak_profit": 1.0, "peak_roi": 0.01})
    store.flush()
    store.close()


def test_the_sampler_tick_keeps_its_budget_and_the_table_appears_when_the_fold_is_done(tmp_path, monkeypatch):
    app = setup(tmp_path)
    many_closed(app.db_path, 2000)
    monkeypatch.setattr(dash, "RECORDED_BUDGET_S", 0.0)
    app.judge.recorder.piece = 300
    ticks = 0
    while app.judge.recorded is None:
        t0 = time.monotonic()
        app.sample_history()
        assert time.monotonic() - t0 < 1.0
        ticks += 1
        d = body(app.get("/api/status", {}))
        if app.judge.recorded is None:
            assert d["judge_recorded"] is None and d["judge_progress"]["recorded"]["complete"] is False
            assert d["summary"]["judge"]["profit_usd"] == 88.0  # the open split is refreshed meanwhile
        assert ticks < 20
    assert ticks == 7  # 2007 rows in pieces of 300
    rec = body(app.get("/api/status", {}))["judge_recorded"]
    assert rec["all"]["windows"] == 2007 and rec["all"]["by_class"]["unjudged"]["windows"] == 2000 + 1


def test_a_failing_refresh_keeps_the_last_good_table(tmp_path, monkeypatch):
    app = setup(tmp_path)
    app.sample_history()
    good = app.judge.recorded
    assert good is not None
    monkeypatch.setattr(dash, "_deadline", lambda conn, s: conn.set_progress_handler(lambda: 1, 1))
    app.judge._recorded_mono = None
    app.sample_history()
    assert app.judge.recorded is good and app.judge.recorded_error
    assert body(app.get("/api/status", {}))["judge_progress"]["recorded"]["error"]


def test_the_fallback_order_of_an_open_windows_profit(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    store = ObservationStore(data / "observe.db")
    store.insert("obs_sessions", {"started_ms": STARTED, "settings": {"observe": {"probe_budget_usd": 1000.0}}})
    ids = {}
    for rid in ("s", "t", "l", "d", "o"):
        ids[rid] = store.insert("obs_windows", {"session_id": 1, "relationship_id": rid, "kind": "pair",
                                                "opened_ms": NOW - 5 * 3_600_000, "last_seen_ms": NOW,
                                                "basket_sig": f"tok-{rid}", "open_profit": 1.0, "open_cost": 100.0,
                                                "open_roi": 0.01, "peak_profit": 9.0})
    store.insert("obs_samples", {"window_id": ids["s"], "ts_ms": NOW - MIN, "cost": 50.0, "profit": 5.0, "roi": 0.1})
    for rid in ("s", "t", "l"):  # a ladder: also left for "s" and "t", whose better sources win
        store.insert("obs_ladders", {"window_id": ids[rid], "ts_ms": NOW - 2 * MIN, "ladder": [
            {"budget": 100.0, "cost": 10.0, "payout": 11.0, "profit": 1.0, "roi": 0.1, "legs": 2},
            {"budget": 1000.0, "cost": 80.0, "payout": 84.0, "profit": 4.0, "roi": 0.05, "legs": 2}]})
    store.update("obs_windows", ids["d"], {"p_10s": 2.5, "p_1s": 2.0})
    store.flush()
    store.close()
    conn = dash.connect_ro(data / "observe.db")
    try:
        assert dash.probe_budget(conn) == 1000.0
        ow = dash.OpenWindows()
        rows = ow.refresh(conn, STARTED, NOW, top={"t": (7.0, 70.0)}, probe=1000.0)
    finally:
        conn.close()
    got = {w.rid: (w.profit, w.cost, w.source) for w in rows}
    assert got == {"s": (5.0, 50.0, "sample"), "t": (7.0, 70.0, "status"), "l": (4.0, 80.0, "ladder"),
                   "d": (2.5, 100.0, "delay"), "o": (1.0, 100.0, "opening")}
    split, _ = judge_split(rows, {"s": V("valid")})
    assert split["value_sources"] == {"sample": 1, "status": 1, "ladder": 1, "delay": 1, "opening": 1}
    assert split["stale_values"] == {"windows": 2, "profit_usd": 3.5}


def test_the_summary_counts_the_windows_on_opening_values(tmp_path):
    app = setup(tmp_path)
    with sqlite3.connect(app.db_path) as conn:  # the nightly roll-off took e's and f's samples
        conn.execute("DELETE FROM obs_samples WHERE window_id IN (SELECT id FROM obs_windows WHERE "
                     "relationship_id IN ('d', 'f'))")
    j = body(app.get("/api/status", {}))["summary"]["judge"]
    assert j["stale_values"] == {"windows": 2, "profit_usd": 1.0}  # d and f at their opening $0.50 each
    assert j["value_sources"]["sample"] == 4
    page = Dashboard(tmp_path).page().body.decode()
    assert "use the profit at opening: no newer value is stored" in page and "still reading observe.db" in page
