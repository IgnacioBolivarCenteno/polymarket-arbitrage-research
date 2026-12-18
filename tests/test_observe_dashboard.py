"""`apab observe dashboard`: the endpoints with no data, a status only, failed sections, a small
observe.db written by the real store, optional and locked tables; the control safety (token,
origin, host, read-only mode); the history file and its cap; a loopback server on port 0. No
network beyond 127.0.0.1."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest
from typer.testing import CliRunner

import apab.cli as cli
from apab.observe import dashboard as dash
from apab.observe.dashboard import Dashboard, DashboardServer, History, connect_ro, feed_value, summarize
from apab.observe.status import read_json, write_json_atomic
from apab.observe.store import ObservationStore

NOW = 1_800_000_000_000


def body(r: dash.Response) -> dict:
    return json.loads(r.body)


def status_doc(**over) -> dict:
    doc = {
        "schema": 1, "state": "running", "written_ms": NOW,
        "process": {"pid": os.getpid(), "heartbeat_ms": NOW, "uptime_s": 3600.0, "status_every_s": 5},
        "feed": {"tokens_subscribed": 1000, "stats": {"connections": 4, "connected": 4, "mbit_s": 12.5,
                                                        "loop_delay_ms": {"p50": 1.0, "p95": 4.0, "max": 9.0},
                                                        "shards": [{"lag_ms": 40.0}, {"lag_ms": 90.0}]}},
        "universe": {"relationships_total": 200, "relationships_tracked": 150, "share_tracked": 0.75,
                     "panel": {"members": 50, "tracked": 40}},
        "windows": {"open_now": 2, "profit_now_usd": 1.25, "opened_today_utc": 9, "opened_last_hour": 3},
        "top": [{"id": "rel-1", "kind": "pair", "label": "A", "gap": -0.01, "window_open": True, "profit": 1.0,
                 "size": 50.0, "age_s": 3.0}],
        "jobs": {"feed": {"state": "running", "restarts": 0}, "evaluate": {"state": "running", "restarts": 1}},
        "storage": {"observe_db_bytes": 2_000_000_000, "free_disk_gb": 100.0, "archive_gb": 5.0},
        "gaps": {"open": {}, "counts": {}, "lag_p50_ms": 10.0, "lag_p95_ms": 30.0},
        "controller": None,
    }
    doc.update(over)
    return doc


def write_status(data: Path, doc: dict, *, supervisor: bool = True) -> None:
    od = data / "observe"
    write_json_atomic(od / "status.json", doc)
    if supervisor:
        write_json_atomic(od / "supervisor.json", {"state": "running", "pid": os.getpid(), "want": "running",
                                                   "restart_count": 2, "restarts": [
                                                       {"at_ms": NOW - 60_000, "reason": "crash"},
                                                       {"at_ms": NOW - 30 * 86_400_000, "reason": "hang"}]})


def app_for(data: Path, **kw) -> Dashboard:
    return Dashboard(data, wall_ms=lambda: NOW, **kw)


def make_db(data: Path) -> Path:
    store = ObservationStore(data / "observe.db")
    for i, rid in enumerate(["rel-1", "rel-2", "it's \"quoted\"; DROP TABLE obs_windows;--"]):
        store.insert("obs_windows", {"session_id": 1, "relationship_id": rid, "kind": "pair",
                                     "opened_ms": NOW - i * 1000, "last_seen_ms": NOW, "closed_ms": NOW,
                                     "close_reason": "gone", "open_profit": 1.0 + i, "peak_profit": 2.0})
    store.insert("obs_gaps", {"session_id": 1, "kind": "feed_down", "start_ms": NOW - 5000, "end_ms": NOW,
                              "detail": {"sockets": 2}})
    store.insert("obs_landscape", {"relationship_id": "rel-1", "hour_ms": NOW - 3_600_000, "gap_min": 0.01})
    store.insert("obs_landscape_daily", {"relationship_id": "rel-1", "day_ms": NOW - 86_400_000, "gap_min": 0.02})
    store.insert("obs_coverage", {"session_id": 1, "relationship_id": "rel-1", "start_ms": NOW - 86_400_000,
                                  "end_ms": None, "last_alive_ms": NOW})
    store.insert("obs_universe", {"session_id": 1, "relationship_id": "rel-1", "kind": "pair", "loaded_ms": NOW,
                                  "panel": 1, "pi": 0.5, "provenance": "code"})
    store.flush()
    store.close()
    return data / "observe.db"


def file_digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ------------------------------------------------------------------------------------- reading


def test_every_endpoint_answers_without_a_data_dir(tmp_path):
    app = app_for(tmp_path / "nothing")
    s = body(app.get("/api/status", {}))
    assert s["status"] is None and s["summary"]["state"] == "never run" and s["summary"]["tone"] == "stop"
    assert s["summary"]["mbit_s"] is None and s["summary"]["supervised"] is False
    assert body(app.get("/api/history", {"hours": ["24"]}))["points"] == []
    for path in ("/api/windows", "/api/gaps", "/api/controller"):
        assert body(app.get(path, {}))["db"] == "missing"
    rel = body(app.get("/api/relationship", {"id": ["x"]}))
    assert rel["db"] == "missing" and rel["now"] is None
    assert not (tmp_path / "nothing").exists()  # reading creates nothing
    page = app.get("/", {})
    assert page.status == 200 and b'id="tiles"' in page.body and b"Relationships tracked" in page.body


def test_low_free_disk_is_a_warning(tmp_path, monkeypatch):
    monkeypatch.setattr(dash.shutil, "disk_usage", lambda path: type("Usage", (), {"free": 3 * 10**9})())
    write_status(tmp_path, status_doc())
    s = body(app_for(tmp_path).get("/api/status", {}))["summary"]
    assert s["tone"] == "warn" and any("3.0 GB free" in i for i in s["issues"])


def test_status_only_gives_the_tiles(tmp_path, monkeypatch):
    # the free space is measured live: on a nearly full test machine it would add a warning, so the
    # drive is given plenty of room (the low-disk warning has its own test)
    monkeypatch.setattr(dash.shutil, "disk_usage", lambda path: type("Usage", (), {"free": 500 * 10**9})())
    write_status(tmp_path, status_doc())
    s = body(app_for(tmp_path).get("/api/status", {}))["summary"]
    assert s["state"] == "running" and s["tone"] == "ok" and s["issues"] == []
    assert s["share_tracked"] == 0.75 and s["share_panel"] == 0.8
    assert s["relationships_tracked"] == 150 and s["relationships_total"] == 200 and s["tokens_subscribed"] == 1000
    assert s["mbit_s"] == 12.5 and s["feed_lag_ms"] == 90.0 and s["loop_delay_ms"] == 4.0 and s["eval_lag_p95_ms"] == 30.0
    assert s["profitable_now"] == 2 and s["profit_now_usd"] == 1.25 and s["opened_last_hour"] == 3
    assert s["restarts_today"] == 1 and s["job_restarts"] == 1 and s["archive_gb"] == 5.0
    assert s["free_disk_gb"] is not None  # measured live
    assert body(app_for(tmp_path).get("/api/windows", {}))["db"] == "missing"


def test_feed_values_by_candidate_keys():
    assert feed_value({"feed": {"stats": {"bytes_per_s": 1_000_000}}}, "mbit_s") == 8.0
    assert feed_value({"feed": {"stats": {"lag_ms": 12}}}, "lag_ms") == 12
    assert feed_value({"feed": {"stats": {"loop_delay_p95_ms": 7}}}, "loop_delay_ms") == 7
    assert feed_value({"controller": {"signals": {"lag_ms": 33, "loop_delay_p95_ms": 5}}}, "lag_ms") == 33
    assert feed_value({"feed": {"stats": {"connections": 3}}}, "mbit_s") is None
    assert feed_value({"feed": {"error": "boom"}}, "lag_ms") is None
    assert feed_value(None, "mbit_s") is None


def test_error_sections_and_odd_values_never_break_the_status(tmp_path):
    doc = status_doc(feed={"error": "RuntimeError: x"}, universe={"error": "KeyError: y"}, top={"error": "z"},
                     jobs={"resync": {"state": "restarting", "last_error": "TimeoutError: slow", "restarts": 3}},
                     windows={"open_now": "many", "profit_now_usd": None},
                     gaps={"open": {"feed_down": {"since_ms": NOW - 120_000, "detail": {}}}})
    write_status(tmp_path, doc, supervisor=False)
    app = app_for(tmp_path)
    s = body(app.get("/api/status", {}))["summary"]
    assert s["tone"] == "warn" and s["mbit_s"] is None and s["profitable_now"] is None
    assert s["share_tracked"] is None and s["outages"][0]["kind"] == "feed_down" and s["outages"][0]["age_s"] == 120
    text = " ".join(s["issues"])
    assert "feed failed" in text and "universe failed" in text and "resync is restarting" in text
    assert "No supervisor" in text and "feed_down" in text
    assert app.get("/", {}).status == 200


@pytest.mark.parametrize("over, word, tone", [
    ({"state": "stopped"}, "stopped", "stop"),
    ({"state": "starting"}, "starting", "warn"),
    ({"process": {"pid": os.getpid(), "heartbeat_ms": NOW - 60_000, "status_every_s": 5}}, "stale", "warn"),
    ({"process": {"pid": 2**22 + 12345, "heartbeat_ms": NOW, "status_every_s": 5}}, "not running", "stop"),
])
def test_state_words(tmp_path, over, word, tone):
    write_status(tmp_path, status_doc(**over))
    s = body(app_for(tmp_path).get("/api/status", {}))["summary"]
    assert (s["state"], s["tone"]) == (word, tone)
    if tone != "ok":
        assert s["mbit_s"] is None and s["profit_now_usd"] is None  # old numbers are not "now"


def test_tables_from_a_db_built_by_the_store(tmp_path):
    db = make_db(tmp_path)
    write_status(tmp_path, status_doc())
    app = app_for(tmp_path)
    w = body(app.get("/api/windows", {"limit": ["2"]}))
    assert w["db"] == "ok" and [r["relationship_id"] for r in w["windows"]] == ["rel-1", "rel-2"]
    g = body(app.get("/api/gaps", {}))
    assert g["gaps"][0]["kind"] == "feed_down" and g["gaps"][0]["detail"] == {"sockets": 2}
    c = body(app.get("/api/controller", {}))
    assert c["db"] == "ok" and c["decisions"] == []  # the store's table, still empty
    r = body(app.get("/api/relationship", {"id": ["rel-1"]}))
    assert r["db"] == "ok" and r["errors"] == {} and r["now"]["label"] == "A"
    assert len(r["windows"]) == 1 and r["landscape_hourly"][0]["gap_min"] == 0.01
    assert r["landscape_daily"][0]["gap_min"] == 0.02 and r["universe"][0]["provenance"] == "code"
    assert r["coverage"]["intervals"][0]["end_ms"] is None and 0.14 < r["coverage"]["share_7d"] < 0.15
    assert r["verify_requests"] == [] and r["truth"] == []
    # an id with quotes and SQL is only a parameter
    evil = "it's \"quoted\"; DROP TABLE obs_windows;--"
    r = body(app.get("/api/relationship", {"id": [evil]}))
    assert [x["relationship_id"] for x in r["windows"]] == [evil]
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM obs_windows").fetchone()[0] == 3


def test_tables_of_the_controller_verification_and_truth(tmp_path):
    db = make_db(tmp_path)
    with sqlite3.connect(db) as conn:
        conn.executemany("INSERT INTO obs_controller (ts_ms, action, rid, level, reason, score, signals) "
                         "VALUES (?, ?, ?, ?, ?, ?, ?)",
                         [(NOW - i, "shed", "rel-1", "overloaded", "overload", 0.5, '{"lag_ms": 700}')
                          for i in range(30)])
        conn.execute("INSERT INTO obs_rel_truth (rid, state, learned_ms) VALUES ('rel-1', 'held', ?)", (NOW,))
        conn.execute("INSERT INTO obs_verify_requests (rid, trigger, requested_ms, def_hash) "
                     "VALUES ('rel-1', 'open', ?, 'h')", (NOW,))
    app = app_for(tmp_path)
    c = body(app.get("/api/controller", {}))
    assert len(c["decisions"]) == 20 and c["decisions"][0]["signals"] == {"lag_ms": 700}
    r = body(app.get("/api/relationship", {"id": ["rel-1"]}))
    assert r["truth"][0]["state"] == "held" and r["verify_requests"][0]["trigger"] == "open"
    assert len(r["controller"]) == 20


def test_a_missing_table_and_a_locked_db(tmp_path):
    db = make_db(tmp_path)
    with sqlite3.connect(db) as conn:
        conn.execute("DROP TABLE obs_gaps")
    app = app_for(tmp_path)
    assert body(app.get("/api/gaps", {})) == {"db": "ok", "errors": {}, "gaps": None}
    # a database in rollback-journal mode held by an exclusive writer: "database is locked"
    other = tmp_path / "locked"
    other.mkdir()
    holder = sqlite3.connect(other / "observe.db", isolation_level=None)
    holder.execute("CREATE TABLE obs_windows (id INTEGER PRIMARY KEY, relationship_id TEXT, opened_ms INTEGER)")
    holder.execute("BEGIN EXCLUSIVE")
    try:
        t0 = time.monotonic()
        w = body(app_for(other).get("/api/windows", {}))
        assert w["windows"] is None and "locked" in w["errors"]["windows"]
        assert time.monotonic() - t0 < 5
        assert body(app_for(other).get("/api/status", {}))["summary"]["state"] == "never run"
    finally:
        holder.execute("ROLLBACK")
        holder.close()


def test_observe_db_is_never_written(tmp_path):
    db = make_db(tmp_path)
    write_status(tmp_path, status_doc())
    with sqlite3.connect(db) as conn:  # fold the WAL in, so the main file is the whole database
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    before = file_digest(db)
    app = app_for(tmp_path)
    for path, q in [("/api/windows", {}), ("/api/gaps", {}), ("/api/controller", {}),
                    ("/api/relationship", {"id": ["rel-1"]}), ("/api/status", {})]:
        assert app.get(path, q).status == 200
    assert file_digest(db) == before
    conn = connect_ro(db)
    try:
        with pytest.raises(sqlite3.OperationalError):
            conn.execute("INSERT INTO obs_gaps (kind, start_ms) VALUES ('x', 1)")
    finally:
        conn.close()
    assert file_digest(db) == before


# ------------------------------------------------------------------------------------- control


def post(app: Dashboard, action: str = "stop", *, token: str | None = "", origin: str | None = "http://127.0.0.1:8765",
         host: str = "127.0.0.1:8765", site: str | None = "same-origin") -> dash.Response:
    headers = {"Host": host}
    if origin is not None:
        headers["Origin"] = origin
    if site is not None:
        headers["Sec-Fetch-Site"] = site
    if token is not None:
        headers[dash.TOKEN_HEADER] = app.token if token == "" else token
    return app.post("/api/control", headers, json.dumps({"action": action}).encode())


def test_control_needs_the_token_and_the_same_origin(tmp_path):
    app = app_for(tmp_path)
    control = tmp_path / "observe" / "control.json"
    assert post(app, token=None).status == 403
    assert post(app, token="wrong").status == 403
    assert post(app, origin="http://evil.example").status == 403
    assert post(app, origin="http://127.0.0.1:9999").status == 403
    assert post(app, site="cross-site").status == 403
    assert post(app, action="rm -rf /").status == 400
    assert not control.exists()
    r = post(app, "stop")
    assert r.status == 200 and body(r)["supervisor_running"] is False and "no supervisor" in body(r)["message"]
    assert read_json(control)["want"] == "stopped" and read_json(control)["action"] == "stop"
    write_status(tmp_path, status_doc())
    r = post(app, "restart", origin=None, site=None)  # a script with the token (no Origin)
    assert body(r)["supervisor_running"] is True and read_json(control)["want"] == "running"
    assert app.post("/api/other", {}, b"").status == 404


def test_read_only_when_listening_on_the_network(tmp_path):
    app = app_for(tmp_path, host="0.0.0.0")
    assert not app.control_enabled
    assert post(app, host="192.168.1.5:8765", origin="http://192.168.1.5:8765").status == 403
    assert not (tmp_path / "observe" / "control.json").exists()
    page = app.get("/", {}).body.decode()
    assert app.token not in page and "Read-only" in page
    assert "Read-only" in body(app.get("/api/status", {}))["control"]["reason"]
    app2 = app_for(tmp_path, host="0.0.0.0", allow_control=True)
    assert post(app2, host="192.168.1.5:8765", origin="http://192.168.1.5:8765").status == 200
    assert app2.token in app2.get("/", {}).body.decode()


def test_host_header_check():
    local = Dashboard("/nonexistent", wall_ms=lambda: NOW)
    assert local.host_allowed("127.0.0.1:8765") and local.host_allowed("localhost:8765")
    assert local.host_allowed("[::1]:8765")
    assert not local.host_allowed("evil.example:8765") and not local.host_allowed(None)
    assert not local.host_allowed("192.168.1.5:8765")
    net = Dashboard("/nonexistent", host="0.0.0.0", wall_ms=lambda: NOW)
    assert net.host_allowed("192.168.1.5:8765") and not net.host_allowed("rebind.evil.example")


# ------------------------------------------------------------------------------------- history


def test_history_sampling_series_and_cap(tmp_path):
    clock = {"now": NOW}
    write_status(tmp_path, status_doc())
    app = Dashboard(tmp_path, wall_ms=lambda: clock["now"])
    sample = app.sample_history()
    assert sample["mbit_s"] == 12.5 and sample["state"] == "running"
    path = tmp_path / "observe" / dash.HISTORY_FILENAME
    assert len(path.read_text().splitlines()) == 1
    # 9 days of samples every 10 minutes, plus a broken line: the file keeps 8 days
    with open(path, "a") as f:
        f.write("not json\n")
    h = History(path)
    h.load(NOW)
    assert len(h.samples) == 1  # the broken line is skipped
    path = tmp_path / "other.jsonl"
    h = History(path)
    start = NOW - 9 * 86_400_000
    for i in range(9 * 144):
        h.add({"t": start + i * 600_000, "mbit_s": float(i)})
    kept = [json.loads(line) for line in path.read_text().splitlines()]
    newest = kept[-1]["t"]
    assert kept[0]["t"] >= newest - dash.HISTORY_KEEP_MS - dash.HISTORY_TRIM_SLACK_MS
    assert len(kept) <= 8 * 144 + 7
    series = h.series(24, newest)
    assert 140 <= len(series["points"]) <= 145 and all(p["t"] >= series["start_ms"] for p in series["points"])
    week = h.series(168, newest, max_points=100)
    assert len(week["points"]) <= 100 and week["step_ms"] >= 168 * 3_600_000 / 100
    reloaded = History(path)
    reloaded.load(newest)
    assert reloaded.samples[0]["t"] >= newest - dash.HISTORY_KEEP_MS


def test_history_endpoint_rejects_nonsense(tmp_path):
    app = app_for(tmp_path)
    assert app.get("/api/history", {"hours": ["abc"]}).status == 400
    assert app.get("/api/history", {"hours": ["nan"]}).status == 400
    assert body(app.get("/api/history", {"hours": ["99999"]}))["hours"] == 192
    assert app.get("/api/relationship", {}).status == 400
    assert app.get("/nope", {}).status == 404


# ------------------------------------------------------------------------------------- server


def test_loopback_server_serves_the_page_and_takes_a_control_post(tmp_path):
    make_db(tmp_path)
    write_status(tmp_path, status_doc())
    app = Dashboard(tmp_path)
    server = DashboardServer(app, 0)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urllib.request.urlopen(base + "/") as r:
            page = r.read().decode()
            assert r.headers["X-Frame-Options"] == "DENY" and app.token in page
        with urllib.request.urlopen(base + "/api/status") as r:
            assert json.load(r)["summary"]["state"] == "running"
        with urllib.request.urlopen(base + "/api/relationship?id=" + urllib.request.quote("it's")) as r:
            assert json.load(r)["windows"] == []
        req = urllib.request.Request(base + "/api/control", data=b'{"action": "start"}', method="POST",
                                     headers={"Content-Type": "application/json", dash.TOKEN_HEADER: app.token,
                                              "Origin": base})
        with urllib.request.urlopen(req) as r:
            assert json.load(r)["want"] == "running"
        bad = urllib.request.Request(base + "/api/control", data=b'{"action": "stop"}', method="POST",
                                     headers={dash.TOKEN_HEADER: app.token, "Origin": "http://evil.example"})
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(bad)
        assert e.value.code == 403
        rebind = urllib.request.Request(base + "/api/status", headers={"Host": "evil.example"})
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(rebind)
        assert e.value.code == 421
        assert read_json(tmp_path / "observe" / "control.json")["want"] == "running"
    finally:
        server.shutdown()
        server.server_close()


def test_summary_with_nothing_at_all():
    s = summarize(None, {}, None, None, now_ms=NOW)
    assert s["state"] == "never run" and all(s[k] is None for k in ("mbit_s", "share_tracked", "observe_db_gb"))


def test_cli_has_the_dashboard_command():
    r = CliRunner().invoke(cli.app, ["observe", "dashboard", "--help"])
    assert r.exit_code == 0 and "--allow-control" in r.output


def test_the_dashboard_does_not_import_the_runtime():
    code = ("import sys, apab.observe.dashboard; "
            "bad = [m for m in ('apab.observe.runtime', 'apab.runtime.core') if m in sys.modules]; "
            "sys.exit(1 if bad else 0)")
    env = {**os.environ, "PYTHONPATH": str(Path(dash.__file__).resolve().parents[2])}
    assert subprocess.run([sys.executable, "-c", code], env=env).returncode == 0



def test_an_outage_of_some_workers_names_them(tmp_path):
    doc = status_doc(gaps={"open": {"worker_down": {"since_ms": NOW - 30_000, "detail": {}, "workers": [2]}}})
    write_status(tmp_path, doc, supervisor=False)
    s = body(app_for(tmp_path).get("/api/status", {}))["summary"]
    assert s["outages"][0]["workers"] == [2] and s["outages"][0]["age_s"] == 30
    assert any(i.startswith("Outage open: worker_down (worker 2) for") for i in s["issues"])
