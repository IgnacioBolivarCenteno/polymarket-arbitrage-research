"""`apab observe doctor` (apab.observe.doctor): each check's pure function on good and bad input,
the exit code and the JSON shape, and that a run with no observer starts, locks and creates
nothing. The CLI on a small data directory (clock check skipped or faked: no network)."""

from __future__ import annotations

import json
import os
import socket
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
from typer.testing import CliRunner

import apab.cli as cli
from apab.config import Settings
from apab.observe import doctor as doc
from apab.observe.doctor import FAIL, OK, WARN
from apab.observe.status import write_json_atomic
from apab.observe.store import SCHEMA_VERSION, ObservationStore
from apab.observe.verify_requests import record_sample_rate
from apab.runtime.core import MonitorLock
from apab.storage.db import Database

NOW = 1_800_000_000_000
SET_MS = 1_700_000_000_000  # a sample rate fixed in the past (the command records the present)
GB = 10**9


def levels(checks) -> dict[str, str]:
    return {c.name: c.level for c in checks}


# ------------------------------------------------------------------------------------- settings


def test_settings_good_and_keys():
    s = Settings()
    good = doc.check_settings(s, None, {}, "/x/config.toml")
    assert levels(good) == {"settings": OK, "keys": OK}
    check = doc.check_settings(s, None, {"POLYMARKET_PRIVATE_KEY": "0xsecret"}, None)
    lv = levels(check)
    assert lv["keys"] == FAIL and lv["settings"] == WARN  # no config file
    text = json.dumps(doc.report(check))
    assert "0xsecret" not in text and "POLYMARKET_PRIVATE_KEY" in text  # the name, never the value
    broken = doc.check_settings(None, "ValidationError: observe.max_markets", {}, "/x/config.toml")
    assert [(c.name, c.level) for c in broken] == [("settings", FAIL)] and broken[0].remedy
    flip = Settings.model_validate({"discovery": {"verify_requests_change_status": True}})
    assert levels(doc.check_settings(flip, None, {}, "c"))["verify_status"] == WARN


# ------------------------------------------------------------------------------------- catalog


def test_catalog_checks():
    info = {"path": "c", "last_sync_ms": NOW - 2 * 3_600_000, "open_markets": 100,
            "by_status": {"proposed": 5, "verified": 3}, "by_provenance": {"code": 8}}
    assert levels(doc.check_catalog(info, ["proposed", "verified"], NOW)) == {"catalog_sync": OK, "catalog": OK}
    old = {**info, "last_sync_ms": NOW - 40 * 3_600_000}
    assert levels(doc.check_catalog(old, ["verified"], NOW))["catalog_sync"] == WARN
    empty = {**info, "by_status": {"proposed": 5}}
    assert levels(doc.check_catalog(empty, ["verified", "active"], NOW))["catalog"] == FAIL  # nothing to observe
    assert levels(doc.check_catalog({**info, "open_markets": 0}, ["verified"], NOW))["catalog"] == FAIL
    assert levels(doc.check_catalog(None, ["verified"], NOW)) == {"catalog": FAIL}
    assert levels(doc.check_catalog({"path": "c", "error": "boom"}, ["verified"], NOW)) == {"catalog": FAIL}


def test_read_catalog_counts_without_writing(tmp_path):
    from test_observe_runtime import seed

    path = tmp_path / "apab.db"
    db = Database(str(path))
    seed(db)
    db.close()
    before = path.stat().st_mtime_ns
    info = doc.read_catalog(path, ["verified", "active"])
    assert info["open_markets"] == 7 and info["by_status"]["verified"] >= 2 and info["last_sync_ms"] is not None
    assert sum(info["by_provenance"].values()) == info["by_status"]["verified"] + info["by_status"].get("active", 0)
    assert path.stat().st_mtime_ns == before
    assert doc.read_catalog(tmp_path / "none.db", ["verified"]) is None


# ------------------------------------------------------------------------------------- panel and sample rates


def make_observe_db(path: Path, *, members: int = 100, q: float | None = 1.0) -> Path:
    store = ObservationStore(path)
    store.insert("obs_panel_rates", {"stratum": "pair|code|<1k", "pi": 0.5})
    for i in range(2 * members):
        store.insert("obs_panel", {"relationship_id": f"r{i}", "stratum": "pair|code|<1k",
                                   "u": 0.1 if i < members else 0.9,
                                   "panel_key": "event:E1" if i == 0 else f"pair:k{i}"})  # r0: a partition
    if q is not None:
        record_sample_rate(store, "code", q, SET_MS, keys=10, target=40.0)
    store.flush()
    store.close()
    return path


def test_panel_and_sample_rate_checks(tmp_path):
    info = doc.read_observe_db(make_observe_db(tmp_path / "observe.db", members=100, q=1.0))
    assert info["strata"]["pair|code|<1k"] == {"relationships": 200, "members": 100, "pi": 0.5}
    assert info["members_by_group"] == {"code": 100} and info["keys_by_group"] == {"code": 99}  # one partition
    lv = levels(doc.check_panel(info, {"*": 0.5}, per_group=40, code_schema=SCHEMA_VERSION))
    assert lv == {"observe_db": OK, "panel": OK, "sample_rates": WARN}  # 1.0 fixed while small, now > 2 x 40
    newer = levels(doc.check_panel({**info, "schema_version": str(SCHEMA_VERSION + 1)}, {"*": 0.5}, 40,
                                   code_schema=SCHEMA_VERSION))
    assert newer["observe_db"] == WARN  # written by newer code: pull first
    assert levels(doc.check_panel(info, {"*": 0.5}, per_group=50))["sample_rates"] == OK  # 99 keys <= 100
    (row,) = doc.sample_rate_rows(info)
    assert row["group"] == "code" and row["q"] == 1.0 and row["members"] == 100 and row["expected"] == 99.0
    assert row["reason"] == "first_seen" and row["set_ms"] == SET_MS
    assert levels(doc.check_panel(None, {}, 40)) == {"panel": OK}  # no observe.db yet
    assert levels(doc.check_panel({"strata": {}, "sample_rates": {}}, {"*": 0.5}, 40))["panel"] == WARN
    assert info["schema_version"] is not None
    assert levels(doc.check_panel({"error": "locked"}, {}, 40)) == {"panel": FAIL}


# ------------------------------------------------------------------------------------- disk


def test_disk_check():
    obs = Settings().observe.model_copy(update={"archive_min_free_gb": 5.0, "archive_keep_days": 2.0,
                                                "archive_max_gb": 250.0})
    assert levels(doc.check_disk(100 * GB, obs, None, True)) == {"disk": OK}  # 9.5 days at 10 GB/day
    warn = doc.check_disk(30 * GB, obs, None, True)[0]
    assert warn.level == WARN and warn.data["days_fit"] == 2.5 and warn.data["rate_measured"] is False
    measured = doc.check_disk(30 * GB, obs, 5.0, True)[0]
    assert measured.level == OK and measured.data["days_fit"] == 5.0
    assert doc.check_disk(4 * GB, obs, None, True)[0].level == FAIL  # below the floor
    assert doc.check_disk(4 * GB, obs, None, False)[0].level == WARN  # no archive: only a little room
    assert doc.check_disk(50 * GB, obs, None, False)[0].level == OK
    assert doc.check_disk(None, obs, None, True)[0].level == WARN
    capped = obs.model_copy(update={"archive_max_gb": 10.0})
    assert doc.check_disk(100 * GB, capped, None, True)[0].data["days_fit"] == 1.0  # the guard's max caps it


def test_disk_rate_measured_from_the_archive_files_else_estimated_from_the_archived_tokens(tmp_path):
    """An assumed 10 GB/day can be far from the 4.70 GB/day that `apab archive status` measures for
    a panel of 3,964 tokens. Measured: the files' growth over the time they cover (not the status file's
    instantaneous archive_mb_per_day); else estimated from the archived tokens; else assumed."""
    obs = Settings().observe.model_copy(update={"archive_min_free_gb": 10.0, "archive_keep_days": 3.0,
                                                "archive_max_gb": 6.0})
    est = doc.check_disk(39.8 * GB, obs, None, True, archived_tokens=3964)[0]
    assert est.data["rate_source"] == "estimated" and est.data["archive_gb_per_day"] == pytest.approx(4.72, abs=0.01)
    assert "estimated for 3,964 archived tokens" in est.detail
    measured = doc.check_disk(39.8 * GB, obs, 4.70, True, archived_tokens=3964)[0]
    assert measured.data["rate_source"] == "measured" and measured.data["archive_gb_per_day"] == 4.7
    assert doc.check_disk(39.8 * GB, obs, None, True)[0].data["rate_source"] == "assumed"
    # run_checks: the rate comes from the archive files, the token count from the scope state
    import time as _time

    from apab.observe.archive import SCOPE_STATE_NAME, archive_directory

    settings = data_dir_with_catalog(tmp_path)
    settings = settings.model_copy(update={"observe": settings.observe.model_copy(update={"archive": True})})
    root = Path(archive_directory(settings))
    root.mkdir(parents=True, exist_ok=True)
    write_json_atomic(root / SCOPE_STATE_NAME, {"scope": "panel", "tokens": 3964})
    checks = doc.run_checks(settings, config_path="c.toml", offline=True, env={}, port=1)
    disk = next(c for c in checks if c.name == "disk")
    assert disk.data["rate_source"] == "estimated", disk.detail  # no file yet
    hour = _time.strftime("%Y/%m/%d/%H", _time.gmtime())
    f = root / f"{hour}.jsonl.zst"
    f.parent.mkdir(parents=True, exist_ok=True)
    f.write_bytes(b"x" * 1_000_000)
    checks = doc.run_checks(settings, config_path="c.toml", offline=True, env={}, port=1)
    disk = next(c for c in checks if c.name == "disk")
    assert disk.data["rate_source"] == "measured" and disk.data["archive_gb_per_day"] > 0, disk.detail


# ------------------------------------------------------------------------------------- shipping


def test_shipping_checks(tmp_path):
    assert levels(doc.check_shipping("", None)) == {"shipping": WARN}
    assert doc.check_shipping("me@pc:/srv", doc.probe_destination("me@pc:/srv", tmp_path))[0].level == OK
    missing = doc.probe_destination(str(tmp_path / "nope"), tmp_path)
    assert missing["exists"] is False and doc.check_shipping("x", missing)[0].level == WARN
    share = tmp_path / "share"
    share.mkdir()
    probe = doc.probe_destination(str(share), tmp_path / "archive")
    assert probe["writable"] and probe["readback"] and probe["same_drive"] is True
    assert list(share.iterdir()) == []  # the probe file is gone
    assert doc.check_shipping(str(share), probe)[0].level == WARN  # the share's own drive: not mounted
    other = {**probe, "same_drive": False}
    assert doc.check_shipping(str(share), other)[0].level == OK
    assert doc.check_shipping(str(share), {**other, "readback": False})[0].level == FAIL
    assert doc.check_shipping(str(share), {**other, "writable": False, "error": "EACCES"})[0].level == FAIL


# ------------------------------------------------------------------------------------- operating system


def test_open_files_power_and_launchd():
    assert doc.check_open_files(8192, -1, 8000, 200)[0].level == OK  # 40 sockets + 64
    assert doc.check_open_files(8192, -1, 8000, 200)[0].data["needed"] == 104
    assert doc.check_open_files(100, 10_000, 8000, 200)[0].level == WARN  # the observer raises it
    assert doc.check_open_files(100, 100, 8000, 200)[0].level == FAIL
    assert doc.check_open_files(None, None, 8000, 200)[0].level == OK
    assert levels(doc.check_power("linux", None, None)) == {"power": OK}
    mac = doc.check_power("darwin", "/usr/bin/caffeinate", "Now drawing from 'AC Power'\n")
    assert levels(mac) == {"caffeinate": OK, "power": OK}
    battery = doc.check_power("darwin", None, "Now drawing from 'Battery Power'\n -InternalBattery-0 80%")
    assert levels(battery) == {"caffeinate": WARN, "power": WARN}
    assert doc.check_launchd("darwin", {"com.apab.observe": True, "com.apab.daily": False})[0].level == OK
    assert doc.check_launchd("linux", {})[0].level == OK


# ------------------------------------------------------------------------------------- clock


def test_clock_check():
    assert doc.check_clock(None, None, None, offline=True)[0].level == OK
    assert doc.check_clock(120.0, 40.0, None)[0].level == OK
    assert doc.check_clock(-800.0, 40.0, None)[0].level == WARN
    assert doc.check_clock(6000.0, 40.0, None)[0].level == FAIL
    assert doc.check_clock(None, None, "ConnectError")[0].level == WARN


def test_measure_clock_uses_the_feed_estimator(monkeypatch):
    import time as _time

    from apab.polymarket import clob as clob_mod

    async def server_time(self):
        return int(_time.time()) - 2  # the exchange is 2 s behind: the local clock is ~2 s ahead

    async def no_sleep(_s):
        return None

    monkeypatch.setattr(clob_mod.ClobPublicClient, "server_time", server_time)
    monkeypatch.setattr(doc.asyncio, "sleep", no_sleep)
    import asyncio

    offset, err, failure = asyncio.run(doc.measure_clock(Settings(), samples=3))
    assert failure is None and 1000.0 <= offset <= 3000.0 and err is not None


# ------------------------------------------------------------------------------------- a running observer


def status_doc(heartbeat_ms: int, **over) -> dict:
    d = {"state": "running", "process": {"pid": os.getpid(), "heartbeat_ms": heartbeat_ms, "status_every_s": 5},
         "feed": {"tokens_subscribed": 1000, "tokens_usable": 980, "stats": {"shards": [{"lag_ms": 80.0}]}},
         "controller": {"level": "ok", "signals": {"backlog_age_ms": 400.0}},
         "jobs": {"feed": {"state": "running", "last_error": "OSError: x", "last_error_ms": NOW - 5000}}}
    d.update(over)
    return d


def test_observer_check():
    none = doc.check_observer(False, None, None, NOW)
    assert none[0].level == OK and none[0].data["running"] is False
    ok = doc.check_observer(True, status_doc(NOW - 2000), None, NOW, rss_bytes=2 * GB)[0]
    assert ok.level == OK and ok.data["usable_share"] == 0.98 and ok.data["feed_lag_ms"] == 80.0
    assert ok.data["backlog_age_ms"] == 400.0 and ok.data["last_error"] == "feed: OSError: x"
    assert "memory 2.00 GB" in ok.detail
    hung = doc.check_observer(True, status_doc(NOW - 60_000), None, NOW)[0]
    assert hung.level == FAIL and "hung" in hung.detail  # lock held, status older than 3 periods
    assert doc.check_observer(True, None, None, NOW)[0].level == FAIL
    bad = status_doc(NOW - 1000, controller={"level": "emergency"})
    assert doc.check_observer(True, bad, None, NOW)[0].level == WARN
    sup = {"pid": os.getpid(), "state": "running", "restarts": [
        {"at_ms": NOW - 1000 * i, "reason": "crash"} for i in range(1, 4)] + [{"at_ms": NOW - 2 * 86_400_000,
                                                                               "reason": "crash"}]}
    looping = doc.check_observer(True, status_doc(NOW - 1000), sup, NOW)[0]
    assert looping.level == WARN and looping.data["restarts_24h"] == 3
    waiting = doc.check_observer(False, None, {**sup, "want": "running", "state": "backoff"}, NOW)[0]
    assert waiting.level == WARN  # the supervisor wants it running but none is


# ------------------------------------------------------------------------------------- dashboard port


def test_dashboard_port_check():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    free = doc.probe_port(port)
    assert free == {"port": port, "listening": False} and doc.check_dashboard_port(free)[0].level == OK

    class Other(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"<html>not ours</html>")

        def log_message(self, *a):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Other)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        other = doc.probe_port(server.server_address[1])
        assert other["listening"] and not other["ours"] and doc.check_dashboard_port(other)[0].level == WARN
    finally:
        server.shutdown()
        server.server_close()
    assert doc.check_dashboard_port({"port": 1, "listening": True, "ours": True})[0].level == OK


def test_dashboard_port_recognises_our_dashboard(tmp_path):
    from apab.observe.dashboard import Dashboard, DashboardServer

    server = DashboardServer(Dashboard(tmp_path), 0)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        probe = doc.probe_port(server.server_address[1])
        assert probe["listening"] and probe["ours"]
    finally:
        server.shutdown()
        server.server_close()


# ------------------------------------------------------------------------------------- lock probe


def test_lock_probe_sees_a_held_lock_and_never_creates_one(tmp_path):
    path = tmp_path / "monitor.lock"
    assert doc.lock_held(path) is False and not path.exists()
    lock = MonitorLock(path)
    lock.acquire()
    try:
        assert doc.lock_held(path) is True
    finally:
        lock.release()
    assert doc.lock_held(path) is False
    lock.acquire()  # the probe left nothing behind: the lock can still be taken
    lock.release()


# ------------------------------------------------------------------------------------- all together


def test_exit_code_and_json_shape():
    checks = [doc.Check("a", OK, "fine"), doc.Check("b", WARN, "hm", "do x")]
    r = doc.report(checks)
    assert r == {"ok": True, "exit_code": 0, "counts": {"OK": 1, "WARN": 1, "FAIL": 0}, "checks": [
        {"name": "a", "level": "OK", "detail": "fine", "remedy": "", "data": {}},
        {"name": "b", "level": "WARN", "detail": "hm", "remedy": "do x", "data": {}}]}
    checks.append(doc.Check("c", FAIL, "bad", "fix"))
    assert doc.exit_code(checks) == 1 and doc.report(checks)["ok"] is False
    lines = doc.render_lines(checks)
    assert lines[0].startswith("OK    a") and lines[1].endswith("-> do x") and lines[2].startswith("FAIL  c")


def data_dir_with_catalog(tmp_path: Path) -> Settings:
    from test_observe_runtime import make_settings, seed

    settings = make_settings(tmp_path)
    db = Database(settings.general.db_path)
    seed(db)
    db.close()
    return settings


def test_run_checks_starts_and_creates_nothing_without_an_observer(tmp_path):
    settings = data_dir_with_catalog(tmp_path)
    data = settings.data_path
    def files() -> list[str]:  # reading a WAL database read-only may leave its -wal / -shm files
        return sorted(p.name for p in data.iterdir() if not p.name.endswith(("-wal", "-shm")))

    before = files()
    checks = doc.run_checks(settings, config_path="c.toml", offline=True, env={}, now_ms=None, port=1)
    names = [c.name for c in checks]
    assert names[:2] == ["settings", "keys"] and "observer" in names and "clock" in names
    assert levels(checks)["observer"] == OK and doc.exit_code(checks) == 0, doc.render_lines(checks)
    assert files() == before  # no observe.db, lock, status or log made
    assert not (data / "observe").exists()


def test_run_checks_with_a_fake_clock_and_a_status_file(tmp_path):
    settings = data_dir_with_catalog(tmp_path)
    write_json_atomic(settings.data_path / "observe" / "status.json",
                      status_doc(NOW - 1000, storage={"archive_mb_per_day": 4000.0}))
    seen = []
    checks = doc.run_checks(settings, config_path="c.toml", env={}, now_ms=NOW, port=1,
                            clock=lambda s: seen.append(s) or (-1200.0, 30.0, None))
    assert seen == [settings] and levels(checks)["clock"] == WARN
    obs = next(c for c in checks if c.name == "observer")
    assert obs.data["running"] is True  # pid alive, status fresh


# ------------------------------------------------------------------------------------- CLI


@pytest.fixture
def cli_config(tmp_path):
    from test_observe_runtime import write_config

    settings = data_dir_with_catalog(tmp_path)
    return settings, write_config(settings, tmp_path / "config.toml")


def test_cli_doctor_json_and_exit_code(cli_config, monkeypatch):
    settings, cfg = cli_config
    for name in doc.SECRET_ENV:
        monkeypatch.delenv(name, raising=False)
    r = CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "doctor", "--offline", "--json", "--port", "1"])
    assert r.exit_code == 0, r.output
    out = json.loads(r.output)
    assert out["ok"] is True and {c["name"] for c in out["checks"]} >= {"settings", "catalog", "disk", "observer"}
    monkeypatch.setenv("POLYMARKET_PRIVATE_KEY", "0xnot-a-real-key")
    r = CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "doctor", "--offline", "--port", "1"])
    assert r.exit_code == 1 and "FAIL  keys" in r.output and "0xnot-a-real-key" not in r.output
    bad = cfg.with_name("bad.toml")
    bad.write_text("[observe]\nmax_markets = -1\n")
    r = CliRunner().invoke(cli.app, ["--config", str(bad), "observe", "doctor", "--offline"])
    assert r.exit_code == 1 and "FAIL  settings" in r.output and "max_markets" in r.output


# ------------------------------------------------------------------------------------- sample-rate commands


def test_cli_sample_rate_list_set_and_refusals(cli_config):
    settings, cfg = cli_config
    path = make_observe_db(settings.data_path / "observe.db", members=100, q=1.0)
    run = lambda *a, **kw: CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "sample-rate", *a], **kw)  # noqa: E731
    r = run("list", "--json")
    assert r.exit_code == 0, r.output
    (g,) = json.loads(r.output)["groups"]
    assert g["group"] == "code" and g["q"] == 1.0 and g["members"] == 100
    assert "code" in run("list").output
    for q in ("0", "1.5", "-0.1", "abc", "nan"):
        r = run("set", "code", q, "--yes")
        assert r.exit_code == 2, (q, r.output)
    assert run("set", "nosuch", "0.5", "--yes").exit_code == 2
    r = run("set", "code", "0.4", input="n\n")  # not confirmed: nothing recorded
    assert r.exit_code == 1 and "q 1 -> 0.4" in r.output
    r = run("set", "code", "40/100", "--yes")
    assert r.exit_code == 0, r.output
    conn = sqlite3.connect(path)
    rows = conn.execute("SELECT grp, q, reason FROM obs_verify_sample_rates ORDER BY id").fetchall()
    conn.close()
    assert rows == [("code", 1.0, "first_seen"), ("code", 0.4, "command")]  # append-only
    (g,) = json.loads(run("list", "--json").output)["groups"]
    assert g["q"] == 0.4 and g["expected"] == pytest.approx(39.6) and g["reason"] == "command"
    assert "unchanged" in run("set", "code", "0.4", "--yes").output


def test_cli_sample_rate_without_observe_db(cli_config):
    settings, cfg = cli_config
    r = CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "sample-rate", "list"])
    assert r.exit_code == 0 and "no observe.db" in r.output
    r = CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "sample-rate", "set", "code", "0.5", "--yes"])
    assert r.exit_code == 1 and not (settings.data_path / "observe.db").exists()


def test_parse_rate():
    from apab.observe.ops_cli import parse_rate

    assert parse_rate("0.25") == 0.25 and parse_rate("40/160") == 0.25 and parse_rate("1") == 1.0
    for bad in ("0", "1.01", "x", "1/0", "inf"):
        with pytest.raises(ValueError):
            parse_rate(bad)




def test_archive_scope_check():
    def obs(**kw):
        return Settings.model_validate({"observe": {"archive": True, **kw}}).observe

    def one(o, state=None, tokens=5000, rate=None):
        (c,) = doc.check_archive_scope(o, state, tokens, rate)
        return c

    assert doc.check_archive_scope(Settings().observe, None, 5000, None) == []  # archive off: nothing to say
    c = one(obs(panel_rates={}))  # the default scope is the panel's: without a panel nothing is archived
    assert c.level == WARN and "NOTHING is archived" in c.detail
    assert one(obs(panel_rates={"default": 0.0})).level == WARN
    c = one(obs(panel_rates={"default": 0.1}), {"scope": "panel", "tokens": 2990})
    assert c.level == OK and "2990 token(s)" in c.detail
    # scope "all": 5,000 tokens x 1.7 GB per 1,000 = 8.5 GB a day; the whole market is far more
    assert one(obs(archive_scope="all", archive_max_gb=250.0)).level == OK
    c = one(obs(archive_scope="all", archive_max_gb=250.0), tokens=200_000)
    assert c.level == WARN and c.data["projected_gb_per_day"] == 340.0
    assert one(obs(archive_scope="all", archive_max_gb=5.0), rate=6.0).level == WARN  # the measured rate wins
