"""The operations side of the judge on the first window: the LaunchAgent (both modes, the
refusal), the `observe status` line and JSON, the doctor's `judge_open` check (each level from
fixture state files), the launchd and memory checks' additions, the dashboard's line, the nightly
report's line, and that nothing changes while the judge is off and never ran (no new line, key or
check). Offline: no network, no model, no launchctl."""

import json
import plistlib
import subprocess
import sys
from pathlib import Path

import pytest
from typer.testing import CliRunner

from apab import cli
from apab.config import Settings
from apab.daily import (
    JUDGE_OPEN_EXIT_TIMEOUT_S,
    day_judge_counts,
    day_judge_report,
    install_judge_open_launchd,
    judge_open_plist,
    judge_open_program,
    run_daily,
)
from apab.discovery import judge_open as jo
from apab.discovery.runlock import DiscoveryLock
from apab.observe import doctor as doc
from apab.observe.dashboard import Dashboard
from apab.observe.status import (
    JUDGE_OPEN_LABEL,
    judge_open_line,
    judge_open_status,
    judge_open_view,
    render,
)
from apab.storage.db import Database

DAY = 86_400_000
NOW = 20_430 * 86_400_000 + 13 * 3_600_000  # 13:00 UTC
TODAY = jo.iso(jo.day_start(NOW))


@pytest.fixture(autouse=True)
def home(tmp_path, monkeypatch):
    """A home of its own: no real LaunchAgent is read or written."""
    h = tmp_path / "home"
    h.mkdir()
    monkeypatch.setenv("HOME", str(h))
    return h


def settings(tmp_path, on=True, **kw):
    s = Settings()
    s.general.data_dir = str(tmp_path / "data")
    s.general.db_path = str(tmp_path / "data" / "apab.db")
    s.discovery.judge_open = on
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    (tmp_path / "data" / "observe").mkdir(parents=True, exist_ok=True)
    return s


def state(s, **fields):
    """A state file as the watcher and its tick write it (a beating watcher, a quiet day)."""
    base = {"mode": "watch", "pid": 4242, "state": "idle", "beat_ms": NOW - 4000, "rss_mb": 34.2, "rss_peak_mb": 36.0,
            "tick_peak_mb": 101.7, "ts": NOW - 60_000, "result": "idle", "day": {"date": TODAY},
            "today": {"judged": 7, "calls": 7, "verdicts": {"valid": 4, "invalid": 2, "uncertain": 1},
                      "delay_s_median": 42.0, "errors": 0, "reused": 1},
            "budgets": {"hour": [3, 40], "5h": [9, 120], "day_own": [7, 250], "day_total": [12, 400]}}
    base.update(fields)
    jo.write_json_atomic(jo.state_path(s), base)
    return base


@pytest.fixture
def watcher_lock(tmp_path):
    """Holds judge_open.lock as a running watcher does (another open file: flock sees it held)."""
    locks = []

    def hold(s):
        lk = DiscoveryLock(jo.own_lock_path(s))
        lk.acquire()
        locks.append(lk)

    yield hold
    for lk in locks:
        lk.release()


def view(s, now=NOW):
    return judge_open_view(s, now)


def check(s, now=NOW, loaded=None):
    out = doc.check_judge_open(view(s, now), loaded=loaded, now_ms=now)
    assert len(out) == 1 and out[0].name == "judge_open"
    return out[0]


# ------------------------------------------------------------------------------ the LaunchAgent


def test_the_watch_plist_keeps_the_watcher_alive_at_background_priority():
    prog = judge_open_program("/v/bin/python", Path("/x/c.toml"), "watch")
    assert prog == ["/v/bin/python", "-m", "apab.discovery.judge_open", "watch", "--config", "/x/c.toml"]
    p = plistlib.loads(judge_open_plist(program=prog, working_dir=Path("/x"), log_dir=Path("/x/data/observe/logs"),
                                        mode="watch", home="/u"))
    assert p["Label"] == JUDGE_OPEN_LABEL == "com.apab.judge-open"
    assert p["KeepAlive"] is True and p["RunAtLoad"] is True and p["ThrottleInterval"] == 30
    assert p["ExitTimeOut"] == JUDGE_OPEN_EXIT_TIMEOUT_S == 30 and "StartInterval" not in p
    assert p["ProcessType"] == "Background" and p["Nice"] == 10 and p["LowPriorityIO"] is True
    assert p["StandardOutPath"] == "/x/data/observe/logs/judge-open.out.log"
    assert p["StandardErrorPath"] == "/x/data/observe/logs/judge-open.err.log"
    assert "/u/.local/bin" in p["EnvironmentVariables"]["PATH"] and p["EnvironmentVariables"]["PYTHONUNBUFFERED"] == "1"
    assert p["WorkingDirectory"] == "/x"


def test_the_tick_plist_starts_a_tick_every_interval():
    prog = judge_open_program("/v/bin/python", Path("/x/c.toml"), "tick")
    assert prog[3:] == ["run", "--config", "/x/c.toml", "--json"]
    p = plistlib.loads(judge_open_plist(program=prog, working_dir=Path("/x"), log_dir=Path("/l"), mode="tick",
                                        interval_s=120.0))
    assert p["StartInterval"] == 120 and p["RunAtLoad"] is False and "KeepAlive" not in p
    assert "ThrottleInterval" not in p and p["Nice"] == 10 and p["LowPriorityIO"] is True
    with pytest.raises(ValueError):
        judge_open_plist(program=prog, working_dir=Path("/x"), log_dir=Path("/l"), mode="tick")
    with pytest.raises(ValueError):
        judge_open_plist(program=prog, working_dir=Path("/x"), log_dir=Path("/l"), mode="cron")


def _config(tmp_path, name="config.toml", on=True):
    cfg = tmp_path / name
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path / "data"}"\ndb_path = "{tmp_path / "data" / "apab.db"}"\n'
                   f'[discovery]\nllm_backend = "none"\njudge_open = {"true" if on else "false"}\n'
                   'judge_open_interval_s = 150\n')
    return cfg


def test_cli_install_launchd_prints_writes_switches_mode_refuses_and_never_runs_launchctl(tmp_path, home, monkeypatch):
    calls = []
    monkeypatch.setattr("subprocess.run", lambda *a, **k: calls.append(a))
    monkeypatch.setattr("subprocess.Popen", lambda *a, **k: calls.append(a))
    monkeypatch.setattr("os.system", lambda *a, **k: calls.append(a))
    cfg = _config(tmp_path)
    path = home / "Library" / "LaunchAgents" / "com.apab.judge-open.plist"

    def run(*a, config=cfg):
        return CliRunner().invoke(cli.app, ["--config", str(config), "discover", "judge-open", "install-launchd", *a])

    r = run("--print")
    assert r.exit_code == 0, r.output
    assert "<key>KeepAlive</key>" in r.output and not path.exists()
    r = run()
    assert r.exit_code == 0, r.output
    p = plistlib.loads(path.read_bytes())
    assert p["ProgramArguments"][1:] == ["-m", "apab.discovery.judge_open", "watch", "--config", str(cfg.resolve())]
    assert p["StandardOutPath"] == str((tmp_path / "data" / "observe" / "logs" / "judge-open.out.log").absolute())
    assert "launchctl bootstrap gui/" in r.output and "launchctl bootout gui/" in r.output
    assert "idle" not in r.output  # judge_open is on in this config
    # the same config, the other mode: no --replace needed; the plist says to bootout first
    r = run("--mode", "tick")
    assert r.exit_code == 0, r.output
    p = plistlib.loads(path.read_bytes())
    assert p["StartInterval"] == 150 and p["ProgramArguments"][-1] == "--json"
    assert "unload it first" in r.output
    r = run("--mode", "tick", "--every", "300")
    assert r.exit_code == 0 and plistlib.loads(path.read_bytes())["StartInterval"] == 300
    # another config: refused unless --replace (nothing written)
    other = _config(tmp_path, "other.toml")
    before = path.read_bytes()
    r = run(config=other)
    assert r.exit_code == 2 and "runs another job" in " ".join(r.output.split()) and path.read_bytes() == before
    r = run("--replace", config=other)
    assert r.exit_code == 0 and plistlib.loads(path.read_bytes())["ProgramArguments"][-1] == str(other.resolve())
    # bad options: nothing written
    assert run("--every", "60").exit_code == 2  # watch mode has no interval
    assert run("--mode", "tick", "--every", "5").exit_code == 2
    assert run("--mode", "cron").exit_code == 2
    assert calls == []


def test_install_launchd_with_the_judge_off_still_writes_and_says_it_will_idle(tmp_path, home):
    cfg = _config(tmp_path, on=False)
    s = settings(tmp_path, on=False)
    out = []
    install_judge_open_launchd(s, cfg, home=home, python="/v/bin/python", echo=out.append)
    text = "\n".join(out)
    assert (home / "Library" / "LaunchAgents" / "com.apab.judge-open.plist").is_file()
    assert "discovery.judge_open is false" in text and "watcher will idle" in text
    with pytest.raises(ValueError, match="config file"):
        install_judge_open_launchd(s, tmp_path / "missing.toml", home=home, echo=out.append)
    # a trial: its own label beside the run's
    install_judge_open_launchd(s, cfg, home=home, label="com.apab.judge-open.trial", echo=out.append)
    assert (home / "Library" / "LaunchAgents" / "com.apab.judge-open.trial.plist").is_file()


# ------------------------------------------------------------------------------ observe status


def test_nothing_shows_while_the_judge_is_off_and_never_ran(tmp_path):
    s = settings(tmp_path, on=False)
    assert judge_open_view(s, NOW) is None and judge_open_status(s, NOW) is None
    st = {"state": "running", "process": {"pid": 1}}
    assert render(st, {"healthy": True}, None, Path("/p"), None) == render(st, {"healthy": True}, None, Path("/p"))
    assert doc.check_judge_open(None) == []


def test_status_cli_without_the_judge_prints_and_exits_as_before(tmp_path):
    cfg = _config(tmp_path, on=False)
    run = lambda *a: CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "status", *a])  # noqa: E731
    r = run()
    assert r.exit_code == 2 and "judge on open" not in r.output
    r = run("--json")
    assert r.exit_code == 2 and "judge_open" not in json.loads(r.stdout)


def test_status_cli_with_the_judge_on_adds_its_line_and_key_never_the_exit_code(tmp_path):
    cfg = _config(tmp_path, on=True)
    s = settings(tmp_path)
    state(s, beat_ms=None)
    run = lambda *a: CliRunner().invoke(cli.app, ["--config", str(cfg), "observe", "status", *a])  # noqa: E731
    r = run()
    assert r.exit_code == 2  # no observer status file: as without the judge
    line = next(x for x in r.output.splitlines() if x.startswith("judge on open:"))
    assert "watcher NOT RUNNING" in line
    r = run("--json")
    j = json.loads(r.stdout)["judge_open"]
    assert r.exit_code == 2 and j["enabled"] is True and j["line"].startswith("judge on open: on;")


def test_the_status_line_of_a_beating_watcher(tmp_path, watcher_lock):
    s = settings(tmp_path)
    state(s)
    watcher_lock(s)
    v = view(s)
    assert v["word"] == "on" and v["watcher_running"] and v["mode"] == "watch"
    assert judge_open_line(v) == (
        "judge on open: on; watcher running (beat 4 s ago, 34 MB, peak 36 MB); today 7 judged (valid 4 / invalid 2 / "
        "uncertain 1), median delay 42 s; budget hour 3/40, 5h 9/120, day 7/250 (all judgements 12/400); "
        "last tick 12:59 UTC (idle)")


def test_the_status_word_in_each_state(tmp_path):
    s = settings(tmp_path)
    assert view(s)["word"] == "on" and view(s)["state"] is None  # on, never ran: no state file yet
    state(s, backoff_until_ms=NOW + 3_600_000, backoff_reason="usage limit")
    assert view(s)["word"] == "backing off (usage limit) until 14:00 UTC"
    state(s, backoff_until_ms=NOW - 1, backoff_reason="usage limit")  # passed: not shown
    assert view(s)["word"] == "on" and view(s)["backoff_reason"] is None
    state(s, state="crash loop", crash_until_ms=NOW + 600_000)
    assert view(s)["word"].startswith("crash loop (sleeps until 13:10 UTC")
    jo.write_pause(s, NOW - 1000, hours=2)
    assert view(s)["word"].startswith("paused (until ")
    jo.remove_pause(s)
    night = DiscoveryLock(jo.night_lock_path(s))
    night.acquire()
    try:
        assert view(s)["word"] == "nightly job"
    finally:
        night.release()
    s.discovery.judge_open = False  # off, but it ran here: the line stays, saying off
    assert view(s)["word"] == "off" and judge_open_line(view(s)).startswith("judge on open: off; watcher not running")


def test_yesterdays_counts_are_not_todays(tmp_path):
    s = settings(tmp_path)
    state(s, day={"date": jo.iso(jo.day_start(NOW) - DAY)})
    t = view(s)["today"]
    assert t["judged"] == 0 and t["valid"] == 0 and t["delay_s_median"] is None


def test_a_broken_state_never_breaks_the_status(tmp_path, monkeypatch):
    s = settings(tmp_path)
    monkeypatch.setattr("apab.discovery.judge_open.read_state", lambda _s: 1 / 0)
    out = judge_open_status(s, NOW)
    assert "error" in out and out["line"].startswith("judge on open: state unreadable")
    s.discovery.judge_open = False
    assert judge_open_status(s, NOW) is None


# ------------------------------------------------------------------------------ the doctor


def test_doctor_ok_when_off_after_a_run(tmp_path):
    s = settings(tmp_path, on=False)
    state(s)
    c = check(s)
    assert c.level == doc.OK and c.detail == "off"


def test_doctor_fails_when_on_with_status_changes(tmp_path):
    s = settings(tmp_path, verify_requests_change_status=True)
    state(s)
    assert check(s).level == doc.FAIL


def test_doctor_ok_while_the_watcher_beats(tmp_path, watcher_lock):
    s = settings(tmp_path)
    state(s)
    watcher_lock(s)
    c = check(s)
    assert c.level == doc.OK and c.detail.startswith("on, watcher beating") and "today 7 judged" in c.detail


def test_doctor_warns_when_the_watcher_is_not_running(tmp_path, home):
    s = settings(tmp_path)
    state(s, state="stopped")
    c = check(s)
    assert c.level == doc.WARN and "watcher not running (com.apab.judge-open not installed" in c.detail
    assert "launchctl print gui/$(id -u)/com.apab.judge-open" in c.remedy
    out = []
    install_judge_open_launchd(s, _config(tmp_path), home=home, echo=out.append)
    assert "not loaded" in check(s, loaded=False).detail


def test_doctor_warns_on_a_stale_beat(tmp_path, watcher_lock):
    s = settings(tmp_path)
    limit = jo.hang_s(s) + 60.0
    state(s, beat_ms=NOW - int((limit + 5) * 1000))
    watcher_lock(s)
    c = check(s)
    assert c.level == doc.WARN and "beat is stale" in c.detail
    state(s, beat_ms=NOW - int((limit - 5) * 1000))
    assert check(s).level == doc.OK


def test_doctor_warns_on_a_crash_loop_with_the_last_error(tmp_path, watcher_lock):
    s = settings(tmp_path)
    state(s, state="crash loop", crash_until_ms=NOW + 600_000, last_error="tick exit 5 (error)")
    watcher_lock(s)
    c = check(s)
    assert c.level == doc.WARN and "crash loop" in c.detail and "tick exit 5 (error)" in c.detail


def test_doctor_warns_on_a_login_or_backend_refusal(tmp_path, watcher_lock):
    s = settings(tmp_path)
    watcher_lock(s)
    for reason in ("auth: the Claude Code CLI is not logged in, or bills an API key", "backend: BackendRefused: x"):
        state(s, backoff_until_ms=NOW + 3_600_000, backoff_reason=reason)
        c = check(s)
        assert c.level == doc.WARN and "backend refused" in c.detail and "owner" in c.remedy


def test_doctor_warns_when_most_of_todays_judgements_failed(tmp_path, watcher_lock):
    s = settings(tmp_path)
    watcher_lock(s)
    st = state(s)
    st["today"] |= {"judged": 2, "errors": 3}
    state(s, today=st["today"])
    c = check(s)
    assert c.level == doc.WARN and "3 of today's 5 judgements failed" in c.detail
    st["today"] |= {"judged": 2, "errors": 2}  # under the minimum: not yet
    state(s, today=st["today"])
    assert check(s).level == doc.OK
    st["today"] |= {"judged": 3, "errors": 3}  # half, not over half
    state(s, today=st["today"])
    assert check(s).level == doc.OK


def test_doctor_warns_on_a_large_watcher_and_says_tick_mode(tmp_path, watcher_lock):
    s = settings(tmp_path)
    state(s, rss_mb=320.5)
    watcher_lock(s)
    c = check(s)
    assert c.level == doc.WARN and "consider tick mode" in c.detail


def test_doctor_notes_a_usage_limit_back_off_and_a_pause_as_ok(tmp_path, watcher_lock):
    s = settings(tmp_path)
    state(s, backoff_until_ms=NOW + 3_600_000, backoff_reason="usage limit")
    watcher_lock(s)
    c = check(s)
    assert c.level == doc.OK and "backing off (usage limit) until 14:00 UTC: it resumes by itself" in c.detail
    jo.write_pause(s, NOW - 1000)
    c = check(s)
    assert c.level == doc.OK and "paused (until resumed" in c.detail


def test_doctor_in_tick_mode_looks_at_the_last_tick_not_the_watcher(tmp_path, home):
    s = settings(tmp_path)
    install_judge_open_launchd(s, _config(tmp_path), mode="tick", home=home, echo=lambda _t: None)
    state(s, mode=None, beat_ms=None, ts=NOW - 5 * 60_000)  # (the tick writes no beat)
    v = view(s)
    assert v["mode"] == "tick" and v["installed"] == "tick"
    assert check(s).level == doc.OK
    limit_min = (3 * s.discovery.judge_open_interval_s + s.discovery.judge_open_max_tick_s) / 60.0
    state(s, mode=None, beat_ms=None, ts=NOW - int((limit_min + 1) * 60_000))
    c = check(s)
    assert c.level == doc.WARN and "no tick for" in c.detail
    assert judge_open_line(view(s)).startswith("judge on open: on; tick mode;")


def _by_name(checks):
    out = {}
    for c in checks:
        out.setdefault(c.name, c)
    return out


def test_run_checks_without_the_judge_is_as_before(tmp_path, monkeypatch):
    s = settings(tmp_path, on=False)
    monkeypatch.setattr(doc.sys, "platform", "darwin")
    checks = doc.run_checks(s, config_path="c.toml", offline=True, env={}, now_ms=NOW, port=1)
    names = [c.name for c in checks]
    assert "judge_open" not in names
    c = _by_name(checks)
    assert "judge-open" not in c["launchd"].detail and "judge_open_rss_mb" not in c["memory"].data
    assert "judge on open" not in c["memory"].detail


def test_run_checks_with_the_judge_on(tmp_path, monkeypatch, watcher_lock):
    s = settings(tmp_path)
    state(s)
    watcher_lock(s)
    monkeypatch.setattr(doc.sys, "platform", "darwin")
    calls = []
    monkeypatch.setattr(doc, "read_launchd_loaded", lambda *a, **k: calls.append(a))
    c = _by_name(doc.run_checks(s, config_path="c.toml", offline=True, env={}, now_ms=NOW, port=1))
    assert c["judge_open"].level == doc.OK
    assert "com.apab.judge-open not installed" in c["launchd"].detail
    assert c["memory"].data["judge_open_rss_mb"] == 34.2 and c["memory"].data["judge_open_tick_peak_mb"] == 101.7
    assert "judge on open: watcher 34 MB, last tick peak 102 MB" in c["memory"].detail
    assert calls == []  # the watcher runs: launchctl is not asked


def test_launchctl_loaded_is_read_only_and_injectable(monkeypatch):
    monkeypatch.setattr(doc.sys, "platform", "darwin")
    monkeypatch.setattr(doc.shutil, "which", lambda _n: "/bin/launchctl")
    seen = []

    def fake(cmd, **kw):
        seen.append(cmd)
        return subprocess.CompletedProcess(cmd, 113)

    assert doc.read_launchd_loaded("com.apab.judge-open", run=fake) is False
    assert seen[0][:2] == ["launchctl", "print"] and seen[0][2].endswith("/com.apab.judge-open")
    monkeypatch.setattr(doc.sys, "platform", "linux")
    assert doc.read_launchd_loaded("com.apab.judge-open", run=fake) is None and len(seen) == 1


# ------------------------------------------------------------------------------ the dashboard


def test_the_dashboard_has_no_judge_open_key_while_off_and_never_run(tmp_path):
    s = settings(tmp_path, on=False)
    out = Dashboard(s.general.data_dir, wall_ms=lambda: NOW, settings=s).status()
    assert "judge_open" not in out
    assert "judge_open" not in Dashboard(s.general.data_dir, wall_ms=lambda: NOW).status()


def test_the_dashboard_line_from_the_state_file(tmp_path, watcher_lock):
    s = settings(tmp_path)
    state(s)
    watcher_lock(s)
    j = Dashboard(s.general.data_dir, wall_ms=lambda: NOW, settings=s).status()["judge_open"]
    assert j["word"] == "on" and j["today"]["judged"] == 7 and j["today"]["valid"] == 4
    assert j["today"]["delay_s_median"] == 42.0 and j["budgets"]["hour"] == [3, 40] and j["rss_mb"] == 34.2
    html = (Path(__file__).parents[1] / "src" / "apab" / "observe" / "dashboard_static" / "index.html").read_text()
    assert 'id="judge-open-line"' in html and "d.judge_open" in html


# ------------------------------------------------------------------------------ the nightly report


def _rows(db, *rows):
    db.save_verification_results([
        {"obs_uid": "u", "req_id": i, "rid": rid, "trigger": "open", "def_hash": "h", "requested_ms": done - delay,
         "picked_ms": done - delay + 1000, "done_ms": done, "model": "m", "verdict": verdict, "reused": 0,
         "calls": 1, "issues": [], "source_trigger": src}
        for i, (rid, done, delay, verdict, src) in enumerate(rows)])


def test_the_report_line_counts_the_day_judges_rows(tmp_path):
    db = Database(tmp_path / "apab.db")
    try:
        today = jo.day_start(NOW)
        _rows(db, ("r1", today - 5 * 3_600_000, 30_000, "valid", "open_day"),
              ("r2", today - 4 * 3_600_000, 60_000, "invalid", "open_day"),
              ("r3", today - 3 * 3_600_000, 90_000, "valid", "open_day"),
              ("r4", today - 2 * 3_600_000, 5_000_000, "valid", "open"),  # the night's: not counted
              ("r5", today - DAY - 1, 10_000, "valid", "open_day"),  # the day before: not counted
              ("r6", today + 3_600_000, 20_000, "uncertain", "open_day"))  # today so far
        c = day_judge_counts(db, today - DAY, today)
        assert c == {"judged": 3, "calls": 3, "valid": 2, "invalid": 1, "uncertain": 0, "delay_s_median": 60.0}
        r = day_judge_report(db, NOW, enabled=False)  # rows exist: shown even when off
        assert r["utc_day"] == jo.iso(today - DAY)[:10] and r["judged"] == 3
        assert r["today_so_far"] == {"utc_day": jo.iso(today)[:10], "judged": 1, "calls": 1, "valid": 0, "invalid": 0,
                                     "uncertain": 1, "delay_s_median": 20.0}
        assert day_judge_report(db, NOW + 3 * DAY, enabled=False) is None
        assert day_judge_report(db, NOW + 3 * DAY, enabled=True)["judged"] == 0
    finally:
        db.close()


def test_the_report_step_has_no_day_judge_key_while_off(tmp_path):
    s = settings(tmp_path, on=False)
    code, rec = run_daily(s, only="report")
    assert code == 0 and "day_judge" not in rec["steps"]["report"]["summary"]
    s.discovery.judge_open = True
    code, rec = run_daily(s, only="report")
    assert code == 0 and rec["steps"]["report"]["summary"]["day_judge"]["judged"] == 0


# ------------------------------------------------------------------------------ light imports


def test_the_observer_side_never_imports_the_judging_code(tmp_path):
    """status, doctor, dashboard and the daily report read the state file and the config only:
    neither the tick nor the judging code is imported to show the judge."""
    s = settings(tmp_path)
    state(s)
    code = f"""
import sys
from apab.config import Settings
from apab.observe import status, doctor, dashboard
import apab.daily
before = set(sys.modules)
s = Settings()
s.general.data_dir = {str(tmp_path / "data")!r}
s.general.db_path = {str(tmp_path / "data" / "apab.db")!r}
s.discovery.judge_open = True
v = status.judge_open_status(s, {NOW})
doctor.check_judge_open(v, now_ms={NOW})
dashboard.Dashboard(s.general.data_dir, settings=s).judge_open({NOW})
new = set(sys.modules) - before
heavy = [m for m in sys.modules if m in ("apab.discovery.judge_open_tick", "apab.discovery.verify",
                                         "apab.discovery.pipeline", "apab.discovery.llm")]
assert not heavy, heavy
assert all(not m.startswith("apab.") or m in ("apab.discovery.judge_open", "apab.discovery.runlock")
           for m in new), sorted(new)
print("ok", v["word"])
"""
    src = str(Path(__file__).parents[1] / "src")
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120,
                          env={"PYTHONPATH": src, "HOME": str(tmp_path / "home"), "PATH": "/usr/bin:/bin"})
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "ok on"
