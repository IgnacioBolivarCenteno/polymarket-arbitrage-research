"""The doctor knows the connection budget of one address (check ``connections``) and says
when ``observe.max_markets`` leaves relationships out (check ``universe``). No network."""

from __future__ import annotations

import json
import sqlite3

from apab.config import Settings
from apab.observe import doctor as doc
from apab.observe.doctor import FAIL, OK, WARN
from apab.observe.status import write_json_atomic

NOW = 1_800_000_000_000


def by_name(checks) -> dict:
    return {c.name: c for c in checks}


def test_planned_connections_per_process_rounded_up_and_summed():
    assert doc.planned_connections([59_990], 200) == 300
    assert doc.planned_connections([29_750] * 4, 200) == 4 * 149  # 29,750 / 200 = 148.75 -> 149 each
    assert doc.planned_connections([118_994 // 4] * 4, 200) == 4 * 149
    assert doc.planned_connections([1001], 201) == 6  # the feed rounds the limit down to an even number (200)
    assert doc.planned_connections([0, 10], 500) == 1


def test_the_budget_warns_above_and_fails_above_400():
    ok = doc.check_connections(302, 300, 200, tokens=59_990, processes=4)[0]
    assert ok.level == WARN and "budget 300" in ok.detail and "ws_max_assets_per_connection" in ok.remedy
    assert "500 was held for 12 hours" in ok.remedy
    assert doc.check_connections(240, 300, 500, tokens=118_994, processes=4)[0].level == OK
    bad = doc.check_connections(597, 300, 200, tokens=118_994, processes=4, open_now=458, running=597)[0]
    assert bad.level == FAIL and "above 400" in bad.detail and "running: 458 of 597 open" in bad.detail
    assert doc.check_connections(401, 1000, 200, tokens=80_200, processes=1)[0].level == FAIL  # whatever the budget


def test_the_settings_default_and_the_status_numbers():
    s = Settings()
    assert s.polymarket.ws_max_connections == 300 and s.polymarket.ws_max_assets_per_connection == 500


def settings_in(tmp_path, **observe):
    return Settings.model_validate({"general": {"data_dir": str(tmp_path / "data"), "db_path": ":memory:"},
                                    "polymarket": {"ws_max_assets_per_connection": 200},  # (these cases count at 200)
                                    "observe": observe})


def test_before_a_run_the_market_budget_over_the_workers(tmp_path):
    s = settings_in(tmp_path, max_markets=80_000, workers=4)
    c = by_name(doc.run_checks(s, config_path="c.toml", offline=True, env={}, now_ms=NOW, port=1))["connections"]
    assert c.level == FAIL and c.data["planned"] == 800 and c.data["tokens_from_budget"] is True
    s = settings_in(tmp_path, max_markets=30_000, workers=4)
    c = by_name(doc.run_checks(s, config_path="c.toml", offline=True, env={}, now_ms=NOW, port=1))["connections"]
    assert c.level == OK and c.data["planned"] == 300


def test_with_a_status_the_tokens_of_each_worker(tmp_path):
    s = settings_in(tmp_path, max_markets=80_000, workers=4)
    rows = [{"index": i, "tokens_subscribed": t} for i, t in enumerate((29_000, 30_000, 30_994, 29_000))]
    write_json_atomic(s.data_path / "observe" / "status.json", {
        "state": "stopped", "process": {"pid": 0, "heartbeat_ms": NOW - 10_000},
        "feed": {"tokens_subscribed": 118_994, "stats": {"connections": 597, "connected": 458}}, "workers": rows,
        "universe": {"relationships_total": 13_050, "skipped": {}}})
    checks = by_name(doc.run_checks(s, config_path="c.toml", offline=True, env={}, now_ms=NOW, port=1))
    c = checks["connections"]
    assert c.data["planned"] == 145 + 150 + 155 + 145 and c.level == FAIL and c.data["open"] is None  # not running
    assert checks["universe"].level == OK


def test_relationships_skipped_for_the_budget_warn_from_the_status_or_observe_db(tmp_path):
    w = doc.check_universe_budget({"budget": 863, "kind": 5}, 13_050, "the running universe")[0]
    assert w.level == WARN and "`observe.max_markets` is a cap: 863 of 13,050 relationships are not followed" in w.detail
    assert doc.check_universe_budget({}, 13_050, "x")[0].level == OK
    assert doc.check_universe_budget(None, None, "no run recorded")[0].level == OK
    # no status: the last universe recorded in observe.db
    s = settings_in(tmp_path, max_markets=30_000)
    s.data_path.mkdir(parents=True)
    conn = sqlite3.connect(s.data_path / "observe.db")
    conn.execute("CREATE TABLE obs_sessions (id INTEGER PRIMARY KEY, started_ms INTEGER, universe TEXT)")
    conn.execute("INSERT INTO obs_sessions VALUES (1, 1, ?)", (json.dumps({"skipped": {"budget": 9}, "candidates": 99}),))
    conn.execute("INSERT INTO obs_sessions VALUES (2, 2, ?)", (json.dumps({"skipped": {"budget": 863},
                                                                            "candidates": 13_050}),))
    conn.commit()
    conn.close()
    u = by_name(doc.run_checks(s, config_path="c.toml", offline=True, env={}, now_ms=NOW, port=1))["universe"]
    assert u.level == WARN and "863 of 13,050" in u.detail and "observe.db" in u.detail
