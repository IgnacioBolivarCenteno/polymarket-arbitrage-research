"""``apab daily``: step order, failures that do not stop later steps, exit codes, the run lock,
a dry run that calls nothing, the day's JSON and the catalog key, an unreachable ship target,
the discovery pass inside its caps, and the LaunchAgent plist. Offline: fakes only."""

from __future__ import annotations

import json
import plistlib
import re
import sys
from pathlib import Path

import pytest
from typer.testing import CliRunner

from apab import cli
from apab.config import Settings
from apab.daily import (
    EXIT_FAILED,
    EXIT_OK,
    FAILED,
    LAUNCHD_LABEL,
    OK,
    SKIPPED,
    STEPS,
    WARNING,
    DailyBusy,
    daily_dir,
    daily_lock_path,
    launchd_plist,
    parse_at,
    parse_steps,
    relationships_all_closed,
    run_daily,
)
from apab.discovery.llm import FakeBackend
from apab.discovery.runlock import DiscoveryLock
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.observe.archive_ship import ShipResult
from apab.observe.status import DISCOVERY_KV
from apab.storage.db import Database


def make_settings(tmp_path: Path, **discovery) -> Settings:
    s = Settings()
    s.general.data_dir = str(tmp_path / "data")
    s.general.db_path = str(tmp_path / "data" / "apab.db")
    s.discovery.min_event_liquidity_usd = 1e15  # intra-event groups only
    s.discovery.top_groups = 0
    s.discovery.title_screen = False
    s.discovery.code_ladders = s.discovery.code_price_links = s.discovery.code_number_links = False
    for k, v in discovery.items():
        setattr(s.discovery, k, v)
    return s


def mk(cid, question, event, **kw):
    kw.setdefault("end_date", "2026-12-31T00:00:00Z")
    kw.setdefault("description", f"This market resolves YES if {question.lower()} Otherwise NO.")
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, event_title=f"Event {event}", **kw)


def add(db, event_id, levels=(150, 120, 100)):
    markets = [mk(f"{event_id}{i}", f"Will {event_id} reach {lv}k by Dec 31?", event_id) for i, lv in enumerate(levels)]
    db.upsert_events([Event(event_id, event_id, f"{event_id} thresholds", liquidity=1e6,
                            market_condition_ids=tuple(m.condition_id for m in markets))])
    db.upsert_markets(markets)
    return markets


def recorder(order, *, fail=(), raise_=(), warn=()):
    def make(name):
        def step(ctx):
            order.append(name)
            if name in raise_:
                raise RuntimeError(f"{name} exploded")
            if name in fail:
                return FAILED, f"{name} failed", {}
            return (WARNING if name in warn else OK), f"{name} done", {"n": 1}
        return step
    return {name: make(name) for name in STEPS}


# ------------------------------------------------------------------------------ order and exit codes


def test_steps_run_in_order_and_a_failure_does_not_stop_the_rest(tmp_path):
    s = make_settings(tmp_path)
    order: list[str] = []
    code, rec = run_daily(s, functions=recorder(order, raise_=("code",), fail=("ship",)))
    assert order == list(STEPS)
    assert code == EXIT_FAILED
    steps = rec["steps"]
    assert list(steps) == list(STEPS)
    assert steps["code"]["status"] == FAILED and "exploded" in steps["code"]["message"]
    assert steps["ship"]["status"] == FAILED and steps["report"]["status"] == OK
    assert all(isinstance(v["duration_s"], float) for v in steps.values())


def test_warnings_and_skips_exit_zero(tmp_path):
    order: list[str] = []
    code, rec = run_daily(make_settings(tmp_path), functions=recorder(order, warn=("ship",)), skip="prune")
    assert code == EXIT_OK and order == ["sync", "code", "detail", "ship", "rolloff", "llm", "verify", "report"]
    assert rec["steps"]["prune"]["status"] == SKIPPED and rec["steps"]["ship"]["status"] == WARNING


def test_only_and_skip_select_steps_and_reject_unknown_names():
    assert parse_steps("report,llm", None) == ["llm", "report"]
    assert parse_steps(None, "ship,prune") == ["sync", "code", "detail", "rolloff", "llm", "verify", "report"]
    with pytest.raises(ValueError, match="unknown step"):
        parse_steps("deploy", None)


def test_the_model_step_runs_after_the_ship_and_the_roll_off():
    # the ship must not wait for an hour of model calls (the receiving machine may go off), and the
    # model step's new relationships must not arrive while the roll-off deletes
    i = {name: n for n, name in enumerate(STEPS)}
    assert i["sync"] < i["code"] < i["detail"] < i["ship"] < i["rolloff"] < i["prune"] < i["llm"] < i["verify"] < i["report"]


# ------------------------------------------------------------------------------ lock


def test_a_second_run_does_not_start_while_one_holds_the_lock(tmp_path):
    s = make_settings(tmp_path)
    held = DiscoveryLock(daily_lock_path(s))
    held.acquire()
    try:
        with pytest.raises(DailyBusy, match="did not start"):
            run_daily(s, functions=recorder([]))
        assert not daily_dir(s).exists()
    finally:
        held.release()
    assert run_daily(s, functions=recorder([]))[0] == EXIT_OK  # free again


# ------------------------------------------------------------------------------ records


def test_runs_are_appended_to_the_days_file_and_the_catalog_key(tmp_path):
    s = make_settings(tmp_path)
    _, first = run_daily(s, functions=recorder([]))
    _, second = run_daily(s, functions=recorder([], fail=("llm",)))
    day = json.loads(Path(second["file"]).read_text())
    assert Path(second["file"]).parent == daily_dir(s) and Path(second["file"]).name == f"{first['started_at'][:10]}.json"
    assert [r["exit_code"] for r in day["runs"]] == [EXIT_OK, EXIT_FAILED]
    db = Database(s.general.db_path)
    try:
        last = json.loads(db.get_kv(DISCOVERY_KV))
    finally:
        db.close()
    assert last["kind"] == "daily" and last["result"] == "failed" and last["steps"]["llm"] == FAILED
    assert list(last)[:3] == ["at", "kind", "result"]  # the outcome first: the status line shows the beginning


# ------------------------------------------------------------------------------ dry run


def _never(*_a, **_k):
    raise AssertionError("a dry run must not call this")


def test_a_dry_run_makes_no_call_and_records_nothing(tmp_path):
    s = make_settings(tmp_path, proposer_runs=2, llm_backend="claude_cli")
    s.observe.archive_ship_to = str(tmp_path / "share")
    (tmp_path / "data" / "archive").mkdir(parents=True)
    db = Database(s.general.db_path)
    add(db, "a")
    db.close()
    code, rec = run_daily(s, dry_run=True, gamma_factory=_never, backend_factory=_never, ship_fn=_never,
                          prune_fn=None)
    steps = rec["steps"]
    assert code == EXIT_OK, steps
    plan = steps["llm"]["summary"]["plan"]
    assert plan["remaining_calls"] == 2 and plan["calls_this_run_at_most"] == 2
    assert "2 call(s) left" in steps["llm"]["message"]
    assert steps["sync"]["status"] == SKIPPED and "would" in steps["ship"]["message"]
    assert not daily_dir(s).exists() and "file" not in rec
    db = Database(s.general.db_path)
    try:
        assert db.get_kv(DISCOVERY_KV) is None and db.list_relationships() == []
    finally:
        db.close()


# ------------------------------------------------------------------------------ steps


def test_an_unreachable_ship_target_is_a_warning(tmp_path):
    s = make_settings(tmp_path)
    s.observe.archive_ship_to = "/nowhere/share"
    (tmp_path / "data" / "archive").mkdir(parents=True)
    pruned = []

    def ship(root, dest):
        return ShipResult(dest=dest, mode="directory", verify="readback", started_ms=0, pending=3,
                          unreachable=f"{dest} is not a reachable directory")

    def prune(root, days, dry_run=False):
        pruned.append(days)
        from apab.observe.archive_ship import PruneResult
        return PruneResult(dry_run=dry_run)

    code, rec = run_daily(s, only="ship,prune,report", ship_fn=ship, prune_fn=prune)
    assert code == EXIT_OK
    assert rec["steps"]["ship"]["status"] == WARNING and "unreachable" in rec["steps"]["ship"]["message"]
    assert rec["steps"]["ship"]["summary"]["pending"] == 3
    assert rec["steps"]["prune"]["status"] == OK and pruned == [s.observe.archive_keep_days]


def test_no_ship_target_skips_the_step(tmp_path):
    code, rec = run_daily(make_settings(tmp_path), only="ship")
    assert code == EXIT_OK and rec["steps"]["ship"]["status"] == SKIPPED


def _proposer(prompt):
    m = re.findall(r"### (M\d+)\n", prompt)
    return {"relationships": [{"title": "t", "markets": [{"ref": m[0], "alias": "HI"}, {"ref": m[1], "alias": "LO"}],
                               "constraints": ["HI -> LO"], "reasoning": "nested", "edge_cases": [], "risks": [],
                               "confidence": "high"}], "notes": ""}


def test_the_llm_step_stops_cleanly_at_the_call_cap_and_reports(tmp_path):
    s = make_settings(tmp_path, proposer_runs=2, max_llm_calls_per_run=2, max_parallel_calls=1)
    db = Database(s.general.db_path)
    add(db, "a")
    add(db, "b")
    db.close()
    be = FakeBackend({"propose": lambda system, prompt, schema: _proposer(prompt)})
    code, rec = run_daily(s, only="llm,report", backend_factory=lambda settings: be)
    llm = rec["steps"]["llm"]
    assert code == EXIT_OK, llm
    assert llm["summary"]["calls"]["made"] == 2 and len(be.calls) == 2  # never past the cap
    assert llm["summary"]["stop_reason"] == "call_budget" and "the rest waits" in llm["message"]
    report = rec["steps"]["report"]["summary"]
    assert report["calls_made"] == 2 and report["groups_proposed"] == 1
    assert report["relationships_added"] == 1 and report["relationships_added_by_provenance"] == {"llm_2_of_2": 1}
    # a second run the same day asks only the group left
    be2 = FakeBackend({"propose": lambda system, prompt, schema: _proposer(prompt)})
    _, rec2 = run_daily(s, only="llm", backend_factory=lambda settings: be2)
    assert len(be2.calls) == 2 and rec2["steps"]["llm"]["summary"]["groups"]["analysed"] == 1


def test_a_busy_discovery_lock_fails_the_llm_step_only(tmp_path):
    from apab.discovery.runlock import discovery_lock_path

    s = make_settings(tmp_path)
    held = DiscoveryLock(discovery_lock_path(s.general.data_dir))
    held.acquire()
    try:
        order: list[str] = []
        functions = recorder(order)
        from apab.daily import step_llm
        functions["llm"] = step_llm
        code, rec = run_daily(s, functions=functions, backend_factory=lambda settings: FakeBackend({}))
    finally:
        held.release()
    assert code == EXIT_FAILED and rec["steps"]["llm"]["status"] == FAILED
    assert order == ["sync", "code", "detail", "ship", "rolloff", "prune", "verify", "report"]


def test_relationships_whose_markets_all_closed_are_counted(tmp_path):
    db = Database(tmp_path / "c.db")
    ms = add(db, "a")
    for rid, cids in (("open", [ms[0].condition_id, ms[1].condition_id]), ("gone", [ms[2].condition_id, "x"])):
        db.save_relationship(Relationship(id=rid, kind=RelationshipKind.INTRA_EVENT, title=rid,
                                          markets=[RelationshipMarket(f"A{i}", c) for i, c in enumerate(cids)],
                                          constraints=["A0 -> A1"], status=RelationshipStatus.PROPOSED))
    assert relationships_all_closed(db) == 0
    db.mark_market_closed(ms[2].condition_id)
    assert relationships_all_closed(db) == 1
    db.close()


# ------------------------------------------------------------------------------ launchd and CLI


def test_the_launchd_plist_runs_once_a_day():
    raw = launchd_plist(program=[sys.executable, "-m", "apab.cli", "--config", "/x/c.toml", "daily", "--json"],
                        working_dir=Path("/x"), log_dir=Path("/x/data/observe/logs"), hour=4, minute=17, home="/u")
    p = plistlib.loads(raw)
    assert p["Label"] == LAUNCHD_LABEL and p["StartCalendarInterval"] == {"Hour": 4, "Minute": 17}
    assert p["RunAtLoad"] is False and "KeepAlive" not in p
    assert p["ProgramArguments"][-2:] == ["daily", "--json"] and p["StandardOutPath"].startswith("/x/data/observe/")
    assert "/u/.local/bin" in p["EnvironmentVariables"]["PATH"]
    assert parse_at("07:05") == (7, 5)
    with pytest.raises(ValueError):
        parse_at("25:00")


def _config(tmp_path):
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path / "data"}"\ndb_path = "{tmp_path / "data" / "apab.db"}"\n'
                   '[discovery]\nllm_backend = "none"\n')
    return cfg


def test_cli_install_launchd_prints_or_writes_and_never_loads(tmp_path, monkeypatch):
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    calls = []
    monkeypatch.setattr("subprocess.run", lambda *a, **k: calls.append(a))
    cfg = _config(tmp_path)
    run = lambda *a: CliRunner().invoke(cli.app, ["--config", str(cfg), "daily", "install-launchd", *a])  # noqa: E731
    result = run("--at", "03:40", "--print")
    assert result.exit_code == 0, result.output
    assert "StartCalendarInterval" in result.output and not (home / "Library").exists()
    result = run("--at", "03:40")
    assert result.exit_code == 0, result.output
    p = plistlib.loads((home / "Library" / "LaunchAgents" / f"{LAUNCHD_LABEL}.plist").read_bytes())
    assert p["ProgramArguments"][-4:] == ["--config", str(cfg.resolve()), "daily", "--json"]
    assert "launchctl bootstrap gui/" in result.output and calls == []
    assert run("--at", "3h").exit_code == 2


def test_cli_exit_codes(tmp_path):
    cfg = _config(tmp_path)
    run = lambda *a: CliRunner().invoke(cli.app, ["--config", str(cfg), "daily", *a])  # noqa: E731
    result = run("--only", "llm,report", "--json")
    assert result.exit_code == 0, result.output
    rec = json.loads(result.stdout)
    assert rec["steps"]["llm"]["status"] == SKIPPED and rec["steps"]["report"]["status"] == OK
    assert run("--only", "nonsense").exit_code == 2
    s = Settings()
    s.general.data_dir = str(tmp_path / "data")
    held = DiscoveryLock(daily_lock_path(s))
    held.acquire()
    try:
        result = run("--only", "report")
        assert result.exit_code == 2 and "did not start" in " ".join(result.output.split())
    finally:
        held.release()
