"""CLI wiring of the observe-mode studies: `apab study report|export|replay`, `apab archive`, `apab discover
compare` (with the billing guard of `discover llm`) and the "LLM usage (API-equivalent)" section of
`apab report`. No network, no model: the Claude CLI's auth check is faked and compare sees an empty
catalog (or is replaced)."""

from __future__ import annotations

import json

import httpx
import pytest
from test_observe_study import build_study
from typer.testing import CliRunner

import apab.cli as cli
import apab.discovery.compare as compare_mod
from apab.discovery.llm import ClaudeCLIBackend
from apab.storage.db import Database

ENV = {"COLUMNS": "250"}


def no_network(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("network disabled in tests", request=request)


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for var in ("APAB_CONFIG", "ANTHROPIC_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(no_network))
    cfg = tmp_path / "config.toml"
    runner = CliRunner()

    def run(*args: str, code: int | None = 0):
        res = runner.invoke(cli.app, ["--config", str(cfg), *args], env=ENV)
        if code is not None:
            assert res.exit_code == code, res.output
        return res

    run("init")
    return tmp_path, run


def auth(monkeypatch, method: str | None) -> None:
    async def status(self):
        return {"loggedIn": True, "authMethod": method}

    monkeypatch.setattr(ClaudeCLIBackend, "auth_status", status)


# ------------------------------------------------------------------------------------ study


def test_study_report_text_json_and_range(env):
    tmp_path, run = env
    build_study(tmp_path / "data")
    out = run("study", "report").output
    for needle in ("5 opportunity windows", "coverage", "gaps by kind", "by stratum", "at each ladder budget",
                   "milestones", "closest relationship-hours", "Politics", "catalog (first tag"):
        assert needle in out, needle
    rep = json.loads(run("study", "report", "--json").stdout)
    assert rep["windows"]["total"] == 5 and rep["landscape"]["rel_hours"] == 4
    assert rep["coverage"]["clean_h"] == pytest.approx(25 - 93 / 60)  # partial feed_down gaps by their share
    part = json.loads(run("study", "report", "--json", "--since", "2026-11-08T11:00",
                          "--until", "2026-11-09").stdout)
    assert part["windows"]["total"] == 1 and part["range"]["until_ms"] > part["range"]["since_ms"]
    other = tmp_path / "elsewhere"
    other.mkdir()
    build_study(other)
    assert json.loads(run("study", "report", "--json", "--db", str(other / "observe.db")).stdout)["db"] == str(
        other / "observe.db")


def test_study_errors_are_reported_not_raised(env):
    tmp_path, run = env
    assert "no observation database" in run("study", "report", code=1).output
    assert "no observation database" in run("study", "replay", code=1).output
    assert "no observation database" in run("study", "export", str(tmp_path / "x"), code=1).output
    assert "ISO 8601" in run("study", "report", "--since", "yesterday", code=cli.EXIT_CONFIG).output
    assert "later than --since" in run("study", "report", "--since", "2026-11-09", "--until", "2026-11-08",
                                       code=cli.EXIT_CONFIG).output
    assert "--exit-at must be one of" in run("study", "replay", "--exit-at", "0.8", code=cli.EXIT_CONFIG).output
    assert "--rule must be one of" in run("study", "replay", "--rule", "best", code=cli.EXIT_CONFIG).output
    assert "--capital must be > 0" in run("study", "replay", "--capital", "0", code=cli.EXIT_CONFIG).output


def test_study_export_writes_csvs_and_readme(env):
    tmp_path, run = env
    build_study(tmp_path / "data")
    out = run("study", "export", str(tmp_path / "csv")).output
    assert "obs_windows" in out and "README.txt" in out
    assert sorted(p.name for p in (tmp_path / "csv").iterdir()) == sorted(
        [f"{t}.csv" for t in ("obs_meta", "obs_sessions", "obs_universe", "obs_windows", "obs_samples", "obs_ladders",
                              "obs_vpositions", "obs_vp_marks", "obs_landscape", "obs_gaps", "market_info",
                              "obs_panel", "obs_panel_rates", "obs_coverage", "obs_rel_daily", "obs_landscape_daily",
                              "obs_verify_requests", "obs_rel_truth", "obs_controller", "obs_sweep",
                              "obs_panel_rate_history", "obs_verify_sample_rates", "obs_eval_timing",
                              "obs_window_suspensions", "obs_assignment", "obs_worker_stats", "obs_detail_days",
                              "obs_coverage_days")]
        + ["README.txt"])


def test_study_replay_side_by_side_and_json(env):
    tmp_path, run = env
    build_study(tmp_path / "data")
    out = run("study", "replay", "--capital", "100", "--per-trade", "25", "--delay-ms", "500", "--rule", "all",
              "--exit-at", "0.9").output
    for needle in ("replay by rule", "first", "profit", "roi", "annualized", "fastest", "missed for capital",
                   "missed for delay", "capital utilization", "sell at 0.9 of the locked profit"):
        assert needle in out, needle
    data = json.loads(run("study", "replay", "--rule", "profit", "--json").stdout)
    assert list(data["rules"]) == ["profit"] and data["params"] == {
        "capital": 100.0, "per_trade": 25.0, "delay_ms": 500, "exit_at": None, "slot_ms": 1000}
    assert data["windows"] == 5 and isinstance(data["rules"]["profit"]["trade_list"], list)


# ------------------------------------------------------------------------------------ archive


def test_archive_commands_are_registered(env):
    tmp_path, run = env
    (tmp_path / "arch").mkdir()
    assert "no archive files yet" in run("archive", "stats", "--dir", str(tmp_path / "arch")).output
    out = run("archive", "--help").output
    assert "stats" in out and "verify" in out


# ------------------------------------------------------------------------------------ discover compare


def test_discover_compare_has_the_billing_guard_of_discover_llm(env, monkeypatch):
    _, run = env
    calls: list[int] = []
    real = compare_mod.compare_proposers

    async def spy(*args, **kwargs):
        calls.append(kwargs.get("groups"))
        return await real(*args, **kwargs)

    monkeypatch.setattr(compare_mod, "compare_proposers", spy)
    for method in ("api_key", "api_key_helper", "third_party", None):
        auth(monkeypatch, method)
        out = run("discover", "compare", code=1).output
        assert "Refusing to run the proposer comparison" in out and "--allow-api-billing" in out, method
    assert calls == []
    auth(monkeypatch, "api_key")
    out = run("discover", "compare", "--allow-api-billing").output  # empty catalog: no LLM call
    assert "not your Claude subscription" in out and "20 / 0 / 0" in out and calls == [20]
    auth(monkeypatch, "claude.ai")
    out = run("discover", "compare", "--groups", "3").output
    assert "Claude subscription" in out and "3 / 0 / 0" in out and calls == [20, 3]
    assert "nothing to compare" in run("discover", "compare", "--backend", "none").output
    assert "unknown backend" in run("discover", "compare", "--backend", "gpt", code=cli.EXIT_CONFIG).output
    assert "--groups must be >= 0" in run("discover", "compare", "--groups", "-1", code=cli.EXIT_CONFIG).output
    assert calls == [20, 3]


def test_discover_compare_prints_the_comparison_and_json(env, monkeypatch):
    _, run = env
    auth(monkeypatch, "claude.ai")

    async def fake(db, settings, backend, *, groups=20, now=None):
        return {
            "bulk_model": "claude-haiku-5-5", "bulk_effort": "medium", "groups_requested": groups,
            "groups_eligible": 3, "groups_compared": 1, "llm_calls": 1, "cost_usd": 0.0123, "day_cost_usd": 0.5,
            "stopped": "max_cost_usd_per_run",
            "totals": {"top": 3, "bulk": 2, "both": 2, "only_top": 1, "only_bulk": 0, "top_verified": 2,
                       "top_verified_found": 1},
            "recall": 2 / 3, "recall_verified": 0.5,
            "groups": [{"key": "abcdef0123456789xyz", "rank": 1, "reason": "r", "markets": 4,
                        "top_model": "claude-sonnet-5-5", "bulk_model": "claude-haiku-5-5",
                        "both": [{"id": "r1", "title": "A or B", "status": "active"},
                                 {"id": "r3", "title": "E or F", "status": "verified"}],
                        "only_top": [{"id": "r2", "title": "[bold]C[/bold] implies D", "status": "verified"}],
                        "only_bulk": [], "error": None}],
            "errors": ["cost cap: the next comparison would pass max_cost_usd_per_run"],
        }

    monkeypatch.setattr(compare_mod, "compare_proposers", fake)
    out = run("discover", "compare").output
    for needle in ("claude-haiku-5-5", "recall (both / top)", "66.7%", "50.0% (1/2)", "0.0123", "abcdef0123456789",
                   "missed by the bulk proposer: [bold]C[/bold] implies D (verified)",
                   "stopped early: max_cost_usd_per_run", "cost cap: the next comparison"):
        assert needle in out, needle
    res = run("discover", "compare", "--groups", "5", "--json")
    data = json.loads(res.stdout)  # the auth line goes to stderr
    assert data["groups_requested"] == 5 and data["totals"]["only_top"] == 1
    assert "Claude subscription" in res.stderr


# ------------------------------------------------------------------------------------ report


def test_report_has_an_llm_usage_section_by_purpose_tier_and_model(env):
    tmp_path, run = env
    assert "LLM usage (API-equivalent): no LLM calls recorded" in run("report").output
    db = Database(tmp_path / "data" / "apab.db")
    db.record_llm_call("claude_cli", "claude-sonnet-5-5", "propose:top", 30_000, 12_000, 0.0, api_cost_usd=0.27)
    db.record_llm_call("claude_cli", "claude-haiku-5-5", "propose:bulk", 30_000, 12_000, 0.0, api_cost_usd=0.09)
    db.record_llm_call("anthropic_api", "claude-opus-5-5", "verify", 15_000, 8_000, 0.275, api_cost_usd=0.275)
    db.record_llm_call("claude_cli", "claude-haiku-5-5", "compare:bulk", ok=False, error="x", api_cost_usd=0.0)
    db.record_llm_call("claude_cli", "claude-sonnet-5-5", "propose:top", 1_000, 1_000, 0.0, api_cost_usd=1.0,
                       ts="2026-01-01T00:00:00.000000Z")  # an earlier day: in the total only
    db.close()
    out = run("report").output
    assert "LLM usage (API-equivalent)" in out
    for needle in ("propose", "top", "bulk", "verify", "compare", "claude-haiku-5-5", "claude-sonnet-5-5",
                   "today (UTC)", "total", "0.6350", "1.6350", "0.2750"):
        assert needle in out, needle
    assert "5 calls (1 failed)" in out  # the existing summary line is unchanged
