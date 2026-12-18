"""CLI smoke tests (typer CliRunner) for commands that do not need the network."""

from __future__ import annotations

import tomllib
from pathlib import Path

import httpx
import pytest
from typer.testing import CliRunner

import apab.cli as cli
from apab.config import Settings
from apab.discovery.llm import ClaudeCLIBackend, LLMAuthError
from apab.models import (
    BookSnapshot,
    ExecutionResult,
    ExecutionStatus,
    Fill,
    Level,
    Market,
    Opportunity,
    Position,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    RelationshipStatus,
    Settlement,
    Side,
)
from apab.storage.db import Database

ENV = {"COLUMNS": "250"}
SECRET = "0x" + "5e" * 32


def no_network(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("network disabled in tests", request=request)


@pytest.fixture
def env(tmp_path, monkeypatch):
    """A temp working dir with a config whose data dir lives under tmp_path (and no network)."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("APAB_CONFIG", raising=False)
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(no_network))
    cfg = tmp_path / "config.toml"
    runner = CliRunner()

    def run(*args: str, code: int | None = 0, env: dict | None = None):
        res = runner.invoke(cli.app, ["--config", str(cfg), *args], env={**ENV, **(env or {})})
        if code is not None:
            assert res.exit_code == code, res.output
        return res

    run("init")
    return tmp_path, cfg, run


def market(cid: str, **kw) -> Market:
    return Market(condition_id=cid, question=f"Will {cid} happen?", yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
                  neg_risk=True, end_date="2099-01-01T00:00:00Z", **kw)


def rel(rid: str, status: RelationshipStatus, *, kind=RelationshipKind.NEGRISK_PARTITION,
        constraints=None) -> Relationship:
    return Relationship(
        id=rid, kind=kind, title=f"title of {rid}",
        markets=[RelationshipMarket("A", "ca"), RelationshipMarket("B", "cb")],
        constraints=constraints or ["at_most_one(A, B)"], reasoning="because", risks=["risk one"], status=status,
        source="test", verification={"event_id": "E1"},
    )


def open_db(tmp_path: Path) -> Database:
    return Database(tmp_path / "data" / "apab.db")


def seed_relationships(tmp_path: Path) -> None:
    db = open_db(tmp_path)
    db.upsert_markets([market("ca"), market("cb")])
    db.save_relationship(rel("nr-verified", RelationshipStatus.VERIFIED))
    db.save_relationship(rel("llm-verified", RelationshipStatus.VERIFIED, kind=RelationshipKind.CROSS_EVENT,
                             constraints=["A -> B"]))
    db.save_relationship(rel("llm-proposed", RelationshipStatus.PROPOSED, kind=RelationshipKind.CROSS_EVENT,
                             constraints=["A -> B"]))
    db.save_relationship(rel("broken", RelationshipStatus.VERIFIED, kind=RelationshipKind.CROSS_EVENT,
                             constraints=["A -> ("]))
    db.close()


# ------------------------------------------------------------------------------------ init / config


def test_init_writes_example_config_and_db(env):
    tmp_path, cfg, run = env
    assert cfg.read_text() == cli.EXAMPLE_CONFIG.read_text()
    assert (tmp_path / "data" / "apab.db").exists()
    res = run("init")
    assert "already exists" in res.output


def test_example_config_documents_every_setting_with_defaults():
    raw = tomllib.loads(cli.EXAMPLE_CONFIG.read_text())
    assert Settings.model_validate(raw) == Settings()
    for section, values in Settings().model_dump().items():
        assert set(values) <= set(raw[section]), section
    assert raw["execution"]["mode"] == "paper"
    assert raw["discovery"]["approval_mode"] == "manual"
    assert raw["discovery"]["llm_backend"] == "claude_cli"


def test_env_example_lists_variables_without_values():
    text = (Path(cli.__file__).resolve().parents[2] / ".env.example").read_text()
    for var in ("CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_API_KEY"):
        assert f"\n{var}=\n" in text
    assert "NEVER COMMIT" in text


def test_init_without_example_renders_defaults(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(cli, "EXAMPLE_CONFIG", tmp_path / "missing.toml")
    res = CliRunner().invoke(cli.app, ["--config", str(tmp_path / "c.toml"), "init"], env=ENV)
    assert res.exit_code == 0, res.output
    assert Settings.model_validate(tomllib.loads((tmp_path / "c.toml").read_text())) == Settings()


def test_missing_or_invalid_config_fails_cleanly(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    runner = CliRunner()
    res = runner.invoke(cli.app, ["--config", str(tmp_path / "nope.toml"), "rel", "list"], env=ENV)
    assert res.exit_code == cli.EXIT_CONFIG and "not found" in res.output
    bad = tmp_path / "bad.toml"
    bad.write_text("[risk]\nmax_cost_per_trade_usd = 'lots'\n")
    res = runner.invoke(cli.app, ["--config", str(bad), "rel", "list"], env=ENV)
    assert res.exit_code == cli.EXIT_CONFIG and "invalid config" in res.output
    bad.write_text("[nosuchsection]\nx = 1\n")
    res = runner.invoke(cli.app, ["--config", str(bad), "rel", "list"], env=ENV)
    assert res.exit_code == cli.EXIT_CONFIG


# ------------------------------------------------------------------------------------ relationships


def test_rel_list_and_filters(env):
    tmp_path, _, run = env
    seed_relationships(tmp_path)
    out = run("rel", "list").output
    for rid in ("nr-verified", "llm-verified", "llm-proposed", "broken"):
        assert rid in out
    out = run("rel", "list", "--status", "proposed").output
    assert "llm-proposed" in out and "nr-verified" not in out
    out = run("rel", "list", "--kind", "negrisk").output
    assert "nr-verified" in out and "llm-verified" not in out
    assert run("rel", "list", "--status", "bogus", code=cli.EXIT_CONFIG).exit_code == cli.EXIT_CONFIG


def test_rel_show(env):
    tmp_path, _, run = env
    seed_relationships(tmp_path)
    out = run("rel", "show", "nr-verified").output
    assert "at_most_one(A, B)" in out and "Will ca happen?" in out and "risk one" in out and "event_id" in out
    assert "unknown relationship" in run("rel", "show", "nope", code=1).output


BRACKETED = "Fed [/b] cut [bold]x[/bold] apab[api]?"


def test_bracketed_text_is_shown_literally(env):
    """Questions, titles and ids are data, not rich markup: "[/b]" must not crash the command and
    "[api]" must not be silently dropped."""
    tmp_path, _, run = env
    db = open_db(tmp_path)
    db.upsert_markets([Market(condition_id=c, question=f"{BRACKETED} {c}", yes_token_id=f"{c}-Y",
                              no_token_id=f"{c}-N", neg_risk=True, end_date="2099-01-01T00:00:00Z")
                       for c in ("ca", "cb")])
    r = rel("br[x]", RelationshipStatus.VERIFIED)
    r.title = BRACKETED
    db.save_relationship(r)
    db.close()
    out = run("rel", "list").output
    assert BRACKETED in out and "br[x]" in out
    out = run("rel", "show", "br[x]").output
    assert BRACKETED in out and f"{BRACKETED} ca" in out and "id: br[x]" in out
    assert "br[x]: approved (active)" in run("rel", "approve", "br[x]").output
    assert "br[x]: suspended" in run("rel", "suspend", "br[x]").output
    assert "unknown relationship br[/x]" in run("rel", "show", "br[/x]", code=1).output


def test_config_errors_keep_their_bracketed_details(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    bad = tmp_path / "bad.toml"
    bad.write_text("[risk]\nmax_cost_per_trade_usd = 'lots'\n")
    res = CliRunner().invoke(cli.app, ["--config", str(bad), "rel", "list"], env=ENV)
    assert res.exit_code == cli.EXIT_CONFIG
    # the bracketed detail survives rich; the value itself is never quoted (it could be a secret)
    assert "[type=float_parsing]" in res.output and "risk.max_cost_per_trade_usd" in res.output


def test_rel_approve_rules(env):
    tmp_path, _, run = env
    seed_relationships(tmp_path)
    out = run("rel", "approve", "nr-verified").output
    assert "approved (active)" in out
    db = open_db(tmp_path)
    r = db.get_relationship("nr-verified")
    assert r.status is RelationshipStatus.ACTIVE and r.approved_by == "human" and r.approved_at
    db.close()
    assert "already active" in run("rel", "approve", "nr-verified", code=1).output
    # unverified needs --force; a relationship that cannot be evaluated is never approved
    assert "use --force" in run("rel", "approve", "llm-proposed", code=1).output
    assert "cannot be evaluated" in run("rel", "approve", "broken", code=1).output
    assert "approved (active)" in run("rel", "approve", "llm-proposed", "--force").output
    assert "nothing to approve" in run("rel", "approve", code=1).output


def test_rel_approve_all_verified_by_kind(env):
    tmp_path, _, run = env
    seed_relationships(tmp_path)
    run("rel", "approve", "--all-verified", "--kind", "negrisk_partition")
    db = open_db(tmp_path)
    assert db.get_relationship("nr-verified").status is RelationshipStatus.ACTIVE
    assert db.get_relationship("llm-verified").status is RelationshipStatus.VERIFIED
    db.close()
    out = run("rel", "approve", "--all-verified", code=0).output  # llm-verified ok, broken refused
    assert "approved 1 of 2" in out
    db = open_db(tmp_path)
    assert db.get_relationship("llm-verified").status is RelationshipStatus.ACTIVE
    assert db.get_relationship("broken").status is RelationshipStatus.VERIFIED
    db.close()


def test_rel_reject_suspend_resume(env):
    tmp_path, _, run = env
    seed_relationships(tmp_path)
    run("rel", "reject", "llm-proposed", "--reason", "Other outcome possible")
    db = open_db(tmp_path)
    r = db.get_relationship("llm-proposed")
    assert r.status is RelationshipStatus.REJECTED
    assert "Other outcome possible" in r.verification["status_notes"][-1]["note"]
    db.close()
    assert "--reason" in run("rel", "reject", "nr-verified", code=2).output  # reason is required
    run("rel", "approve", "nr-verified")
    run("rel", "suspend", "nr-verified")
    assert "expected one of" in run("rel", "suspend", "nr-verified", code=1).output
    run("rel", "resume", "nr-verified")
    db = open_db(tmp_path)
    assert db.get_relationship("nr-verified").status is RelationshipStatus.ACTIVE
    db.close()
    assert "expected one of" in run("rel", "resume", "llm-verified", code=1).output


def test_discover_negrisk_creates_partitions(env):
    tmp_path, _, run = env
    from apab.models import Event

    db = open_db(tmp_path)
    db.upsert_markets([market("ca", event_id="E1", group_item_title="Alice"),
                       market("cb", event_id="E1", group_item_title="Bob")])
    db.upsert_events([Event("E1", "e1", "Who wins?", neg_risk=True, market_condition_ids=("ca", "cb"))])
    db.close()
    out = run("discover", "negrisk").output
    assert "negRisk partitions saved: 1" in out and "verified=1" in out and "rel approve" in out


# ------------------------------------------------------------------------------------ discover llm


def test_discover_llm_backend_none_and_unknown(env):
    _, _, run = env
    assert "nothing to do" in run("discover", "llm", "--backend", "none").output
    assert "unknown backend" in run("discover", "llm", "--backend", "gpt", code=cli.EXIT_CONFIG).output


def test_discover_llm_reports_subscription_billing(env, monkeypatch):
    _, _, run = env

    async def fake_status(self):
        return {"loggedIn": True, "authMethod": "claude.ai"}

    monkeypatch.setattr(ClaudeCLIBackend, "auth_status", fake_status)
    out = run("discover", "llm", "--max-groups", "1").output  # empty catalog: no LLM calls made
    assert "Claude subscription" in out and "groups_examined" in out


def test_discover_llm_warns_about_api_key_billing_and_auth_errors(env, monkeypatch):
    _, _, run = env

    async def api_key(self):
        return {"authMethod": "api_key"}

    monkeypatch.setattr(ClaudeCLIBackend, "auth_status", api_key)
    assert "not your Claude subscription" in run("discover", "llm", "--allow-api-billing").output

    async def logged_out(self):
        raise LLMAuthError("Claude Code CLI is not logged in")

    monkeypatch.setattr(ClaudeCLIBackend, "auth_status", logged_out)
    assert "setup-token" in run("discover", "llm", code=1).output

    async def missing(self):
        raise FileNotFoundError("claude")

    monkeypatch.setattr(ClaudeCLIBackend, "auth_status", missing)
    assert "not found" in run("discover", "llm", code=1).output


@pytest.mark.parametrize("method", ["api_key", "api_key_helper", "third_party", "some_new_method", None])
def test_discover_llm_refuses_per_token_billing_without_opt_in(env, monkeypatch, method):
    _, _, run = env

    async def status(self):
        return {"loggedIn": True, "authMethod": method}

    import apab.discovery.pipeline as pipeline

    calls: list[int] = []
    real_run_discovery = pipeline.run_discovery

    async def spy(*args, **kwargs):
        calls.append(1)
        return await real_run_discovery(*args, **kwargs)

    monkeypatch.setattr(ClaudeCLIBackend, "auth_status", status)
    monkeypatch.setattr(pipeline, "run_discovery", spy)
    out = run("discover", "llm", code=1).output
    assert "Refusing to run LLM discovery" in out and "--allow-api-billing" in out
    assert "pay-per-use" in out and "groups_examined" not in out and calls == []
    # opting in runs discovery (empty catalog: no LLM calls are made)
    out = run("discover", "llm", "--allow-api-billing", "--max-groups", "1").output
    assert "groups_examined" in out and calls == [1]


@pytest.mark.parametrize("method", ["claude.ai", "oauth_token"])
def test_discover_llm_runs_on_the_subscription_without_opt_in(env, monkeypatch, method):
    _, _, run = env

    async def status(self):
        return {"loggedIn": True, "authMethod": method}

    monkeypatch.setattr(ClaudeCLIBackend, "auth_status", status)
    out = run("discover", "llm", "--max-groups", "1").output
    assert "Claude subscription" in out and "groups_examined" in out


# ------------------------------------------------------------------------------------ report


def test_report_empty_and_with_data(env):
    tmp_path, _, run = env
    out = run("report").output
    assert "opportunity windows: 0" in out and "0 calls" in out
    db = open_db(tmp_path)
    for i, (profit, dur) in enumerate(((0.5, 1000), (0.2, 3000))):
        opp = Opportunity(relationship_id="r1", legs=[], total_cost=5, guaranteed_payout=5 + profit,
                          guaranteed_profit=profit, roi=profit / 5, max_payout=6, settlement=Settlement.CONVERT,
                          resolution_deadline=None, detected_mono=0, detected_ms=1000 * i, max_book_age_ms=0)
        wid = db.open_opportunity_window(opp)
        opp.detected_ms += dur
        db.update_opportunity_window(wid, opp)
        db.close_opportunity_window(wid, "closed")
    result = ExecutionResult(ExecutionStatus.FILLED, [Fill("t", Side.BUY, 0.5, 10, 0.0)], 5.0, 5.0, 5.5)
    exec_id = db.record_execution("r1", "paper", result)
    pid = db.open_position(Position("r1", "paper", {"t": 10}, 5.0, 5.5, "2026-01-01T00:00:00Z",
                                    execution_id=exec_id))
    db.close_position(pid, 5.5, "resolved")
    db.open_position(Position("r1", "paper", {"t": 4}, 2.0, 2.2, "2026-01-01T00:00:00Z"))
    db.record_llm_call("claude_cli", "claude-opus-5-5", "propose", 100, 50, 0.0)
    db.record_llm_call("anthropic_api", "claude-opus-5-5", "verify", 10, 5, 0.25, ok=False, error="x")
    db.close()
    out = run("report").output
    assert "opportunity windows: 2" in out and "median duration 2.00 s" in out
    assert "+0.5000" in out  # realised P&L of the closed paper position
    assert "filled=1" in out and "2 calls (1 failed)" in out and "0.2500 USD" in out



# ------------------------------------------------------------------------------------ network paths


def test_network_commands_print_friendly_message_when_unreachable(env, monkeypatch):
    tmp_path, _, run = env
    seed_relationships(tmp_path)
    run("rel", "approve", "nr-verified")

    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(refuse))
    monkeypatch.setattr(cli, "CLIENT_KWARGS", {"max_attempts": 1})
    for args in (("scan",), ("catalog", "sync"), ("monitor", "--duration", "1"), ("diag", "mirror"),
                 ("diag", "fees")):
        res = run(*args, code=cli.EXIT_NETWORK)
        assert "unreachable" in res.output, args


def test_scan_with_no_active_relationships_needs_no_network(env, monkeypatch):
    _, _, run = env

    def boom(request: httpx.Request) -> httpx.Response:  # pragma: no cover - must not be called
        raise AssertionError("network used")

    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(boom))
    out = run("scan").output
    assert "scanned 0 active relationships" in out and "opportunities (0)" in out


# ------------------------------------------------------------------------------------ helpers


def test_compare_mirror():
    yes = BookSnapshot("y", bids=(Level(0.40, 10), Level(0.39, 5)), asks=(Level(0.42, 7),))
    no = BookSnapshot("n", bids=(Level(0.58, 7),), asks=(Level(0.60, 10), Level(0.61, 5)))
    res = cli.compare_mirror(yes, no)
    assert res.identical and res.levels == 3 and res.matched == 3
    no_bad = BookSnapshot("n", bids=(Level(0.58, 6),), asks=(Level(0.60, 10),))
    res = cli.compare_mirror(yes, no_bad)
    assert not res.identical and res.matched == 1 and len(res.mismatches) == 2
    assert not cli.compare_mirror(BookSnapshot("y", (), ()), BookSnapshot("n", (), ())).identical


def test_render_default_config_roundtrips():
    assert Settings.model_validate(tomllib.loads(cli.render_default_config())) == Settings()
