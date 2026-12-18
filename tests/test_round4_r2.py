"""Data paths follow the config file, config errors never echo a secret, the daily loss limit
is validated, help text and comments, and the CLI refreshes and shows market clarifications."""

from __future__ import annotations

import inspect
import re
from pathlib import Path

import httpx
import pytest
from pydantic import ValidationError
from test_e2e import FakeFeed, FakePolymarket, make_settings, write_config
from typer.testing import CliRunner

import apab.cli as cli
import apab.config as config
import apab.discovery.llm as llm_mod
from apab.config import RiskSettings, load_settings
from apab.discovery.llm import FakeBackend
from apab.discovery.pipeline import rules_baseline
from apab.models import Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import Database

ENV = {"COLUMNS": "250"}
# A placeholder standing for a secret key a user might paste into config.toml (fake, not a real key).
KEY = "0x" + "0123456789abcdef" * 4


def no_network(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("network disabled in tests", request=request)


@pytest.fixture
def clean_env(monkeypatch):
    monkeypatch.delenv("APAB_CONFIG", raising=False)
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(no_network))
    monkeypatch.setattr(cli, "CLIENT_KWARGS", {"max_attempts": 1})


def invoke(cfg: Path | None, *args: str, columns: int = 250):
    pre = ["--config", str(cfg)] if cfg is not None else []
    return CliRunner().invoke(cli.app, [*pre, *args], env={"COLUMNS": str(columns)})


# ================================================================== paths follow the config file


@pytest.fixture
def two_dirs(tmp_path, monkeypatch, clean_env):
    """APAB/ holds config.toml (the example config: relative data paths); home/ is where cron
    or a service starts commands."""
    proj, home = tmp_path / "APAB", tmp_path / "home"
    proj.mkdir()
    home.mkdir()
    monkeypatch.chdir(proj)
    res = invoke(proj / "config.toml", "init")
    assert res.exit_code == 0, res.output
    monkeypatch.chdir(home)
    return proj, home


def test_relative_data_paths_resolve_against_the_config_file(two_dirs, monkeypatch, tmp_path):
    proj, home = two_dirs
    cfg = proj / "config.toml"
    (proj / "data" / "KILL").write_text("stop")
    s = load_settings(cfg)  # started from home/
    assert s.general.data_dir == str(proj / "data")
    assert s.general.db_path == str(proj / "data" / "apab.db")
    assert s.kill_switch_path == proj / "data" / "KILL" and s.kill_switch_active()  # not: home/data/KILL, absent
    monkeypatch.setenv("APAB_CONFIG", str(cfg))
    assert load_settings().general.db_path == str(proj / "data" / "apab.db")
    monkeypatch.delenv("APAB_CONFIG")
    monkeypatch.chdir(tmp_path)  # a relative --config path is taken from the current directory
    assert load_settings(Path("APAB") / "config.toml").kill_switch_path == proj / "data" / "KILL"


def test_absolute_paths_memory_db_and_no_config_file_are_unchanged(tmp_path, monkeypatch, clean_env):
    monkeypatch.chdir(tmp_path)
    assert load_settings().general.data_dir == "data"  # no config file: built-in defaults, as before
    elsewhere = tmp_path / "elsewhere"
    cfg = tmp_path / "sub" / "config.toml"
    cfg.parent.mkdir()
    cfg.write_text(f'[general]\ndata_dir = "{elsewhere}"\ndb_path = ":memory:"\n')
    s = load_settings(cfg)
    assert s.general.data_dir == str(elsewhere) and s.general.db_path == ":memory:"
    cfg.write_text('[general]\ndata_dir = "~/apab-data"\n')
    assert load_settings(cfg).data_path == Path.home() / "apab-data"  # not sub/~/apab-data


def test_cli_from_another_directory_uses_the_project_database(two_dirs, monkeypatch):
    proj, home = two_dirs
    cfg = proj / "config.toml"
    db = Database(proj / "data" / "apab.db")
    db.save_relationship(Relationship(id="r1", kind=RelationshipKind.INTRA_EVENT, title="t",
                                      markets=[RelationshipMarket("A", "0xa"), RelationshipMarket("B", "0xb")],
                                      constraints=["A -> B"], status=RelationshipStatus.ACTIVE))
    db.close()
    res = invoke(cfg, "rel", "list")  # the cron line: `apab --config /abs/APAB/config.toml ...` from home/
    assert res.exit_code == 0 and "relationships (1)" in res.output, res.output
    monkeypatch.setenv("APAB_CONFIG", str(cfg))
    res = invoke(None, "rel", "list")
    assert res.exit_code == 0 and "relationships (1)" in res.output, res.output
    assert not (home / "data").exists()  # no stray empty database next to the current directory
    assert load_settings(cfg).kill_switch_path == proj / "data" / "KILL"


def test_init_and_monitor_print_the_resolved_paths(tmp_path, monkeypatch, clean_env):
    proj, home = tmp_path / "APAB", tmp_path / "home"
    proj.mkdir()
    home.mkdir()
    settings = make_settings(proj)
    settings.general.data_dir, settings.general.db_path = "data", "data/apab.db"
    cfg = write_config(settings, proj / "config.toml")
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", FakePolymarket().transport())
    monkeypatch.setattr(cli, "FEED_FACTORY", lambda store, on_event: FakeFeed(store, on_event, {}))
    monkeypatch.chdir(home)
    res = invoke(cfg, "init")
    out = " ".join(res.output.split())
    assert res.exit_code == 0 and f"database ready: {proj / 'data' / 'apab.db'}" in out, out
    res = invoke(cfg, "monitor", "--duration", "0.2")
    out = " ".join(res.output.split())
    assert res.exit_code == 0, out
    assert f"database: {proj / 'data' / 'apab.db'}" in out and f"kill switch: {proj / 'data' / 'KILL'}" in out
    assert not (home / "data").exists()


# ================================================================== no secret in any output


def leaked(output: str, secret: str = KEY, width: int = 8) -> list[str]:
    """The ``width``-digit windows of ``secret`` (hex, or decimal digits) found in ``output``,
    ignoring line wraps, table borders and case."""
    flat = re.sub(r"[^0-9a-z]", "", output.lower())
    digits = secret.lower().removeprefix("0x")
    return [digits[i:i + width] for i in range(len(digits) - width + 1) if digits[i:i + width] in flat]


@pytest.mark.parametrize(("text", "named"), [
    (f'[general]\nsecret_key = "{KEY}"\n', "general.secret_key"),
    (f'[general]\nwallet_key = "{KEY[2:]}"\n', "general.wallet_key"),  # without the 0x prefix
    (f'SECRET_KEY = "{KEY}"\n', "SECRET_KEY"),
    (f"[general]\nsecret_key = {KEY}\n", "general.secret_key"),  # unquoted: TOML reads a (huge) integer
    (f'[discovery]\napi_token = "{KEY[2:34]}"\n', "discovery.api_token"),  # short values are not truncated
])
def test_config_errors_name_the_key_but_never_quote_its_value(tmp_path, monkeypatch, clean_env, text, named):
    monkeypatch.chdir(tmp_path)
    cfg = tmp_path / "config.toml"
    cfg.write_text(text)
    res = invoke(cfg, "rel", "list")
    assert res.exit_code == cli.EXIT_CONFIG, res.output
    assert named in res.output and "Extra inputs are not permitted" in res.output
    secret = KEY[2:34] if "api_token" in text else KEY
    assert leaked(res.output, secret) == []
    assert leaked(res.output, str(int(KEY, 16)), width=10) == []  # nor its decimal form
    with pytest.raises(ValidationError) as ei:
        load_settings(cfg)
    assert leaked(str(ei.value), secret) == []


def test_model_validator_errors_do_not_quote_the_raw_config(tmp_path, monkeypatch, clean_env):
    """A Settings-level check (here the keepalive slower than max_book_age_ms) failed with a repr of
    the whole raw config, whose tail showed a key pasted into another setting."""
    monkeypatch.chdir(tmp_path)
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[polymarket]\nws_ping_interval_s = 10.0\n\n[discovery]\nclaude_cli_path = "{KEY}"\n')
    res = invoke(cfg, "rel", "list")
    assert res.exit_code == cli.EXIT_CONFIG and "ws_ping_interval_s" in res.output, res.output
    assert leaked(res.output) == []


# ================================================================== the daily loss limit


@pytest.mark.parametrize("value", ["0", "0.0", "-1.0", "nan", "inf", "-inf"])
def test_daily_loss_limit_must_be_finite_and_positive(tmp_path, clean_env, value):
    cfg = tmp_path / "config.toml"
    cfg.write_text(f"[risk]\ndaily_loss_limit_usd = {value}\n")
    with pytest.raises(ValidationError) as ei:
        load_settings(cfg)
    assert "risk.daily_loss_limit_usd" in str(ei.value) and "greater than 0" in str(ei.value)
    with pytest.raises(ValidationError):
        RiskSettings(daily_loss_limit_usd=float(value))
    res = invoke(cfg, "rel", "list")
    assert res.exit_code == cli.EXIT_CONFIG and "daily_loss_limit_usd" in res.output, res.output


def test_a_small_positive_daily_loss_limit_is_accepted(tmp_path):
    cfg = tmp_path / "config.toml"
    cfg.write_text("[risk]\ndaily_loss_limit_usd = 0.01\n")
    assert load_settings(cfg).risk.daily_loss_limit_usd == 0.01


# ================================================================== help text and comments


def test_max_unwind_loss_comment_says_what_the_value_does():
    lines = inspect.getsource(config.RiskSettings).splitlines()
    i = next(i for i, x in enumerate(lines) if x.strip().startswith("max_unwind_loss_usd"))
    comment = " ".join(lines[i - 1:i + 1])  # the comment above the field, and the field's line
    assert "recovering a failed leg" not in comment and "trips the kill switch" in comment


# ================================================================== clarifications in the CLI

CUT50, CUT = "0xc50", "0xc25"
NOTE = "An emergency cut between Nov 4 and Dec 9 also counts toward the 50 bp threshold [b]x[/b]."


def raw_market(mid: str, cid: str, question: str, i: int) -> dict:
    return {
        "id": mid, "question": question, "conditionId": cid, "outcomes": '["Yes","No"]',
        "description": f"This market resolves YES if {question.lower()}", "endDate": "2099-12-10T00:00:00Z",
        "negRisk": False, "questionID": "0x" + f"{i:064x}",
        "clobTokenIds": f'["{10**70 + 2 * i + 1}", "{10**70 + 2 * i + 2}"]',
        "acceptingOrders": True, "enableOrderBook": True, "active": True, "closed": False,
    }


FED = {"id": "300", "title": "Fed decision in December", "description": "Fed event rules.",
       "markets": [raw_market("501", CUT50, "Will the Fed cut by 50+ bps in December?", 1),
                   raw_market("502", CUT, "Will the Fed cut rates in December?", 2)]}


def clar_row(mid: str, content: str) -> dict:
    return {"id": 7, "marketId": int(mid), "content": content, "state": "success",
            "createdAt": "2026-11-05T12:00:00Z", "showInFrontend": True, "clearBook": False}


class Gamma:
    """The Gamma API behind httpx.MockTransport: the Fed event (or ``listing_status``), and the
    clarification rows of each market id."""

    def __init__(self) -> None:
        self.clarifications: dict[str, list[dict]] = {"501": [], "502": []}
        self.listing_status = 200
        self.paths: list[str] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.paths.append(request.url.path)
        if request.url.path == "/market-clarifications":
            return httpx.Response(200, json=self.clarifications[request.url.params["market_id"]])
        if request.url.path == "/events/keyset" and self.listing_status == 200:
            return httpx.Response(200, json={"events": [FED], "next_cursor": None})
        return httpx.Response(self.listing_status if request.url.path == "/events/keyset" else 404,
                              json={"error": "unavailable"})


@pytest.fixture
def fed(tmp_path, monkeypatch, clean_env):
    """A project with the Fed event synced and one ACTIVE AI-made relationship whose rules
    baseline (no clarifications yet) is recorded."""
    monkeypatch.chdir(tmp_path)
    api = Gamma()
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(api.handler))
    cfg = tmp_path / "config.toml"

    def run(*args: str, code: int | None = 0) -> str:
        res = invoke(cfg, *args)
        if code is not None:
            assert res.exit_code == code, res.output
        return " ".join(res.output.replace("│", " ").split())

    run("init")
    run("catalog", "sync")
    db = Database(tmp_path / "data" / "apab.db")
    rel = Relationship(id="llm-cut", kind=RelationshipKind.INTRA_EVENT, title="50bp cut implies a cut",
                       markets=[RelationshipMarket("CUT50", CUT50), RelationshipMarket("CUT", CUT)],
                       constraints=["CUT50 -> CUT"], status=RelationshipStatus.ACTIVE, source="llm:test",
                       approved_by="human")
    rel.verification.update(rules_baseline(db, rel))
    db.save_relationship(rel)
    yield api, run, db
    db.close()


def test_discover_llm_refreshes_clarifications_before_the_rules_check(fed, monkeypatch):
    api, run, db = fed
    be = FakeBackend({})  # no group is analysed (--max-groups 0): the backend is never called
    monkeypatch.setattr(llm_mod, "make_backend", lambda settings: be)
    api.clarifications["501"] = [clar_row("501", NOTE)]  # posted since the last catalog sync
    api.paths.clear()
    out = run("discover", "llm", "--max-groups", "0")
    assert "/market-clarifications" in api.paths and be.calls == []
    assert db.get_relationship("llm-cut").status is RelationshipStatus.SUSPENDED  # not: still ACTIVE
    assert "1 relationship(s) suspended" in out and "llm-cut: rules changed: CUT50" in out
    assert "clarifications_failed 0" in out


def test_discover_llm_reports_clarifications_it_could_not_fetch(fed, monkeypatch):
    api, run, db = fed
    monkeypatch.setattr(llm_mod, "make_backend", lambda settings: FakeBackend({}))
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(no_network))
    out = run("discover", "llm", "--max-groups", "0")
    assert "could not be fetched" in out and "0xc50" in out


def test_catalog_sync_checks_rules_when_only_clarifications_changed(fed):
    api, run, db = fed
    api.clarifications["501"] = [clar_row("501", NOTE)]
    out = run("catalog", "sync", "--max-events", "0")  # no event listed: only clarifications refreshed
    assert db.get_market(CUT50).clarifications == (f"2026-11-05: {NOTE}",)
    assert db.get_relationship("llm-cut").status is RelationshipStatus.SUSPENDED  # not: still ACTIVE
    assert "relationships suspended (rules changed) 1" in out and "llm-cut: rules changed: CUT50" in out


def test_catalog_sync_reports_suspensions_even_when_the_listing_failed(fed):
    api, run, db = fed
    api.clarifications["501"] = [clar_row("501", NOTE)]
    api.listing_status = 503
    out = run("catalog", "sync", code=cli.EXIT_NETWORK)
    assert db.get_relationship("llm-cut").status is RelationshipStatus.SUSPENDED
    assert "llm-cut: rules changed: CUT50" in out and "Cannot reach the Gamma API" in out


def test_rel_show_prints_each_members_clarifications(fed):
    api, run, db = fed
    db.set_market_clarifications(CUT50, (f"2026-11-05: {NOTE}", "2026-11-06: second note"))
    out = run("rel", "show", "llm-cut")
    assert "clarifications of CUT50" in out and f"2026-11-05: {NOTE}" in out  # brackets shown as they are
    assert "2026-11-06: second note" in out and "clarifications of CUT " not in out  # CUT has none
