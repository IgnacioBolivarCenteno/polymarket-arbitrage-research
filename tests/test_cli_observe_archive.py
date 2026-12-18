"""`apab observe` refuses an unusable raw-feed archive directory with a clean message (no traceback,
no network, no observe.db), and the discovery effort settings accept "" (= don't pass an effort)."""

from __future__ import annotations

import httpx
import pytest
from typer.testing import CliRunner

import apab.cli as cli
from apab.config import DiscoverySettings, ObserveSettings

ENV = {"COLUMNS": "250"}


def no_network(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"no network expected, got {request.url}")


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for var in ("APAB_CONFIG", "ANTHROPIC_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", httpx.MockTransport(no_network))
    cfg = tmp_path / "config.toml"
    runner = CliRunner()

    def run(*args: str):
        return runner.invoke(cli.app, ["--config", str(cfg), *args], env=ENV)

    assert run("init").exit_code == 0
    return tmp_path, cfg, run


def test_observe_refuses_an_unwritable_archive_dir_cleanly(env):
    tmp_path, cfg, run = env
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("a file where the archive directory should be")
    text = cfg.read_text()
    assert "\narchive = false\n" in text
    text = text.replace("\narchive = false\n", "\narchive = true\n")
    text = text.replace('\narchive_dir = ""', f'\narchive_dir = "{blocker / "archive"}"')
    cfg.write_text(text)
    res = run("observe", "--duration", "1")
    assert res.exit_code == cli.EXIT_CONFIG, res.output
    assert "Traceback" not in res.output
    assert "archive" in res.output.lower()
    assert not (tmp_path / "data" / "observe.db").exists()


def test_effort_settings_accept_empty_meaning_model_default():
    d = DiscoverySettings(proposer_effort="", verifier_effort="", bulk_proposer_effort="")
    assert (d.proposer_effort, d.verifier_effort, d.bulk_proposer_effort) == ("", "", "")
    assert DiscoverySettings().bulk_proposer_effort == "medium"


def test_archive_cap_default_holds_a_two_week_study_at_8000_markets():
    assert ObserveSettings().archive_max_gb >= 200.0
