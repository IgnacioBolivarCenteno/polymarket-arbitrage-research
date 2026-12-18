"""Settings validation of the WebSocket keepalive against book freshness."""

from __future__ import annotations

import tomllib

import pytest
from pydantic import ValidationError
from typer.testing import CliRunner

from apab import cli
from apab.config import PolymarketSettings, Settings, StrategySettings


def test_defaults_keep_ping_well_below_book_age():
    s = Settings()
    assert s.polymarket.ws_ping_interval_s * 1000 < s.strategy.max_book_age_ms
    assert s.polymarket.ws_pong_timeout_s > s.polymarket.ws_ping_interval_s


def test_ping_interval_must_be_shorter_than_max_book_age():
    with pytest.raises(ValidationError, match="ws_ping_interval_s .* must be shorter than"):
        Settings(polymarket=PolymarketSettings(ws_ping_interval_s=10.0))  # a 10 s PING vs 3000 ms
    with pytest.raises(ValidationError, match="max_book_age_ms"):
        Settings(strategy=StrategySettings(max_book_age_ms=1000.0))  # 1 s PING is not < 1000 ms
    ok = Settings.model_validate({"polymarket": {"ws_ping_interval_s": 0.5}, "strategy": {"max_book_age_ms": 1000.0}})
    assert ok.polymarket.ws_ping_interval_s == 0.5


def test_pong_timeout_must_exceed_ping_interval():
    with pytest.raises(ValidationError, match="ws_pong_timeout_s"):
        PolymarketSettings(ws_ping_interval_s=2.0, ws_pong_timeout_s=2.0)
    with pytest.raises(ValidationError):
        PolymarketSettings(ws_ping_interval_s=0.0)
    with pytest.raises(ValidationError):
        PolymarketSettings(ws_ping_interval_s=-1.0)


def test_example_config_passes_the_check():
    raw = tomllib.loads(cli.EXAMPLE_CONFIG.read_text())
    s = Settings.model_validate(raw)
    assert s.polymarket.ws_ping_interval_s == 1.0


def test_old_config_with_slow_ping_fails_cleanly(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    cfg = tmp_path / "config.toml"
    cfg.write_text("[polymarket]\nws_ping_interval_s = 10.0\n")
    res = CliRunner().invoke(cli.app, ["--config", str(cfg), "rel", "list"], env={"COLUMNS": "250"})
    assert res.exit_code == cli.EXIT_CONFIG, res.output
    assert "invalid config" in res.output and "ws_ping_interval_s" in res.output
