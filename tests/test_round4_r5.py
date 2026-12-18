"""Config and CLI checks, the exit review's journal stop, the status line, the rules check's
state bound, and resolutions Gamma reported closing their markets.

* An unknown ``general.log_level`` (or ``--log-level``) is a config error, not a traceback
  quoting the value (it may be an API key typed into the wrong place).
* An exit review stops selling the next positions after a write-ahead line failed.
* The status line shows the relationships kept out of trading (``rules_excluded``).
* The rules check enumerates negRisk worlds within ``strategy.max_states``, not a fixed default
  bound; ``catalog sync`` reports ``RulesCheckNotSaved`` instead of crashing.
* A resolution Gamma reported closes the market for entries.
* The e2e fake Gamma answers ``/market-clarifications`` like Gamma does.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from test_cli import ENV
from test_e2e import (
    FakePolymarket,
    cid,
    make_settings,
    monitor_for,
    open_db,
    seed,
    token,
    wait_until,
    write_config,
)
from test_exec_positions import BASKET, Env, Gateway
from test_integration_wiring import exclusive_pair
from test_round4_r3 import Clarified, with_llm_pair
from typer.testing import CliRunner

import apab.cli as cli
import apab.discovery.pipeline as pipeline
from apab.config import GeneralSettings
from apab.models import Position, PositionStatus, RelationshipStatus
from apab.monitor import Monitor
from apab.storage.db import utc_now_iso

KEY = "0x" + "0123456789abcdef" * 4  # a placeholder standing for a secret key (fake, not a real key)
ACTIVE, SUSPENDED = RelationshipStatus.ACTIVE, RelationshipStatus.SUSPENDED


def leaked(text: str) -> list[str]:
    """Every 8-digit piece of ``KEY`` found in ``text``."""
    low = text.lower()
    return [KEY[i:i + 8] for i in range(2, len(KEY) - 7) if KEY[i:i + 8] in low]


def invoke(cfg: Path, *args: str):
    return CliRunner().invoke(cli.app, ["--config", str(cfg), *args], env=ENV)


# ============================================================== general.log_level


def test_qr1_an_unknown_log_level_is_a_config_error_that_never_repeats_it(tmp_path):
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "data"\ndb_path = "data/apab.db"\nlog_level = "{KEY}"\n')
    res = invoke(cfg, "rel", "list")
    assert isinstance(res.exception, SystemExit) and res.exit_code == cli.EXIT_CONFIG  # not: a ValueError traceback
    assert "log_level" in res.output and leaked(res.output) == []
    with pytest.raises(ValueError) as exc:
        GeneralSettings(log_level="verbose")
    assert "verbose" not in str(exc.value)
    assert GeneralSettings(log_level="debug").log_level == "DEBUG"  # any case, as before
    assert GeneralSettings(log_level="Warn").log_level == "WARN"  # every name logging knows


def test_qr1_an_unknown_log_level_option_is_a_config_error(tmp_path):
    cfg = write_config(make_settings(tmp_path), tmp_path / "config.toml")
    res = CliRunner().invoke(cli.app, ["--config", str(cfg), "--log-level", KEY, "rel", "list"], env=ENV)
    assert isinstance(res.exception, SystemExit) and res.exit_code == cli.EXIT_CONFIG  # not: a traceback
    assert "--log-level must be one of" in res.output and leaked(res.output) == []
    assert invoke(cfg, "--log-level", "debug", "rel", "list").exit_code == 0


# ============================================================== the exit review's journal stop


async def test_qr3_an_unappendable_journal_stops_the_review_before_the_next_exit(tmp_path):
    env = Env(tmp_path)
    for x in "ABC":
        env.no_book(x, bids=[(0.75, 400)])  # selling either basket (225) beats holding it (200)
    first, second = env.position(BASKET, 190.0, 200.0), env.position(BASKET, 190.0, 200.0)
    mon = Monitor(env.settings, env.db, gamma=None, clob=None, store=env.store)
    mon.evaluators, mon.gateway = {"rel": env.ev}, Gateway(env)
    mon.journal.path = tmp_path / "journal"
    mon.journal.path.mkdir()  # a directory: no line can be appended to it
    await mon.review_positions()
    assert env.db.get_position(first).status is PositionStatus.CLOSED  # sold: its fills are booked all the same
    assert env.db.get_position(second).status is PositionStatus.OPEN  # not: sold and booked without its line too
    assert len(mon.gateway.calls) == 3  # the first basket's three sells; nothing after its line failed
    kill = env.settings.kill_switch_path.read_text()
    assert "an exit review" in kill and "without its write-ahead line" in kill
    assert mon.journal.pending_failures == 1



# ============================================================== the status line


async def test_qx7_the_status_line_counts_the_relationships_kept_out_of_trading(tmp_path):
    settings, db, partition = with_llm_pair(tmp_path)
    fake = Clarified()
    fake.clarifications["mA"] = 503  # A's clarifications cannot be fetched: llm-ab is not entered
    mon, _ = monitor_for(settings, db, fake)
    await mon.reload()
    assert mon.status()["rules_excluded"] == ["llm-ab"]
    assert "rules_excluded=1" in mon.status_line()  # not: only in status() and a log warning
    fake.clarifications["mA"] = []
    await mon.reload()
    assert "rules_excluded=0" in mon.status_line()
    await mon.clob.aclose()
    await mon.gamma.aclose()


# ============================================================== strategy.max_states


@pytest.fixture
def small_default_bound(monkeypatch):
    """The rules check's default world bound below llm-ab's 3 worlds - strategy.max_states (20,000)
    stays above them, as a configured bound above the default does for a larger relationship."""
    monkeypatch.setattr(pipeline, "DEFAULT_MAX_STATES", 2)


async def test_f19_the_monitor_checks_negrisk_within_strategy_max_states(tmp_path, small_default_bound):
    settings, db, partition = with_llm_pair(tmp_path)
    mon, _ = monitor_for(settings, db, FakePolymarket())
    await mon.reload()
    assert db.get_relationship("llm-ab").status is ACTIVE  # not: SUSPENDED (state space: more than 2 worlds)
    assert mon.trading_ids == {partition.id, "llm-ab"} and mon.stats.rules_suspended == 0
    await mon.clob.aclose()
    await mon.gamma.aclose()


def cli_env(tmp_path, monkeypatch):
    fake = FakePolymarket()
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", fake.transport())
    monkeypatch.setattr(cli, "CLIENT_KWARGS", {"max_attempts": 1})
    settings = make_settings(tmp_path)
    cfg = write_config(settings, tmp_path / "config.toml")

    def apab(*args: str, code: int = 0) -> str:
        res = invoke(cfg, *args)
        assert res.exit_code == code, res.output
        assert res.exception is None or isinstance(res.exception, SystemExit), repr(res.exception)
        return " ".join(res.output.split())

    apab("init")
    apab("catalog", "sync")
    db = open_db(settings.general.db_path)
    db.save_relationship(exclusive_pair(db))
    return settings, db, apab


def test_fu_d5_3_catalog_sync_checks_negrisk_within_strategy_max_states(tmp_path, monkeypatch, small_default_bound):
    settings, db, apab = cli_env(tmp_path, monkeypatch)
    out = apab("catalog", "sync")
    assert "suspended: " not in out  # not: llm-ab: rules changed: ... state space: more than 2 feasible worlds
    assert db.get_relationship("llm-ab").status is ACTIVE


def test_fu_d5_3_catalog_sync_reports_a_rules_check_it_could_not_save(tmp_path, monkeypatch):
    settings, db, apab = cli_env(tmp_path, monkeypatch)
    seen: list[int | None] = []

    def not_saved(db, max_states=None):
        seen.append(max_states)
        raise pipeline.RulesCheckNotSaved(["llm-gone"], ["llm-ab"])

    monkeypatch.setattr(pipeline, "check_rules_changes", not_saved)
    out = apab("catalog", "sync", code=1)  # not: a RulesCheckNotSaved traceback
    assert "the suspension of llm-ab could not be saved" in out and "run the check again" in out
    assert "1 relationship(s) suspended" in out and "llm-gone: (no longer in the database)" in out
    assert "catalog sync" in out and seen == [settings.strategy.max_states]  # the table is shown too


@pytest.mark.parametrize("command", ["resume", "approve"])
def test_fu_d5_4_activation_settles_the_rules_change_within_strategy_max_states(tmp_path, monkeypatch,
                                                                                small_default_bound, command):
    settings, db, apab = cli_env(tmp_path, monkeypatch)
    a = db.get_market(cid("A"))
    a.description = "Resolves Yes if candidate A wins the runoff."  # a rules change
    db.upsert_markets([a])
    assert pipeline.check_rules_changes(db, settings.strategy.max_states) == ["llm-ab"]  # as a sync / the monitor
    out = apab("rel", command, "llm-ab")
    assert "The catalog is still in that state" in out  # not: "... no longer in the state it was suspended for"
    assert pipeline.check_rules_changes(db, settings.strategy.max_states) == []  # the change was accepted
    assert db.get_relationship("llm-ab").status is ACTIVE


# ============================================================== resolutions close markets


def hold_basket(db, rel_id: str) -> int:
    return db.open_position(Position(relationship_id=rel_id, mode="paper",
                                     holdings={token(f"{x}-NO"): 10.0 for x in "ABC"},
                                     entry_cost=19.0, guaranteed_payout=20.0, opened_at=utc_now_iso()))


async def test_fu_m5_1_a_resolution_gamma_reported_closes_the_market_for_entries(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    hold_basket(db, rel.id)
    fake = FakePolymarket()
    mon, _ = monitor_for(settings, db, fake)
    await mon.reload()
    a = mon.evaluators[rel.id].markets[cid("A")]
    assert not a.closed
    fake.resolutions[cid("A")] = (0.0, 1.0)  # A resolved NO; the feed never sent market_resolved
    await mon.check_resolutions()
    assert a.closed and mon.markets_by_token[token("A-YES")].closed  # not: still open for entries
    assert db.get_market(cid("A")).closed and cid("A") in mon._resolved  # kept across reloads and restarts
    assert not mon.evaluators[rel.id].markets[cid("B")].closed
    await mon.clob.aclose()
    await mon.gamma.aclose()


async def test_fu_m5_1_a_resolution_learned_at_the_start_closes_the_market_before_the_first_load(tmp_path):
    settings, db, (rel,) = seed(tmp_path)  # the planted NO-basket arbitrage over A, B and C
    hold_basket(db, rel.id)
    fake = FakePolymarket()
    fake.resolutions[cid("A")] = (0.0, 1.0)
    mon, feeds = monitor_for(settings, db, fake, resolution_interval_s=1000.0)  # only the start asks Gamma
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(lambda: feeds and mon.stats.evaluations > 0)
        await asyncio.sleep(0.1)
        assert mon.evaluators[rel.id].markets[cid("A")].closed and db.get_market(cid("A")).closed
        assert db.list_executions() == []  # not: a basket bought on the stale book of a resolved market
    finally:
        mon.stop()
        await asyncio.wait_for(task, 5)


async def test_fu_m5_2_the_prefetch_skips_markets_known_resolved_50_50(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    hold_basket(db, rel.id)
    mon, _ = monitor_for(settings, db, FakePolymarket())
    mon.positions.resolved_even.add(cid("D"))  # Gamma reported D resolved 50-50 earlier
    asked: list[list[str]] = []
    real = mon.gamma.get_markets

    async def get_markets(**kw):
        asked.append(list(kw.get("condition_ids") or ()))
        return await real(**kw)

    mon.gamma.get_markets = get_markets
    await mon._prefetch_resolutions()
    assert asked and cid("D") not in asked[0] and cid("A") in asked[0]  # not: D asked about at every check
    await mon.clob.aclose()
    await mon.gamma.aclose()


# ============================================================== the fake answers clarifications


async def test_f21_the_e2e_fake_answers_clarifications_like_gamma(tmp_path):
    settings, db, partition = with_llm_pair(tmp_path)
    fake = FakePolymarket()
    mon, _ = monitor_for(settings, db, fake)
    await mon.reload()
    assert mon.clarifications_failed == {}  # not: a 404 for every market - a failed refresh
    assert mon.trading_ids == {partition.id, "llm-ab"}
    assert any(c.endswith("/market-clarifications") for c in fake.calls)
    await mon.clob.aclose()
    await mon.gamma.aclose()
