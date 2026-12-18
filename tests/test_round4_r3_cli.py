"""The command line: activating a relationship settles its rules-change record against the
catalog of that moment, `apab positions list`, `apab paper reset-consumed` and the example
config's note on delayed markets."""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest
from test_e2e import (
    _OPEN_DBS,
    NR_ID,
    FakePolymarket,
    cid,
    make_settings,
    open_db,
    raw_event,
    raw_market,
    seed,
    token,
    write_config,
)
from test_integration_wiring import exclusive_pair
from test_positions import FakeGamma, gamma_market
from typer.testing import CliRunner

import apab.cli as cli
from apab.config import load_settings
from apab.discovery import pipeline
from apab.execution.paper import CONSUMED_KV_KEY
from apab.execution.positions import PositionManager
from apab.execution.risk import RiskManager
from apab.models import Position, PositionStatus, RelationshipStatus
from apab.monitor import MONITOR_LOCK_FILENAME, MonitorLock
from apab.storage.db import utc_now_iso

ACTIVE, SUSPENDED = RelationshipStatus.ACTIVE, RelationshipStatus.SUSPENDED
MARK = "relationship(s) suspended:"  # print_rules_changed: a sync's rules check suspended something
F1 = "Resolves Yes if candidate A wins."  # market A's rules, the ones llm-ab was verified on
F2 = "Resolves Yes if candidate A finishes first or second."  # breaks llm-ab's "not (A and B)"
F3 = "Resolves Yes if candidate A wins the runoff."


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN_DBS:
        _OPEN_DBS.pop().close()


def runner_for(cfg):
    runner = CliRunner()

    def apab(*args: str, code: int = 0) -> str:
        res = runner.invoke(cli.app, ["--config", str(cfg), *args], env={"COLUMNS": "250"})
        assert res.exit_code == code, res.output
        return " ".join(res.output.split())

    return apab


# ======================================================================== activation settles the rules-change record


class Flip(FakePolymarket):
    """Gamma serving market A's rules as ``a_description`` and a fifth question E in the negRisk
    event while ``with_e``; no market has clarifications."""

    a_description = F1
    with_e = False

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/market-clarifications":
            return httpx.Response(200, json=[])
        if request.url.path == "/events/keyset":
            event = raw_event()
            for m in event["markets"]:
                if m["conditionId"] == cid("A"):
                    m["description"] = self.a_description
            if self.with_e:
                extra = raw_market("C")
                extra.update(id="mE", question="Will candidate E win?", conditionId=cid("E"), slug="cand-e",
                             description="Resolves Yes if candidate E wins.", groupItemTitle="Eve",
                             questionID=NR_ID[:-2] + "04", clobTokenIds=json.dumps([token("E-YES"), token("E-NO")]))
                event["markets"].append(extra)
            return httpx.Response(200, json={"events": [event], "next_cursor": None})
        return super().handle(request)


@pytest.fixture
def world(tmp_path, monkeypatch):
    fake = Flip()
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", fake.transport())
    monkeypatch.setattr(cli, "CLIENT_KWARGS", {"max_attempts": 1})
    settings = make_settings(tmp_path)
    apab = runner_for(write_config(settings, tmp_path / "config.toml"))
    apab("init")
    apab("catalog", "sync")
    db = open_db(settings.general.db_path)
    db.save_relationship(exclusive_pair(db))  # ACTIVE, approved by a person, verified on F1 and markets A..D
    assert MARK not in apab("catalog", "sync")
    return fake, apab, db


def edit_then_revert(fake, apab, db) -> None:
    """Polymarket edits A's rules (F2: suspended), then reverts them (F1) before anyone looked."""
    fake.a_description = F2
    assert "llm-ab: rules changed: A" in apab("catalog", "sync")
    fake.a_description = F1
    apab("catalog", "sync")
    assert db.get_relationship("llm-ab").status is SUSPENDED


@pytest.mark.parametrize("how", [("rel", "resume", "llm-ab"), ("rel", "approve", "llm-ab")])
def test_f10_an_edit_reverted_before_the_activation_suspends_again_when_it_returns(world, how):
    fake, apab, db = world
    edit_then_revert(fake, apab, db)
    out = apab(*how)
    assert "no longer in the state it was suspended for" in out and "the catalog matches them now" in out
    assert "accepts the catalog as it is now" not in out  # was said although nothing was accepted
    assert pipeline.RULES_CHANGE not in db.get_relationship("llm-ab").verification  # the stale record is gone
    fake.a_description = F2  # the edit nobody reviewed returns before any rules check ran
    out = apab("catalog", "sync")
    assert MARK in out and db.get_relationship("llm-ab").status is SUSPENDED  # not: accepted silently


def test_f10_an_activation_while_the_catalog_is_as_suspended_accepts_it(world):
    fake, apab, db = world
    fake.a_description = F2
    apab("catalog", "sync")
    out = apab("rel", "resume", "llm-ab")
    assert "note: llm-ab was suspended automatically" in out and "rules changed: A" in out
    assert "the catalog changes it was suspended for are accepted" in out
    rel = db.get_relationship("llm-ab")
    assert rel.status is ACTIVE and pipeline.RULES_CHANGE not in rel.verification
    assert MARK not in apab("catalog", "sync") and db.get_relationship("llm-ab").status is ACTIVE


def test_f10_an_activation_says_when_the_next_rules_check_suspends_it_again(world):
    fake, apab, db = world
    edit_then_revert(fake, apab, db)
    fake.a_description = F3  # another edit, synced while it is suspended (suspended ones are not checked)
    apab("catalog", "sync")
    out = apab("rel", "resume", "llm-ab")
    assert "no longer in the state it was suspended for" in out
    assert "the next rules check suspends it again: rules changed: A" in out
    assert MARK in apab("catalog", "sync")  # as announced; F3 was never reviewed
    out = apab("rel", "resume", "llm-ab")  # now the catalog is in the state it was suspended for
    assert "are accepted" in out and MARK not in apab("catalog", "sync")


def test_f10_a_negrisk_question_withdrawn_before_the_activation_suspends_again_when_listed_again(world):
    fake, apab, db = world
    fake.with_e = True  # Polymarket adds question E to the negRisk event
    apab("catalog", "sync")
    assert db.get_relationship("llm-ab").status is SUSPENDED
    fake.with_e = False  # ...and withdraws it before anyone looked
    apab("catalog", "sync")
    apab("rel", "resume", "llm-ab")
    fake.with_e = True  # listed again before any rules check ran
    out = apab("catalog", "sync")
    assert MARK in out and db.get_relationship("llm-ab").status is SUSPENDED  # not: accepted silently


# ======================================================================== apab positions list


def a_wins() -> FakeGamma:
    return FakeGamma({cid("A"): gamma_market(cid("A"), ["1", "0"]), cid("B"): gamma_market(cid("B"), ["0", "1"]),
                      cid("C"): gamma_market(cid("C"), ["0", "1"])})


def basket(db, rel_id: str, mode: str = "paper") -> int:
    """NO A, B and C, 20.5 each, for 40 USDC: pays 41 when one of A, B, C wins."""
    return db.open_position(Position(rel_id, mode, {token(f"{x}-NO"): 20.5 for x in "ABC"}, 40.0, 41.0,
                                     utc_now_iso()))


@pytest.fixture
def books(tmp_path):
    settings, db, (rel,) = seed(tmp_path)  # risk.max_total_exposure_usd = 40
    return settings, db, rel, runner_for(write_config(settings, tmp_path / "config.toml"))


def test_fu_m3_3_a_resolved_paper_position_is_booked_and_frees_its_room(books):
    settings, db, rel, apab = books
    pid = basket(db, rel.id)
    risk = RiskManager(settings, db, "paper")
    assert not risk.entry_budget().ok  # its 40 USDC count toward risk.max_total_exposure_usd
    out = apab("positions", "list", "--mode", "paper")
    assert "open positions (1)" in out and "40.0000" in out and "41.0000" in out
    asyncio.run(PositionManager(db, settings, "paper").check_resolutions(a_wins()))
    pos = db.get_position(pid)
    assert pos.status is PositionStatus.CLOSED and pos.exit_value == pytest.approx(41.0)
    assert risk.entry_budget().ok
    assert "open positions (0)" in apab("positions", "list")
    out = apab("positions", "list", "--closed")
    assert "positions (1)" in out and "+1.0000" in out
    apab("positions", "list", "--mode", "live", code=2)  # paper is the only mode


# ======================================================================== apab paper reset-consumed


def test_f8_paper_reset_consumed_deletes_the_records_only_when_confirmed_and_no_monitor_runs(books):
    settings, db, rel, apab = books
    db.set_kv(CONSUMED_KV_KEY, "not json")  # unreadable: paper stays in its fail-safe mode until deleted
    out = apab("paper", "reset-consumed", code=1)
    assert "buy again" in out and "--yes" in out and db.get_kv(CONSUMED_KV_KEY) == "not json"
    lock = MonitorLock(settings.data_path / MONITOR_LOCK_FILENAME)
    lock.acquire()  # a monitor runs on this data directory: it would write its records back
    try:
        assert "stop it first" in apab("paper", "reset-consumed", "--yes", code=1)
        assert db.get_kv(CONSUMED_KV_KEY) == "not json"
    finally:
        lock.release()
    out = apab("paper", "reset-consumed", "--yes")
    assert "buy again" in out and "deleted" in out and db.get_kv(CONSUMED_KV_KEY) is None
    assert "nothing to delete" in apab("paper", "reset-consumed", "--yes")


# ======================================================================== the example config's note on delayed markets


def test_f7_the_example_config_says_orders_on_delayed_markets_never_fill():
    lines = cli.EXAMPLE_CONFIG.read_text().splitlines()
    i = next(n for n, line in enumerate(lines) if line.startswith("max_taker_delay_ms"))
    notes = []
    for line in lines[i + 1:]:
        if not line.lstrip().startswith("#") or not line.startswith(" "):
            break
        notes.append(line.strip().lstrip("#").strip())
    assert "orders on delayed markets never fill (the exchange cancels them, paper refuses them too)" in " ".join(
        notes)
    load_settings(cli.EXAMPLE_CONFIG)  # still a valid config
