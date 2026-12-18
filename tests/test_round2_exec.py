"""Execution modules: the paper overlay, cancellation, the kill switch and loss limits.

* The paper overlay keeps the shares it took when other traders trade the level (pessimistic),
  and forgets them only when the level vanishes, never by time.
* A batch cancelled mid-flight keeps the fills of finished legs.
* A kill switch during an execution or exit (reduce-only mode): no further entry
  or exit legs, but recovery still re-hedges or unwinds, whichever has the better worst case.
* A config that asks for live trading fails to load (the release has no live-trading code).
* The daily loss limit refuses new entries only; the kill switch stays for hard stops.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError
from test_e2e import _OPEN_DBS, FakePolymarket, monitor_for, seed, wait_until
from test_exec_entry import Gateway as EntryGateway
from test_exec_entry import World as EntryWorld
from test_exec_entry import standard_books
from test_exec_positions import BASKET, Env
from test_exec_positions import Gateway as PositionGateway
from test_executor import NOW_MS, ScriptedGateway, World, holdings_of, make_settings, no_sleep, put_market
from test_risk import make_settings as risk_settings
from test_risk import unwound
from typer.testing import CliRunner

from apab import cli
from apab.config import ExecutionSettings, Settings
from apab.execution.base import Executor
from apab.execution.paper import PaperGateway
from apab.execution.risk import RiskManager
from apab.models import ExecutionResult, ExecutionStatus, Fill, Position, PositionStatus, Side
from apab.storage.db import Database, utc_now_iso


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN_DBS:
        _OPEN_DBS.pop().close()


@pytest.fixture
def mem_db():
    db = Database(":memory:")
    yield db
    db.close()


def write_kill_switch(settings: Settings, text: str = "human: stop\n") -> None:
    settings.kill_switch_path.parent.mkdir(parents=True, exist_ok=True)
    settings.kill_switch_path.write_text(text)


# ------------------------------------------------------------------ paper overlay


async def test_paper_keeps_the_shares_it_took_when_a_competitor_trades_the_level(tmp_path):
    """Paper takes 30 of a 0.60 x 100 level, then a competitor takes 30 (the feed shows 70).
    Under price-time priority the competitor's 30 come out of the 70 left after ours, so 40
    remain for paper. Showing 70 would let paper buy again the 30 shares it already took."""
    w = World(make_settings(tmp_path))
    put_market(w.store, w.markets["A"], yes_bids=[(0.40, 100)], yes_asks=[(0.42, 100)])  # A-N asks 0.60 x 100
    gw = PaperGateway(w.store, w.by_token, latency_ms=0, sleep=no_sleep)
    assert (await gw.buy_fok("A-N", 0.60, 30)).shares == 30
    w.store.apply_level("A-N", Side.SELL, 0.60, 70)  # the competitor's trade, on both mirrored books
    w.store.apply_level("A-Y", Side.BUY, 0.40, 70)
    assert gw.view("A-N", w.store.get("A-N")).asks[0].size == pytest.approx(40)
    assert gw.view("A-Y", w.store.get("A-Y")).bids[0].size == pytest.approx(40)
    assert await gw.buy_fok("A-N", 0.60, 70) is None  # fill-or-kill: only 40 are left at 0.60
    fill = await gw.buy_fok("A-N", 0.60, 40)
    assert fill is not None and fill.shares == pytest.approx(40) and fill.price == pytest.approx(0.60)
    assert gw.view("A-N", w.store.get("A-N")).asks == ()
    assert gw.consumed()[("A-N", "ask", 0.6)] == pytest.approx(70)


async def test_paper_does_not_rebook_a_basket_after_competitors_trade_its_levels(tmp_path):
    w = World(make_settings(tmp_path))
    for c, top, second in (("A", 0.40, 0.35), ("B", 0.40, 0.35), ("C", 0.30, 0.20)):
        put_market(w.store, w.markets[c], yes_bids=[(top, 100), (second, 100)], yes_asks=[(round(top + 0.03, 6), 100)])
    gw = ScriptedGateway(w)
    result = await Executor(gw, "paper").execute(w.opportunity(budget=95.0), w.ctx())
    assert result.status is ExecutionStatus.FILLED
    assert holdings_of(result) == pytest.approx({"A-N": 50, "B-N": 50, "C-N": 50})
    for c, no_ask in (("A", 0.60), ("B", 0.60), ("C", 0.70)):  # others take 50 more of each level
        w.store.apply_level(f"{c}-N", Side.SELL, no_ask, 50)
        w.store.apply_level(f"{c}-Y", Side.BUY, round(1 - no_ask, 6), 50)
    # in the paper world those levels are empty now: no arbitrage is left at 0.60 + 0.60 + 0.70
    # (the 50 shares paper took must not show again, or the same basket would be re-booked)
    res = w.ev.evaluate(w.store, budget=95.0, now_mono=w.clock(), now_ms=NOW_MS, book_view=gw.view)
    assert res.opportunity is None, res.opportunity


def paper_clock(now) -> dict:
    """Keyword arguments that hand ``now`` to a PaperGateway as its clock, if its constructor takes
    one. Consumed liquidity never expires by time, so the gateway takes no clock; the tests still
    move a clock to show that time alone frees nothing."""
    return {"monotonic": now} if "monotonic" in inspect.signature(PaperGateway).parameters else {}


async def test_paper_consumed_liquidity_lives_until_its_level_vanishes(tmp_path):
    """No time limit. An unchanged level is no evidence that anything refilled it: a quiet market
    keeps showing the orders paper took, however long. Forgetting them after a delay would book the
    same static basket again; only the level vanishing may free a record (not the store dropping
    the book: an unsubscribed token keeps its records until its next snapshot)."""
    w = World(make_settings(tmp_path))  # A-N asks 0.60 x 50, mirrored by the A-Y bid 0.40 x 50
    now = [5000.0]
    gw = PaperGateway(w.store, w.by_token, latency_ms=0, sleep=no_sleep, **paper_clock(lambda: now[0]))
    assert (await gw.buy_fok("A-N", 0.60, 30)).shares == 30
    for _ in range(3):  # an hour, two, three: the feed still shows the same 50 shares
        now[0] += 3600.0
        w.store.apply_level("A-N", Side.SELL, 0.60, 50)  # an unchanged update (e.g. a re-sent level)
        assert gw.view("A-N", w.store.get("A-N")).asks[0].size == pytest.approx(20)
        assert gw.view("A-Y", w.store.get("A-Y")).bids[0].size == pytest.approx(20)
        assert await gw.buy_fok("A-N", 0.60, 30) is None  # only 20 of them were ever left
    assert gw.consumed() == {("A-N", "ask", 0.6): pytest.approx(30), ("A-Y", "bid", 0.4): pytest.approx(30)}
    w.store.apply_level("A-N", Side.SELL, 0.60, 0)  # the level vanishes: nothing is left to take twice
    assert ("A-N", "ask", 0.6) not in gw.consumed()
    w.store.apply_level("A-N", Side.SELL, 0.60, 40)  # orders posted there later are new liquidity
    assert gw.view("A-N", w.store.get("A-N")).asks[0].size == pytest.approx(40)
    w.store.forget(["A-Y"])  # unsubscribed: no evidence the A-Y bid vanished, so its record stays
    assert gw.consumed() == {("A-Y", "bid", 0.4): pytest.approx(30)}
    w.store.apply_snapshot("A-Y", [(0.35, 100)], [(0.42, 100)])  # its next snapshot shows it gone
    assert gw.consumed() == {}


# ------------------------------------------------------------------ batch cancelled mid-flight


async def test_cancelled_batch_keeps_the_fills_of_the_legs_that_finished(tmp_path):
    w = EntryWorld(tmp_path)
    w.settings.execution.leg_submission = "batch"
    opp = standard_books(w)
    gw = EntryGateway(w, hang_on_call=3)  # A-N and B-N fill at once, C-N stays in flight
    executor = Executor(gw, "paper")
    task = asyncio.create_task(executor.execute(opp, w.ctx()))
    for _ in range(50):
        await asyncio.sleep(0)
        if len(gw.calls) == 3:
            break
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    partial = executor.interrupted
    assert isinstance(partial, ExecutionResult)
    # not: no fills at all, although paper had consumed the liquidity of both legs
    assert sorted(f.token_id for f in partial.fills) == ["A-N", "B-N"]
    assert {k[0] for k in gw.consumed() if k[1] == "ask"} == {"A-N", "B-N"}
    assert partial.status is ExecutionStatus.PARTIAL
    assert partial.actual_cost == pytest.approx(60.0)
    assert any("INTERRUPTED" in n for n in partial.notes)
    assert partial.state_unknown is False  # a cancelled paper order never filled


class HangFromThirdBuy:
    """Order gateway: the first two BUYs fill at their limit, later BUYs stay in flight until
    cancelled; SELLs never fill."""

    def __init__(self):
        self.calls: list[tuple[str, str, float]] = []

    async def buy_fok(self, token_id, limit_price, shares):
        self.calls.append(("BUY", token_id, shares))
        if len(self.calls) >= 3:
            await asyncio.Event().wait()
        await asyncio.sleep(0)
        return Fill(token_id, Side.BUY, limit_price, shares, 0.0, f"o{len(self.calls)}", 1)

    async def sell_fak(self, token_id, limit_price, shares):
        self.calls.append(("SELL", token_id, shares))
        return None


async def test_forced_stop_mid_batch_records_the_partial_execution_and_its_position(tmp_path):
    settings, db, _ = seed(tmp_path)
    settings.execution.leg_submission = "batch"
    gw = HangFromThirdBuy()
    mon, _ = monitor_for(settings, db, FakePolymarket(), gateway=gw, drain_timeout_s=0.05)
    task = asyncio.create_task(mon.run(duration_s=10))
    await wait_until(lambda: len(gw.calls) >= 3)
    mon.stop()  # the drain gives up after 0.05 s and cancels the execution
    await task
    (ex,) = db.list_executions()
    assert ex["status"] == "partial"  # not: "failed", actual cost 0, no position
    (pos,) = db.list_positions(status=PositionStatus.OPEN)
    assert sorted(pos.holdings) == sorted(c[1] for c in gw.calls[:2])
    assert ex["actual_cost"] > 0 and pos.entry_cost == pytest.approx(ex["actual_cost"])


# ------------------------------------------------------------------ kill switch during recovery


async def test_recovery_still_rehedges_while_the_kill_switch_exists(tmp_path):
    w = World(make_settings(tmp_path))
    gw = ScriptedGateway(w, fail={"B-N": 1}, on_fail=lambda _token: write_kill_switch(w.settings))
    result = await Executor(gw, "paper").execute(w.opportunity(), w.ctx())
    # A-N filled, B-N did not and the kill switch appeared meanwhile. Reduce-only mode: recovery
    # still completes the basket, which has a better worst case than selling A-N back
    assert [c[:2] for c in gw.calls[:2]] == [("BUY", "A-N"), ("BUY", "B-N")]
    assert sorted(c[:2] for c in gw.calls[2:]) == [("BUY", "B-N"), ("BUY", "C-N")]
    assert result.status is ExecutionStatus.PARTIAL
    assert holdings_of(result) == pytest.approx({"A-N": 50, "B-N": 50, "C-N": 50})
    assert any("kill switch present" in n and "reduce-only" in n for n in result.notes)


async def test_exit_recovery_still_rehedges_once_the_kill_switch_appears(tmp_path, caplog):
    env = Env(tmp_path)
    env.no_book("A", bids=[(0.75, 100)], asks=[(0.80, 100)])
    env.no_book("B", bids=[(0.75, 300)])
    env.no_book("C", bids=[(0.75, 300)])
    pid = env.position(BASKET, cost=190.0, payout=200.0)

    def emergency_stop():  # right after the first exit SELL (10 of 100 A-N filled)
        write_kill_switch(env.settings)
        for c in "ABC":  # and every NO bid is gone: nothing more can be sold
            env.no_book(c, bids=[], asks=[(0.80, 100)])

    gw = PositionGateway(env, sell_cap={"A-N": 10}, after={1: emergency_stop})
    caplog.set_level(logging.INFO, logger="apab.execution.base")
    await env.review(gw)
    # reduce-only mode: recovery buys A-N back with the proceeds, a better worst case than
    # holding 90 A-N against 100 B-N and C-N (guaranteed 190)
    assert [c[:2] for c in gw.calls] == [("SELL", "A-N"), ("BUY", "A-N")]
    assert "kill switch present" in caplog.text and "reduce-only" in caplog.text
    pos = env.db.get_position(pid)
    assert pos.holdings["A-N"] == pytest.approx(90.0 + 9.37)  # 7.5 of proceeds at 0.80
    assert pos.guaranteed_payout == pytest.approx(199.37)


# ------------------------------------------------------------------ onchain_settlement in live mode


def test_live_mode_fails_to_load():
    message = "this public release contains no live-trading code"
    with pytest.raises(ValidationError, match=message):
        Settings.model_validate({"execution": {"mode": "live"}})
    with pytest.raises(ValidationError, match=message):
        ExecutionSettings(mode="live")
    # paper keeps onchain_settlement for what-if simulations
    assert Settings.model_validate({"execution": {"onchain_settlement": True}}).execution.onchain_settlement
    assert Settings().execution.mode == "paper"


def test_live_config_fails_cleanly(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    cfg = tmp_path / "config.toml"
    cfg.write_text('[execution]\nmode = "live"\n')
    res = CliRunner().invoke(cli.app, ["--config", str(cfg), "rel", "list"], env={"COLUMNS": "250"})
    assert res.exit_code == cli.EXIT_CONFIG, res.output
    assert "invalid config" in res.output and "no live-trading code" in res.output


# ------------------------------------------------------------------ daily loss limit: entries only


def test_open_shortfall_over_the_daily_limit_does_not_write_the_kill_switch(tmp_path, mem_db):
    """An open position's locked-in shortfall refuses new entries only. (Round three made the
    REALISED daily loss a hard stop that writes the kill switch: see test_round3_exec.)"""
    s = risk_settings(tmp_path, max_unwind_loss_usd=5.0)
    rm = RiskManager(s, mem_db, "paper")
    partial = ExecutionResult(ExecutionStatus.PARTIAL, [Fill("A-N", Side.BUY, 0.5, 10, 0.0)], 5.0, 5.0, 1.5)
    rm.on_execution(partial)  # worst case -3.5: within max_unwind_loss_usd, over the daily limit 3
    mem_db.open_position(Position(relationship_id="r", mode="paper", holdings={"A-N": 10.0}, entry_cost=5.0,
                                  guaranteed_payout=1.5, opened_at=utc_now_iso()))
    assert not s.kill_switch_active()  # round-one code: written here
    d = rm.entry_budget()
    assert not d.ok and "daily loss 3.5000 >= limit 3" in d.reason and not s.kill_switch_active()
    # the hard stops still write it: one execution 6 below its guaranteed payout
    rm.on_execution(unwound(10.0, 4.0))
    assert s.kill_switch_active() and "max_unwind_loss_usd" in s.kill_switch_path.read_text()


def test_daily_loss_refusal_is_logged_once_per_utc_day(tmp_path, mem_db, caplog):
    now = [datetime(2026, 11, 3, 12, 0, tzinfo=UTC)]
    s = risk_settings(tmp_path)
    rm = RiskManager(s, mem_db, "paper", now=lambda: now[0])
    mem_db.open_position(Position(relationship_id="r", mode="paper", holdings={"A-N": 10.0}, entry_cost=5.0,
                                  guaranteed_payout=0.0, opened_at=utc_now_iso()))  # shortfall 5 >= limit 3
    caplog.set_level(logging.WARNING, logger="apab.execution.risk")
    for _ in range(3):  # entry_budget runs on every evaluation
        assert not rm.entry_budget().ok
    now[0] = datetime(2026, 11, 4, 0, 1, tzinfo=UTC)
    for _ in range(3):  # the open shortfall counts on every day the position stays open
        assert not rm.entry_budget().ok
    assert len([r for r in caplog.records if "DAILY LOSS LIMIT" in r.getMessage()]) == 2
    assert not s.kill_switch_active()


async def test_open_shortfall_over_the_daily_limit_does_not_block_its_own_exit(tmp_path):
    """Leg risk left a basket worth >= 100 for 105 (shortfall 5 >= limit 3). Its NO bids now pay
    0.75, so an early exit realises 0.75 * (50 + 50 + 80) = 135. The entry budget must not write the
    kill switch (again right after a human deleted it), which would skip the review that sells it."""
    env = Env(tmp_path)
    env.settings.risk.daily_loss_limit_usd = 3.0
    for c in "ABC":
        env.no_book(c, bids=[(0.75, 200)])
    pid = env.position({"A-N": 50.0, "B-N": 50.0, "C-N": 80.0}, cost=105.0, payout=100.0)
    risk = RiskManager(env.settings, env.db, "paper")
    d = risk.entry_budget()
    assert not d.ok and "daily loss 5.0000" in d.reason
    assert not env.settings.kill_switch_active()
    msgs = await env.review(PositionGateway(env))
    pos = env.db.get_position(pid)
    assert pos.status is PositionStatus.CLOSED, msgs
    assert pos.realized_pnl == pytest.approx(135.0 - 105.0)
    assert risk.daily_loss() == 0.0 and risk.entry_budget().ok
