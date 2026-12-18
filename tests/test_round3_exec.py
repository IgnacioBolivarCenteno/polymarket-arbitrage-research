"""Execution modules: consumed liquidity, loss hard stops and reduce-only mode.

* Paper consumed liquidity never expires by time: a static basket is booked once, not every
  minute.
* Loss hard stops: today's REALISED loss reaching the daily limit writes the kill switch (once
  per UTC day; an open shortfall still only refuses entries); a position that resolves below
  its guaranteed payout writes it and suspends its relationship; no path that trips it raises
  when its file cannot be written (``RiskManager.halt_reason``).
* The kill switch is reduce-only mode: no entry or exit leg is sent while it exists (checked
  right before each order), recovery still re-hedges or unwinds with orders marked
  ``reduce_only``, and a gateway that halted gets nothing more.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import test_detector as detector_tests
from test_e2e import _OPEN_DBS, FakePolymarket, book_table, monitor_for, seed, token, wait_until
from test_exec_positions import BASKET, Env, RacingGamma
from test_exec_positions import Gateway as PositionGateway
from test_executor import ScriptedGateway, World, holdings_of, make_settings, no_sleep
from test_risk import make_settings as risk_settings
from test_risk import unwound
from test_round2_exec import paper_clock, write_kill_switch

from apab.execution.base import Executor
from apab.execution.paper import PaperGateway
from apab.execution.risk import RiskManager
from apab.models import (
    ExecutionResult,
    ExecutionStatus,
    Fill,
    PositionStatus,
    RelationshipStatus,
    Side,
)
from apab.storage.db import Database

negrisk = detector_tests.negrisk  # the detector tests' negRisk event (NO basket 1.90 for >= 2)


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


def unwritable(tmp_path: Path, settings) -> None:
    """Point the data dir (kill switch, journal) below a regular file: nothing can be written there."""
    blocker = tmp_path / "not-a-directory"
    blocker.write_text("x")
    settings.general.data_dir = str(blocker / "data")
    assert not settings.kill_switch_active()


def kill_text(settings) -> str:
    return settings.kill_switch_path.read_text() if settings.kill_switch_active() else ""


# ------------------------------------------------------------------ paper: consumed liquidity has no TTL


async def test_paper_monitor_books_a_static_basket_once_not_every_minute(tmp_path):
    """A quiet market: nobody touches the NO asks 0.60 / 0.60 / 0.70 x 50. Paper takes the whole
    basket once; the feed keeps showing it, because the exchange never saw the paper fill.
    Round two forgot the taken shares 60 s after the fill and booked the very same basket again
    at the next evaluation (here: an unrelated change on C-YES), every minute."""
    settings, db, (rel,) = seed(tmp_path, cooldown=0.05)
    settings.risk.max_cost_per_trade_usd = 200.0  # one trade can take the whole arbitrage
    settings.risk.max_total_exposure_usd = 1000.0
    settings.execution.paper_starting_balance_usd = 1000.0
    mon, feeds = monitor_for(settings, db, FakePolymarket())
    now = [50_000.0]
    mon._gateway_arg = PaperGateway(mon.store, mon.markets_by_token, 0.0, **paper_clock(lambda: now[0]))
    task = asyncio.create_task(mon.run(duration_s=20))
    try:
        await wait_until(lambda: len(db.list_executions()) >= 1, timeout=5)
        await asyncio.sleep(0.1)  # past the cooldown: only the overlay keeps the taken shares hidden
        books = book_table()
        c_yes = token("C-YES")
        for minute in range(1, 4):
            now[0] += 61.0  # a minute later; the A/B/C NO asks did not change at all
            evaluations = mon.stats.evaluations
            feeds[0].push(c_yes, books[c_yes][0] + [(0.05, minute)], books[c_yes][1])  # a far C-YES bid
            await wait_until(lambda n=evaluations: mon.stats.evaluations > n)
            await asyncio.sleep(0.05)
            assert len(db.list_executions()) == 1, f"the same basket was booked again after {minute} min"
    finally:
        mon.stop()
        await asyncio.wait_for(task, 5)
    (ex,) = db.list_executions()
    assert ex["status"] == "filled" and ex["actual_cost"] == pytest.approx(95.0)
    (pos,) = db.list_positions()
    assert pos.status is PositionStatus.OPEN and pos.relationship_id == rel.id
    assert sorted(pos.holdings.values()) == pytest.approx([50.0, 50.0, 50.0])


# ------------------------------------------------------------------ hard stop: realised daily loss


def test_realised_daily_loss_writes_the_kill_switch_once_per_utc_day(tmp_path, mem_db):
    """Round two only refused entries at the daily limit and cleared itself at 00:00 UTC, even
    when the loss was realised and nobody had looked at it. A realised loss is a hard stop."""
    now = [datetime(2026, 11, 3, 12, 0, tzinfo=UTC)]
    s = risk_settings(tmp_path, max_unwind_loss_usd=5.0)  # every single loss is within it
    rm = RiskManager(s, mem_db, "paper", now=lambda: now[0])
    rm.on_execution(unwound(10.0, 8.0))  # realised 2 < 3
    assert not s.kill_switch_active()
    rm.on_execution(unwound(10.0, 8.5))  # realised 3.5 >= 3
    assert "realised daily loss 3.5000 >= limit 3 USDC (paper, 2026-11-03 UTC" in kill_text(s)
    assert not rm.entry_budget().ok
    s.kill_switch_path.unlink()  # a human looked at it: it is not re-created that day...
    rm.on_execution(unwound(10.0, 9.9))  # (realised 3.6 now)
    d = rm.entry_budget()
    assert not d.ok and "new entries refused" in d.reason and not s.kill_switch_active()  # ...entries stay refused
    now[0] += timedelta(days=1)  # the next UTC day starts afresh
    assert rm.entry_budget().ok
    rm.on_execution(unwound(10.0, 6.0))  # realised 4 >= 3 again: a new stop
    assert "realised daily loss 4.0000 >= limit 3 USDC (paper, 2026-11-04 UTC" in kill_text(s)


C_WINS = {"A": ("0", "1"), "B": ("0", "1"), "C": ("1", "0")}
BOTH_A_AND_B = {"A": ("1", "0"), "B": ("1", "0"), "C": ("0", "1")}  # impossible under at_most_one(A, B, C)


async def test_a_resolution_that_realises_the_daily_limit_trips_the_kill_switch_at_once(tmp_path):
    """Leg risk left a basket costing 105 for a guaranteed 100 (an open shortfall: entries are
    refused, no kill switch). It resolves at exactly its guaranteed 100, so 5 are realised now:
    the stop is raised right away, not only when an evaluation next asks for an entry budget."""
    env = Env(tmp_path)  # daily_loss_limit_usd 3
    pid = env.position({"A-N": 50.0, "B-N": 50.0, "C-N": 80.0}, cost=105.0, payout=100.0)
    msgs = await env.pm.check_resolutions(RacingGamma(C_WINS, lambda: None))
    pos = env.db.get_position(pid)
    assert pos.status is PositionStatus.CLOSED and pos.realized_pnl == pytest.approx(-5.0)
    assert "realised daily loss 5.0000 >= limit 3" in kill_text(env.settings)  # not: no kill switch
    assert "resolved below" not in kill_text(env.settings)  # it paid what it guaranteed
    assert "kill switch tripped" in msgs[0]
    env.settings.kill_switch_path.unlink()  # reviewed: the monitor's risk manager does not raise it again
    d = RiskManager(env.settings, env.db, "paper").entry_budget()
    assert not d.ok and "new entries refused" in d.reason and not env.settings.kill_switch_active()


async def test_an_early_exit_that_realises_the_daily_limit_trips_the_kill_switch(tmp_path):
    env = Env(tmp_path)
    for c in "ABC":
        env.no_book(c, bids=[(0.75, 200)])
    pid = env.position({"A-N": 50.0, "B-N": 50.0, "C-N": 80.0}, cost=140.0, payout=100.0)
    msgs = await env.review(PositionGateway(env))  # selling all for 135 beats holding (worst 100)
    pos = env.db.get_position(pid)
    assert pos.status is PositionStatus.CLOSED and pos.realized_pnl == pytest.approx(135.0 - 140.0)
    assert "realised daily loss 5.0000 >= limit 3" in kill_text(env.settings)
    assert "closed by early exit" in msgs[0] and "kill switch tripped" in msgs[0]


# ------------------------------------------------------------------ hard stop: resolved below the guarantee


async def test_resolution_below_the_guaranteed_payout_stops_trading_and_suspends_the_relationship(tmp_path):
    """A and B both resolve YES although the relationship says at most one can: the 'risk-free'
    basket pays 5 instead of its guaranteed 10. Round two booked it and traded on, the same
    relationship included, from the next UTC day."""
    env = Env(tmp_path)
    env.settings.risk.daily_loss_limit_usd = 100.0  # this stop alone, not the realised daily loss
    env.rel.status = RelationshipStatus.ACTIVE
    env.db.save_relationship(env.rel)
    bad = env.position({"A-N": 5.0, "B-N": 5.0, "C-N": 5.0}, cost=9.5, payout=10.0)
    near = env.position({"C-N": 10.0}, cost=9.0, payout=10.005)  # 0.005 short: rounding, not a failure
    other = env.position({"C-N": 5.0}, cost=4.0, payout=0.0)
    msgs = await env.pm.check_resolutions(RacingGamma(BOTH_A_AND_B, lambda: None))
    note = "resolved below its guaranteed payout: 5.0000 < 10.0000"
    assert f"position {bad} of relationship rel {note}" in kill_text(env.settings)  # not: no kill switch
    assert kill_text(env.settings).count("resolved below") == 1
    rel = env.db.get_relationship("rel")
    assert rel.status is RelationshipStatus.SUSPENDED
    assert rel.verification["status_notes"][-1]["note"] == note
    assert any(note in m and "kill switch tripped" in m and "relationship rel suspended" in m for m in msgs)
    # the payouts are booked all the same (accounting only: no order is sent)
    assert env.db.get_position(bad).realized_pnl == pytest.approx(5.0 - 9.5)
    assert env.db.get_position(near).realized_pnl == pytest.approx(1.0)
    assert env.db.get_position(other).realized_pnl == pytest.approx(1.0)


# ------------------------------------------------------------------ the kill switch cannot be written


def test_risk_trips_never_raise_when_the_kill_switch_cannot_be_written(tmp_path, mem_db):
    s = risk_settings(tmp_path, max_unwind_loss_usd=5.0)
    unwritable(tmp_path, s)
    rm = RiskManager(s, mem_db, "paper")
    unknown = ExecutionResult(ExecutionStatus.PARTIAL, [Fill("A-N", Side.BUY, 0.5, 10, 0.0)], 5.0, 5.0, 5.0,
                              state_unknown=True)
    rm.on_execution(unknown)  # not: OSError - the monitor then never opened the position
    assert "order state unknown" in rm.halt_reason and not s.kill_switch_active()
    d = rm.entry_budget()
    assert not d.ok and d.reason.startswith("trading halted for this run") and "order state unknown" in d.reason
    assert rm.trip_kill_switch("another stop") is False and "another stop" not in rm.halt_reason  # the first stays
    paper = RiskManager(s, mem_db, "paper")
    paper.on_execution(unwound(10.0, 6.0))  # realised 4 >= 3: the realised-loss stop halts too
    assert paper.halt_reason.startswith("realised daily loss 4.0000")
    assert mem_db.get_kv(paper._stop_key(paper._today())) is None  # not marked raised: the next run raises it again


async def test_position_stops_halt_when_the_kill_switch_cannot_be_written(tmp_path):
    env = Env(tmp_path)
    env.settings.risk.daily_loss_limit_usd = 100.0
    unwritable(tmp_path, env.settings)
    env.position({"A-N": 5.0, "B-N": 5.0, "C-N": 5.0}, cost=9.5, payout=10.0)
    msgs = await env.pm.check_resolutions(RacingGamma(BOTH_A_AND_B, lambda: None))
    assert "resolved below its guaranteed payout: 5.0000 < 10.0000" in env.pm.halted
    assert any("trading HALTED for this run" in m for m in msgs) and not env.settings.kill_switch_active()


# ------------------------------------------------------------------ the kill switch is reduce-only mode


class RecordingGateway(PaperGateway):
    """PaperGateway recording every order with its ``reduce_only`` flag; ``after`` runs a hook once
    order N returned, ``sell_cap`` caps what a SELL of that token can fill (phantom bids)."""

    def __init__(self, store, by_token, *, after=None, sell_cap=None):
        super().__init__(store, by_token, latency_ms=0.0, sleep=no_sleep)
        self.orders: list[tuple[str, str, float, bool]] = []
        self.after = after or {}
        self.sell_cap = dict(sell_cap or {})

    async def buy_fok(self, token_id, limit_price, shares, *, reduce_only=False):
        self.orders.append(("BUY", token_id, shares, reduce_only))
        fill = await super().buy_fok(token_id, limit_price, shares, **self._kw(reduce_only))
        self._hook()
        return fill

    async def sell_fak(self, token_id, limit_price, shares, *, reduce_only=False):
        self.orders.append(("SELL", token_id, shares, reduce_only))
        cap = min(shares, self.sell_cap.get(token_id, shares))
        fill = await super().sell_fak(token_id, limit_price, cap, **self._kw(reduce_only))
        self._hook()
        return fill

    @staticmethod
    def _kw(reduce_only: bool) -> dict:
        return {"reduce_only": True} if reduce_only else {}

    def _hook(self):
        hook = self.after.get(len(self.orders))
        if hook is not None:
            hook()


async def test_paper_entry_sends_no_further_leg_once_the_kill_switch_appears(tmp_path):
    """Checked right before each order: paper sends no further entry BUY once the switch exists."""
    w = World(make_settings(tmp_path))
    gw = RecordingGateway(w.store, w.by_token, after={1: lambda: write_kill_switch(w.settings)})
    result = await Executor(gw, "paper").execute(w.opportunity(), w.ctx())
    assert [o for o in gw.orders if not o[3]] == [("BUY", "A-N", 50.0, False)]  # the only entry order
    assert any(n.startswith("entry BUY 50 B-N") and "NOT SENT - kill switch present" in n for n in result.notes)
    # recovery still re-hedges the half-done basket, with reduce-only orders
    assert sorted(o for o in gw.orders[1:]) == [("BUY", "B-N", 50.0, True), ("BUY", "C-N", 50.0, True)]
    assert result.status is ExecutionStatus.PARTIAL
    assert holdings_of(result) == pytest.approx({"A-N": 50, "B-N": 50, "C-N": 50})


async def test_batch_entry_sends_nothing_while_the_kill_switch_exists(tmp_path):
    w = World(make_settings(tmp_path, leg_submission="batch"))
    opp = w.opportunity()
    write_kill_switch(w.settings)
    gw = RecordingGateway(w.store, w.by_token)
    result = await Executor(gw, "paper").execute(opp, w.ctx())
    assert gw.orders == [] and result.fills == [] and result.status is ExecutionStatus.FAILED
    assert sum("NOT SENT - kill switch present" in n for n in result.notes) == 3


async def test_paper_exit_interrupted_by_the_kill_switch_ends_hedged_like_live(tmp_path, caplog):
    """C-N's bids show 100 but fill 10 per order. The
    switch appears during the exit's first sell: the exit's other sells are not sent; recovery
    unwinds (the better worst case on the books), finds C-N's bids phantom and re-hedges."""
    env = Env(tmp_path)
    for c in "ABC":  # NO bids 0.75 x 100, NO asks 0.80 x 50
        env.no_book(c, bids=[(0.75, 100)], asks=[(0.80, 50)])
    pid = env.position(BASKET, cost=190.0, payout=200.0)
    gw = RecordingGateway(env.store, env.by_token, sell_cap={"C-N": 10},
                          after={1: lambda: write_kill_switch(env.settings)})
    caplog.set_level(logging.INFO, logger="apab.execution.base")
    await env.review(gw)
    assert [o for o in gw.orders if not o[3]] == [("SELL", "A-N", 100.0, False)]  # not: B-N, C-N sold too
    assert "exit SELL 100 B-N @ limit 0.75: NOT SENT - kill switch present" in caplog.text
    assert [o[:3] for o in gw.orders[1:]] == [("SELL", "B-N", 100.0), ("SELL", "C-N", 100.0), ("SELL", "C-N", 90.0),
                                              ("BUY", "A-N", 50.0), ("BUY", "B-N", 50.0)]
    pos = env.db.get_position(pid)
    assert pos.holdings == pytest.approx({"A-N": 50.0, "B-N": 50.0, "C-N": 80.0})
    assert pos.guaranteed_payout == pytest.approx(100.0)  # hedged (not: 80 naked C-N, guaranteed 0)


class FillsAtLimit:
    """Order gateway filling every order at its limit, except the first BUY of B-N (killed).
    Records each call with the keyword arguments it got."""

    def __init__(self):
        self.calls: list[tuple[str, str, dict]] = []
        self.killed = False

    async def buy_fok(self, token_id, limit_price, shares, **kw):
        self.calls.append(("BUY", token_id, kw))
        if token_id == "B-N" and not self.killed:
            self.killed = True
            return None
        return Fill(token_id, Side.BUY, limit_price, shares, 0.0, f"o{len(self.calls)}", 1)

    async def sell_fak(self, token_id, limit_price, shares, **kw):
        self.calls.append(("SELL", token_id, kw))
        return Fill(token_id, Side.SELL, limit_price, shares, 0.0, f"o{len(self.calls)}", 1)


class DeclaresReduceOnly(FillsAtLimit):
    supports_reduce_only = True


async def test_only_gateways_that_declare_it_hear_that_recovery_orders_are_reduce_only(tmp_path):
    w = World(make_settings(tmp_path))
    declared = DeclaresReduceOnly()
    result = await Executor(declared, "paper").execute(w.opportunity(), w.ctx())
    assert result.status is ExecutionStatus.PARTIAL and len(declared.calls) == 4
    assert [c[2] for c in declared.calls[:2]] == [{}, {}]  # entry orders: called as always
    assert [c[2] for c in declared.calls[2:]] == [{"reduce_only": True}] * 2  # recovery orders
    plain = FillsAtLimit()  # takes any keyword but does not declare it: called as before
    await Executor(plain, "paper").execute(World(make_settings(tmp_path)).opportunity(), w.ctx())
    assert len(plain.calls) == 4 and all(c[2] == {} for c in plain.calls)
    # a PaperGateway subclass whose order methods do not take the keyword is called as before too
    w2 = World(make_settings(tmp_path))
    scripted = ScriptedGateway(w2, fail={"B-N": 1})
    result = await Executor(scripted, "paper").execute(w2.opportunity(), w2.ctx())
    assert holdings_of(result) == pytest.approx({"A-N": 50, "B-N": 50, "C-N": 50})
    assert not any("gateway error" in n for n in result.notes)


class HaltsAfterFirstFill(FillsAtLimit):
    """A gateway that cannot read a fill's amounts: it reports the fill, then halts itself."""

    halted: str | None = None

    async def buy_fok(self, token_id, limit_price, shares, **kw):
        fill = await super().buy_fok(token_id, limit_price, shares, **kw)
        self.halted = "unparseable order amounts"
        return fill


async def test_executor_sends_nothing_more_once_the_gateway_halted(tmp_path):
    w = World(make_settings(tmp_path))
    gw = HaltsAfterFirstFill()
    result = await Executor(gw, "paper").execute(w.opportunity(), w.ctx())
    assert [c[:2] for c in gw.calls] == [("BUY", "A-N")]  # not: the other legs (and recovery) were sent
    assert [f.token_id for f in result.fills] == ["A-N"] and result.state_unknown
    assert result.status is ExecutionStatus.PARTIAL
    assert any("the gateway halted trading (unparseable order amounts)" in n for n in result.notes)
