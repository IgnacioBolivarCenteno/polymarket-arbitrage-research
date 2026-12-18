from datetime import UTC, datetime

import pytest

from apab.config import ExecutionSettings, GeneralSettings, RiskSettings, Settings
from apab.execution.risk import RiskDecision, RiskManager, net_holdings
from apab.models import (
    ExecutionResult,
    ExecutionStatus,
    Fill,
    LegPlan,
    Opportunity,
    Outcome,
    Position,
    Settlement,
    Side,
)
from apab.storage.db import Database, utc_now_iso


@pytest.fixture
def db():
    d = Database(":memory:")
    yield d
    d.close()


def make_settings(tmp_path, **risk):
    base = dict(max_cost_per_trade_usd=5.0, max_total_exposure_usd=40.0, max_open_positions=3,
                daily_loss_limit_usd=3.0)
    base.update(risk)
    return Settings(
        general=GeneralSettings(data_dir=str(tmp_path / "data")),
        risk=RiskSettings(**base),
        execution=ExecutionSettings(paper_starting_balance_usd=100.0),
    )


def opp(cost=4.0, payout=4.5):
    leg = LegPlan(token_id="A-N", condition_id="A", outcome=Outcome.NO, shares=5, limit_price=0.8,
                  expected_cost=cost)
    return Opportunity(
        relationship_id="r", legs=[leg], total_cost=cost, guaranteed_payout=payout,
        guaranteed_profit=payout - cost, roi=(payout - cost) / cost, max_payout=payout,
        settlement=Settlement.RESOLUTION, resolution_deadline=None, detected_mono=0.0, detected_ms=0,
        max_book_age_ms=0.0,
    )


def open_pos(db, cost, mode="paper", rid="r"):
    p = Position(relationship_id=rid, mode=mode, holdings={"A-N": 5.0}, entry_cost=cost,
                 guaranteed_payout=cost + 0.1, opened_at=utc_now_iso())
    return db.open_position(p)


def unwound(cost_bought=10.0, proceeds=8.0):
    """Bought 10 shares at 1.0 total cost, sold them back for ``proceeds``."""
    fills = [Fill("A-N", Side.BUY, cost_bought / 10, 10, 0.0), Fill("A-N", Side.SELL, proceeds / 10, 10, 0.0)]
    return ExecutionResult(ExecutionStatus.UNWOUND, fills, planned_cost=cost_bought,
                           actual_cost=cost_bought - proceeds, guaranteed_payout=0.0)


def test_budget_is_min_of_limits(tmp_path, db):
    rm = RiskManager(make_settings(tmp_path), db, "paper")
    d = rm.entry_budget()
    assert d == RiskDecision(True, "ok", 5.0)
    open_pos(db, 37.0)  # exposure room 3
    assert rm.entry_budget().max_budget == pytest.approx(3.0)


def test_paper_balance_limits_budget(tmp_path, db):
    s = make_settings(tmp_path, max_cost_per_trade_usd=50, max_total_exposure_usd=500)
    s.execution.paper_starting_balance_usd = 20.0
    rm = RiskManager(s, db, "paper")
    pid = open_pos(db, 12.0)
    assert rm.paper_balance() == pytest.approx(8.0)
    assert rm.entry_budget().max_budget == pytest.approx(8.0)
    db.close_position(pid, 15.0, "test")  # +3 realised
    assert rm.paper_balance() == pytest.approx(23.0)


def test_kill_switch_refuses(tmp_path, db):
    s = make_settings(tmp_path)
    s.kill_switch_path.parent.mkdir(parents=True)
    s.kill_switch_path.write_text("stop")
    d = RiskManager(s, db, "paper").entry_budget()
    assert not d.ok and "kill switch" in d.reason


def test_max_open_positions(tmp_path, db):
    rm = RiskManager(make_settings(tmp_path), db, "paper")
    for _ in range(3):
        open_pos(db, 1.0)
    d = rm.entry_budget()
    assert not d.ok and "open positions" in d.reason


def test_no_budget_when_exposure_full(tmp_path, db):
    rm = RiskManager(make_settings(tmp_path, max_total_exposure_usd=10), db, "paper")
    open_pos(db, 9.5)
    d = rm.entry_budget()
    assert not d.ok and "no budget" in d.reason


def test_check_entry(tmp_path, db):
    rm = RiskManager(make_settings(tmp_path), db, "paper")
    assert rm.check_entry(opp(4.0, 4.5)).ok
    too_big = rm.check_entry(opp(6.0, 7.0))
    assert not too_big.ok and "exceeds budget" in too_big.reason
    assert not rm.check_entry(opp(4.0, 3.9)).ok  # no guaranteed profit
    assert not rm.check_entry(opp(float("nan"), 1.0)).ok
    empty = opp()
    empty.legs = []
    assert not rm.check_entry(empty).ok


def test_execution_loss_tracked_and_realised_daily_limit_is_a_hard_stop(tmp_path, db):
    # max_unwind_loss above each single loss: only the daily accumulation is breached here
    s = make_settings(tmp_path, max_unwind_loss_usd=5.0)
    rm = RiskManager(s, db, "paper")
    rm.on_execution(unwound(10.0, 8.0))  # loss 2
    assert rm.execution_losses_today() == pytest.approx(2.0)
    assert rm.daily_loss() == pytest.approx(2.0)
    assert not s.kill_switch_active()
    assert rm.entry_budget().ok
    rm.on_execution(unwound(10.0, 8.5))  # loss 1.5 -> 3.5 >= 3, all of it realised: a hard stop
    assert rm.realised_loss_today() == pytest.approx(3.5)
    assert "realised daily loss 3.5000 >= limit 3" in s.kill_switch_path.read_text()
    assert not rm.entry_budget().ok
    # a human reviewed it and deleted the switch: it is not re-created today, entries stay refused
    s.kill_switch_path.unlink()
    d = rm.entry_budget()
    assert not d.ok and "daily loss" in d.reason and "new entries refused" in d.reason
    assert not s.kill_switch_active()
    # persisted: a new manager (restart) sees the same losses, and that the stop was raised
    rm2 = RiskManager(s, db, "paper")
    assert rm2.execution_losses_today() == pytest.approx(3.5)
    assert rm2.paper_balance() == pytest.approx(100.0 - 3.5)
    assert not rm2.entry_budget().ok and not s.kill_switch_active()


def test_losses_are_per_utc_day_and_mode(tmp_path, db):
    s = make_settings(tmp_path)
    day1 = RiskManager(s, db, "paper", now=lambda: datetime(2026, 11, 2, 23, 59, tzinfo=UTC))
    day1.on_execution(unwound(10.0, 8.0))
    day2 = RiskManager(s, db, "paper", now=lambda: datetime(2026, 11, 3, 0, 1, tzinfo=UTC))
    assert day2.execution_losses_today() == 0.0
    assert day2.execution_losses_total() == pytest.approx(2.0)


def test_realised_position_losses_count_and_gains_offset(tmp_path, db):
    s = make_settings(tmp_path)
    rm = RiskManager(s, db, "paper")
    p1 = open_pos(db, 5.0)
    db.close_position(p1, 2.5, "loss")  # -2.5 today
    assert rm.daily_loss() == pytest.approx(2.5)
    assert rm.entry_budget().ok
    p0 = open_pos(db, 5.0)
    db.close_position(p0, 5.5, "gain")  # +0.5 offsets part of it: 2.0
    p2 = open_pos(db, 5.0)
    db.close_position(p2, 3.5, "loss")  # -1.5 -> 3.5 realised today
    assert rm.realised_loss_today() == pytest.approx(3.5)
    d = rm.entry_budget()  # realised losses at the limit: entry_budget writes the kill switch
    assert not d.ok and d.reason.startswith("realised daily loss 3.5000 >= limit 3")
    assert s.kill_switch_active()


def test_execution_with_holdings_counts_its_locked_in_shortfall(tmp_path, db):
    s = make_settings(tmp_path, max_unwind_loss_usd=50.0, daily_loss_limit_usd=30.0)
    rm = RiskManager(s, db, "paper")
    r = ExecutionResult(ExecutionStatus.PARTIAL, [Fill("A-N", Side.BUY, 0.9, 10, 0.0)], planned_cost=9,
                        actual_cost=9.0, guaranteed_payout=0.0)
    assert net_holdings(r) == {"A-N": 10}
    # not an execution loss: the position opened from it carries the cost...
    assert rm.execution_loss(r) == 0.0
    rm.on_execution(r)
    assert rm.execution_losses_today() == 0.0
    # ...and while it is open its worst-case shortfall (cost 9 - guaranteed 0) counts today
    pid = db.open_position(Position(relationship_id="r", mode="paper", holdings={"A-N": 10.0}, entry_cost=9.0,
                                    guaranteed_payout=0.0, opened_at=utc_now_iso()))
    assert rm.open_shortfall() == pytest.approx(9.0)
    assert rm.daily_loss() == pytest.approx(9.0)
    # once it closes, its realised P&L replaces the shortfall: counted once, not twice
    db.close_position(pid, 10.0, "resolved")  # A-N paid out: +1
    assert rm.open_shortfall() == 0.0
    assert rm.daily_loss() == 0.0
    # FAILED with no fills: no loss
    assert rm.execution_loss(ExecutionResult(ExecutionStatus.FAILED, [], 1.0, 0.0, 0.0)) == 0.0


def test_corrupt_kv_fails_closed(tmp_path, db):
    s = make_settings(tmp_path)
    rm = RiskManager(s, db, "paper")
    db.set_kv(rm._day_key(rm._today()), "garbage")
    d = rm.entry_budget()
    # corrupt accounting of today's realised losses is a hard stop: a human must look at it
    assert not d.ok and d.reason.startswith("realised daily loss inf")
    assert s.kill_switch_active()
    s.kill_switch_path.unlink()  # once looked at, exits may close what is open; entries stay refused
    d = rm.entry_budget()
    assert not d.ok and "daily loss inf" in d.reason and not s.kill_switch_active()


def test_invalid_mode(tmp_path, db):
    with pytest.raises(ValueError):
        RiskManager(make_settings(tmp_path), db, "real")


# ------------------------------------------------------------------ locked-in losses


def leftover_dust_result():
    """Bought 100 @ 0.60, the next leg failed, recovery sold 96 back @ 0.30 and 4 shares (below
    the minimum order size) were left: a 31.2 USDC guaranteed loss with holdings remaining."""
    fills = [Fill("A-N", Side.BUY, 0.60, 100, 0.0), Fill("A-N", Side.SELL, 0.30, 96, 0.0)]
    return ExecutionResult(ExecutionStatus.PARTIAL, fills, 60.0, 60.0 - 28.8, guaranteed_payout=0.0)


def test_leftover_dust_does_not_hide_an_unwind_loss(tmp_path, db):
    s = make_settings(tmp_path, max_cost_per_trade_usd=100, max_total_exposure_usd=1000)
    s.execution.paper_starting_balance_usd = 1000.0
    rm = RiskManager(s, db, "paper")
    r = leftover_dust_result()
    rm.on_execution(r)
    # the guaranteed result -31.2 is far below -max_unwind_loss_usd (0.5): trading stops at once
    assert s.kill_switch_active()
    assert "max_unwind_loss_usd" in s.kill_switch_path.read_text()
    # and the position that carries the loss keeps today's loss above the limit
    db.open_position(Position(relationship_id="r", mode="paper", holdings=net_holdings(r),
                              entry_cost=r.actual_cost, guaranteed_payout=r.guaranteed_payout,
                              opened_at=utc_now_iso()))
    assert rm.daily_loss() == pytest.approx(31.2)
    s.kill_switch_path.unlink()  # a human deleting the switch does not reset the limit...
    d = rm.entry_budget()
    assert not d.ok and "daily loss" in d.reason
    assert not s.kill_switch_active()  # ...and the switch stays deleted, so exits can close it


def test_partial_executions_trip_the_kill_switch(tmp_path, db):
    s = make_settings(tmp_path)
    rm = RiskManager(s, db, "paper")
    r = ExecutionResult(ExecutionStatus.PARTIAL, [Fill("A-N", Side.BUY, 0.50, 10, 0.0)], 5.0, 5.0, 0.0)
    rm.on_execution(r)  # leg 1 filled, leg 2 failed, recovery held: worst case -5
    assert s.kill_switch_active()
    assert not rm.entry_budget().ok


def test_small_locked_in_shortfalls_accumulate_to_the_daily_limit(tmp_path, db):
    s = make_settings(tmp_path, max_open_positions=20, max_total_exposure_usd=1000, max_cost_per_trade_usd=100)
    s.execution.paper_starting_balance_usd = 1000.0
    rm = RiskManager(s, db, "paper")
    for i in range(8):  # each 0.4 short: under max_unwind_loss (0.5), but 3.2 in total >= 3
        r = ExecutionResult(ExecutionStatus.PARTIAL, [Fill("A-N", Side.BUY, 0.5, 10, 0.0)], 5.0, 5.0, 4.6)
        rm.on_execution(r)
        assert not s.kill_switch_active(), i
        db.open_position(Position(relationship_id=f"r{i}", mode="paper", holdings={"A-N": 10.0}, entry_cost=5.0,
                                  guaranteed_payout=4.6, opened_at=utc_now_iso()))
    assert rm.daily_loss() == pytest.approx(3.2)
    d = rm.entry_budget()
    assert not d.ok and "daily loss" in d.reason and not s.kill_switch_active()


def test_open_shortfall_is_per_mode_and_ignores_surpluses(tmp_path, db):
    rm = RiskManager(make_settings(tmp_path), db, "paper")
    db.open_position(Position(relationship_id="a", mode="paper", holdings={"A-N": 5.0}, entry_cost=5.0,
                              guaranteed_payout=4.0, opened_at=utc_now_iso()))  # 1 short
    db.open_position(Position(relationship_id="b", mode="paper", holdings={"A-N": 5.0}, entry_cost=5.0,
                              guaranteed_payout=9.0, opened_at=utc_now_iso()))  # locked-in gain: no offset
    db.open_position(Position(relationship_id="c", mode="other", holdings={"A-N": 5.0}, entry_cost=5.0,
                              guaranteed_payout=0.0, opened_at=utc_now_iso()))  # another mode's row
    assert rm.open_shortfall() == pytest.approx(1.0)


def test_state_unknown_execution_trips_the_kill_switch(tmp_path, db):
    s = make_settings(tmp_path)
    rm = RiskManager(s, db, "paper")
    r = ExecutionResult(ExecutionStatus.FAILED, [], 5.0, 0.0, 0.0, state_unknown=True)
    rm.on_execution(r)
    assert s.kill_switch_active()
    assert "order state unknown" in s.kill_switch_path.read_text()
