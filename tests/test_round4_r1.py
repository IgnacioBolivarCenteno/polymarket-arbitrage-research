"""The report counts execution (unwind) losses, an un-appendable journal stops trading, and
only one monitor runs per data directory.

* An execution unwound at a loss opens no position, so a report of the realised P&L of positions
  alone would miss its loss (kept by the risk manager) in the P&L, the wins/losses and the window
  status. ``apab report`` shows unwind losses, net P&L and the paper balance, and an executed
  window's execution status.
* A journal file that cannot be appended to (root-owned after a ``sudo`` run, immutable) must not
  silently disable the write-ahead journal. The monitor's start check names it; a booking whose
  write-ahead line fails stops trading (kill switch) once it is recorded.
* Two monitors on one data directory would both trade the same opportunity. The monitor holds
  an exclusive ``flock`` on ``<data_dir>/monitor.lock`` while it runs; a second one refuses.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from test_cli import ENV
from test_e2e import (
    FakeFeed,
    FakePolymarket,
    make_settings,
    monitor_for,
    open_db,
    seed,
    wait_until,
    write_config,
)
from test_round3_runtime import Recorder
from typer.testing import CliRunner

import apab.cli as cli
import apab.monitor as monitor_mod
from apab.execution.risk import RiskManager
from apab.models import (
    ExecutionResult,
    ExecutionStatus,
    Fill,
    Opportunity,
    Position,
    PositionStatus,
    Settlement,
    Side,
)
from apab.monitor import build_report
from apab.storage.db import Database, utc_now_iso
from apab.storage.journal import EXECUTION_JOURNAL_FILENAME, ExecutionJournal

# ============================================================== the report's net P&L


def unwound() -> ExecutionResult:
    """Leg 1 bought, leg 2 failed, leg 1 sold back: no position, a loss of 0.20."""
    fills = [Fill("t1", Side.BUY, 0.60, 10.0, 0.0, "b1", 1), Fill("t1", Side.SELL, 0.58, 10.0, 0.0, "s1", 2)]
    return ExecutionResult(ExecutionStatus.UNWOUND, fills, 12.0, 0.2, 0.0)


def opportunity(rid: str = "r") -> Opportunity:
    return Opportunity(relationship_id=rid, legs=[], total_cost=12.0, guaranteed_payout=13.0, guaranteed_profit=1.0,
                       roi=1 / 12, max_payout=13.0, settlement=Settlement.RESOLUTION, resolution_deadline=None,
                       detected_mono=0.0, detected_ms=0, max_book_age_ms=0.0)


def book_unwind(settings, db: Database) -> None:
    """What the monitor does with an unwound execution: its row, the risk manager's loss."""
    window = db.open_opportunity_window(opportunity())
    db.record_execution("r", "paper", unwound(), opportunity_id=window)
    RiskManager(settings, db, "paper").on_execution(unwound())
    db.close_opportunity_window(window, "executed", str(ExecutionStatus.UNWOUND))


def book_win(db: Database) -> None:
    pid = db.open_position(Position("r", "paper", {"t2": 6.0}, 5.0, 6.0, utc_now_iso()))
    db.close_position(pid, 6.0, "resolved")  # a basket that resolved at +1


def test_report_subtracts_unwind_losses_from_the_net_pnl(tmp_path):
    settings = make_settings(tmp_path)
    db = open_db(settings.general.db_path)
    book_unwind(settings, db)
    row = build_report(db)["positions"]["paper"]  # not: KeyError (only positions made rows)
    assert row["execution_losses"] == pytest.approx(0.2) and row["losing_executions"] == 1
    assert row["realized_pnl"] == 0.0 and row["net_pnl"] == pytest.approx(-0.2)
    book_win(db)
    rep = build_report(db, settings=settings)
    row = rep["positions"]["paper"]
    assert (row["closed"], row["wins"], row["losses"], row["losing_executions"]) == (1, 1, 0, 1)
    assert row["realized_pnl"] == pytest.approx(1.0)  # not: the only P&L figure (+1.00)
    assert row["net_pnl"] == pytest.approx(0.8)
    assert row["paper_balance"] == pytest.approx(RiskManager(settings, db, "paper").paper_balance())
    assert row["paper_balance"] == pytest.approx(100.8)
    (window,) = rep["opportunities"]["best"]
    assert (window["status"], window["note"]) == ("executed", "unwound")


def test_apab_report_prints_unwind_losses_net_pnl_and_the_paper_balance(tmp_path):
    settings = make_settings(tmp_path)
    cfg = write_config(settings, tmp_path / "config.toml")
    db = Database(settings.general.db_path)
    book_unwind(settings, db)
    book_win(db)
    db.close()
    res = CliRunner().invoke(cli.app, ["--config", str(cfg), "report"], env=ENV)
    assert res.exit_code == 0, res.output
    out = " ".join(res.output.split())
    assert "unwind losses" in out and "net P&L" in out  # not: 'realized P&L +1.0000' was the only total
    assert "+1.0000" in out and " 0.2000 " in out and "+0.8000" in out  # realized, unwind losses, net
    assert "wins/losses" in out and " 1/1 " in out  # the unwound execution counts as a loss
    assert "executed (unwound)" in out  # not: 'executed'
    assert "paper balance: 100.8000" in out


# ============================================================== an un-appendable journal


@pytest.fixture
def unappendable():
    """Make an existing file impossible to append to (permission bits; for root, which ignores
    them, the immutable attribute) while its directory stays writable."""
    made: list[Path] = []

    def make(path: Path) -> None:
        path.chmod(0o444)
        made.append(path)
        try:
            with path.open("a"):
                pass
        except PermissionError:
            return  # not root: the permission bits are enough
        if shutil.which("chattr") is None or subprocess.run(["chattr", "+i", str(path)], capture_output=True).returncode:
            pytest.skip("cannot make a file un-appendable for root on this filesystem")

    yield make
    for path in made:
        if shutil.which("chattr") is not None:
            subprocess.run(["chattr", "-i", str(path)], capture_output=True)
        path.chmod(0o644)


def broken_journal(settings, unappendable) -> Path:
    path = settings.data_path / EXECUTION_JOURNAL_FILENAME
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("")  # readable (nothing unconfirmed), but no line can be added
    unappendable(path)
    return path


def test_the_start_check_names_a_journal_that_cannot_be_appended(tmp_path, unappendable):
    settings, _db, _ = seed(tmp_path)
    assert monitor_mod.journal_unwritable(settings) is None  # no journal yet
    journal = broken_journal(settings, unappendable)
    assert monitor_mod.kill_switch_unwritable(settings) is None  # the directory itself is writable
    assert monitor_mod.journal_unwritable(settings).startswith(f"the execution journal {journal} cannot be appended")


async def test_a_booking_without_its_write_ahead_line_stops_trading_once_recorded(tmp_path, caplog, unappendable):
    """Paper: the start only warns; the first execution is booked in full (its fills are real),
    then the kill switch stops trading - a crash before a booking reaches the database would
    otherwise lose it with nothing left for the next start to find."""
    settings, db, (rel,) = seed(tmp_path)  # the planted NO-basket arbitrage, paper mode
    journal = broken_journal(settings, unappendable)
    gw = Recorder()
    mon, _ = monitor_for(settings, db, FakePolymarket(), gateway=gw)
    caplog.set_level(logging.INFO)
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(settings.kill_switch_active)  # not: never - only an ERROR log per booking
        (row,) = db.list_executions()
        (pos,) = db.list_positions(mode="paper")  # booked in full all the same
        assert pos.status is PositionStatus.OPEN and pos.execution_id == row["id"]
        kill = settings.kill_switch_path.read_text()
        assert f"execution {row['id']} on {rel.id}" in kill and f"execution journal {journal}" in kill
        buys = [o for o in gw.orders if o[0] == "BUY"]
        await asyncio.sleep(0.1)  # several evaluations and reviews: the arbitrage is still there
        assert [o for o in gw.orders if o[0] == "BUY"] == buys and len(db.list_executions()) == 1
        assert journal.read_text() == ""
    finally:
        mon.stop()
        await asyncio.wait_for(task, 5)
    assert "will ask for a reconciliation" not in caplog.text  # not: claimed although nothing was journaled
    assert "cannot be appended to" in caplog.text  # the start warned


def test_the_journal_counts_write_ahead_lines_it_could_not_write(tmp_path, unappendable):
    path = tmp_path / EXECUTION_JOURNAL_FILENAME
    journal = ExecutionJournal(path)
    journal.append({"event": "pending", "key": "k1", "mode": "paper"})
    assert journal.unappendable() is None and journal.pending_failures == 0
    unappendable(path)
    assert "cannot be appended to" in journal.unappendable()
    with pytest.raises(OSError):
        journal.append({"event": "recorded", "key": "k1", "mode": "paper"})
    assert journal.pending_failures == 0  # only a missing write-ahead line leaves a booking unprotected
    with pytest.raises(OSError):
        journal.append({"event": "pending", "key": "k2", "mode": "paper"})
    assert journal.pending_failures == 1 and journal.last_error is not None
    assert [e["key"] for e in journal.unconfirmed()] == ["k1"]
    assert ExecutionJournal(tmp_path / "missing.jsonl").unappendable() is None  # its directory decides


# ============================================================== one monitor per data dir


async def test_a_second_monitor_on_the_same_data_dir_refuses_to_start(tmp_path):
    settings, db, (rel,) = seed(tmp_path)  # the planted NO-basket arbitrage, paper mode
    first_gw, second_gw = Recorder(), Recorder()
    first, _ = monitor_for(settings, db, FakePolymarket(), gateway=first_gw)
    second, second_feeds = monitor_for(settings, open_db(settings.general.db_path), FakePolymarket(),
                                       gateway=second_gw)
    journal = ExecutionJournal(settings.data_path / EXECUTION_JOURNAL_FILENAME)

    def recorded() -> bool:  # the first execution is in the database and a new window is open (cooldown)
        statuses = [w["status"] for w in db.list_opportunities()]
        return "executed" in statuses and "open" in statuses and not journal.unconfirmed()

    task = asyncio.create_task(first.run(duration_s=10))
    try:
        await wait_until(recorded)
        (window,) = [w["id"] for w in db.list_opportunities(status="open")]
        (outcome,) = await asyncio.wait_for(asyncio.gather(second.run(duration_s=0.3), return_exceptions=True), 5)
        assert second_gw.orders == [] and len(db.list_executions()) == 1  # not: the same basket bought twice
        assert isinstance(outcome, monitor_mod.MonitorAlreadyRunning), outcome
        assert f"pid {os.getpid()}" in str(outcome) and str(settings.data_path / "monitor.lock") in str(outcome)
        assert second_feeds == [] and second.gateway is None  # refused before anything started
        assert [w["id"] for w in db.list_opportunities(status="open")] == [window]  # the first's window
        assert not settings.kill_switch_active() and not task.done()
    finally:
        first.stop()
        await asyncio.wait_for(task, 5)
    third, _ = monitor_for(settings, db, FakePolymarket(), gateway=Recorder())
    await asyncio.wait_for(third.run(duration_s=0.05), 5)  # the lock went with the first run


def test_apab_monitor_exits_with_a_message_while_another_monitor_runs(tmp_path, monkeypatch):
    fake = FakePolymarket()
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", fake.transport())
    monkeypatch.setattr(cli, "CLIENT_KWARGS", {"max_attempts": 1})
    monkeypatch.setattr(cli, "FEED_FACTORY", lambda store, on_event: FakeFeed(store, on_event, {}))
    settings = make_settings(tmp_path)
    cfg = write_config(settings, tmp_path / "config.toml")
    held = monitor_mod.MonitorLock(settings.data_path / monitor_mod.MONITOR_LOCK_FILENAME)
    held.acquire()
    try:
        res = CliRunner().invoke(cli.app, ["--config", str(cfg), "monitor", "--duration", "0.2"], env=ENV)
    finally:
        held.release()
    out = " ".join(res.output.split())
    assert res.exit_code == 1, out  # not: 0, a second monitor ran
    assert "another apab monitor" in out and f"pid {os.getpid()}" in out
    res = CliRunner().invoke(cli.app, ["--config", str(cfg), "monitor", "--duration", "0.2"], env=ENV)
    assert res.exit_code == 0, res.output


CHILD = """
import sys, time
from apab.monitor import MonitorLock
MonitorLock(sys.argv[1]).acquire()
print("locked", flush=True)
time.sleep(60)
"""


def test_the_lock_of_a_killed_monitor_never_blocks_a_restart(tmp_path):
    path = tmp_path / "data" / "monitor.lock"
    child = subprocess.Popen([sys.executable, "-c", CHILD, str(path)], stdout=subprocess.PIPE, text=True)
    try:
        assert child.stdout.readline().strip() == "locked"
        with pytest.raises(monitor_mod.MonitorAlreadyRunning, match=f"pid {child.pid}"):
            monitor_mod.MonitorLock(path).acquire()  # another process holds it
    finally:
        child.kill()  # SIGKILL: no clean-up runs
        child.wait(5)
        child.stdout.close()
    lock = monitor_mod.MonitorLock(path)
    lock.acquire()  # the kernel released the dead process's lock
    assert path.read_text().strip() == str(os.getpid())
    lock.release()


async def test_a_lock_file_that_cannot_be_opened_only_warns(tmp_path, caplog, unappendable):
    settings, db, _ = seed(tmp_path)
    lock = settings.data_path / monitor_mod.MONITOR_LOCK_FILENAME
    lock.write_text("")
    unappendable(lock)  # e.g. root-owned after a `sudo apab monitor`; the directory stays writable
    mon, feeds = monitor_for(settings, db, FakePolymarket(), gateway=Recorder())
    with caplog.at_level(logging.WARNING):
        await asyncio.wait_for(mon.run(duration_s=0.05), 5)
    assert "nothing stops a second monitor" in caplog.text and len(feeds) == 1
