"""The monitor: a status changed by another process stops entries at once, a resolution
shortfall is caught while the kill switch exists and its removal books what waited at once, the
status says entries are refused while trading is halted, clarifications are refreshed at every
(re)load and a failed refresh keeps the relationship out of trading, and the outcomes of a
position's unheld markets are learned for its early exits."""

from __future__ import annotations

import asyncio
import sqlite3
import time

import httpx
import pytest
from test_e2e import _OPEN_DBS, FakePolymarket, book_table, cid, monitor_for, open_db, seed, token, wait_until
from test_integration_wiring import exclusive_pair

from apab.models import Position, PositionStatus, RelationshipStatus
from apab.storage.db import utc_now_iso

ACTIVE, SUSPENDED = RelationshipStatus.ACTIVE, RelationshipStatus.SUSPENDED
NO_ARB = book_table({"A": ([(0.40, 50)], [(0.42, 100)]), "B": ([(0.40, 50)], [(0.42, 100)]),
                     "C": ([(0.05, 50)], [(0.33, 100)])})
A_WINS = {cid("A"): (1.0, 0.0), cid("B"): (0.0, 1.0), cid("C"): (0.0, 1.0)}
NOTE = "Candidate A also counts as winning if the result is certified after a recount."


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN_DBS:
        _OPEN_DBS.pop().close()


class Clarified(FakePolymarket):
    """FakePolymarket plus Gamma's ``/market-clarifications``: rows per Gamma market id (``mA``...),
    or an HTTP status to fail with; a market without an entry has none (``[]``)."""

    def __init__(self, books=None):
        super().__init__(books)
        self.clarifications: dict[str, list[dict] | int] = {}

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/market-clarifications":
            self.calls.append(f"{request.method} {request.url.host}{request.url.path}")
            rows = self.clarifications.get(request.url.params["market_id"], [])
            if isinstance(rows, int):
                return httpx.Response(rows, json={"error": "x"})
            return httpx.Response(200, json=rows)
        return super().handle(request)


def clarification(market_id: str, content: str = NOTE) -> dict:
    return {"id": 7, "marketId": market_id, "content": content, "state": "success",
            "createdAt": "2026-11-05T12:00:00Z"}


def clarification_calls(fake: FakePolymarket) -> int:
    return sum(c.endswith("/market-clarifications") for c in fake.calls)


def gamma_calls(fake: FakePolymarket) -> int:
    return sum(c.endswith("/markets/keyset") for c in fake.calls)


async def stop(mon, task) -> None:
    mon.stop()
    await asyncio.wait_for(task, 5)


# ======================================================================== a status changed by another process


async def _arbitrage_appears(mon, feeds) -> None:
    opps = mon.stats.opportunities
    for t, (bids, asks) in book_table().items():  # the planted NO-basket arbitrage
        feeds[0].push(t, bids, asks)
    await wait_until(lambda: mon.stats.opportunities > opps)
    await asyncio.sleep(0.1)


@pytest.mark.parametrize("status", [RelationshipStatus.SUSPENDED, RelationshipStatus.REJECTED])
async def test_u08_a_status_changed_by_another_process_stops_entries_before_the_next_reload(tmp_path, status):
    settings, db, (rel,) = seed(tmp_path, cooldown=0.0)
    mon, feeds = monitor_for(settings, db, FakePolymarket(NO_ARB), books=NO_ARB)  # periodic reload: 1000 s
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(lambda: mon.trading_ids == {rel.id})
        # `apab rel suspend|reject` (or a catalog sync's rules check) on its own connection
        open_db(settings.general.db_path).set_relationship_status(rel.id, status, note=f"{status} via CLI")
        await _arbitrage_appears(mon, feeds)
        assert db.list_executions() == [] and db.list_positions(mode="paper") == []  # not: executed
        assert rel.id not in mon.trading_ids and mon.stats.status_changes == 1
        await wait_until(lambda: mon.stats.reloads >= 1)  # the reload it woke rebuilds the rest at once
        assert rel.id not in mon.trading_ids and rel.id not in mon.evaluators
    finally:
        await stop(mon, task)


async def test_u08_an_active_relationship_is_still_entered(tmp_path):
    settings, db, (rel,) = seed(tmp_path, cooldown=0.0)
    mon, feeds = monitor_for(settings, db, FakePolymarket(NO_ARB), books=NO_ARB)
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(lambda: mon.trading_ids == {rel.id})
        await _arbitrage_appears(mon, feeds)
        executed = [e["relationship_id"] for e in db.list_executions()]
        assert executed and set(executed) == {rel.id} and mon.stats.status_changes == 0
    finally:
        await stop(mon, task)


async def test_u08_a_status_that_cannot_be_read_fails_closed(tmp_path, monkeypatch):
    settings, db, (rel,) = seed(tmp_path, cooldown=0.0)
    mon, feeds = monitor_for(settings, db, FakePolymarket(NO_ARB), books=NO_ARB)
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(lambda: mon.trading_ids == {rel.id})

        def locked(rid):
            raise sqlite3.OperationalError("database is locked")

        monkeypatch.setattr(db, "get_relationship", locked)
        await _arbitrage_appears(mon, feeds)
        assert db.list_executions() == []  # not: executed without knowing the status
        assert mon.stats.reloads == 0 and rel.id in mon.trading_ids  # skipped only: no reload storm
        monkeypatch.undo()  # readable again: entered at the next evaluation
        mon._mark_dirty([rel.id])
        await wait_until(lambda: db.list_executions() != [])
    finally:
        await stop(mon, task)


# ======================================================================== a resolution shortfall under the kill switch


def short_basket(db, rel_id: str) -> int:
    """NO A + NO B, 10 each: guaranteed 10 (one of them must lose)."""
    return db.open_position(Position(rel_id, "paper", {token(f"{x}-NO"): 10.0 for x in "AB"}, 9.0, 10.0,
                                     utc_now_iso()))


def full_basket(db, rel_id: str) -> int:
    """NO A, B and C, 10 each: guaranteed 20."""
    return db.open_position(Position(rel_id, "paper", {token(f"{x}-NO"): 10.0 for x in "ABC"}, 19.0, 20.0,
                                     utc_now_iso()))


def killed(settings, text: str = "human: checking something else\n") -> None:
    settings.data_path.mkdir(parents=True, exist_ok=True)
    settings.kill_switch_path.write_text(text)


async def test_v4_a_shortfall_seen_while_the_kill_switch_exists_suspends_and_is_written_to_it(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    pid = short_basket(db, rel.id)
    fake = FakePolymarket()
    fake.resolutions = {cid("A"): (1.0, 0.0), cid("B"): (1.0, 0.0)}  # both win: the basket pays 0 < 10
    settings.risk.daily_loss_limit_usd = 100.0  # booking the loss later must not trip the kill switch again
    killed(settings)
    mon, feeds = monitor_for(settings, db, fake, books={}, resolution_interval_s=1000)
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(lambda: feeds and feeds[0].assets)
        mon._on_feed_event({"event_type": "market_resolved", "market": cid("A"), "assets_ids": []})
        # not: it stayed ACTIVE and the kill switch never named the shortfall
        await wait_until(lambda: db.get_relationship(rel.id).status is SUSPENDED)
        text = settings.kill_switch_path.read_text()
        assert text.startswith("human: checking something else") and "below its guaranteed payout" in text
        assert db.get_position(pid).status is PositionStatus.OPEN  # nothing is booked while it exists
        assert mon.status()["resolutions_paused"].startswith("the kill switch exists")
        settings.kill_switch_path.unlink()  # the human has looked: the payout is booked at once
        await wait_until(lambda: db.get_position(pid).status is PositionStatus.CLOSED)
        assert db.get_position(pid).exit_value == pytest.approx(0.0)
        assert not settings.kill_switch_path.exists()  # reported once, not tripped again
        assert db.get_relationship(rel.id).status is SUSPENDED
    finally:
        await stop(mon, task)


async def test_v4_deleting_the_kill_switch_books_what_waited_at_once(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    pid = full_basket(db, rel.id)
    fake = FakePolymarket()
    fake.resolutions = dict(A_WINS)  # pays 20, as guaranteed
    killed(settings)
    mon, feeds = monitor_for(settings, db, fake, books={}, resolution_interval_s=1000)
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        # A is resolved on Gamma, so the startup check closes it and the feed never subscribes its
        # assets; waiting for the feed itself is enough
        await wait_until(lambda: feeds)
        mon._on_feed_event({"event_type": "market_resolved", "market": cid("A"), "assets_ids": []})
        await wait_until(lambda: mon._resolutions_paused is not None)
        await asyncio.sleep(0.1)
        assert db.get_position(pid).status is PositionStatus.OPEN
        settings.kill_switch_path.unlink()
        # not: nothing checked again until resolution_interval_s (here 1000 s) ran out
        await wait_until(lambda: db.get_position(pid).status is PositionStatus.CLOSED, timeout=2)
        assert db.get_position(pid).exit_value == pytest.approx(20.0)
        assert mon.status()["resolutions_paused"] is None
    finally:
        await stop(mon, task)


async def test_v4_nothing_is_asked_or_booked_while_trading_is_halted(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    pid = short_basket(db, rel.id)
    fake = FakePolymarket()
    fake.resolutions = {cid("A"): (1.0, 0.0), cid("B"): (1.0, 0.0)}
    mon, _ = monitor_for(settings, db, fake, books={})
    mon.positions.halted = "order state unknown during the early exit of position 9: reconcile its holdings"
    assert (await mon.check_resolutions())[0].startswith("resolution bookings paused: trading is halted")
    assert gamma_calls(fake) == 0 and db.get_relationship(rel.id).status is ACTIVE
    assert db.get_position(pid).status is PositionStatus.OPEN
    await mon.gamma.aclose()
    await mon.clob.aclose()


# ======================================================================== entries refused while halted


@pytest.mark.parametrize("halt", ["monitor", "positions", "risk"])
async def test_v5_the_status_says_entries_are_refused_while_trading_is_halted(tmp_path, halt):
    settings, db, _ = seed(tmp_path)
    mon, _ = monitor_for(settings, db, FakePolymarket(), books={})
    reason = "order state unknown during the early exit of position 3: reconcile"
    if halt == "monitor":
        mon._halted = reason
    elif halt == "positions":
        mon.positions.halted = reason
    else:
        mon.risk.halt_reason = reason
    assert mon.status()["entries_refused"] == f"trading halted for this run ({reason})"  # not: None
    line = mon.status_line()
    assert "kill=HALTED" in line and "entries=REFUSED (trading halted for this run" in line
    await mon.gamma.aclose()
    await mon.clob.aclose()


# ======================================================================== clarifications at every (re)load


def with_llm_pair(tmp_path):
    settings, db, (partition,) = seed(tmp_path)
    db.save_relationship(exclusive_pair(db))  # ACTIVE, over A and B, with its rules baseline
    return settings, db, partition


async def test_f0_a_clarification_posted_since_the_last_sync_suspends_at_the_next_reload(tmp_path):
    settings, db, partition = with_llm_pair(tmp_path)
    fake = Clarified()
    mon, _ = monitor_for(settings, db, fake)
    await mon.reload()
    assert mon.trading_ids == {partition.id, "llm-ab"} and clarification_calls(fake) == 2  # A and B only
    fake.clarifications["mA"] = [clarification("mA")]  # Polymarket posts a clarification on market A
    await mon.reload()
    assert mon.trading_ids == {partition.id}  # not: still traded until the next catalog sync
    stored = db.get_relationship("llm-ab")
    assert stored.status is SUSPENDED and stored.verification["status_notes"][-1]["note"] == "rules changed: A"
    assert db.get_market(cid("A")).clarifications == (f"2026-11-05: {NOTE}",)
    await mon.clob.aclose()
    await mon.gamma.aclose()


async def test_f0_a_failed_refresh_keeps_the_relationship_out_of_trading_until_one_succeeds(tmp_path):
    settings, db, partition = with_llm_pair(tmp_path)
    fake = Clarified()
    fake.clarifications["mA"] = 503
    mon, _ = monitor_for(settings, db, fake)
    await mon.reload()
    assert mon.trading_ids == {partition.id}  # not: traded although its rules are unknown
    assert mon.rules_excluded == {"llm-ab"} and mon.status()["rules_excluded"] == ["llm-ab"]
    assert set(mon.clarifications_failed) == {cid("A")} and mon.stats.clarification_failures == 1
    assert db.get_relationship("llm-ab").status is ACTIVE  # unknown is not changed: not suspended
    fake.clarifications["mA"] = []
    await mon.reload()
    assert mon.trading_ids == {partition.id, "llm-ab"} and mon.rules_excluded == set()
    assert mon.clarifications_failed == {}
    await mon.clob.aclose()
    await mon.gamma.aclose()


async def test_f0_the_monitor_refreshes_clarifications_before_its_first_load(tmp_path):
    settings, db, partition = with_llm_pair(tmp_path)
    fake = Clarified(NO_ARB)
    fake.clarifications["mB"] = [clarification("mB")]
    mon, feeds = monitor_for(settings, db, fake, books=NO_ARB)
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(lambda: feeds)
        assert mon.trading_ids == {partition.id}  # not: llm-ab traded from the start
        stored = db.get_relationship("llm-ab")
        assert stored.status is SUSPENDED and stored.verification["status_notes"][-1]["note"] == "rules changed: B"
    finally:
        await stop(mon, task)


async def test_f0_a_busy_database_fails_the_refresh_closed_and_quickly(tmp_path):
    settings, db, partition = with_llm_pair(tmp_path)
    fake = Clarified()
    fake.clarifications["mA"] = [clarification("mA")]
    mon, _ = monitor_for(settings, db, fake)
    other = open_db(settings.general.db_path)
    other.conn.execute("BEGIN IMMEDIATE")  # another process holds the write lock
    try:
        started = time.monotonic()
        await mon.reload()
        assert time.monotonic() - started < 3.0  # the store gives up after BOOKKEEPING_BUSY_MS, not 5 s
        assert "llm-ab" not in mon.trading_ids and cid("A") in mon.clarifications_failed
        assert db.get_market(cid("A")).clarifications == ()  # nothing stored
    finally:
        other.conn.rollback()
    await mon.reload()  # the lock is gone: stored, and the rules check suspends it
    assert mon.trading_ids == {partition.id} and db.get_relationship("llm-ab").status is SUSPENDED
    await mon.clob.aclose()
    await mon.gamma.aclose()


async def test_f0_negrisk_partitions_are_not_refreshed(tmp_path):
    settings, db, (partition,) = seed(tmp_path)
    fake = Clarified()
    fake.clarifications = {f"m{x}": 503 for x in "ABCD"}
    mon, _ = monitor_for(settings, db, fake)
    await mon.reload()
    assert mon.trading_ids == {partition.id} and clarification_calls(fake) == 0
    await mon.clob.aclose()
    await mon.gamma.aclose()


# ======================================================================== outcomes of a position's unheld markets


async def test_fu_m3_1_a_resolution_check_learns_the_outcomes_of_unheld_markets_from_one_request(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    pid = short_basket(db, rel.id)  # holds NO A + NO B; C and D are not held
    fake = FakePolymarket()
    fake.resolutions = {cid("C"): (0.0, 1.0)}  # C resolved NO: one of A, B, D must win now
    mon, _ = monitor_for(settings, db, fake, books={})
    await mon.check_resolutions()
    assert mon.positions.resolved_outcomes == {cid("C"): False}  # not: {} (only held markets were asked)
    assert gamma_calls(fake) == 1  # served from the prefetch
    assert db.get_position(pid).status is PositionStatus.OPEN
    await mon.gamma.aclose()
    await mon.clob.aclose()


async def test_fu_m3_2_outcomes_are_learned_at_startup_before_the_first_review(tmp_path):
    settings, db, (rel,) = seed(tmp_path, review=1000.0)
    short_basket(db, rel.id)
    fake = FakePolymarket()
    fake.resolutions = {cid("C"): (0.0, 1.0)}
    mon, feeds = monitor_for(settings, db, fake, books={}, resolution_interval_s=1000)
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(lambda: feeds)
        assert mon.positions.resolved_outcomes == {cid("C"): False}  # not: unknown for up to 600 s
        assert mon.stats.resolution_checks == 0  # not a resolution check
    finally:
        await stop(mon, task)


async def test_fu_m3_2_outcomes_are_not_asked_at_startup_while_trading_is_halted(tmp_path):
    settings, db, (rel,) = seed(tmp_path, review=1000.0)
    short_basket(db, rel.id)
    fake = FakePolymarket()
    mon, feeds = monitor_for(settings, db, fake, books={}, resolution_interval_s=1000)
    mon.risk.halt_reason = "an execution's hard stop: reconcile"
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(lambda: feeds)
        assert gamma_calls(fake) == 0
    finally:
        await stop(mon, task)


async def test_fu_m3_2_outcomes_are_learned_while_the_kill_switch_exists(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    pid = short_basket(db, rel.id)
    fake = FakePolymarket()
    fake.resolutions = {cid("C"): (0.0, 1.0)}
    killed(settings)
    mon, feeds = monitor_for(settings, db, fake, books={}, resolution_interval_s=1000)
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(lambda: feeds and feeds[0].assets)
        mon.positions.resolved_outcomes.clear()  # forget what the startup learned: the check must learn it
        mon._on_feed_event({"event_type": "market_resolved", "market": cid("C"), "assets_ids": []})
        await wait_until(lambda: mon.stats.resolution_checks >= 1)
        # Gamma is asked while the kill switch exists; otherwise the first review after it is
        # deleted would value the exit over every world
        await wait_until(lambda: mon.positions.resolved_outcomes == {cid("C"): False})
        assert db.get_position(pid).status is PositionStatus.OPEN and settings.kill_switch_path.exists()
    finally:
        await stop(mon, task)
