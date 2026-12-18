"""Monitor runtime and discovery: hard stops, the kill switch and the rules check.

* An execution's hard stop whose kill switch cannot be written (``RiskManager.halt_reason``) is
  still booked in full - the position is recorded - and then halts all trading in the monitor.
* The kill-switch write check probes the data directory without creating the kill switch.
* Resolution payouts are not booked while trading is halted or the kill switch exists (logged
  once), and are booked again once it is cleared.
* ``Monitor.status()`` / the status line say why the risk manager refuses new entries.
* ``pipeline.rules_changes``: the read-only rules check the monitor's dry run uses (it logs no
  suspension); the CLI prints each suspension's note.
* Rows saved before negRisk event market sets were recorded fail closed when auto_all approved
  them and they no longer cover their event.
* A relationship suspended by the rules check is proposed (and verified) again even when its
  candidate group's key did not change, once per suspension.

Some APIs are reached through their modules (``pipeline.rules_changes``, ...) so that a missing
one fails only the tests that use it, not the whole module at import.
"""

from __future__ import annotations

import asyncio
import errno
import json
import logging

import httpx
import pytest
from test_disc_pipeline import LADDER, add, mk, settings, verdict, verify_calls
from test_e2e import (
    _OPEN_DBS,
    NR_ID,
    FakePolymarket,
    book_table,
    cid,
    make_settings,
    monitor_for,
    open_db,
    raw_event,
    raw_market,
    seed,
    token,
    wait_until,
    write_config,
)
from test_integration_wiring import exclusive_pair
from test_round2_discovery import REP_IFF, candidates_event, discover, status_note, strip
from test_round2_runtime import change_rules_of_a, llm_relationship, lock_db, unwritable_data_dir
from typer.testing import CliRunner

import apab.cli as cli
import apab.discovery.pipeline as pipeline
import apab.monitor as monitor_mod
from apab.discovery.candidates import candidate_groups
from apab.discovery.llm import FakeBackend
from apab.discovery.pipeline import (
    NEGRISK_EVENT_MARKETS,
    RULES_CHANGE,
    RULES_FINGERPRINTS,
    check_rules_changes,
    rules_baseline,
    run_discovery,
)
from apab.execution.base import OrderStateUnknown
from apab.models import (
    ExecutionResult,
    ExecutionStatus,
    Fill,
    Opportunity,
    Position,
    PositionStatus,
    Relationship,
    RelationshipKind,
    RelationshipMarket,
    RelationshipStatus,
    Settlement,
    Side,
)
from apab.storage.db import Database, utc_now_iso

ACTIVE, VERIFIED, SUSPENDED = RelationshipStatus.ACTIVE, RelationshipStatus.VERIFIED, RelationshipStatus.SUSPENDED


@pytest.fixture(autouse=True)
def _close_dbs():
    yield
    while _OPEN_DBS:
        _OPEN_DBS.pop().close()


class Recorder:
    """Order gateway filling every order at its limit and recording it."""

    def __init__(self):
        self.orders: list[tuple[str, str]] = []

    async def buy_fok(self, token_id, limit_price, shares):
        self.orders.append(("BUY", token_id))
        return Fill(token_id, Side.BUY, limit_price, shares, 0.0, f"o{len(self.orders)}", 1)

    async def sell_fak(self, token_id, limit_price, shares):
        self.orders.append(("SELL", token_id))
        return Fill(token_id, Side.SELL, limit_price, shares, 0.0, f"o{len(self.orders)}", 1)


class FirstBuyThenUnknown(Recorder):
    """The first BUY fills at its limit; the fate of every later order is unknown."""

    def __init__(self):
        super().__init__()
        self.filled: dict[str, float] = {}

    async def buy_fok(self, token_id, limit_price, shares):
        if self.filled:
            self.orders.append(("BUY", token_id))
            raise OrderStateUnknown("connection reset after the order was sent")
        self.filled[token_id] = shares
        return await super().buy_fok(token_id, limit_price, shares)


def open_basket(db, rel_id: str, cost: float = 19.0, payout: float = 20.0) -> int:
    """An open paper position holding 10 NO shares of A, B and C."""
    return db.open_position(Position(rel_id, "paper", {token(f"{x}-NO"): 10.0 for x in "ABC"}, cost, payout,
                                     utc_now_iso()))


A_WINS = {cid("A"): (1.0, 0.0), cid("B"): (0.0, 1.0), cid("C"): (0.0, 1.0)}
RICH_NO_BIDS = book_table({x: ([(0.03, 100)], [(0.05, 100)]) for x in "ABC"})  # NO bids 0.95: exit, no entry


def gamma_calls(fake: FakePolymarket) -> int:
    return sum(c.endswith("/markets/keyset") for c in fake.calls)


# ======================================== a hard stop whose kill switch cannot be written


async def test_monitor_halts_all_trading_on_the_risk_managers_halt_reason(tmp_path):
    """RiskManager.halt_reason (a hard stop whose kill switch could not be written) stops entries,
    exits and resolution bookings like a kill switch, for the rest of the run."""
    settings, db, (rel,) = seed(tmp_path, review=0.02)
    pid = open_basket(db, rel.id)  # selling it at the 0.95 bids (28.5) beats holding it (20)
    fake = FakePolymarket()
    fake.resolutions = dict(A_WINS)
    gw = Recorder()
    mon, feeds = monitor_for(settings, db, fake, gateway=gw, books=RICH_NO_BIDS)
    reason = "order state unknown after execution (partial): reconcile holdings with the exchange"
    mon.risk.halt_reason = reason  # as RiskManager.trip_kill_switch sets it when the file cannot be written
    assert mon.halted == reason and mon.status()["halted"] == reason and "kill=HALTED" in mon.status_line()
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(lambda: mon.stats.evaluations > 0)
        await asyncio.sleep(0.15)  # several review intervals and resolution checks
        assert gw.orders == []  # not: the exit review sold the basket (the monitor ignored halt_reason)
        assert db.get_position(pid).status is PositionStatus.OPEN and gamma_calls(fake) == 0  # nor booked it
        for t, (bids, asks) in book_table().items():  # the planted NO-basket arbitrage appears
            feeds[0].push(t, bids, asks)
        opps = mon.stats.opportunities
        await wait_until(lambda: mon.stats.opportunities > opps)
        await asyncio.sleep(0.05)
        assert gw.orders == [] and db.list_executions() == []  # and no entry
    finally:
        mon.stop()
        await asyncio.wait_for(task, 5)


async def test_hard_stop_with_an_unwritable_kill_switch_is_booked_in_full_then_trading_stops(tmp_path):
    """The second leg's order state is unknown (a hard stop) and the kill switch cannot be
    written: the execution and the position of its known fill are recorded, then nothing else
    is sent - no entry, no exit of that naked leg."""
    settings, db, (rel,) = seed(tmp_path, review=0.02)  # the planted NO-basket arbitrage
    unwritable_data_dir(tmp_path, settings)  # before the monitor exists: its journal lives there too
    gw = FirstBuyThenUnknown()
    mon, _ = monitor_for(settings, db, FakePolymarket(), gateway=gw)
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        await wait_until(lambda: mon.halted is not None)  # not: never (the monitor ignored halt_reason)
        await asyncio.sleep(0.15)  # several review intervals: the naked leg would be sold if trading went on
        assert gw.orders[0] == ("BUY", next(iter(gw.filled))) and len(gw.orders) == 2
        (row,) = db.list_executions()
        assert row["status"] == str(ExecutionStatus.PARTIAL)
        (pos,) = db.list_positions(mode="paper")  # not: missing - the booking stopped at the kill switch
        assert pos.status is PositionStatus.OPEN and pos.holdings == gw.filled
        assert mon.stats.record_failures == 0 and not settings.kill_switch_active()
        assert "kill=HALTED" in mon.status_line()
    finally:
        mon.stop()
        await asyncio.wait_for(task, 5)


async def test_a_risk_manager_raising_for_its_kill_switch_does_not_cut_the_booking_short(tmp_path, monkeypatch):
    """Defence in depth for risk managers whose kill-switch write raises (one without halt_reason):
    the monitor books the position all the same and halts trading itself."""
    settings, db, (rel,) = seed(tmp_path)
    unwritable_data_dir(tmp_path, settings)
    mon, _ = monitor_for(settings, db, FakePolymarket(), books={})

    def read_only(*args):
        raise OSError(errno.EROFS, "Read-only file system")

    monkeypatch.setattr(mon.risk, "on_execution", read_only)
    monkeypatch.setattr(mon.risk, "trip_kill_switch", read_only)
    fill = Fill(token("A-NO"), Side.BUY, 0.6, 10.0, 0.0, "o1", 1)
    result = ExecutionResult(ExecutionStatus.PARTIAL, [fill], 19.0, 6.0, 0.0, state_unknown=True)
    opp = Opportunity(relationship_id=rel.id, legs=[], total_cost=19.0, guaranteed_payout=20.0,
                      guaranteed_profit=1.0, roi=1 / 19, max_payout=20.0, settlement=Settlement.RESOLUTION,
                      resolution_deadline=None, detected_mono=0.0, detected_ms=0, max_book_age_ms=0.0)
    assert await mon._record(monitor_mod._Recording(rel.id, opp, result, None, utc_now_iso()))  # not: False
    (pos,) = db.list_positions(mode="paper")
    assert pos.holdings == {token("A-NO"): 10.0} and mon.stats.record_failures == 0
    assert "kill switch could not be written" in mon.halted
    await mon.gamma.aclose()
    await mon.clob.aclose()


# ============================================ the kill-switch directory write check


def test_kill_switch_write_check_never_creates_the_kill_switch(tmp_path):
    settings = make_settings(tmp_path)
    assert monitor_mod.kill_switch_unwritable(settings) is None
    assert list(settings.data_path.iterdir()) == []  # the data dir was created; no probe, no KILL left
    (settings.data_path / "below").write_text("a file")
    settings.general.data_dir = str(settings.data_path / "below" / "data")
    assert "is not writable (NotADirectoryError" in monitor_mod.kill_switch_unwritable(settings)


# ============================================ resolution bookings wait while halted or killed


async def test_resolutions_wait_while_the_kill_switch_exists_and_are_booked_once_it_is_deleted(tmp_path, caplog):
    settings, db, (rel,) = seed(tmp_path)
    pid = open_basket(db, rel.id)
    fake = FakePolymarket()
    fake.resolutions = dict(A_WINS)
    settings.data_path.mkdir(parents=True, exist_ok=True)
    settings.kill_switch_path.write_text("human: an exit's order state is unknown, holdings may be wrong\n")
    mon, _ = monitor_for(settings, db, fake, books={})  # a resolution check every 20 ms
    checks: list[int] = []
    real = mon.check_resolutions

    async def counted():
        checks.append(1)
        return await real()

    mon.check_resolutions = counted
    task = asyncio.create_task(mon.run(duration_s=10))
    try:
        with caplog.at_level(logging.INFO, logger="apab.monitor"):
            await wait_until(lambda: len(checks) >= 5)
            assert db.get_position(pid).status is PositionStatus.OPEN  # not: closed at payout 20
            # Gamma is asked (a payout below the guaranteed one would still stop trading),
            # but nothing is booked
            assert gamma_calls(fake) > 0
            assert mon.status()["resolutions_paused"].startswith("the kill switch exists")
            settings.kill_switch_path.unlink()  # a human reconciled the holdings and cleared it
            await wait_until(lambda: db.get_position(pid).status is PositionStatus.CLOSED)
        assert db.get_position(pid).exit_value == pytest.approx(20.0)
        messages = [r.getMessage() for r in caplog.records]
        assert sum("resolution payouts are not booked while" in m for m in messages) == 1  # once, not per check
        assert sum("resolution payouts are booked again" in m for m in messages) == 1
        assert mon.status()["resolutions_paused"] is None
    finally:
        mon.stop()
        await asyncio.wait_for(task, 5)


@pytest.mark.parametrize("halt", ["monitor", "positions", "risk"])
async def test_resolutions_are_not_booked_while_trading_is_halted(tmp_path, halt):
    settings, db, (rel,) = seed(tmp_path)
    pid = open_basket(db, rel.id)
    fake = FakePolymarket()
    fake.resolutions = dict(A_WINS)
    mon, _ = monitor_for(settings, db, fake, books={})
    reason = "order state unknown during the early exit of position 9: reconcile its holdings"
    if halt == "monitor":
        mon._halted = reason
    elif halt == "positions":
        mon.positions.halted = reason
    else:
        mon.risk.halt_reason = reason
    assert await mon.check_resolutions() == [f"resolution bookings paused: trading is halted ({reason})"]
    assert db.get_position(pid).status is PositionStatus.OPEN and gamma_calls(fake) == 0  # not: booked
    await mon.gamma.aclose()
    await mon.clob.aclose()


# ============================================ the status says why entries are refused


async def test_status_says_why_the_risk_manager_refuses_entries(tmp_path):
    settings, db, (rel,) = seed(tmp_path)
    mon, _ = monitor_for(settings, db, FakePolymarket(), books={})
    assert mon.status()["entries_refused"] is None and "entries=ok" in mon.status_line()
    # a position whose worst case is 4 USDC below its cost: the daily loss limit (3) refuses
    # new entries - without a kill switch, so kill=off says nothing about it
    open_basket(db, rel.id, cost=10.0, payout=6.0)
    reason = mon.status()["entries_refused"]
    assert reason and "daily loss" in reason and reason == mon.risk.entry_budget().reason
    line = mon.status_line()
    assert f"entries=REFUSED ({reason})" in line and "kill=off" in line and not settings.kill_switch_active()
    await mon.gamma.aclose()
    await mon.clob.aclose()


# ============================================ the read-only rules check


@pytest.fixture
def ladder(tmp_path):
    db = Database(tmp_path / "disc.db")
    add(db, "btc", "Bitcoin thresholds", [mk("c150", "Will Bitcoin reach 150k by Dec 31?"),
                                          mk("c120", "Will Bitcoin reach 120k by Dec 31?")],
        cumulative_markets=True, description="Event-level rules: Binance BTC/USDT 1-minute candles.")
    yield db
    db.close()


def ladder_relationship(db, rid: str, *, source: str = "llm:x", baseline: bool = True) -> Relationship:
    rel = Relationship(rid, RelationshipKind.INTRA_EVENT, rid, [RelationshipMarket("HI", "c150"),
                                                                RelationshipMarket("LO", "c120")], ["HI -> LO"],
                       status=ACTIVE, source=source, approved_by="human", approved_at="2026-01-01T00:00:00Z")
    if baseline:
        rel.verification.update(rules_baseline(db, rel))
    db.save_relationship(rel)
    return rel


def test_rules_changes_says_what_the_check_would_suspend_without_writing_or_logging(ladder, caplog):
    ladder_relationship(ladder, "llm-checked")
    ladder_relationship(ladder, "llm-legacy", baseline=False)  # fails closed: rules never recorded
    ladder_relationship(ladder, "hand-made", source="test", baseline=False)  # only gets its baseline
    m = ladder.get_market("c150")
    m.end_date = "2027-06-30T00:00:00Z"  # a rules change
    ladder.upsert_markets([m])
    before = {r.id: (r.status, json.dumps(r.verification, sort_keys=True)) for r in ladder.list_relationships()}
    with caplog.at_level(logging.DEBUG, logger="apab.discovery.pipeline"):
        changes = pipeline.rules_changes(ladder)
    assert set(changes) == {"llm-checked", "llm-legacy"}
    assert changes["llm-checked"] == "rules changed: HI" and changes["llm-legacy"].startswith("rules not recorded: ")
    after = {r.id: (r.status, json.dumps(r.verification, sort_keys=True)) for r in ladder.list_relationships()}
    assert after == before and caplog.records == []  # nothing written (not even a baseline), nothing logged
    assert sorted(check_rules_changes(ladder)) == sorted(changes)  # the real check suspends exactly these...
    assert {rid: status_note(ladder, rid) for rid in changes} == changes  # ...with exactly these notes
    assert ladder.get_relationship("hand-made").verification[RULES_FINGERPRINTS]
    assert pipeline.rules_changes(ladder) == {}  # suspended: nothing left to suspend


async def test_monitor_dry_run_logs_no_suspension_and_names_the_change(tmp_path, caplog):
    settings, db, (partition,) = seed(tmp_path)
    rel = llm_relationship(db)
    mon, _ = monitor_for(settings, db, FakePolymarket())
    await mon.refresh_market_info()
    change_rules_of_a(db)
    other = lock_db(settings.general.db_path)  # the suspension cannot be saved
    try:
        with caplog.at_level(logging.INFO):
            mon.load_relationships()
    finally:
        other.execute("ROLLBACK")
        other.close()
    assert mon.rules_excluded == {rel.id} and db.get_relationship(rel.id).status is ACTIVE
    suspended = [r for r in caplog.records if r.name == "apab.discovery.pipeline" and "suspended" in r.getMessage()]
    assert suspended == []  # not: "relationship llm-ab ... suspended: ..." although nothing was saved
    (error,) = [r.getMessage() for r in caplog.records if "rules check NOT SAVED" in r.getMessage()]
    assert f"{rel.id} (rules changed: X)" in error
    await mon.gamma.aclose()
    await mon.clob.aclose()


# ============================================ the CLI says why each relationship was suspended


class GrowingEvent(FakePolymarket):
    """Gamma lists a fifth question (candidate E) in the negRisk event once ``grown`` is set."""

    grown = False

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/events/keyset" and self.grown:
            event = raw_event()
            extra = raw_market("C")
            extra.update(id="mE", question="Will candidate E win?", conditionId=cid("E"), slug="cand-e",
                         description="Resolves Yes if candidate E wins.", groupItemTitle="Eve",
                         questionID=NR_ID[:-2] + "04", clobTokenIds=json.dumps([token("E-YES"), token("E-NO")]))
            event["markets"].append(extra)
            return httpx.Response(200, json={"events": [event], "next_cursor": None})
        return super().handle(request)


def test_catalog_sync_and_resume_say_why_a_relationship_was_suspended(tmp_path, monkeypatch):
    fake = GrowingEvent()
    monkeypatch.setattr(cli, "HTTP_TRANSPORT", fake.transport())
    monkeypatch.setattr(cli, "CLIENT_KWARGS", {"max_attempts": 1})
    cfg = write_config(make_settings(tmp_path), tmp_path / "config.toml")
    runner = CliRunner()

    def apab(*args: str) -> str:
        res = runner.invoke(cli.app, ["--config", str(cfg), *args], env={"COLUMNS": "250"})
        assert res.exit_code == 0, res.output
        return " ".join(res.output.split())

    apab("init")
    apab("catalog", "sync")
    db = open_db(str(tmp_path / "data" / "apab.db"))
    db.save_relationship(exclusive_pair(db))  # an LLM relationship over A and B, verified against A..D
    assert "suspended: " not in apab("catalog", "sync")
    fake.grown = True  # Polymarket adds candidate E to the negRisk event: no alias changed its rules
    out = apab("catalog", "sync")
    note = f"rules changed: negRisk event E1 (Who will win?): new market(s) Will candidate E win? [{cid('E')}]"
    assert f"llm-ab: {note}" in out  # not: only the id, "suspended because the rules of their markets changed"
    out = apab("rel", "resume", "llm-ab")
    assert "llm-ab was suspended automatically" in out and note in out  # not: "the rules of some markets changed"
    assert "suspended: " not in apab("catalog", "sync")  # resumed: the person accepted the new market set
    assert db.get_relationship("llm-ab").status is ACTIVE


def test_rules_change_notes_show_relationships_verified_again_since(ladder):
    ladder_relationship(ladder, "llm-checked")
    m = ladder.get_market("c150")
    m.end_date = "2027-06-30T00:00:00Z"
    ladder.upsert_markets([m])
    (rid,) = check_rules_changes(ladder)
    assert cli.rules_change_notes(ladder, [rid]) == {rid: "rules changed: HI"}
    rel = ladder.get_relationship(rid)
    rel.verification.pop(RULES_CHANGE)  # verified again in place by the same discovery run
    rel.status = VERIFIED
    ladder.save_relationship(rel)
    assert cli.rules_change_notes(ladder, [rid, "gone"]) == {rid: "rules changed: HI - now verified",
                                                             "gone": "(no longer in the database)"}


# ============================================ rows saved before event market sets were recorded


@pytest.fixture
def election(tmp_path):
    """A v1 negRisk winner event listing Trump and Vance, and a non-negRisk party event."""
    db = Database(tmp_path / "election.db")
    candidates_event(db, "t", "v")
    add(db, "party", "Which party wins the 2028 presidential election", [
        mk("r", "Will a Republican win the 2028 presidential election?", event="party"),
        mk("d", "Will a Democrat win the 2028 presidential election?", event="party"),
    ], liquidity=50_000)
    yield db
    db.close()


async def test_auto_all_row_of_the_previous_version_that_no_longer_covers_its_event_is_suspended(election):
    rid = await discover(election)  # auto_all: ACTIVE, it covers both questions of the event
    assert election.get_relationship(rid).approved_by == "auto:auto_all"
    strip(election, rid, NEGRISK_EVENT_MARKETS)  # as the previous version saved it: fingerprints only
    candidates_event(election, "t", "v", "s")  # DeSantis was added before the upgrade
    assert check_rules_changes(election) == [rid]  # not: [] - DeSantis became its baseline, still ACTIVE
    rel = election.get_relationship(rid)
    assert rel.status is SUSPENDED and rel.verification[RULES_CHANGE]["uncovered"] == {"pres": ["s"]}
    note = status_note(election, rid)
    assert note.startswith("rules changed: negRisk event pres (2028 presidential election winner): open market(s)"
                           " it does not cover - Will DeSantis win the 2028 presidential election? [s]")
    assert rel.verification[NEGRISK_EVENT_MARKETS] == {"pres": ["s", "t", "v"]}  # recorded at last
    election.set_relationship_status(rid, ACTIVE, approved_by="human", note="resumed via CLI")
    assert check_rules_changes(election) == [] and check_rules_changes(election) == []  # accepted: no loop
    assert RULES_CHANGE not in election.get_relationship(rid).verification


@pytest.mark.parametrize("case", ["approved by a person", "still covers its event"])
async def test_other_rows_of_the_previous_version_only_get_their_market_sets_recorded(election, case):
    rid = await discover(election)
    strip(election, rid, NEGRISK_EVENT_MARKETS)
    if case == "approved by a person":
        election.set_relationship_status(rid, ACTIVE, approved_by="human", note="approved via CLI")
        candidates_event(election, "t", "v", "s")
    assert check_rules_changes(election) == []  # narrow: only auto_all approvals without full coverage fail closed
    rel = election.get_relationship(rid)
    expected = ["s", "t", "v"] if case == "approved by a person" else ["t", "v"]
    assert rel.status is ACTIVE and rel.verification[NEGRISK_EVENT_MARKETS] == {"pres": expected}


# ============================================ suspended relationships are proposed again

FIELD = ("Trump", "Vance", "Haley", "Rubio", "Cruz", "Youngkin", "Kemp", "Noem", "Ramaswamy", "Hawley", "Cotton",
         "Scott", "Burgum", "Pence", "Christie", "Hutchinson", "Sununu", "Abbott", "Carlson", "Bannon", "Gaetz",
         "DeSantis", "Kennedy")


def big_field(db, size: int) -> None:
    """The negRisk winner event with the first ``size`` candidates of FIELD (Gamma ids in creation
    order), next to the party event. With more than 20 candidates a two-event candidate group
    keeps only the first 20: a question added later falls outside it."""
    ms = [mk(f"p{i:02d}", f"Will {name} win the 2028 presidential election?", event="pres", neg_risk=True,
             group_item_title=name, market_id=str(i + 1)) for i, name in enumerate(FIELD[:size])]
    add(db, "pres", "2028 presidential election winner", ms, neg_risk=True, liquidity=90_000,
        description="Resolves to the candidate who wins the 2028 presidential election.")


@pytest.fixture
def capped(tmp_path):
    db = Database(tmp_path / "capped.db")
    big_field(db, 21)
    add(db, "party", "Which party wins the 2028 presidential election", [
        mk("r", "Will a Republican win the 2028 presidential election?", event="party"),
        mk("d", "Will a Democrat win the 2028 presidential election?", event="party"),
    ], liquidity=50_000)
    yield db
    db.close()


def proposer(*responses) -> FakeBackend:
    return FakeBackend({"propose": REP_IFF if not responses else list(responses), "verify": [verdict()] * 2})


NOTHING = {"relationships": [], "notes": "nothing here"}


async def test_relationship_suspended_for_a_question_outside_its_capped_group_is_verified_again(capped):
    rep = await run_discovery(capped, settings(approval_mode="manual"), proposer())
    (rid,) = rep.relationship_ids
    assert capped.get_relationship(rid).status is VERIFIED
    keys = {g.key for g in candidate_groups(capped, settings(), limit=10, include_seen=True)}
    big_field(capped, 22)  # Polymarket adds DeSantis; the capped group does not show him...
    assert {g.key for g in candidate_groups(capped, settings(), limit=10, include_seen=True)} == keys  # ...same key
    be = proposer()
    rep = await run_discovery(capped, settings(approval_mode="manual"), be)
    assert rep.rules_changed == [rid]  # suspended: its event lists a market it does not cover
    assert rep.reverified == 1 and len(verify_calls(be)) == 2  # not: 0 - its group was seen, it stayed suspended
    assert "DeSantis" in verify_calls(be)[0]["prompt"]  # the verifiers see the new question
    assert rep.groups_reopened == [rid]
    rel = capped.get_relationship(rid)
    assert rel.status is VERIFIED and RULES_CHANGE not in rel.verification
    assert "p21" in rel.verification[NEGRISK_EVENT_MARKETS]["pres"]  # checked against the new market set
    assert cli.rules_change_notes(capped, rep.rules_changed)[rid].endswith("- now verified")


async def test_a_suspended_relationships_group_is_analysed_again_only_once(capped):
    (rid,) = (await run_discovery(capped, settings(approval_mode="manual"), proposer())).relationship_ids
    big_field(capped, 22)
    rep = await run_discovery(capped, settings(approval_mode="manual"), proposer(NOTHING))  # not proposed again
    assert rep.groups_examined == 1 and rep.groups_reopened == [rid]  # not: 0 - the group's key had not changed
    assert capped.get_relationship(rid).status is SUSPENDED
    rep = await run_discovery(capped, settings(approval_mode="manual"), proposer(NOTHING))
    assert rep.groups_reopened == [] and rep.groups_examined == 0 and rep.llm_calls == 0  # not every run
    big_field(capped, 23)  # a new suspension after a person resumed it queues the group once more
    capped.set_relationship_status(rid, ACTIVE, approved_by="human", note="resumed via CLI")
    assert check_rules_changes(capped) == [rid]
    rep = await run_discovery(capped, settings(approval_mode="manual"), proposer())
    assert rep.groups_reopened == [rid] and rep.reverified == 1


async def test_a_persons_suspension_is_not_queued_again(election):
    rid = await discover(election)
    candidates_event(election, "t", "v", "s")
    assert check_rules_changes(election) == [rid]
    election.set_relationship_status(rid, ACTIVE, approved_by="human", note="resumed via CLI")
    election.set_relationship_status(rid, SUSPENDED, note="suspended via CLI")  # before any check ran
    rep = await run_discovery(election, settings(approval_mode="auto_all"), proposer())
    assert rep.groups_reopened == [] and election.get_relationship(rid).status is SUSPENDED


async def test_a_legacy_row_is_verified_again_without_clearing_the_seen_groups_by_hand(ladder):
    be = FakeBackend({"propose": LADDER, "verify": [verdict(), verdict()]})
    (rid,) = (await run_discovery(ladder, settings(approval_mode="auto_all"), be)).relationship_ids
    strip(ladder, rid, RULES_FINGERPRINTS, NEGRISK_EVENT_MARKETS)  # saved before fingerprints existed
    be2 = FakeBackend({"propose": LADDER, "verify": [verdict(), verdict()]})
    rep = await run_discovery(ladder, settings(approval_mode="auto_all"), be2)
    assert rep.rules_changed == [rid]
    assert rep.reverified == 1 and len(verify_calls(be2)) == 2  # not: 0 - its unchanged group was seen
    assert rep.groups_reopened == [rid] and ladder.get_relationship(rid).status is ACTIVE
