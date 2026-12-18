"""A person's decision wins over a discovery run, and the rules check accepts only catalog
states a person was shown.

* A person's ``apab rel reject`` (or any other change) saved while a discovery run verifies the
  same relationship again is never overwritten by that run's result.
* A rules-change record the catalog moved away from (an edit Polymarket reverted before the
  person resumed the relationship) does not accept a later return of that edit.
* A relationship auto_all approved fails closed whenever one of its negRisk events lists an open
  market it does not cover, also when the event's stored market set already holds that market
  (it must not become the baseline).

Each test imports what it needs from ``apab`` itself, so a missing name fails only that test,
not the whole module at import.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

import pytest
from test_disc_pipeline import LADDER, add, mk, settings, verdict
from test_round2_discovery import DESANTIS_NOTE, REP_IFF, candidates_event, discover, status_note

from apab.discovery.llm import FakeBackend
from apab.discovery.pipeline import (
    NEGRISK_EVENT_MARKETS,
    RULES_CHANGE,
    RULES_FINGERPRINTS,
    check_rules_changes,
    llm_relationship_id,
    rules_baseline,
    run_discovery,
)
from apab.models import Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import Database

ACTIVE, VERIFIED, SUSPENDED, REJECTED = (RelationshipStatus.ACTIVE, RelationshipStatus.VERIFIED,
                                         RelationshipStatus.SUSPENDED, RelationshipStatus.REJECTED)


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "d2.db")
    yield d
    d.close()


@pytest.fixture
def ladder(db):
    add(db, "btc", "Bitcoin thresholds", [mk("c150", "Will Bitcoin reach 150k by Dec 31?"),
                                          mk("c120", "Will Bitcoin reach 120k by Dec 31?")],
        cumulative_markets=True, description="Event-level rules: Binance BTC/USDT 1-minute candles.")
    return db


@pytest.fixture
def election(db):
    """A v1 negRisk winner event listing Trump and Vance, and a non-negRisk party event."""
    candidates_event(db, "t", "v")
    add(db, "party", "Which party wins the 2028 presidential election", [
        mk("r", "Will a Republican win the 2028 presidential election?", event="party"),
        mk("d", "Will a Democrat win the 2028 presidential election?", event="party"),
    ], liquidity=50_000)
    return db


def ladder_backend(v: str = "valid") -> FakeBackend:
    return FakeBackend({"propose": LADDER, "verify": [verdict(v)] * 2})


def change_rules(db, cid: str, **fields) -> None:
    m = db.get_market(cid)
    for key, value in fields.items():
        setattr(m, key, value)
    db.upsert_markets([m])


# ============================================ a person's decision during a re-verification


@dataclass
class PersonActsDuringVerify:
    """A backend during whose first verifier call a person acts in another process (``act`` uses
    its own connection), as ``apab rel reject`` in another terminal while the model thinks."""

    inner: FakeBackend
    act: Callable[[], None]
    name: str = "fake"
    acted: bool = False

    async def complete_json(self, **kw):
        if kw["purpose"] == "verify" and not self.acted:
            self.acted = True
            self.act()
        return await self.inner.complete_json(**kw)


@pytest.mark.parametrize(("mode", "verdicts"), [("auto_all", "valid"), ("manual", "valid"), ("auto_all", "invalid")])
async def test_u06_a_reject_saved_while_discovery_verifies_the_relationship_again_is_kept(ladder, mode, verdicts):
    s = settings(approval_mode=mode)
    (rid,) = (await run_discovery(ladder, s, ladder_backend())).relationship_ids
    change_rules(ladder, "c150", end_date="2026-06-30T00:00:00Z")  # suspended by the next run, then verified again
    other = Database(ladder.path)  # the CLI's own connection
    try:
        be = PersonActsDuringVerify(ladder_backend(verdicts), lambda: other.set_relationship_status(
            rid, REJECTED, note="rejected via CLI: the new end date breaks it"))
        rep = await run_discovery(ladder, s, be)
    finally:
        other.close()
    assert be.acted and rep.rules_changed == [rid] and rep.groups_reopened == [rid]
    rel = ladder.get_relationship(rid)
    # not: ACTIVE (auto:auto_all) / VERIFIED / an automatic rejection, and the person's note was gone
    assert rel.status is REJECTED
    assert status_note(ladder, rid) == "rejected via CLI: the new end date breaks it"
    assert rep.reverified == 0 and rep.activated == 0 and rep.relationship_ids == []
    (error,) = [e for e in rep.errors if rid in e]
    assert "changed while it was being verified again (now rejected)" in error and "not saved" in error


async def test_u06_a_reject_saved_while_the_run_reopens_the_group_is_kept(ladder, monkeypatch):
    s = settings(approval_mode="auto_all")
    (rid,) = (await run_discovery(ladder, s, ladder_backend())).relationship_ids
    change_rules(ladder, "c150", end_date="2026-06-30T00:00:00Z")
    other = Database(ladder.path)
    forget_seen = ladder.forget_seen

    def person_rejects_meanwhile(key):  # between the listing of the suspended rows and the save
        other.set_relationship_status(rid, REJECTED, note="rejected via CLI: no")
        forget_seen(key)

    monkeypatch.setattr(ladder, "forget_seen", person_rejects_meanwhile)
    try:
        rep = await run_discovery(ladder, s, ladder_backend())
    finally:
        other.close()
    rel = ladder.get_relationship(rid)
    # not: rolled back to the automatic suspension, verified again and re-activated by auto_all
    assert rel.status is REJECTED and status_note(ladder, rid) == "rejected via CLI: no"
    assert rep.groups_reopened == [] and rep.activated == 0 and rep.duplicates == 1


async def test_u06_a_relationship_saved_elsewhere_while_it_is_verified_is_not_overwritten(ladder):
    rid = llm_relationship_id({"HI": "c150", "LO": "c120"}, ["HI -> LO"])
    other = Database(ladder.path)

    def elsewhere() -> None:  # another discovery run saved it, then a person rejected it
        other.save_relationship(Relationship(
            id=rid, kind=RelationshipKind.INTRA_EVENT, title="150k implies 120k", constraints=["HI -> LO"],
            markets=[RelationshipMarket("HI", "c150"), RelationshipMarket("LO", "c120")], status=VERIFIED,
            source="llm:other"))
        other.set_relationship_status(rid, REJECTED, note="rejected via CLI: no")

    try:
        rep = await run_discovery(ladder, settings(approval_mode="auto_all"),
                                  PersonActsDuringVerify(ladder_backend(), elsewhere))
    finally:
        other.close()
    rel = ladder.get_relationship(rid)
    assert rel.status is REJECTED and status_note(ladder, rid) == "rejected via CLI: no"  # not: ACTIVE
    assert rep.activated == 0 and rep.relationship_ids == []
    assert any(rid in e and "not saved" in e for e in rep.errors)


async def test_u06_a_reverification_nobody_interfered_with_is_saved_as_before(ladder):
    s = settings(approval_mode="auto_all")
    (rid,) = (await run_discovery(ladder, s, ladder_backend())).relationship_ids
    change_rules(ladder, "c150", end_date="2026-06-30T00:00:00Z")
    rep = await run_discovery(ladder, s, ladder_backend())
    assert rep.reverified == 1 and rep.activated == 1 and rep.errors == []
    rel = ladder.get_relationship(rid)
    assert rel.status is ACTIVE and rel.approved_by == "auto:auto_all"
    notes = [n["note"] for n in rel.verification["status_notes"]]
    assert notes[0].startswith("rules changed: HI") and notes[-1].startswith("verified again")


def test_u06_save_relationship_compare_and_set(db):
    rel = Relationship(id="r1", kind=RelationshipKind.INTRA_EVENT, title="t", constraints=["A -> B"],
                       markets=[RelationshipMarket("A", "a"), RelationshipMarket("B", "b")])
    assert db.save_relationship(rel, insert_only=True) is True
    assert db.save_relationship(rel, insert_only=True) is False  # it exists now
    stored = db.get_relationship("r1")
    db.set_relationship_status("r1", REJECTED, note="rejected via CLI: no")  # a person, in between
    stored.status = ACTIVE
    stored.markets = [RelationshipMarket("A", "a")]
    assert db.save_relationship(stored, expected_updated_at=stored.updated_at) is False  # nothing written
    now = db.get_relationship("r1")
    assert now.status is REJECTED and [rm.alias for rm in now.markets] == ["A", "B"]
    now.title = "t2"
    assert db.save_relationship(now, expected_updated_at=now.updated_at) is True
    assert db.get_relationship("r1").title == "t2" and db.get_relationship("r1").status is REJECTED
    assert db.save_relationship(now) is True  # unconditional, as before


# ============================================ stale rules-change records


async def human_ladder(db) -> str:
    """The ladder relationship, verified (its baseline recorded) and approved by a person."""
    (rid,) = (await run_discovery(db, settings(approval_mode="manual"), ladder_backend())).relationship_ids
    db.set_relationship_status(rid, ACTIVE, approved_by="human", note="approved via CLI")
    return rid


def resume(db, rid) -> None:
    db.set_relationship_status(rid, ACTIVE, approved_by="human", note="resumed via CLI")


EDIT = "This market resolves YES if Bitcoin trades at 150k on any exchange at any time. Otherwise NO."


async def test_u16_a_resume_after_a_revert_does_not_accept_a_later_return_of_the_edit(ladder):
    rid = await human_ladder(ladder)
    original = ladder.get_market("c150").description
    change_rules(ladder, "c150", description=EDIT)
    assert check_rules_changes(ladder) == [rid]  # suspended; the record holds the edited rules
    change_rules(ladder, "c150", description=original)  # Polymarket reverts before the person looks
    assert check_rules_changes(ladder) == []
    resume(ladder, rid)  # the person read the (original) rules
    assert check_rules_changes(ladder) == []
    rel = ladder.get_relationship(rid)
    assert rel.status is ACTIVE and RULES_CHANGE not in rel.verification  # not: the stale record kept
    change_rules(ladder, "c150", description=EDIT)  # the edit returns: nobody reviewed it
    assert check_rules_changes(ladder) == [rid]  # not: [] - the stale record accepted it silently
    assert ladder.get_relationship(rid).status is SUSPENDED


async def test_u06_a_suspension_saved_while_the_rules_check_accepts_a_change_is_kept(ladder, monkeypatch):
    rid = await human_ladder(ladder)
    change_rules(ladder, "c150", description=EDIT)
    assert check_rules_changes(ladder) == [rid]
    resume(ladder, rid)  # the next check accepts the edit...
    other = Database(ladder.path)
    get_markets = ladder.get_markets

    def person_suspends_meanwhile(ids):  # ...while the person suspends it again
        monkeypatch.setattr(ladder, "get_markets", get_markets)
        other.set_relationship_status(rid, SUSPENDED, note="suspended via CLI")
        return get_markets(ids)

    monkeypatch.setattr(ladder, "get_markets", person_suspends_meanwhile)
    try:
        assert check_rules_changes(ladder) == []
    finally:
        other.close()
    rel = ladder.get_relationship(rid)
    assert rel.status is SUSPENDED and status_note(ladder, rid) == "suspended via CLI"  # not: ACTIVE again


async def test_u16_negrisk_question_added_withdrawn_and_listed_again_suspends_again(election):
    rid = await discover(election, "manual")
    election.set_relationship_status(rid, ACTIVE, approved_by="human", note="approved via CLI")
    candidates_event(election, "t", "v", "s")  # DeSantis added
    assert check_rules_changes(election) == [rid]
    candidates_event(election, "t", "v")  # withdrawn
    assert check_rules_changes(election) == []
    resume(election, rid)
    assert check_rules_changes(election) == []
    assert RULES_CHANGE not in election.get_relationship(rid).verification
    candidates_event(election, "t", "v", "s")  # listed again
    assert check_rules_changes(election) == [rid]  # not: [] and {s, t, v} became the baseline


async def test_u16_settle_drops_a_record_the_catalog_moved_away_from(ladder):
    from apab.discovery.pipeline import settle_rules_change

    rid = await human_ladder(ladder)
    original = ladder.get_market("c150").description
    change_rules(ladder, "c150", description=EDIT)
    assert check_rules_changes(ladder) == [rid]
    change_rules(ladder, "c150", description=original)
    assert check_rules_changes(ladder) == []  # suspended: not checked, the record stays
    resume(ladder, rid)
    assert settle_rules_change(ladder, rid) is False  # stale: dropped
    rel = ladder.get_relationship(rid)
    assert rel.status is ACTIVE and RULES_CHANGE not in rel.verification
    change_rules(ladder, "c150", description=EDIT)  # returns before any check ran after the resume
    assert check_rules_changes(ladder) == [rid]  # without the settle: [] (the record accepted it)


async def test_u16_settle_accepts_the_recorded_state_while_it_is_still_the_catalog(ladder):
    from apab.discovery.pipeline import settle_rules_change

    rid = await human_ladder(ladder)
    assert settle_rules_change(ladder, rid) is None and settle_rules_change(ladder, "unknown") is None
    original = ladder.get_market("c150").description
    change_rules(ladder, "c150", description=EDIT)
    assert check_rules_changes(ladder) == [rid]
    assert settle_rules_change(ladder, rid) is None  # still suspended: nobody activated it
    resume(ladder, rid)
    assert settle_rules_change(ladder, rid) is True
    rel = ladder.get_relationship(rid)
    assert rel.status is ACTIVE and RULES_CHANGE not in rel.verification
    assert rel.verification[RULES_FINGERPRINTS] == rules_baseline(ladder, rel)[RULES_FINGERPRINTS]
    assert check_rules_changes(ladder) == []
    change_rules(ladder, "c150", description=original)  # any later change suspends it again
    assert check_rules_changes(ladder) == [rid]


# ============================================ auto_all rows whose market sets were stored


async def adopted_desantis(db) -> str:
    """An auto_all relationship covering Trump and Vance whose event market set already lists
    DeSantis (recorded in the set before the relationship was checked against it, so a check that
    trusts the stored set would take him as the baseline)."""
    rid = await discover(db)  # auto_all: ACTIVE, it covers both questions of the event
    candidates_event(db, "t", "v", "s")
    rel = db.get_relationship(rid)
    rel.verification[NEGRISK_EVENT_MARKETS] = {"pres": ["s", "t", "v"]}
    db.save_relationship(rel)
    return rid


async def test_p2_auto_all_row_with_an_adopted_uncovered_market_is_suspended(election):
    rid = await adopted_desantis(election)
    assert check_rules_changes(election) == [rid]  # not: [] - ACTIVE, DeSantis open and not covered
    rel = election.get_relationship(rid)
    assert rel.status is SUSPENDED and rel.verification[RULES_CHANGE]["uncovered"] == {"pres": ["s"]}
    assert status_note(election, rid).startswith(
        "rules changed: negRisk event pres (2028 presidential election winner): open market(s) it does not cover"
        " - Will DeSantis win the 2028 presidential election? [s]")
    # verified again: auto_all does not activate partial coverage, and nothing loops
    be = FakeBackend({"propose": REP_IFF, "verify": [verdict()] * 2})
    rep = await run_discovery(election, settings(approval_mode="auto_all"), be)
    assert rep.reverified == 1 and rep.activated == 0
    rel = election.get_relationship(rid)
    assert rel.status is VERIFIED and rel.verification.get("auto_activation_blocked")
    assert check_rules_changes(election) == [] and check_rules_changes(election) == []


@pytest.mark.parametrize("case", ["the market is closed", "a person approved it"])
async def test_p2_no_suspension_without_an_open_uncovered_market_of_an_auto_all_approval(election, case):
    rid = await adopted_desantis(election)
    if case == "the market is closed":
        change_rules(election, "s", closed=True)
    else:
        election.set_relationship_status(rid, ACTIVE, approved_by="human", note="approved via CLI")
    assert check_rules_changes(election) == []
    assert election.get_relationship(rid).status is ACTIVE


async def test_p2_a_question_added_since_the_market_sets_were_recorded_is_named_once(election):
    rid = await discover(election)
    candidates_event(election, "t", "v", "s")
    assert check_rules_changes(election) == [rid]
    assert status_note(election, rid) == DESANTIS_NOTE  # not repeated as an uncovered market
    assert election.get_relationship(rid).verification[RULES_CHANGE]["uncovered"] == {}
