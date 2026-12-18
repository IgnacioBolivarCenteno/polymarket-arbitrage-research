"""Discovery rules checks. A question added to a negRisk event after a
relationship was verified suspends it - the market set of every negRisk event a relationship has
members of is part of what ``check_rules_changes`` compares, and the exhaustiveness check runs
again on the current catalog. An LLM relationship saved before rules
fingerprints were recorded fails closed instead of adopting the current (possibly changed) rules."""

from __future__ import annotations

import pytest
from test_disc_pipeline import (
    LADDER,
    add,
    clarify,
    legacy_relationship,
    mk,
    proposal,
    settings,
    v2_set,
    verdict,
    verify_calls,
)

from apab.discovery.llm import FakeBackend
from apab.discovery.pipeline import (
    ACCEPTED_PROBLEMS,
    AUTOMATION,
    NEGRISK_EVENT_MARKETS,
    RULES_CHANGE,
    RULES_FINGERPRINTS,
    RULES_UNKNOWN_NOTE,
    check_rules_changes,
    rules_baseline,
    rules_changes,
    run_discovery,
)
from apab.models import Event, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import Database, utc_now_iso

ACTIVE, VERIFIED, SUSPENDED = RelationshipStatus.ACTIVE, RelationshipStatus.VERIFIED, RelationshipStatus.SUSPENDED


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "disc.db")
    yield d
    d.close()


@pytest.fixture
def ladder(db):
    add(db, "btc", "Bitcoin thresholds", [mk("c150", "Will Bitcoin reach 150k by Dec 31?"),
                                          mk("c120", "Will Bitcoin reach 120k by Dec 31?")],
        cumulative_markets=True, description="Event-level rules: Binance BTC/USDT 1-minute candles.")
    return db


def status_note(db, rid) -> str:
    return db.get_relationship(rid).verification["status_notes"][-1]["note"]


def strip(db, rid, *keys):
    """Make a saved relationship look like a row written by an older version (without ``keys``)."""
    rel = db.get_relationship(rid)
    for key in keys:
        rel.verification.pop(key, None)
    db.save_relationship(rel)


# ====================================================================== questions added later

NAMES = {"t": "Trump", "v": "Vance", "s": "DeSantis", "n": "Haley"}


def candidate(cid):
    return mk(cid, f"Will {NAMES[cid]} win the 2028 presidential election?", event="pres", neg_risk=True,
              group_item_title=NAMES[cid])


def candidates_event(db, *cids):
    """The v1 negRisk winner event as a catalog sync stores it when it lists exactly ``cids`` (the
    event description stays the same when Polymarket adds a question)."""
    add(db, "pres", "2028 presidential election winner", [candidate(c) for c in cids], neg_risk=True,
        liquidity=90_000, description="Resolves to the candidate who wins the 2028 presidential election.")


@pytest.fixture
def election(db):
    """A negRisk winner event listing only Trump and Vance, and a non-negRisk party event."""
    candidates_event(db, "t", "v")
    add(db, "party", "Which party wins the 2028 presidential election", [
        mk("r", "Will a Republican win the 2028 presidential election?", event="party"),
        mk("d", "Will a Democrat win the 2028 presidential election?", event="party"),
    ], liquidity=50_000)
    return db


REP_IFF = proposal([("Republican", "REP"), ("Trump win", "TRUMP"), ("Vance win", "VANCE")],
                   ["REP <-> (TRUMP or VANCE)"], title="a Republican wins iff Trump or Vance does")
DESANTIS_NOTE = ("rules changed: negRisk event pres (2028 presidential election winner): new market(s) "
                 "Will DeSantis win the 2028 presidential election? [s]")


async def discover(db, mode="auto_all"):
    be = FakeBackend({"propose": REP_IFF, "verify": [verdict()] * 2})
    (rid,) = (await run_discovery(db, settings(approval_mode=mode), be)).relationship_ids
    return rid


@pytest.mark.parametrize(("mode", "status"), [("auto_all", ACTIVE), ("manual", VERIFIED)])
async def test_question_added_to_a_covered_negrisk_event_suspends_the_relationship(election, mode, status):
    rid = await discover(election, mode)
    rel = election.get_relationship(rid)
    assert rel.status is status  # auto_all: it covered every question of the event when it was verified
    assert check_rules_changes(election) == []
    candidates_event(election, "t", "v", "s")  # Polymarket adds DeSantis; nothing else changes
    assert check_rules_changes(election) == [rid]  # not: [] - it stayed tradeable and paid 0 if DeSantis won
    rel = election.get_relationship(rid)
    assert rel.status is SUSPENDED and status_note(election, rid) == DESANTIS_NOTE
    assert rel.verification["status_notes"][-1]["by"] == AUTOMATION
    change = rel.verification[RULES_CHANGE]
    assert change["events"] == {"pres": {"added": ["s"], "removed": []}} and change["aliases"] == []
    assert change[NEGRISK_EVENT_MARKETS] == {"pres": ["s", "t", "v"]}
    assert rel.verification[NEGRISK_EVENT_MARKETS] == {"pres": ["t", "v"]}  # the baseline stays as verified
    assert check_rules_changes(election) == []  # already suspended


async def test_the_monitors_read_only_dry_run_sees_the_same_suspension(election):
    rid = await discover(election)
    candidates_event(election, "t", "v", "s")
    assert rules_changes(election) == {rid: DESANTIS_NOTE}  # what the monitor keeps out while it cannot save
    assert election.get_relationship(rid).status is ACTIVE  # ...and writes nothing
    assert check_rules_changes(election) == [rid]


async def test_resume_accepts_the_new_market_set_and_later_questions_suspend_again(election):
    rid = await discover(election)
    candidates_event(election, "t", "v", "s")
    check_rules_changes(election)
    election.set_relationship_status(rid, ACTIVE, approved_by="human", note="resumed via CLI")
    assert check_rules_changes(election) == []  # the person saw the new market and resumed it
    rel = election.get_relationship(rid)
    assert rel.status is ACTIVE and RULES_CHANGE not in rel.verification
    assert rel.verification[NEGRISK_EVENT_MARKETS] == {"pres": ["s", "t", "v"]}
    clarify(election, "s", closed=True)  # a listed question resolving is no membership change
    candidates_event(election, "v", "t", "s")  # neither is the listing's order
    assert check_rules_changes(election) == []
    candidates_event(election, "t", "v", "s", "n")
    assert check_rules_changes(election) == [rid]
    assert status_note(election, rid).endswith("new market(s) Will Haley win the 2028 presidential election? [n]")


async def test_resume_before_another_question_is_added_is_not_an_acknowledgement(election):
    rid = await discover(election)
    candidates_event(election, "t", "v", "s")
    check_rules_changes(election)
    candidates_event(election, "t", "v", "s", "n")  # another question while it is suspended
    election.set_relationship_status(rid, ACTIVE, approved_by="human")
    assert check_rules_changes(election) == [rid]
    assert status_note(election, rid).endswith("new market(s) Will Haley win the 2028 presidential election? [n], "
                                               "Will DeSantis win the 2028 presidential election? [s]")


async def test_rediscovery_verifies_it_again_and_auto_all_then_waits_for_a_person(election):
    rid = await discover(election)
    candidates_event(election, "t", "v", "s")
    check_rules_changes(election)
    be = FakeBackend({"propose": REP_IFF, "verify": [verdict()] * 2})
    rep = await run_discovery(election, settings(approval_mode="auto_all"), be)  # the group now has DeSantis
    assert rep.reverified == 1 and rep.duplicates == 0 and len(verify_calls(be)) == 2
    assert "DeSantis" in verify_calls(be)[0]["prompt"]  # the verifiers see the new candidate
    rel = election.get_relationship(rid)
    assert rel.status is VERIFIED and rel.approved_by is None  # no longer covers the event: a person decides
    assert any("negRisk members of event(s) pres" in b for b in rel.verification["auto_activation_blocked"])
    assert rel.verification[NEGRISK_EVENT_MARKETS] == {"pres": ["s", "t", "v"]}
    assert RULES_CHANGE not in rel.verification
    assert rel.verification["status_notes"][-1]["note"] == (
        "verified again after the markets of its negRisk event(s) changed (was suspended)")


async def test_relationships_saved_without_market_sets_get_them_recorded(election):
    rid = await discover(election)
    strip(election, rid, NEGRISK_EVENT_MARKETS)  # verified by the previous version
    assert check_rules_changes(election) == []  # recorded, not suspended
    rel = election.get_relationship(rid)
    assert rel.status is ACTIVE and rel.verification[NEGRISK_EVENT_MARKETS] == {"pres": ["t", "v"]}
    candidates_event(election, "t", "v", "s")
    assert check_rules_changes(election) == [rid]


def v2_relationship(db):
    """An LLM relationship over a complete Protocol-V2 outcome set (real conditions plus Other)."""
    ms = v2_set()
    db.upsert_events([Event("V", "V", "Who wins", neg_risk=True, protocol_version="v2",
                            market_condition_ids=tuple(ms))])
    db.upsert_markets(ms.values())
    rel = Relationship("llm-v2", RelationshipKind.INTRA_EVENT, "exactly one outcome wins",
                       [RelationshipMarket(a, c) for a, c in (("A", "v0"), ("B", "v1"), ("OTHER", "v2"))],
                       ["exactly_one(A, B, OTHER)"], status=ACTIVE, source="llm:test", approved_by="human",
                       approved_at=utc_now_iso())
    rel.verification.update(rules_baseline(db, rel))
    db.save_relationship(rel)
    return rel


def test_the_exhaustiveness_check_runs_again_on_the_current_catalog(db):
    v2_relationship(db)
    assert check_rules_changes(db) == []  # exactly one of the complete v2 set wins
    other = db.get_market("v2")
    other.is_other = False  # the catalog no longer marks the synthetic Other (rules text unchanged)
    db.upsert_markets([other])
    assert check_rules_changes(db) == ["llm-v2"]
    note = status_note(db, "llm-v2")
    assert note.startswith("rules changed: constraints claim that at least one of A, B, OTHER (negRisk event V) "
                           "resolves YES")
    (problem,) = db.get_relationship("llm-v2").verification[RULES_CHANGE]["problems"]
    db.set_relationship_status("llm-v2", ACTIVE, approved_by="human", note="resumed via CLI")
    assert check_rules_changes(db) == [] and check_rules_changes(db) == []  # accepted once, not a loop
    rel = db.get_relationship("llm-v2")
    assert rel.status is ACTIVE and rel.verification[ACCEPTED_PROBLEMS] == [problem]


def test_a_question_added_to_a_complete_v2_set_is_both_a_new_market_and_a_broken_claim(db):
    v2_relationship(db)
    ev = db.get_event("V")
    extra = v2_set()["v1"]
    extra.condition_id, extra.question, extra.yes_token_id, extra.no_token_id = "v9", "Will C win?", "9y", "9n"
    ev.market_condition_ids = (*ev.market_condition_ids, "v9")
    db.upsert_markets([extra])
    db.upsert_events([ev])
    assert check_rules_changes(db) == ["llm-v2"]
    change = db.get_relationship("llm-v2").verification[RULES_CHANGE]
    assert change["events"] == {"V": {"added": ["v9"], "removed": []}} and len(change["problems"]) == 1
    assert "new market(s) Will C win? [v9]; constraints claim that at least one of A, B, OTHER" in status_note(
        db, "llm-v2")


# ====================================================================== legacy rows


async def test_legacy_relationship_whose_rules_changed_before_the_first_check_is_suspended(ladder):
    be = FakeBackend({"propose": LADDER, "verify": [verdict(), verdict()]})
    (rid,) = (await run_discovery(ladder, settings(approval_mode="auto_all"), be)).relationship_ids
    strip(ladder, rid, RULES_FINGERPRINTS, NEGRISK_EVENT_MARKETS)  # saved before fingerprints existed
    clarify(ladder, "c150", description="CLARIFICATION: resolves YES if Bitcoin reaches 150k on Binance by Dec 31 "
                                        "2027.", end_date="2027-12-31T00:00:00Z")
    assert check_rules_changes(ladder) == [rid]  # not: [] - the changed rules became its baseline, still ACTIVE
    rel = ladder.get_relationship(rid)
    assert rel.status is SUSPENDED and rel.verification["status_notes"][-1]["by"] == AUTOMATION
    note = status_note(ladder, rid)
    assert note.startswith(f"{RULES_UNKNOWN_NOTE}: ") and "verify it again" in note and "rel resume" in note
    recorded = {k: rel.verification[k] for k in (RULES_FINGERPRINTS, NEGRISK_EVENT_MARKETS)}
    assert recorded == rules_baseline(ladder, rel)  # what the catalog says now
    assert rel.verification[RULES_CHANGE]["note"] == note


@pytest.mark.parametrize("status", [RelationshipStatus.PROPOSED, VERIFIED, ACTIVE])
def test_every_non_final_legacy_llm_relationship_fails_closed(ladder, status):
    legacy_relationship(ladder, status)
    assert check_rules_changes(ladder) == ["llm-legacy"]
    assert ladder.get_relationship("llm-legacy").status is SUSPENDED


def test_legacy_relationships_not_made_by_the_llm_pipeline_only_get_their_baseline(ladder):
    legacy_relationship(ladder, source="test")
    assert check_rules_changes(ladder) == []
    rel = ladder.get_relationship("llm-legacy")
    assert rel.status is ACTIVE and set(rel.verification[RULES_FINGERPRINTS]) == {"c150", "c120"}
    assert rel.verification[NEGRISK_EVENT_MARKETS] == {}


def test_reapproving_a_legacy_relationship_accepts_the_recorded_rules(ladder):
    legacy_relationship(ladder)
    check_rules_changes(ladder)
    ladder.set_relationship_status("llm-legacy", ACTIVE, approved_by="human", note="resumed via CLI")
    assert check_rules_changes(ladder) == [] and check_rules_changes(ladder) == []
    rel = ladder.get_relationship("llm-legacy")
    assert rel.status is ACTIVE and RULES_CHANGE not in rel.verification
    clarify(ladder, "c150", end_date="2027-03-31T00:00:00Z")
    assert check_rules_changes(ladder) == ["llm-legacy"]
    assert status_note(ladder, "llm-legacy") == "rules changed: HI"


def test_rules_changed_while_a_legacy_relationship_was_suspended_suspend_it_again(ladder):
    legacy_relationship(ladder)
    check_rules_changes(ladder)
    clarify(ladder, "c120", end_date="2027-03-31T00:00:00Z")  # before the person looked at it
    ladder.set_relationship_status("llm-legacy", ACTIVE, approved_by="human")
    assert check_rules_changes(ladder) == ["llm-legacy"]
    assert status_note(ladder, "llm-legacy") == "rules changed: LO"


async def test_rediscovery_verifies_a_legacy_relationship_again(ladder):
    be = FakeBackend({"propose": LADDER, "verify": [verdict(), verdict()]})
    (rid,) = (await run_discovery(ladder, settings(approval_mode="auto_all"), be)).relationship_ids
    strip(ladder, rid, RULES_FINGERPRINTS, NEGRISK_EVENT_MARKETS)
    ladder.conn.execute("DELETE FROM discovery_seen")  # its group comes round again
    be2 = FakeBackend({"propose": LADDER, "verify": [verdict(), verdict()]})
    rep = await run_discovery(ladder, settings(approval_mode="auto_all"), be2)
    assert rep.rules_changed == [rid] and rep.reverified == 1 and len(verify_calls(be2)) == 2  # not: a duplicate
    rel = ladder.get_relationship(rid)
    assert rel.status is ACTIVE and rel.approved_by == "auto:auto_all" and RULES_CHANGE not in rel.verification
    notes = [n["note"] for n in rel.verification["status_notes"]]
    assert notes[0].startswith(RULES_UNKNOWN_NOTE)
    assert notes[-1] == "verified again after it was suspended until checked again (was suspended)"


# ====================================================================== records of the previous version


def as_previous_version_record(db, rid):
    """Strip a suspension record down to what the previous version wrote (at, aliases, fingerprints)."""
    rel = db.get_relationship(rid)
    record = rel.verification[RULES_CHANGE]
    rel.verification[RULES_CHANGE] = {k: record[k] for k in ("at", "aliases", "fingerprints")}
    db.save_relationship(rel)


def test_resuming_a_suspension_of_the_previous_version_still_accepts_it(ladder):
    rel = legacy_relationship(ladder)
    rel.verification.update(rules_baseline(ladder, rel))
    ladder.save_relationship(rel)
    clarify(ladder, "c150", end_date="2027-03-31T00:00:00Z")
    assert check_rules_changes(ladder) == ["llm-legacy"]
    as_previous_version_record(ladder, "llm-legacy")
    ladder.set_relationship_status("llm-legacy", ACTIVE, approved_by="human", note="resumed via CLI")
    assert check_rules_changes(ladder) == []
    rel = ladder.get_relationship("llm-legacy")
    assert rel.status is ACTIVE and RULES_CHANGE not in rel.verification
    assert ACCEPTED_PROBLEMS not in rel.verification


def test_a_previous_version_record_accepts_no_negrisk_problem_nobody_was_shown(db):
    v2_relationship(db)
    other = db.get_market("v2")
    other.is_other, other.description = False, "Clarified: resolves YES if no named candidate wins."
    db.upsert_markets([other])
    assert check_rules_changes(db) == ["llm-v2"]
    as_previous_version_record(db, "llm-v2")  # its note named the changed alias only, not the problem
    db.set_relationship_status("llm-v2", ACTIVE, approved_by="human", note="resumed via CLI")
    assert check_rules_changes(db) == ["llm-v2"]
    assert "constraints claim that at least one of A, B, OTHER" in status_note(db, "llm-v2")
    db.set_relationship_status("llm-v2", ACTIVE, approved_by="human", note="resumed via CLI")  # seen now
    assert check_rules_changes(db) == []
