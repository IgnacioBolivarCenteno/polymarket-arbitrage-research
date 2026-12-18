"""NegRisk partition lifecycles: a person's SUSPENDED / REJECTED hold survives new questions and
constraint changes, and a partition retired only because its event dropped out of a catalog
listing gets its status and approval back."""

import pytest

from apab.config import Settings
from apab.discovery.negrisk import CATALOG_RETIRE_NOTE, RETIRED_FROM, build_negrisk_relationships
from apab.models import Event, Market, RelationshipStatus
from apab.storage.db import Database

NR_ID = "0xabc"


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "nr.db")
    yield d
    d.close()


def settings(mode="manual"):
    s = Settings()
    s.discovery.approval_mode = mode
    return s


def mk(i, **kw):
    kw.setdefault("neg_risk", True)
    kw.setdefault("neg_risk_market_id", NR_ID)
    return Market(condition_id=f"c{i}", question=f"Will candidate {i} win?", yes_token_id=f"y{i}",
                  no_token_id=f"n{i}", event_id="E", group_item_title=f"Cand {i}", question_id=f"q{i}", **kw)


def put_event(db, markets, closed=False, **kw):
    kw.setdefault("neg_risk", True)
    kw.setdefault("neg_risk_market_id", NR_ID)
    db.upsert_events([Event("E", "e", "Who wins", closed=closed, market_condition_ids=tuple(m.condition_id for m in markets),
                            **kw)])
    for m in markets:
        m.closed = closed
    db.upsert_markets(markets)


def build(db, mode="manual"):
    (rel,) = build_negrisk_relationships(db, settings(mode))
    return db.get_relationship(rel.id)


# ----------------------------------------------------------------------------- a person's hold


@pytest.mark.parametrize("hold", [RelationshipStatus.SUSPENDED, RelationshipStatus.REJECTED])
def test_new_question_does_not_undo_a_human_hold(db, hold):
    put_event(db, [mk(i) for i in range(3)])
    r1 = build(db, "auto_negrisk")
    assert r1.status is RelationshipStatus.ACTIVE
    db.set_relationship_status(r1.id, hold, note="human: rules dispute, do not trade")
    put_event(db, [mk(i) for i in range(4)])  # Polymarket appends a question
    r2 = build(db, "auto_negrisk")
    assert r2.id != r1.id
    assert r2.status is hold and r2.approved_by is None and r2.approved_at is None
    notes = [n["note"] for n in r2.verification["status_notes"]]
    assert notes[0] == "human: rules dispute, do not trade" and notes[-1].startswith(f"inherited from {r1.id}")
    old = db.get_relationship(r1.id)
    assert old.status is (RelationshipStatus.RETIRED if hold is RelationshipStatus.SUSPENDED else hold)
    # running again changes nothing
    assert build(db, "auto_negrisk").status is hold


def test_a_later_human_approval_supersedes_an_older_hold(db):
    put_event(db, [mk(i) for i in range(3)])
    r1 = build(db, "auto_negrisk")
    db.set_relationship_status(r1.id, RelationshipStatus.REJECTED, note="human: no")
    put_event(db, [mk(i) for i in range(4)])
    r2 = build(db, "auto_negrisk")
    assert r2.status is RelationshipStatus.REJECTED
    db.set_relationship_status(r2.id, RelationshipStatus.ACTIVE, approved_by="human", note="approved via CLI")
    put_event(db, [mk(i) for i in range(5)])
    r3 = build(db, "auto_negrisk")
    assert r3.status is RelationshipStatus.ACTIVE and r3.approved_by == "auto:auto_negrisk"


def v2_markets(other_flagged):
    def pid(cond, outcome, arity=2):
        return str((2 << 248) | (987654321 << 120) | (arity << 104) | (cond << 8) | outcome)
    return [Market(condition_id=f"v{i}", question=f"Q{i}?", yes_token_id=pid(i, 0), no_token_id=pid(i, 1),
                   event_id="E", group_item_title=["Alice", "Bob", "Other"][i], question_id=f"q{i}", neg_risk=True,
                   protocol_version="v2", is_other=other_flagged and i == 2) for i in range(3)]


@pytest.mark.parametrize("hold", [RelationshipStatus.SUSPENDED, RelationshipStatus.REJECTED])
def test_constraint_change_keeps_a_human_hold(db, hold):
    put_event(db, v2_markets(other_flagged=False), neg_risk_market_id=None, protocol_version="v2")
    r1 = build(db, "auto_negrisk")
    assert r1.constraints[0].startswith("at_most_one(")
    db.set_relationship_status(r1.id, hold, note="human: wait")
    # Gamma now flags the Other market: same members, the partition becomes exactly_one
    put_event(db, v2_markets(other_flagged=True), neg_risk_market_id=None, protocol_version="v2")
    r2 = build(db, "auto_negrisk")
    assert r2.id == r1.id and r2.constraints[0].startswith("exactly_one(")
    assert r2.status is hold and r2.approved_by is None


def test_constraint_change_without_a_hold_still_follows_the_policy(db):
    put_event(db, v2_markets(other_flagged=False), neg_risk_market_id=None, protocol_version="v2")
    r1 = build(db, "auto_negrisk")
    db.set_relationship_status(r1.id, RelationshipStatus.ACTIVE, approved_by="human")
    put_event(db, v2_markets(other_flagged=True), neg_risk_market_id=None, protocol_version="v2")
    r2 = build(db, "manual")
    assert r2.status is RelationshipStatus.VERIFIED and r2.approved_by is None  # new logic: approve again


# ----------------------------------------------------------------------------- catalog gaps


def gap_and_return(db, mode="manual", markets=None):
    markets = markets or [mk(i) for i in range(3)]
    put_event(db, markets, closed=True)  # a truncated listing marked the event and its markets closed
    assert build_negrisk_relationships(db, settings(mode)) == []
    put_event(db, markets)  # the next good sync lists them again
    return build(db, mode)


def test_human_approval_survives_a_catalog_gap(db):
    put_event(db, [mk(i) for i in range(3)])
    rel = build(db)
    assert rel.status is RelationshipStatus.VERIFIED
    db.set_relationship_status(rel.id, RelationshipStatus.ACTIVE, approved_by="human", note="approved via CLI")
    approved_at = db.get_relationship(rel.id).approved_at
    put_event(db, [mk(i) for i in range(3)], closed=True)
    build_negrisk_relationships(db, settings())
    retired = db.get_relationship(rel.id)
    assert retired.status is RelationshipStatus.RETIRED
    assert retired.verification[RETIRED_FROM]["status"] == "active"
    put_event(db, [mk(i) for i in range(3)])
    back = build(db)
    assert back.id == rel.id and back.status is RelationshipStatus.ACTIVE
    assert (back.approved_by, back.approved_at) == ("human", approved_at)
    assert RETIRED_FROM not in back.verification
    assert back.verification["status_notes"][-1]["note"].startswith("restored")


def test_policy_activation_survives_a_catalog_gap(db):
    put_event(db, [mk(i) for i in range(3)])
    rel = build(db, "auto_negrisk")
    back = gap_and_return(db, "auto_negrisk")
    assert back.id == rel.id and back.status is RelationshipStatus.ACTIVE and back.approved_by == "auto:auto_negrisk"


def test_human_suspension_survives_a_catalog_gap(db):
    put_event(db, [mk(i) for i in range(3)])
    rel = build(db, "auto_negrisk")
    db.set_relationship_status(rel.id, RelationshipStatus.SUSPENDED, note="suspended via CLI")
    back = gap_and_return(db, "auto_negrisk")
    assert back.status is RelationshipStatus.SUSPENDED


def test_gap_hold_is_inherited_when_the_event_returns_with_new_questions(db):
    put_event(db, [mk(i) for i in range(3)])
    rel = build(db, "auto_negrisk")
    db.set_relationship_status(rel.id, RelationshipStatus.SUSPENDED, note="suspended via CLI")
    put_event(db, [mk(i) for i in range(3)], closed=True)
    build_negrisk_relationships(db, settings("auto_negrisk"))
    put_event(db, [mk(i) for i in range(4)])
    new = build(db, "auto_negrisk")
    assert new.id != rel.id and new.status is RelationshipStatus.SUSPENDED


def test_partition_retired_by_the_old_code_is_restored_from_its_notes(db):
    put_event(db, [mk(i) for i in range(3)])
    rel = build(db)
    db.set_relationship_status(rel.id, RelationshipStatus.ACTIVE, approved_by="human", note="approved via CLI")
    # what the previous version left behind: retired with the catalog note, no RETIRED_FROM record
    db.set_relationship_status(rel.id, RelationshipStatus.RETIRED, note=CATALOG_RETIRE_NOTE)
    back = build(db)
    assert back.status is RelationshipStatus.ACTIVE and back.approved_by == "human"


def test_other_retirements_are_not_restored(db):
    put_event(db, [mk(i) for i in range(3)])
    rel = build(db, "auto_negrisk")
    db.set_relationship_status(rel.id, RelationshipStatus.RETIRED, note="retired by hand")
    assert build(db).status is RelationshipStatus.VERIFIED  # the policy decides again
