import pytest

from apab.config import Settings
from apab.discovery.negrisk import (
    build_negrisk_relationships,
    make_aliases,
    partition_id,
    sanitize_alias,
    v2_partition_complete,
)
from apab.logic.dsl import validate_aliases
from apab.logic.states import enumerate_states
from apab.models import Event, Market, RelationshipKind, RelationshipStatus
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


def mk(cid, title, event="e1", qid=None, **kw):
    kw.setdefault("neg_risk", True)
    kw.setdefault("neg_risk_market_id", NR_ID)
    return Market(
        condition_id=cid, question=f"Will {title} win?", yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
        event_id=event, group_item_title=title, question_id=qid or f"{NR_ID}{cid}", **kw,
    )


def v2_id(cond, outcome, arity=3, base=987654321, module=2):
    return str((module << 248) | (base << 120) | (arity << 104) | (cond << 8) | outcome)


def add_event(db, markets, event_id="e1", **kw):
    kw.setdefault("neg_risk", True)
    kw.setdefault("neg_risk_market_id", NR_ID)
    db.upsert_events([Event(event_id, f"slug-{event_id}", f"Who wins {event_id}?",
                            market_condition_ids=tuple(m.condition_id for m in markets), **kw)])
    db.upsert_markets(markets)


def v2_markets(arity=3, with_other=True, skip=()):
    out = []
    for i in range(arity):
        if i in skip:
            continue
        cid = f"c{i}"
        out.append(Market(condition_id=cid, question=f"Q{i}?", yes_token_id=v2_id(i, 0, arity),
                          no_token_id=v2_id(i, 1, arity), event_id="e1", group_item_title=f"Cand {i}",
                          question_id=f"q{i}", neg_risk=True, protocol_version="v2"))
    if with_other:
        out.append(Market(condition_id="cother", question="Other?", yes_token_id=v2_id(arity, 0, arity),
                          no_token_id=v2_id(arity, 1, arity), event_id="e1", group_item_title="Other",
                          question_id="qz", neg_risk=True, protocol_version="v2", is_other=True))
    return out


# ------------------------------------------------------------------ aliases


@pytest.mark.parametrize(
    ("text", "alias"),
    [
        ("Gavin Newsom", "GAVIN_NEWSOM"),
        ("J.D. Vance", "J_D_VANCE"),
        ("2028 Team", "M_2028_TEAM"),
        ("and", "AND_M"),
        ("Exactly_One", "EXACTLY_ONE_M"),
        ("Zoë Ångström", "ZOE_ANGSTROM"),
        ("  --  ", ""),
        ("", ""),
        ("x" * 80, "X" * 40),
    ],
)
def test_sanitize_alias(text, alias):
    assert sanitize_alias(text) == alias
    if alias:
        validate_aliases([alias])


def test_make_aliases_dedup_and_fallbacks():
    ms = [
        mk("a", "Gavin Newsom"), mk("b", "Gavin Newsom"), mk("c", ""), mk("d", "!!!"),
        mk("e", "", is_other=True), mk("f", "M3"), mk("g", "or"),
    ]
    aliases = make_aliases(ms)
    assert aliases == ["GAVIN_NEWSOM", "GAVIN_NEWSOM_2", "M3", "M4", "OTHER", "M3_2", "OR_M"]
    validate_aliases(aliases)


# ------------------------------------------------------------------ v1 partitions


def test_v1_partition_at_most_one_includes_untradeable_members(db):
    ms = [
        mk("c1", "Alice", qid="q1"), mk("c2", "Bob", qid="q2"),
        mk("c3", "Person A", qid="q3", is_placeholder=True, accepting_orders=False),
        mk("c4", "Other", qid="q4", is_other=True), mk("c5", "Carol", qid="q5", closed=True),
    ]
    add_event(db, ms, neg_risk_augmented=True)
    rels = build_negrisk_relationships(db, settings())
    assert len(rels) == 1
    rel = rels[0]
    assert rel.kind is RelationshipKind.NEGRISK_PARTITION
    assert [m.condition_id for m in rel.markets] == ["c1", "c2", "c3", "c4", "c5"]
    assert rel.constraints == ["at_most_one(ALICE, BOB, PERSON_A, OTHER, CAROL)"]
    assert rel.status is RelationshipStatus.VERIFIED and rel.approved_by is None
    assert rel.source == "auto:negrisk"
    assert rel.verification["llm_verification_required"] is False
    assert rel.verification["constraint"] == "at_most_one"
    assert rel.id == partition_id("e1", ["c5", "c4", "c3", "c2", "c1"])
    # reasoning / risks explain the safety argument
    assert "NO" in rel.reasoning and "at most one" in rel.reasoning and "exactly_one" in rel.reasoning
    joined = " ".join(rel.risks)
    assert "appended" in joined and "emergency" in joined.lower() and "Augmented" in joined
    space = enumerate_states(rel.aliases(), rel.constraints)
    assert space.n_states == 6  # none of them, or exactly one
    stored = db.get_relationship(rel.id)
    assert stored is not None and stored.constraints == rel.constraints


def test_requires_two_tradeable_markets(db):
    add_event(db, [mk("c1", "Alice"), mk("c2", "Bob", closed=True), mk("c3", "Person A", is_placeholder=True)])
    assert build_negrisk_relationships(db, settings()) == []
    assert db.list_relationships() == []


def test_non_negrisk_and_closed_events_ignored(db):
    add_event(db, [mk("c1", "A", event="e2", neg_risk=False), mk("c2", "B", event="e2", neg_risk=False)],
              event_id="e2", neg_risk=False)
    add_event(db, [mk("c3", "A", event="e3"), mk("c4", "B", event="e3")], event_id="e3", closed=True)
    assert build_negrisk_relationships(db, settings()) == []


def test_inconsistent_negrisk_ids_skip_event(db):
    add_event(db, [mk("c1", "A"), mk("c2", "B", neg_risk_market_id="0xother")])
    assert build_negrisk_relationships(db, settings()) == []
    add_event(db, [mk("c1", "A"), mk("c2", "B", neg_risk=False)])
    assert build_negrisk_relationships(db, settings()) == []


# ------------------------------------------------------------------ v2 partitions


def test_v2_complete_set_with_other_is_exactly_one(db):
    ms = v2_markets()
    assert v2_partition_complete(ms)[0]
    add_event(db, ms, neg_risk_market_id=None, protocol_version="v2")
    (rel,) = build_negrisk_relationships(db, settings())
    assert rel.constraints == ["exactly_one(CAND_0, CAND_1, CAND_2, OTHER)"]
    assert rel.verification["constraint"] == "exactly_one"
    assert "exactly_one" in rel.reasoning and "NO baskets are safe" in rel.reasoning
    assert enumerate_states(rel.aliases(), rel.constraints).n_states == 4


def test_v2_without_other_is_at_most_one(db):
    ms = v2_markets(with_other=False)
    ok, why = v2_partition_complete(ms)
    assert not ok and "Other" in why
    add_event(db, ms, neg_risk_market_id=None, protocol_version="v2")
    (rel,) = build_negrisk_relationships(db, settings())
    assert rel.constraints[0].startswith("at_most_one(")
    assert "not confirmed complete" in rel.risks[0]


@pytest.mark.parametrize(
    "mutate",
    [
        lambda ms: ms.pop(1),  # a real condition is missing
        lambda ms: setattr(ms[0], "yes_token_id", "123456789" * 8),  # not v2-packed
        lambda ms: setattr(ms[0], "no_token_id", v2_id(0, 1, arity=3, base=5)),  # other event
        lambda ms: setattr(ms[0], "protocol_version", "v1"),
        lambda ms: setattr(ms[1], "is_other", True),  # two "Other" markets
        lambda ms: [setattr(m, "yes_token_id", v2_id(i if i < 3 else 3, 0, module=1)) or
                    setattr(m, "no_token_id", v2_id(i if i < 3 else 3, 1, module=1)) for i, m in enumerate(ms)],
    ],
)
def test_v2_incomplete_sets_fall_back(mutate):
    ms = v2_markets()
    mutate(ms)
    assert v2_partition_complete(ms)[0] is False


def test_v2_other_must_be_synthetic_index():
    ms = v2_markets()
    ms[0].is_other, ms[-1].is_other = True, False
    ok, why = v2_partition_complete(ms)
    assert not ok and "synthetic" in why


# ------------------------------------------------------------------ lifecycle


def test_idempotent_and_keeps_status(db):
    add_event(db, [mk("c1", "Alice"), mk("c2", "Bob")])
    (r1,) = build_negrisk_relationships(db, settings())
    db.set_relationship_status(r1.id, RelationshipStatus.ACTIVE, approved_by="human")
    (r2,) = build_negrisk_relationships(db, settings())
    assert r2.id == r1.id
    assert len(db.list_relationships()) == 1
    stored = db.get_relationship(r1.id)
    assert stored.status is RelationshipStatus.ACTIVE and stored.approved_by == "human"
    assert stored.created_at == r1.created_at
    # a human rejection sticks as well
    db.set_relationship_status(r1.id, RelationshipStatus.REJECTED, note="nope")
    build_negrisk_relationships(db, settings("auto_negrisk"))
    stored = db.get_relationship(r1.id)
    assert stored.status is RelationshipStatus.REJECTED
    assert stored.verification["status_notes"][0]["note"] == "nope"


def test_member_change_retires_old_relationship(db):
    add_event(db, [mk("c1", "Alice"), mk("c2", "Bob")])
    (old,) = build_negrisk_relationships(db, settings("auto_negrisk"))
    add_event(db, [mk("c1", "Alice"), mk("c2", "Bob"), mk("c3", "Carol")])
    (new,) = build_negrisk_relationships(db, settings("auto_negrisk"))
    assert new.id != old.id
    assert db.get_relationship(old.id).status is RelationshipStatus.RETIRED
    assert db.get_relationship(new.id).status is RelationshipStatus.ACTIVE
    assert "member set changed" in db.get_relationship(old.id).verification["status_notes"][-1]["note"]
    # running again changes nothing
    build_negrisk_relationships(db, settings("auto_negrisk"))
    assert len(db.list_relationships(status=RelationshipStatus.ACTIVE)) == 1


def test_closed_event_retires_partition(db):
    add_event(db, [mk("c1", "Alice"), mk("c2", "Bob")])
    (rel,) = build_negrisk_relationships(db, settings())
    add_event(db, [mk("c1", "Alice", closed=True), mk("c2", "Bob", closed=True)], closed=True)
    assert build_negrisk_relationships(db, settings()) == []
    assert db.get_relationship(rel.id).status is RelationshipStatus.RETIRED


def test_rename_keeps_status_but_updates_alias(db):
    add_event(db, [mk("c1", "Alice"), mk("c2", "Person A")])
    (r1,) = build_negrisk_relationships(db, settings("auto_negrisk"))
    add_event(db, [mk("c1", "Alice"), mk("c2", "Dave")])
    (r2,) = build_negrisk_relationships(db, settings("manual"))
    assert r2.id == r1.id and r2.constraints == ["at_most_one(ALICE, DAVE)"]
    assert db.get_relationship(r1.id).status is RelationshipStatus.ACTIVE


@pytest.mark.parametrize(
    ("mode", "status", "approved_by"),
    [
        ("manual", RelationshipStatus.VERIFIED, None),
        ("auto_negrisk", RelationshipStatus.ACTIVE, "auto:auto_negrisk"),
        ("auto_all", RelationshipStatus.ACTIVE, "auto:auto_all"),
    ],
)
def test_approval_modes(db, mode, status, approved_by):
    add_event(db, [mk("c1", "Alice"), mk("c2", "Bob")])
    (rel,) = build_negrisk_relationships(db, settings(mode))
    stored = db.get_relationship(rel.id)
    assert stored.status is status and stored.approved_by == approved_by
    assert (stored.approved_at is not None) == (approved_by is not None)


def test_retired_relationship_reactivates_by_policy(db):
    add_event(db, [mk("c1", "Alice"), mk("c2", "Bob")])
    (rel,) = build_negrisk_relationships(db, settings())
    db.set_relationship_status(rel.id, RelationshipStatus.RETIRED)
    build_negrisk_relationships(db, settings("auto_negrisk"))
    assert db.get_relationship(rel.id).status is RelationshipStatus.ACTIVE
