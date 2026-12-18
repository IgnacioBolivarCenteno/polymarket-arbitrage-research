"""The judge names its cases (the "cases" note), the schema per combination of notes, the
code check of each case against the relationship's constraints (``check_cases``) and the rows of
``judge_relationships``. Offline: fake backends only, no model call, no network."""

import time

import pytest
from test_v1_nightly_verify import settings
from test_v1d_judge_direction import WRONG, answer, arrow, catalog

from apab.discovery.llm import FakeBackend, schema_errors
from apab.discovery.pipeline import _Session
from apab.discovery.prompts import (
    ARROW_TEST,
    CASE_BREAKS,
    CASES,
    LIVE_NOW,
    NOTES,
    PROPOSER_SYSTEM,
    VERDICT_SCHEMA,
    VERDICT_SCHEMA_ARROW_TESTS,
    VERIFIER_SYSTEM,
    case_possible,
    check_cases,
    check_verdict,
    proposer_system,
    verdict_schema,
    verifier_system,
)
from apab.discovery.verify import judge_relationships
from apab.logic.dsl import parse_constraints
from apab.models import Relationship, RelationshipKind, RelationshipMarket
from apab.storage.db import Database


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "apab.db")
    yield d
    d.close()


def relationship(aliases, constraints) -> Relationship:
    return Relationship("r", RelationshipKind.CROSS_EVENT, "t",
                        [RelationshipMarket(a, f"c{i}") for i, a in enumerate(aliases)], list(constraints))


def case(breaks="xor(A, B)", reach="remote", **outcomes):
    return {"outcomes": [{"alias": a, "outcome": v} for a, v in outcomes.items()], "breaks": breaks,
            "reach": reach, "why": "both rules allow it"}


def checked(rel, *cases, verdict="invalid"):
    return check_cases(answer(verdict, cases=list(cases)), rel)


# ====================================================================== the note


def test_the_note_text_and_its_composition():
    p, v = NOTES[CASES]
    for words in ('"cases"', '"outcomes"', '"alias"', '"outcome"', '"HALF"', '"breaks"', '"reach"', '"remote"',
                  '"plausible"', "In doubt: \"plausible\"", '"why"', "Leave out every market", "usual meaning",
                  'empty "cases"', "too unclear"):
        assert words in v, words
    assert p and p in proposer_system([CASES]) and proposer_system([CASES]).startswith(PROPOSER_SYSTEM)
    assert p not in proposer_system([LIVE_NOW])
    system = verifier_system([CASES, ARROW_TEST, LIVE_NOW])  # all three: the normal use
    assert system.startswith(VERIFIER_SYSTEM) and system.endswith(v)
    assert system.index(NOTES[LIVE_NOW][1]) < system.index(NOTES[ARROW_TEST][1]) < system.index(v)
    assert v not in verifier_system([LIVE_NOW, ARROW_TEST])
    assert "Bitcoin" not in v + p and "$" not in v + p  # no example from the run's relationships


# ====================================================================== the schema


def test_the_schema_per_combination_of_notes():
    assert verdict_schema(()) is VERDICT_SCHEMA and verdict_schema([LIVE_NOW]) is VERDICT_SCHEMA
    assert verdict_schema([ARROW_TEST]) is VERDICT_SCHEMA_ARROW_TESTS
    assert VERDICT_SCHEMA["required"][0] == "verdict" and "cases" not in VERDICT_SCHEMA_ARROW_TESTS["properties"]
    only = verdict_schema([CASES, LIVE_NOW])
    assert only is verdict_schema([CASES]) and only["required"][0] == "cases"
    assert set(only["required"]) == {"cases", *VERDICT_SCHEMA["required"]} and "arrow_tests" not in only["properties"]
    both = verdict_schema([CASES, ARROW_TEST, LIVE_NOW])
    assert both is verdict_schema([ARROW_TEST, CASES]) and both["required"][:2] == ["arrow_tests", "cases"]
    assert list(both["properties"])[:2] == ["arrow_tests", "cases"]
    item = both["properties"]["cases"]["items"]
    assert item["required"] == ["outcomes", "breaks", "reach", "why"] and item["additionalProperties"] is False
    assert item["properties"]["reach"]["enum"] == ["remote", "plausible"]
    outcome = item["properties"]["outcomes"]["items"]
    assert outcome["additionalProperties"] is False and outcome["properties"]["outcome"]["enum"] == ["YES", "NO", "HALF"]
    good = answer(tests=[], cases=[case(A="YES", B="HALF")])
    assert schema_errors(good, both) == []
    bad = answer(tests=[], cases=[{**case(A="MAYBE"), "reach": "likely"}])
    assert len(schema_errors(bad, both)) == 2
    assert schema_errors(answer(cases=[]), verdict_schema([CASES])) == []
    assert schema_errors(answer(), verdict_schema([CASES])) == ["$: missing required key 'cases'"]


# ====================================================================== the check


def test_xor_cases_and_an_unknown_alias():
    rel = relationship(["A", "B"], ["xor(A, B)"])
    got = checked(rel, case(A="YES", B="YES"), case(A="YES", B="NO"), case(A="YES", C="NO"), case(A="NO"))
    assert [c["checked"] for c in got["cases"]] == ["breaks", "does_not_break", "unknown_alias", "does_not_break"]
    assert got["cases"][0]["outcomes"] == {"A": "YES", "B": "YES"}  # the row carries the format's object
    assert set(got["cases"][0]) == {"outcomes", "breaks", "reach", "why", "checked"}
    assert got["verdict"] == "invalid" and "answered" not in got  # not valid: left as it is
    # HALF satisfies neither side: xor needs A one way, so HALF of A with B NO breaks; NO of both breaks
    got = checked(rel, case(A="HALF", B="NO"), case(A="HALF"), case(A="NO", B="NO"))
    assert [c["checked"] for c in got["cases"]] == ["breaks", "breaks", "breaks"]


def test_an_implication_chain():
    rel = relationship(["A", "B", "C", "D"], ["A -> B", "B -> C", "C -> D"])
    got = checked(rel, case("A -> B", A="YES", D="NO"), case("A -> B", A="NO", D="YES"),
                  case("C -> D", B="YES", C="HALF"), case("A -> B", A="YES", B="HALF"), case("C -> D", D="HALF"))
    assert [c["checked"] for c in got["cases"]] == ["breaks", "does_not_break", "breaks", "breaks", "does_not_break"]
    # a market outside the chain the case does not touch, and an object of outcomes, are fine too
    rel = relationship(["A", "B", "X"], ["A -> B", "at_most_one(X, X)"])
    got = checked(rel, {**case(A="YES"), "outcomes": {"A": "YES", "B": "no"}})
    assert got["cases"][0]["outcomes"] == {"A": "YES", "B": "NO"} and got["cases"][0]["checked"] == "breaks"


def test_a_26_market_at_most_one_is_cheap():
    aliases = [f"M{i:02d}" for i in range(26)]
    rel = relationship(aliases, [f"at_most_one({', '.join(aliases)})"])
    nodes = parse_constraints(rel.constraints)
    start = time.perf_counter()
    assert case_possible(aliases, nodes, {"M00": "YES", "M25": "YES"}) is False
    assert case_possible(aliases, nodes, {"M00": "YES", "M25": "NO"}) is True
    assert case_possible(aliases, nodes, {"M00": "HALF", "M25": "YES"}) is False
    assert case_possible(aliases, nodes, {"M00": "HALF"}) is True
    assert case_possible(aliases, nodes, {}) is True
    # exactly_one: every listed market NO is a real case, and so is one HALF with the rest NO
    ex = parse_constraints([f"exactly_one({', '.join(aliases)})"])
    assert case_possible(aliases, ex, dict.fromkeys(aliases, "NO")) is False
    assert case_possible(aliases, ex, {"M00": "HALF", **dict.fromkeys(aliases[1:], "NO")}) is False
    # a ladder of 26 against the same 26 free: 2^26 combinations, never enumerated
    ladder = parse_constraints([f"{a} -> {b}" for a, b in zip(aliases, aliases[1:], strict=False)])
    assert case_possible(aliases, ladder, {"M00": "YES", "M25": "NO"}) is False
    assert case_possible(aliases, ladder, {"M13": "YES"}) is True
    free = parse_constraints([f"{a} or not {a}" for a in aliases])
    assert case_possible(aliases, free, {"M00": "YES"}) is True  # more worlds than the bound: one exists
    elapsed = time.perf_counter() - start
    assert elapsed < 5.0, elapsed


def test_an_undecided_case_keeps_the_judges_word():
    aliases = [f"H{i}" for i in range(10)]
    rel = relationship(aliases, [f"at_most_one({', '.join(aliases)})"])
    got = checked(rel, case(**dict.fromkeys(aliases, "HALF")))
    assert got["cases"][0]["checked"] == "breaks" and "HALF" in got["cases"][0]["unproven"]
    bad = relationship(["A", "B"], ["A -> -> B"])
    got = checked(bad, case(A="YES"))
    assert got["cases"][0]["checked"] == "breaks" and got["cases"][0]["unproven"].startswith("not decided")


def test_a_valid_verdict_with_a_breaking_case_becomes_uncertain():
    rel = relationship(["A", "B"], ["xor(A, B)"])
    got = checked(rel, case(A="YES", B="YES"), case(A="NO", B="NO", reach="plausible"), verdict="valid")
    assert (got["verdict"], got["failure_category"], got["answered"]) == ("uncertain", "other", "valid")
    assert got["issues"][0] == f"{CASE_BREAKS}: A YES, B YES breaks xor(A, B) (and 1 more)"
    # a case that does not break, or names an unknown alias: the "valid" stands
    got = checked(rel, case(A="YES", B="NO"), case(Z="YES"), verdict="valid")
    assert got["verdict"] == "valid" and "answered" not in got
    # no case: a valid stays valid, an invalid stays invalid
    assert checked(rel, verdict="valid")["verdict"] == "valid"
    assert checked(rel)["verdict"] == "invalid"


def test_check_verdict_composes_the_two_checks():
    rel = relationship(["A", "B"], ["A -> B"])
    data = answer(tests=[arrow("A -> B")], cases=[])
    assert check_verdict(data, rel, [ARROW_TEST, CASES])["verdict"] == "valid"
    assert check_verdict(data, rel, [LIVE_NOW]) == data
    got = check_verdict(answer(tests=[arrow("A -> B")], cases=[case("A -> B", A="YES", B="NO")]), rel,
                        [ARROW_TEST, CASES])
    assert got["verdict"] == "uncertain" and got["issues"][0].startswith(CASE_BREAKS)
    # cases alone: no arrow test is asked for, so a "valid" with no arrow_tests stays valid
    assert check_verdict(answer(cases=[]), rel, [CASES])["verdict"] == "valid"


# ====================================================================== the rows of judge_relationships


async def test_rows_carry_the_checked_cases(db):
    catalog(db, WRONG)  # L50K -> L45K -> L40K -> L35K, a chain of three arrows
    cases = [case("L50K -> L45K", L50K="YES", L45K="NO"), case("L50K -> L45K", L50K="NO", L45K="YES")]
    be = FakeBackend({"verify": [answer(tests=[arrow("L50K -> L45K"), arrow("L45K -> L40K"),
                                               arrow("L40K -> L35K")], cases=cases)]})
    (row,) = await judge_relationships(db, settings(), be, ["llm-wrong"], notes=[CASES, ARROW_TEST])
    call = be.calls[0]
    assert call["schema"] is verdict_schema([ARROW_TEST, CASES]) and NOTES[CASES][1] in call["system"]
    assert [c["checked"] for c in row["cases"]] == ["breaks", "does_not_break"]
    assert row["cases"][0]["outcomes"] == {"L50K": "YES", "L45K": "NO"}
    assert (row["verdict"], row["answered"]) == ("uncertain", "valid") and len(row["arrow_tests"]) == 3
    assert row["issues"][0].startswith(CASE_BREAKS)
    # the cases note alone: no arrow_tests in the row; an invalid verdict keeps its cases
    be = FakeBackend({"verify": [answer("invalid", cases=cases[:1])]})
    (row,) = await judge_relationships(db, settings(), be, ["llm-wrong"], notes=[CASES])
    assert "arrow_tests" not in row and "answered" not in row and row["verdict"] == "invalid"
    assert row["cases"][0]["checked"] == "breaks"
    # without the note: no cases key, today's schema
    be = FakeBackend({"verify": [answer()]})
    (row,) = await judge_relationships(db, settings(), be, ["llm-wrong"])
    assert "cases" not in row and be.calls[0]["schema"] is VERDICT_SCHEMA


def test_the_pipeline_uses_check_verdict():
    # the nightly and on-demand paths take the verdict through check_verdict with the configured notes
    import inspect

    assert "check_verdict(res.data, rel, d.verifier_notes)" in inspect.getsource(_Session.verify)
