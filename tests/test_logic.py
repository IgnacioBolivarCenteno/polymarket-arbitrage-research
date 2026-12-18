import itertools
import random

import pytest

from apab.logic.dsl import (
    And,
    AtMostOne,
    Const,
    DSLError,
    ExactlyOne,
    Iff,
    Implies,
    Not,
    Or,
    Var,
    Xor,
    evaluate,
    parse_constraint,
    parse_constraints,
    to_text,
    validate_constraints,
)
from apab.logic.states import InfeasibleConstraints, TooManyStates, enumerate_states
from apab.models import Outcome

# ----------------------------------------------------------------------------- parsing


def test_precedence_and_associativity():
    assert parse_constraint("A or B and C") == Or((Var("A"), And((Var("B"), Var("C")))))
    assert parse_constraint("not A and B") == And((Not(Var("A")), Var("B")))
    assert parse_constraint("A -> B -> C") == Implies(Var("A"), Implies(Var("B"), Var("C")))
    assert parse_constraint("A -> B <-> C") == Iff(Implies(Var("A"), Var("B")), Var("C"))
    assert parse_constraint("A == B") == Iff(Var("A"), Var("B"))
    assert parse_constraint("!A | B & C") == Or((Not(Var("A")), And((Var("B"), Var("C")))))


def test_functions_and_keywords_case_insensitive():
    assert parse_constraint("EXACTLY_ONE(A, B, C)") == ExactlyOne((Var("A"), Var("B"), Var("C")))
    assert parse_constraint("at_most_one(A,B)") == AtMostOne((Var("A"), Var("B")))
    assert parse_constraint("implies(A, B)") == Implies(Var("A"), Var("B"))
    assert parse_constraint("iff(A, B or C)") == Iff(Var("A"), Or((Var("B"), Var("C"))))
    assert parse_constraint("xor(A, B)") == Xor(Var("A"), Var("B"))
    assert parse_constraint("none(A, B)") == Not(Or((Var("A"), Var("B"))))
    assert parse_constraint("all(A, B)") == And((Var("A"), Var("B")))
    assert parse_constraint("at_least_one(A, B)") == Or((Var("A"), Var("B")))
    assert parse_constraint("A AND NOT B OR TRUE") == Or((And((Var("A"), Not(Var("B")))), Const(True)))


def test_comments_and_blank_lines():
    nodes = parse_constraints(["# heading", "", "A -> B  # trailing comment", "   "])
    assert nodes == [Implies(Var("A"), Var("B"))]
    assert parse_constraints("A\nB # x\n") == [Var("A"), Var("B")]


@pytest.mark.parametrize(
    "text",
    ["", "A and", "(A or B", "A B", "A <-> B <-> C", "implies(A)", "xor(A,B,C)", "A $ B", "and", "exactly_one A"],
)
def test_syntax_errors(text):
    with pytest.raises(DSLError):
        parse_constraint(text)


def test_validation():
    validate_constraints(["A -> B"], ["A", "B"])
    with pytest.raises(DSLError, match="undeclared"):
        validate_constraints(["A -> C"], ["A", "B"])
    with pytest.raises(DSLError, match="reserved"):
        validate_constraints(["A"], ["A", "and"])
    with pytest.raises(DSLError, match="duplicate"):
        validate_constraints(["A"], ["A", "A"])
    with pytest.raises(DSLError, match="invalid alias"):
        validate_constraints(["A"], ["A", "1X"])
    with pytest.raises(DSLError, match="at least one"):
        validate_constraints(["# only a comment"], ["A"])


# ----------------------------------------------------------------------------- evaluation


def test_three_valued_evaluation():
    n = parse_constraint("A -> B")
    assert evaluate(n, {"A": False}) is True
    assert evaluate(n, {"B": True}) is True
    assert evaluate(n, {"A": True}) is None
    assert evaluate(n, {"A": True, "B": False}) is False
    eo = parse_constraint("exactly_one(A, B, C)")
    assert evaluate(eo, {"A": True, "B": True}) is False
    assert evaluate(eo, {"A": True}) is None
    assert evaluate(eo, {"A": False, "B": False, "C": False}) is False
    assert evaluate(eo, {"A": False, "B": True, "C": False}) is True
    amo = parse_constraint("at_most_one(A, B, C)")
    assert evaluate(amo, {"A": False, "B": False}) is True
    assert evaluate(amo, {"A": True}) is None
    assert evaluate(amo, {"A": True, "C": True}) is False


# ----------------------------------------------------------------------------- random cross-checks

NAMES = ["A", "B", "C", "D", "E"]


def _random_node(rng: random.Random, depth: int):
    if depth == 0 or rng.random() < 0.25:
        return Var(rng.choice(NAMES)) if rng.random() < 0.92 else Const(rng.random() < 0.5)
    k = rng.randrange(8)
    if k == 0:
        return Not(_random_node(rng, depth - 1))
    if k in (1, 2):
        cls = And if k == 1 else Or
        return cls(tuple(_random_node(rng, depth - 1) for _ in range(rng.randint(2, 3))))
    if k == 3:
        return Implies(_random_node(rng, depth - 1), _random_node(rng, depth - 1))
    if k == 4:
        return Iff(_random_node(rng, depth - 1), _random_node(rng, depth - 1))
    if k == 5:
        return Xor(_random_node(rng, depth - 1), _random_node(rng, depth - 1))
    cls = ExactlyOne if k == 6 else AtMostOne
    return cls(tuple(_random_node(rng, depth - 1) for _ in range(rng.randint(1, 4))))


def _brute(aliases, nodes):
    out = []
    for bits in itertools.product([False, True], repeat=len(aliases)):
        asg = dict(zip(aliases, bits, strict=True))
        if all(evaluate(n, asg) is True for n in nodes):
            out.append(bits)
    return out


def test_round_trip_and_enumeration_match_brute_force():
    rng = random.Random(1234)
    checked = 0
    for _ in range(400):
        nodes = [_random_node(rng, rng.randint(1, 4)) for _ in range(rng.randint(1, 3))]
        if rng.random() < 0.4:  # mix in partition-style constraints
            members = rng.sample(NAMES, rng.randint(2, 4))
            nodes.append((ExactlyOne if rng.random() < 0.5 else AtMostOne)(tuple(Var(m) for m in members)))
        # canonical text must round-trip exactly
        for n in nodes:
            assert parse_constraint(to_text(n)) == n, to_text(n)
        texts = [to_text(n) for n in nodes]
        expected = _brute(NAMES, nodes)
        if not expected:
            with pytest.raises(InfeasibleConstraints):
                enumerate_states(NAMES, texts)
            continue
        space = enumerate_states(NAMES, texts)
        assert sorted(space.states) == sorted(expected)
        # partial evaluation must never contradict a completed world (soundness of pruning)
        for st in space.states:
            asg = dict(zip(NAMES, st, strict=True))
            for drop in NAMES:
                partial = {k: v for k, v in asg.items() if k != drop}
                assert all(evaluate(n, partial) is not False for n in nodes)
        checked += 1
    assert checked > 100


# ----------------------------------------------------------------------------- state spaces


def test_partition_states():
    space = enumerate_states(["A", "B", "C"], ["exactly_one(A, B, C)"])
    assert space.n_states == 3
    space = enumerate_states(["A", "B", "C"], ["at_most_one(A, B, C)"])
    assert space.n_states == 4
    assert (False, False, False) in space.states


def test_party_vs_candidates_example():
    # TRUMP, VANCE Republicans; HARRIS Democrat; OTHER = anyone else (any party).
    aliases = ["TRUMP", "VANCE", "HARRIS", "OTHER", "REP"]
    space = enumerate_states(aliases, ["exactly_one(TRUMP, VANCE, HARRIS, OTHER)", "REP <-> (TRUMP or VANCE)"])
    assert space.n_states == 4
    # The basket YES TRUMP + YES VANCE + NO REP pays exactly 1 in every world.
    total = (
        space.payoff_vector("TRUMP", Outcome.YES)
        + space.payoff_vector("VANCE", Outcome.YES)
        + space.payoff_vector("REP", Outcome.NO)
    )
    assert total.tolist() == [1.0, 1.0, 1.0, 1.0]
    # Had we (wrongly) ignored OTHER being possibly Republican, a world would break it:
    space2 = enumerate_states(aliases, ["exactly_one(TRUMP, VANCE, HARRIS, OTHER)", "(TRUMP or VANCE) -> REP"])
    total2 = (
        space2.payoff_vector("TRUMP", Outcome.YES)
        + space2.payoff_vector("VANCE", Outcome.YES)
        + space2.payoff_vector("REP", Outcome.NO)
    )
    assert min(total2) == 0.0  # OTHER (a Republican) wins -> basket pays nothing


def test_implication_states_and_payoffs():
    space = enumerate_states(["A", "B"], ["A -> B"])
    assert space.n_states == 3
    pay = space.payoff_vector("B", Outcome.YES) + space.payoff_vector("A", Outcome.NO)
    assert min(pay) == 1.0 and max(pay) == 2.0


def test_forced_and_unconstrained():
    space = enumerate_states(["A", "B"], ["A", "A -> B"])
    assert space.forced() == {"A": True, "B": True}
    space = enumerate_states(["A", "B"], ["A or not A"])
    assert space.is_unconstrained()


def test_infeasible_and_too_many():
    with pytest.raises(InfeasibleConstraints):
        enumerate_states(["A"], ["A", "not A"])
    aliases = [f"X{i}" for i in range(16)]
    with pytest.raises(TooManyStates):
        enumerate_states(aliases, ["X0 or not X0"], max_states=1000)


def test_large_partition_is_fast():
    aliases = [f"C{i}" for i in range(80)] + ["P"]
    members = ", ".join(aliases[:80])
    space = enumerate_states(aliases, [f"at_most_one({members})", "P <-> (C0 or C1 or C2)"])
    assert space.n_states == 81
