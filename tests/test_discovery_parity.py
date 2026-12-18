"""The comparison logic of benchmarks/coverage/scripts/parity.py (the parity check itself runs
on the audit's working files, which are not in this repository, outside the test suite)."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

from apab.discovery.benchmark import _wrapped, implies, parse_claim

PATH = Path(__file__).resolve().parents[1] / "benchmarks" / "coverage" / "scripts" / "parity.py"


@pytest.fixture(scope="module")
def parity():
    spec = importlib.util.spec_from_file_location("parity", PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _file(system, user, schema="{}"):
    return _wrapped("=== SYSTEM PROMPT ===\n" + system + "\n=== USER MESSAGE ===\n" + user
                    + "\n=== REPLY JSON SCHEMA ===\n" + schema + "\n=== END ===\n")


def test_prompt_files_split_into_their_parts(parity):
    parts = parity.split_prompt_file(_file("sys\ntwo lines", "Current time: x\n\nmarkets", '{"a": 1}'))
    assert parts == {"system": "sys\ntwo lines", "user": "Current time: x\n\nmarkets", "schema": '{"a": 1}'}
    with pytest.raises(ValueError):
        parity.split_prompt_file("no markers")


def test_first_difference_names_the_line(parity):
    assert parity.first_difference("a\nb", "a\nb") is None
    d = parity.first_difference("a\nb\nc", "a\nB\nc")
    assert (d["line"], d["a"], d["b"]) == (2, "b", "B") and any(x.startswith("-b") for x in d["diff"])
    assert parity.first_difference("a", "a\nmore")["line"] == 2


def test_group_comparison_tells_order_from_membership(parity):
    bench = {"p1": [["a", "b"], ["c", "d"]], "p2": [["x", "y"]], "p3": [["m", "n"]], "p4": [["q", "r"]]}
    prod = {"p1": [["a", "b"], ["c", "d"]], "p2": [["y", "x"]], "p3": [["m", "o"]], "p5": [["s", "t"]]}
    out = parity.compare_groups(bench, prod)
    assert out["counts"] == {"same": 1, "same_members_other_order": 1, "different": 1, "missing": 1, "extra": 1}
    assert out["missing"] == ["p4"] and out["extra"] == ["p5"]


def test_vote_agreement_compares_k_per_relationship(parity):
    out = parity.vote_agreement({"r1": 4, "r2": 1}, {"r1": 4, "r2": 2, "r3": 1})
    assert (out["ids"], out["agree"], out["n_differ"]) == (3, 1, 2)
    assert out["bench_histogram"] == {1: 1, 4: 1} and out["prod_histogram"] == {1: 1, 2: 1, 4: 1}


def test_atom_agreement_uses_implication(parity):
    refs = {"M1", "M2", "M3"}

    def claim(*constraints):
        return parse_claim({"A": "M1", "B": "M2", "C": "M3"}, list(constraints), refs)[0]

    chain = claim("A -> B", "B -> C")
    atom_ac = claim("A -> C")
    atom_ca = claim("C -> A")
    out = parity.atom_agreement([atom_ac, atom_ca], [chain], [], [chain], implies)
    assert out["bench"] == 2 and out["found"] == 1 and out["lost"] == [atom_ca] and out["extra"] == []
    assert parity.atom_agreement([atom_ac], [], [atom_ca], [atom_ac], implies)["extra"] == [atom_ca]
