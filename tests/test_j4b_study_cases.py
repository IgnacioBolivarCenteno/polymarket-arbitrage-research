"""The studies class each window by its own basket against the judge's cases (``--cases-from``)."""

import json
import time

import pytest
from test_e1_study_economics import UNTIL, build
from test_e1_study_economics import study as econ
from test_v1c_judge_study import T0

from apab.models import Relationship, RelationshipKind, RelationshipMarket
from apab.observe.basket_cases import (
    CASE_MAX_STATES,
    RelationshipCases,
    basket_class,
    case_space,
    legs_of,
    payout_in_case,
)
from apab.observe.economics_study import format_economics, parse_trade_classes
from apab.observe.judge_study import format_judge_study, judge_study
from apab.storage.db import Database


def case(outcomes, reach="plausible", checked="breaks", **kw):
    return {"outcomes": outcomes, "breaks": "x", "reach": reach, "why": "a rule allows it", "checked": checked, **kw}


XOR = (["A", "B"], ["xor(A, B)"])
YY = [("A", "YES", 1.0), ("B", "YES", 1.0)]
NN = [("A", "NO", 1.0), ("B", "NO", 1.0)]


# ------------------------------------------------------------------------------- pure functions
def test_xor_both_yes():
    c = case({"A": "YES", "B": "YES"})
    assert payout_in_case(YY, None, XOR) == 1.0  # guaranteed under the claimed xor
    assert payout_in_case(YY, c, XOR) == 2.0  # paid twice: the objection does not hurt this basket
    assert payout_in_case(NN, c, XOR) == 0.0
    assert basket_class(YY, None, [c], XOR) == "valid_basket"
    assert basket_class(NN, None, [c], XOR) == "invalid"
    assert basket_class(NN, None, [case({"A": "YES", "B": "YES"}, "remote")], XOR) == "valid_remote"
    assert basket_class(NN, 1.0, [case({"A": "YES", "B": "YES"}, "remote")], XOR) == "valid_remote"
    # a reach other than remote is plausible (in doubt: plausible); cases checked otherwise are ignored
    assert basket_class(NN, None, [case({"A": "YES", "B": "YES"}, "unclear")], XOR) == "invalid"
    assert basket_class(NN, None, [case({"A": "YES", "B": "YES"}, checked="does_not_break"),
                                   case({"A": "YES", "B": "YES"}, checked="unknown_alias")], XOR) == "valid_basket"
    # one remote and one plausible case that both hurt: invalid
    assert basket_class(NN, None, [case({"A": "YES", "B": "YES"}, "remote"),
                                   case({"A": "YES", "B": "YES"})], XOR) == "invalid"


def test_tolerance_a_cent_per_100():
    rel = (["A", "B"], ["xor(A, B)"])
    legs = [("A", "NO", 100.0), ("B", "NO", 100.0)]
    c = case({"A": "NO", "B": "NO"})  # breaks xor; NO + NO pays 200 here, more than the guaranteed 100
    assert basket_class(legs, None, [c], rel) == "valid_basket"
    assert basket_class(legs, 100.0099, [case({"A": "YES", "B": "YES"})], (["A", "B"], ["xor(A, B)"])) == "invalid"
    # a basket paying 100 that a case pays 99.995: inside the tolerance (a cent per 100)
    near = [("A", "YES", 100.0), ("B", "YES", 99.995)]
    assert basket_class(near, 100.0, [case({"A": "NO", "B": "YES"})], (["A", "B"], ["A"])) == "valid_basket"


def test_implication_against_no_a_yes_b():
    rel = (["A", "B"], ["A -> B"])
    legs = [("A", "NO", 1.0), ("B", "YES", 1.0)]
    assert payout_in_case(legs, None, rel) == 1.0
    c = case({"A": "YES", "B": "NO"}, "remote")
    assert payout_in_case(legs, c, rel) == 0.0
    assert basket_class(legs, None, [c], rel) == "valid_remote"
    assert basket_class(legs, None, [case({"A": "YES", "B": "NO"})], rel) == "invalid"


def test_case_fixing_one_bought_leg():
    # A -> B, B -> C; the basket NO A + YES C pays 1 in every claimed world
    chain = (["A", "B", "C"], ["A -> B", "B -> C"])
    legs = [("A", "NO", 1.0), ("C", "YES", 1.0)]
    assert payout_in_case(legs, None, chain) == 1.0
    c = case({"A": "YES", "B": "NO"}, "remote")  # fixes A (bought), not C: C is free, B -> C is met
    assert payout_in_case(legs, c, chain) == 0.0
    assert basket_class(legs, None, [c], chain) == "valid_remote"
    # A -> B, A -> C: the case breaks A -> B; A -> C is not contradicted, so it still forces C
    fan = (["A", "B", "C"], ["A -> B", "A -> C"])
    assert payout_in_case(legs, None, fan) == 1.0
    assert payout_in_case(legs, c, fan) == 1.0
    assert basket_class(legs, None, [case({"A": "YES", "B": "NO"})], fan) == "valid_basket"


def test_half():
    c = case({"A": "HALF", "B": "YES"})
    assert payout_in_case(YY, c, XOR) == 1.5  # 0.5 on A whatever the side
    assert payout_in_case(NN, c, XOR) == 0.5
    assert basket_class(YY, None, [c], XOR) == "valid_basket"
    assert basket_class(NN, None, [c], XOR) == "invalid"
    # a constraint naming a HALF market is dropped: C is then free (cautious)
    rel = (["A", "C"], ["A <-> C"])
    assert payout_in_case([("C", "YES", 1.0), ("C", "NO", 1.0)], case({"A": "HALF"}), rel) == 1.0
    assert payout_in_case([("C", "YES", 1.0)], case({"A": "HALF"}), rel) == 0.0


def test_legs_of_columnar_and_bad():
    traits = {"legs": {"alias": ["A", "B"], "outcome": ["YES", "NO"], "shares": [2, 3.5], "cost": [1, 1]}}
    assert [(x.alias, x.yes, x.shares) for x in legs_of(traits)] == [("A", True, 2.0), ("B", False, 3.5)]
    assert legs_of({"legs": {"alias": []}}) is None
    assert legs_of(None) is None
    assert legs_of([("A", "MAYBE", 1)]) is None
    with pytest.raises(ValueError):
        payout_in_case(None, None, XOR)


def test_relationship_object_and_comments():
    rel = Relationship("r", RelationshipKind.CROSS_EVENT, "t",
                       [RelationshipMarket("A", "c1"), RelationshipMarket("B", "c2")], ["xor(A, B)  # one of them", ""])
    assert payout_in_case(YY, None, rel) == 1.0


def test_26_markets_timed():
    names = [f"M{i}" for i in range(26)]
    ladder = (names, [f"{a} -> {b}" for a, b in zip(names, names[1:], strict=False)])
    legs = [("M0", "NO", 1.0), ("M25", "YES", 1.0)]
    t = time.monotonic()
    assert payout_in_case(legs, None, ladder) == 1.0
    c = case({"M10": "YES", "M11": "NO"}, "remote")  # breaks M10 -> M11; the rest splits in two chains
    sp = case_space(c, ladder)
    assert len(sp.comps) == 2 and sp.exact
    assert payout_in_case(legs, c, ladder) == 0.0
    assert basket_class(legs, None, [c], ladder) == "valid_remote"
    # exactly one of 26: the case that makes two of them YES pays the all-YES basket twice
    part = (names, [f"exactly_one({', '.join(names)})"])
    every = [(n, "YES", 1.0) for n in names]
    assert basket_class(every, None, [case({"M0": "YES", "M1": "YES"})], part) == "valid_basket"
    # at least one of 26 (2^26 - 1 worlds): too many to enumerate -> free, only cautious
    loose = (names, [f"at_least_one({', '.join(names)})"])
    rc = RelationshipCases(loose, [case({"M0": "NO"})])
    v = rc.verdict(legs_of(every))
    assert v.cautious and v.guaranteed == 0.0 and v.cls == "valid_basket"
    assert time.monotonic() - t < 10.0, "a 26-market relationship takes seconds at most"
    assert CASE_MAX_STATES < 2 ** 26


def test_memo_per_basket():
    rc = RelationshipCases(XOR, [case({"A": "YES", "B": "YES"}, "remote")])
    a = rc.verdict(legs_of(NN))
    assert rc.verdict(legs_of(NN)) is a and a.cls == "valid_remote" and a.hurting == (0,) and a.least == (0.0,)


def test_parse_trade_classes():
    assert parse_trade_classes(None) == ("valid",)
    assert parse_trade_classes("valid_remote,valid") == ("valid", "valid_remote")
    for bad in ("valid_basket", "valid,invalid"):
        with pytest.raises(ValueError):
            parse_trade_classes(bad)


# ------------------------------------------------------------------------------- the studies
def with_cases(tmp_path):
    """The economics fixture (va: w1 YES A + YES B, w2 no legs; vb: w3 NO A + NO B; inv; un) with
    xor(A, B) in the catalog for va, vb and inv, and a cases file: va invalid with a remote case
    {A: YES, B: YES} (w1 is paid twice: valid_basket; w2 has no legs: invalid), vb invalid with
    the same case remote (NO + NO pays nothing: valid_remote), inv uncertain without a case, un
    valid (changes nothing)."""
    obs, cat = build(tmp_path)
    db = Database(cat)
    for rid in ("va", "vb", "inv"):
        db.save_relationship(Relationship(rid, RelationshipKind.CROSS_EVENT, rid,
                                          [RelationshipMarket("A", f"{rid}1"), RelationshipMarket("B", f"{rid}2")],
                                          ["xor(A, B)"]))
    db.close()
    remote = case({"A": "YES", "B": "YES"}, "remote", why="a tie-break clause can make both resolve YES")
    rows = [{"id": "va", "verdict": "invalid", "failure_category": "not_exclusive",
             "cases": [remote, case({"A": "NO", "B": "NO"}, checked="does_not_break")]},
            {"id": "vb", "verdict": "invalid", "failure_category": "not_exclusive",
             "cases": [{**remote, "unproven": "could not decide"}]},
            {"id": "inv", "verdict": "uncertain", "failure_category": "other", "cases": []},
            {"id": "un", "verdict": "valid", "failure_category": "none"}]
    f = tmp_path / "cases.json"
    f.write_text(json.dumps(rows), encoding="utf-8")
    return obs, cat, f


def test_judge_study_with_and_without_cases(tmp_path):
    obs, cat, f = with_cases(tmp_path)
    off = judge_study(obs, cat)
    on = judge_study(obs, cat, cases_from=[f])
    assert "cases_from" not in off and "valid_basket" not in json.dumps(off)
    bv = on["part1"]["by_verdict"]
    assert list(bv) == ["valid_basket", "valid_remote", "invalid", "uncertain", "not_judged", "*"]
    assert (bv["valid_basket"]["relationships"], bv["valid_basket"]["windows"]) == (1, 1)
    assert (bv["valid_remote"]["relationships"], bv["valid_remote"]["windows"]) == (1, 1)
    assert (bv["invalid"]["relationships"], bv["invalid"]["windows"]) == (1, 1)  # va's w2, without legs
    assert bv["uncertain"]["windows"] == 1 and bv["*"]["relationships"] == 4  # 'all' counts va once
    assert "valid" not in bv  # never added into valid
    assert on["part1"]["basket_share"]["peak_profit"] == pytest.approx(30.0 / (30 + 1 + 25 + 100 + 0.05), abs=1e-4)
    cf = on["cases_from"]
    assert (cf["reclassed"], cf["windows_classed"], cf["windows_no_legs"]) == (2, 2, 1)
    assert cf["cases_checked"] == {"breaks": 2, "does_not_break": 1}
    assert (cf["usable_cases"], cf["usable_cases_unproven"]) == (2, 1)
    t = {r["rid"]: r for r in cf["relationships_table"]}
    assert [r["rid"] for r in cf["relationships_table"]] == ["va", "vb"]  # by peak_profit
    assert t["va"]["windows"] == {"valid_basket": 1, "invalid": 1} and t["va"]["catalog_verdict"] == "valid"
    assert t["vb"]["remote_why"] == "a tie-break clause can make both resolve YES" and t["va"]["remote_why"] is None
    text = format_judge_study(on)
    assert "cases from files (--cases-from)" in text and "share on valid_remote:" in text
    assert "valid_basket" in text and "valid_basket" not in format_judge_study(off)
    # a file that only says valid changes nothing but adds its section
    g = tmp_path / "valid.json"
    g.write_text(json.dumps([{"id": "va", "verdict": "valid", "cases": [case({"A": "YES"})]}]), encoding="utf-8")
    same = judge_study(obs, cat, cases_from=[g])
    assert same["part1"]["by_verdict"]["valid"] == off["part1"]["by_verdict"]["valid"]
    assert same["part2"] == off["part2"]


def test_economics_with_and_without_cases_and_trade_classes(tmp_path):
    obs, cat, f = with_cases(tmp_path)
    off = econ(obs, cat)
    on = econ(obs, cat, cases_from=[f])
    assert "cases_from" not in off and "valid_basket" not in json.dumps(off)
    p1 = on["part1"]["by_class"]
    assert list(p1) == ["valid_basket", "valid_remote", "invalid", "uncertain", "not_judged"]
    assert (p1["valid_basket"]["windows"], p1["valid_basket"]["relationships"]) == (1, 1)
    assert (p1["valid_remote"]["windows"], p1["valid_remote"]["relationships"]) == (1, 1)
    assert p1["invalid"]["relationships"] == 1 and "each class" in on["part1"]["unit"]
    assert on["part2"]["each_relationship_once_at_its_best"]["valid_basket"]["peak_profit"] == 30.0
    assert on["part7"]["candidates"] == 0 and "trade_classes" not in on["part7"]  # plain valid only, none left
    wide = econ(obs, cat, cases_from=[f], trade_classes=("valid", "valid_basket", "valid_remote"))
    assert wide["part7"]["candidates"] == 2 and wide["part7"]["trade_classes"] == ["valid", "valid_basket",
                                                                                   "valid_remote"]
    assert wide["part7"]["rule"].startswith("plain valid, valid_basket, valid_remote windows")
    assert wide["part9"]["total"]["windows"] == 2 and wide["part9"]["unit"].startswith("traded classes")
    narrow = econ(obs, cat, cases_from=[f], trade_classes=("valid", "valid_basket"))
    assert narrow["part7"]["candidates"] == 1 and "valid_remote" in narrow["part9"]["rejects"]
    text = format_economics(wide)
    assert "--cases-from: 4 relationships" in text and "basket%" in text
    assert "basket%" not in format_economics(off)
    # the virtual positions take their window's class (va's vp 1 opened by w1, vb's vp 2 by w3)
    assert on["part4"]["time_to_pocket"]["positions_by_class"] == {"valid_basket": 1, "valid_remote": 1}
    # part 6: the window baskets realised by class (w1 valid_basket; w3 valid_remote)
    assert set(on["part6"]["realised_windows"]) >= {"valid_basket", "valid_remote"}


def test_cli_options(tmp_path, monkeypatch):
    from test_cli_study import env as env_fixture

    _, run_cli = env_fixture.__wrapped__(tmp_path, monkeypatch)
    (tmp_path / "run").mkdir()
    obs, cat, f = with_cases(tmp_path / "run")
    base = ("--db", str(obs), "--catalog", str(cat))
    s = json.loads(run_cli("study", "judge", *base, "--json", "--cases-from", str(f)).output)
    assert s["cases_from"]["reclassed"] == 2
    run_cli("study", "judge", *base, "--cases-from", str(tmp_path / "nope.json"), code=2)
    e = json.loads(run_cli("study", "economics", *base, "--json", "--cases-from", str(f),
                           "--trade-classes", "valid,valid_remote").output)
    assert e["part7"]["trade_classes"] == ["valid", "valid_remote"]
    run_cli("study", "economics", *base, "--trade-classes", "valid,valid_basket", code=2)  # needs --cases-from
    run_cli("study", "economics", *base, "--cases-from", str(f), "--trade-classes", "invalid", code=2)


def test_period_and_unknown_relationship(tmp_path):
    obs, cat, f = with_cases(tmp_path)
    g = tmp_path / "other.json"
    g.write_text(json.dumps([{"id": "ghost", "verdict": "invalid", "cases": [case({"A": "YES"})]}]),
                 encoding="utf-8")
    s = judge_study(obs, cat, cases_from=[f, g], since_ms=T0 + 25_000, until_ms=UNTIL)
    cf = s["cases_from"]
    assert cf["not_in_catalog"] == ["ghost"] and cf["windows_classed"] == 1  # w1 (at T0) is before the period
