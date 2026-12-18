"""The judge tests every arrow as written (the "arrow_test" note), the consistency pass over
its verdicts, the recheck of a conflict and the new options of ``apab discover judge``. Offline:
fake backends only; the fixture is a synthetic "dip" threshold ladder (YES when a 1-minute Low is
at or below the threshold), whose true arrows run from the LOWER threshold to the higher one."""

import asyncio
import hashlib
import json
import re

import pytest
from test_discovery_verify_requests import T0, Lock, Wall, observe_db, results, windows
from test_v1_nightly_verify import settings, snapshot
from typer.testing import CliRunner

import apab.cli as cli
from apab.config import Settings
from apab.discovery.llm import FakeBackend
from apab.discovery.prompts import (
    ARROW_TEST,
    ARROW_TEST_FAILED,
    ARROW_TESTS_INCOMPLETE,
    NOTES,
    PROPOSER_SYSTEM,
    VERDICT_SCHEMA,
    VERIFIER_SYSTEM,
    check_arrow_tests,
    claimed_implications,
    proposer_system,
    verdict_schema,
    verifier_system,
)
from apab.discovery.verify import (
    RECHECK,
    REVERSED_ARROW,
    SAME_ARROW,
    _arrow_key,
    find_conflicts,
    judge_conflicts,
    judge_night,
    judge_relationships,
    relationship_arrows,
    stored_verdicts,
)
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.observe.judge_study import recheck_time_ms
from apab.observe.verify_requests import definition_hash
from apab.storage.db import Database

ST = RelationshipStatus
DIP_RULES = ("This market will immediately resolve to \"Yes\" if any Binance 1 minute candle for BTC/USDT between "
             "January 1, 2026, 00:00 and December 31, 2026, 23:59 in the ET timezone has a final \"Low\" price "
             "equal to or lower than the price specified in the title. Otherwise, this market will resolve to "
             "\"No\".")
LEVELS = (50, 45, 40, 35)


def dip_market(k: int) -> Market:
    return Market(condition_id=f"dip{k}", question=f"Will Bitcoin dip to ${k},000 by December 31, 2026?",
                  yes_token_id=f"dip{k}y", no_token_id=f"dip{k}n", event_id="dip",
                  event_title="What price will Bitcoin hit in 2026?", description=DIP_RULES,
                  group_item_title=f"↓ ${k},000", end_date="2027-01-01T04:59:00Z",
                  created_at="2026-01-01T00:00:00Z", market_id=f"g{k}")


def rel(rid: str, prefix: str, constraints, levels=LEVELS) -> Relationship:
    return Relationship(rid, RelationshipKind.INTRA_EVENT, f"{rid} ladder",
                        [RelationshipMarket(f"{prefix}{k}K", f"dip{k}") for k in levels], list(constraints),
                        source="llm:proposer", created_at="2026-11-20T10:00:00Z")


def chain(prefix: str, levels=LEVELS, reverse=False):
    pairs = list(zip(levels, levels[1:], strict=False))
    return [f"{prefix}{b}K -> {prefix}{a}K" if reverse else f"{prefix}{a}K -> {prefix}{b}K" for a, b in pairs]


# The proposer's mistake (higher dip -> lower dip, false), its twin under other aliases, the true ladder.
WRONG = ("llm-wrong", "L", chain("L"))
TWIN = ("llm-twin", "DIP_", chain("DIP_"))
RIGHT = ("llm-right", "D", chain("D", reverse=True))


def catalog(db: Database, *defs) -> dict[str, Relationship]:
    ms = [dip_market(k) for k in LEVELS]
    db.upsert_events([Event("dip", "dip", "What price will Bitcoin hit in 2026?", description="Binance BTC/USDT.",
                            market_condition_ids=tuple(m.condition_id for m in ms), liquidity=1e6)])
    db.upsert_markets(ms)
    out = {}
    for rid, prefix, cons in defs:
        r = rel(rid, prefix, cons)
        assert db.save_relationship(r)
        out[rid] = db.get_relationship(rid)
    return out


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "apab.db")
    yield d
    d.close()


def answer(v="valid", tests=None, **kw):
    out = {"verdict": v, "counterexample": "" if v == "valid" else "a Low of 47,000: L50K YES, L45K NO",
           "issues": [], "suggested_constraints": [], "confidence": "high",
           "failure_category": "none" if v == "valid" else "wrong_direction", **kw}
    if tests is not None:
        out["arrow_tests"] = tests
    return out


def arrow(constraint, holds=True):
    return {"constraint": constraint, "a_yes_when": "Low <= a", "b_yes_when": "Low <= b",
            "test_world": "the Low is between the thresholds", "holds": holds}


def sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ====================================================================== off: byte-identical

# sha256 of the texts the prompts give without the arrow_test note (pinned with the same fixture):
# the system texts, the schema and the judge's whole user message, byte for byte.
PINNED = {
    "verifier_system": "5f8d2dacf705767adcff965d96bec2c787d7198b448fe002a974537c45902ab3",
    "verifier_system_default": "7c332a6bdaa68fa2e2cae0f6707f63521d4fc3ec6f6e5fabeea07b92f0807b78",
    "proposer_system_default": "8ffce895ddb55d5930bc7b8d540dd9a8442832ae82dfdfe98e2d67817c394fcb",
    "verdict_schema": "9cc0104d6273497bb28f16ee4b6d1c5bc0d48b6d4ccf6594da3efdf314be18b6",
    "judge_prompt": "778dd98f31a01b6104c1930d543a29c670c1b6234f4e85f6215ddae68eaf416a",
}


def test_without_the_note_prompt_schema_and_system_texts_are_unchanged():
    d = Settings().discovery
    assert d.verifier_notes == ["live_now"] and ARROW_TEST not in d.prompt_notes
    assert not d.verify_conflict_recheck
    assert sha(VERIFIER_SYSTEM) == PINNED["verifier_system"]
    assert sha(verifier_system(d.verifier_notes)) == PINNED["verifier_system_default"]
    assert sha(proposer_system(d.prompt_notes)) == PINNED["proposer_system_default"]
    assert sha(json.dumps(VERDICT_SCHEMA, sort_keys=True)) == PINNED["verdict_schema"]
    assert verdict_schema(d.verifier_notes) is VERDICT_SCHEMA and verdict_schema(()) is VERDICT_SCHEMA


async def test_the_judge_without_the_note_sends_exactly_todays_call(db):
    rels = catalog(db, WRONG)
    be = FakeBackend({"verify": [answer()]})  # a "valid" with no arrow_tests is accepted as before
    rows = await judge_relationships(db, settings(), be, ["llm-wrong"])
    (call,) = be.calls
    assert call["schema"] is VERDICT_SCHEMA and "arrow_tests" not in call["schema"]["properties"]
    assert call["system"] == verifier_system(["live_now"]) and NOTES[ARROW_TEST][1] not in call["system"]
    assert sha(call["prompt"]) == PINNED["judge_prompt"]
    assert rows[0]["verdict"] == "valid" and "arrow_tests" not in rows[0] and "answered" not in rows[0]
    assert db.get_relationship("llm-wrong").status is rels["llm-wrong"].status


# ====================================================================== on: the note and the schema


def test_the_note_text_and_the_arrow_tests_schema():
    p, v = NOTES[ARROW_TEST]
    system = verifier_system(["live_now", ARROW_TEST])
    assert system.startswith(VERIFIER_SYSTEM) and system.endswith(v) and v not in verifier_system(["live_now"])
    for words in ("BETWEEN the two thresholds", "as written", "wrong_direction", "arrow_tests", "first and the",
                  "B -> A", "at_most_one, exactly_one"):
        assert words in v, words
    assert "Bitcoin" not in v + p and "$" not in v + p and "dip" not in (v + p).lower()  # general text
    assert proposer_system([ARROW_TEST]).startswith(PROPOSER_SYSTEM) and p in proposer_system([ARROW_TEST])
    schema = verdict_schema([ARROW_TEST])
    assert schema["required"][0] == "arrow_tests" and list(schema["properties"])[0] == "arrow_tests"
    assert set(schema["required"]) == {"arrow_tests", *VERDICT_SCHEMA["required"]}
    item = schema["properties"]["arrow_tests"]["items"]
    assert item["required"] == ["constraint", "a_yes_when", "b_yes_when", "test_world", "holds"]
    assert item["properties"]["holds"] == {"type": "boolean"} and item["additionalProperties"] is False
    assert VERDICT_SCHEMA["required"][0] == "verdict"  # the plain schema is not touched


# ====================================================================== the coverage check


def test_coverage_of_a_chain_every_arrow_or_grouped_after_first_and_last():
    cons = chain("L")
    assert claimed_implications(cons) == ["L50K -> L45K", "L45K -> L40K", "L40K -> L35K"]
    full = [arrow(c) for c in cons]
    assert check_arrow_tests(answer(tests=full), cons)["verdict"] == "valid"
    grouped = [arrow("L50K -> L45K"), arrow("L40K -> L35K"), arrow("L45K -> L40K; L40K -> L35K")]
    assert check_arrow_tests(answer(tests=grouped), cons)["verdict"] == "valid"
    # the claim about the ladder in general does not count; neither does the reverse arrow
    got = check_arrow_tests(answer(tests=[arrow("L50K -> L45K"), arrow("L35K -> L40K"), arrow("the ladder")]), cons)
    assert (got["verdict"], got["failure_category"], got["answered"]) == ("uncertain", "other", "valid")
    assert got["issues"][0] == (f"{ARROW_TESTS_INCOMPLETE}: no test of L45K -> L40K; L40K -> L35K "
                                "(tested the other way round: L35K -> L40K)")
    # a failed test: uncertain, whatever else is covered
    got = check_arrow_tests(answer(tests=[*full[:2], arrow("L40K -> L35K", holds=False)], issues=["x"]), cons)
    assert got["verdict"] == "uncertain" and got["issues"] == [f"{ARROW_TEST_FAILED}: L40K -> L35K", "x"]
    # no tests at all; and a verdict that is not "valid" is left as it is
    assert check_arrow_tests(answer(tests=[]), cons)["verdict"] == "uncertain"
    assert check_arrow_tests(answer("invalid", tests=[]), cons) == answer("invalid", tests=[])


def test_grouped_tests_of_a_large_relationship():
    # a partition of ranges against a ladder of thresholds: dozens of implications, which a judge
    # tests "of the same form together" and writes abbreviated (text the DSL cannot read)
    buckets = [f"B{i}" for i in range(8)]
    above = [f"A{i}" for i in range(8)]
    cons = [f"{b} -> not ({' or '.join(above[i + 1:])})" for i, b in enumerate(buckets[:-1])]
    cons += [f"{b} -> {a}" for i, b in enumerate(buckets) for a in above[:i + 1]]
    assert len(claimed_implications(cons)) > 12
    short = [arrow("B0 -> not (A1 or ... or A7)"), arrow("B0 -> A0"), arrow("B7 -> A7"),
             arrow("B1 -> not(A2..A7); the same for B2 to B6"), arrow("Bi -> Aj for every j <= i")]
    got = check_arrow_tests(answer(tests=short), cons)
    assert got["verdict"] == "valid" and got["arrow_tests_grouped"] == {"explicit": 4, "claimed": len(cons)}
    # a bundle "A -> not (X or Y)" is covered by its parts
    parts = [arrow(f"B6 -> not {above[7]}"), *short]
    assert check_arrow_tests(answer(tests=parts), cons)["arrow_tests_grouped"]["explicit"] == 5
    # fewer than two tested implications, or no abbreviated entry at all: incomplete as before
    assert check_arrow_tests(answer(tests=[short[1], short[4]]), cons)["verdict"] == "uncertain"
    assert check_arrow_tests(answer(tests=[short[1], short[2]]), cons)["verdict"] == "uncertain"
    # an explicit test of the other direction of a claimed arrow: never accepted as grouped
    got = check_arrow_tests(answer(tests=[*short, arrow("A3 -> B5")]), cons)
    assert got["verdict"] == "uncertain" and "tested the other way round: A3 -> B5" in got["issues"][0]
    # a failed test still decides
    assert check_arrow_tests(answer(tests=[*short, arrow("B3 -> A3", holds=False)]), cons)["verdict"] == "uncertain"
    # a short ladder gets no such allowance: every arrow, as before
    ladder = chain("L")
    got = check_arrow_tests(answer(tests=[arrow("L50K -> L45K"), arrow("L40K -> L35K"), arrow("L45K -> ... -> L35K")]),
                            ladder)
    assert got["verdict"] == "uncertain"


def test_an_elided_test_names_the_one_claim_it_spells():
    cons = ["B0 -> not (A1 or A2 or A3 or A4)", "B1 -> not (A2 or A3 or A4)", "B4 -> A1 or A2 or A3 or A4"]
    tests = [arrow("B0 -> not (A1 or ... or A4)"), arrow("B1 -> not(A2..A4)"), arrow("B4 -> A1 or … or A4")]
    assert check_arrow_tests(answer(tests=tests), cons)["verdict"] == "valid"
    # the antecedent must be written out, the consequent must say something, and one claim only
    for bad in ("... -> not (A2 or A3 or A4)", "B1 -> ...", "B1 -> not (A2 or ... or A9)"):
        got = check_arrow_tests(answer(tests=[tests[0], arrow(bad), tests[2]]), cons)
        assert got["verdict"] == "uncertain", bad
    two = ["B0 -> not (A1 or A2 or A4)", "B0 -> not (A1 or A3 or A4)"]
    assert check_arrow_tests(answer(tests=[arrow("B0 -> not (A1 or ... or A4)")]), two)["verdict"] == "uncertain"
    # the other direction never matches
    assert check_arrow_tests(answer(tests=[arrow("A1 or ... or A4 -> B4")]), ["B4 -> A1 or A2 or A3 or A4"])[
        "verdict"] == "uncertain"


def test_coverage_of_an_equivalence_needs_both_directions():
    cons = ["A <-> B"]
    assert claimed_implications(cons) == ["A -> B", "B -> A"]
    assert check_arrow_tests(answer(tests=[arrow("A -> B")]), cons)["verdict"] == "uncertain"
    assert check_arrow_tests(answer(tests=[arrow("A <-> B")]), cons)["verdict"] == "uncertain"  # each on its own
    assert check_arrow_tests(answer(tests=[arrow("A -> B"), arrow("B -> A")]), cons)["verdict"] == "valid"
    assert check_arrow_tests(answer(tests=[arrow("A → B"), arrow("implies(B, A)")]), cons)["verdict"] == "valid"


def test_coverage_of_a_mixed_relationship_only_implications_need_tests():
    cons = ["exactly_one(A, B, C)", "at_most_one(D, E)", "D -> A  # a comment", "all(E -> B, not C -> not D)"]
    assert claimed_implications(cons) == ["D -> A", "E -> B", "not C -> not D"]
    tests = [arrow("D -> A"), arrow("E -> B"), arrow("not C -> not D")]
    assert check_arrow_tests(answer(tests=tests), cons)["verdict"] == "valid"
    assert check_arrow_tests(answer(tests=tests[:2]), cons)["verdict"] == "uncertain"
    assert check_arrow_tests(answer(tests=[]), ["exactly_one(A, B, C)"])["verdict"] == "valid"


def test_coverage_of_a_bundled_implication_by_its_parts():
    # a judge may test "A or B -> C" as "A -> C" and "B -> C"
    cons = ["A or B -> C", "D -> E and F"]
    whole = [arrow("A or B -> C"), arrow("D -> E and F")]
    parts = [arrow("A -> C"), arrow("B -> C"), arrow("D -> E"), arrow("D -> F")]
    assert check_arrow_tests(answer(tests=whole), cons)["verdict"] == "valid"
    assert check_arrow_tests(answer(tests=parts), cons)["verdict"] == "valid"
    one_missing = check_arrow_tests(answer(tests=parts[:1] + parts[2:]), cons)
    assert one_missing["verdict"] == "uncertain"
    assert one_missing["issues"][0].startswith(f"{ARROW_TESTS_INCOMPLETE}: no test of A or B -> C")
    # a part of the wrong side does not cover: "C -> A" is not a part of "A or B -> C"
    assert check_arrow_tests(answer(tests=[arrow("C -> A"), arrow("B -> C"), *parts[2:]]), cons)["verdict"] == "uncertain"


async def test_with_the_note_a_valid_without_full_or_passing_tests_is_stored_uncertain(db, tmp_path):
    rels = catalog(db, WRONG, TWIN, RIGHT)
    s = settings(verifier_notes=["live_now", ARROW_TEST])
    cons = chain("L")
    be = FakeBackend({"verify": [
        answer(tests=[arrow(cons[0])]),  # llm-wrong: incomplete
        answer(tests=[arrow(c, holds=c != "DIP_45K -> DIP_40K") for c in chain("DIP_")]),  # llm-twin: one fails
        answer(tests=[arrow(c) for c in chain("D", reverse=True)]),  # llm-right: complete
    ]})
    store, vr = observe_db(tmp_path, rels)
    w = windows(store, *[(rid, T0 + i, None, 5.0 - i) for i, rid in enumerate(rels)])
    for i, rid in enumerate(rels):
        vr.on_window_open(rid, w[i], -0.01, 10.0, T0 + i)
    store.flush()
    night = await judge_night(db, s, be, observe_db=store.path, lock=Lock(), wall_ms=Wall())
    assert all(c["schema"]["required"][0] == "arrow_tests" and NOTES[ARROW_TEST][1] in c["system"] for c in be.calls)
    got = {r["rid"]: r for r in results(db).values()}
    assert got["llm-wrong"]["verdict"] == "uncertain"
    assert got["llm-wrong"]["issues"][0].startswith(f"{ARROW_TESTS_INCOMPLETE}: no test of L45K -> L40K")
    assert got["llm-twin"]["verdict"] == "uncertain"
    assert got["llm-twin"]["issues"][0] == f"{ARROW_TEST_FAILED}: DIP_45K -> DIP_40K"
    assert got["llm-right"]["verdict"] == "valid"
    assert night.verdicts["open"] == {"valid": 1, "invalid": 0, "uncertain": 2}
    assert all(db.get_relationship(rid).status is ST.PROPOSED for rid in rels)


# ====================================================================== the consistency pass


def test_canonical_arrows_are_on_condition_ids_whatever_the_aliases():
    a = relationship_arrows(rel(*WRONG))
    b = relationship_arrows(rel(*TWIN))
    c = relationship_arrows(rel(*RIGHT))
    assert set(a) == set(b) and len(a) == 3
    assert not set(a) & set(c)  # the reverse arrows
    key = _arrow_key(("dip50", True), ("dip45", True))
    assert key == _arrow_key(("dip45", False), ("dip50", False))  # its contrapositive
    assert a[key] == ("L50K -> L45K", "L45K -> L50K")
    # a contrapositive is the same arrow; an equivalence gives both; a chain A -> B -> C is A -> (B -> C)
    contra = rel("x", "Z", ["not Z45K -> not Z50K"], levels=(50, 45))
    assert set(relationship_arrows(contra)) == {key}
    iff = rel("y", "Y", ["Y50K <-> Y45K"], levels=(50, 45))
    assert len(relationship_arrows(iff)) == 2
    assert relationship_arrows(rel("z", "C", ["C50K -> C45K -> C40K"], levels=(50, 45, 40))) == {}


def test_conflicts_same_arrow_reversed_arrow_and_nothing_on_consistent_verdicts():
    rels = {r.id: r for r in (rel(*WRONG), rel(*TWIN), rel(*RIGHT))}
    got = find_conflicts({"llm-wrong": {"verdict": "valid", "failure_category": "none"},
                          "llm-twin": {"verdict": "invalid", "failure_category": "wrong_direction"}}, rels)
    (c,) = got
    assert (c.kind, c.valid, c.other) == (SAME_ARROW, ("llm-wrong",), "llm-twin")
    assert c.arrows["llm-wrong"] == ["L50K -> L45K", "L45K -> L40K", "L40K -> L35K"]
    assert c.arrows["llm-twin"][0] == "DIP_50K -> DIP_45K" and c.id == "same_arrow:llm-twin:llm-wrong"
    (c,) = find_conflicts({"llm-wrong": {"verdict": "valid"}, "llm-right": {"verdict": "valid"}}, rels)
    assert (c.kind, set(c.valid), c.other) == (REVERSED_ARROW, {"llm-wrong", "llm-right"}, "")
    assert c.reverses["llm-right"][0] == "D50K -> D45K"
    # consistent: the wrong ones invalid, the right one valid; and an invalid for another reason
    assert find_conflicts({"llm-wrong": {"verdict": "invalid", "failure_category": "wrong_direction"},
                           "llm-twin": {"verdict": "invalid", "failure_category": "wrong_direction"},
                           "llm-right": {"verdict": "valid"}}, rels) == []
    assert find_conflicts({"llm-wrong": {"verdict": "valid"},
                           "llm-twin": {"verdict": "invalid", "failure_category": "timing_window_differs"}}, rels) == []
    # an equivalence claimed by one side is no reversed-arrow conflict
    rels["eq"] = rel("eq", "E", ["E50K <-> E45K"], levels=(50, 45))
    assert find_conflicts({"llm-right": {"verdict": "valid"}, "eq": {"verdict": "valid"}}, rels) == []


def stored(db, rid, verdict, category, *, uid="obs-1", req=1, calls=1, issues=()):
    r = db.get_relationship(rid)
    db.save_verification_results([{
        "obs_uid": uid, "req_id": req, "rid": rid, "trigger": "open", "def_hash": definition_hash(r),
        "requested_ms": T0, "picked_ms": T0 + 10, "done_ms": T0 + 20, "model": "judge", "verdict": verdict,
        "failure_category": category, "confidence": "high", "issues": list(issues), "reused": 0, "calls": calls,
        "error": None, "status_after": "proposed", "source_trigger": "open"}])


def test_the_pass_on_stored_verdicts_reads_only_and_skips_older_definitions(db, tmp_path):
    catalog(db, WRONG, TWIN, RIGHT)
    stored(db, "llm-wrong", "valid", "none", req=1)
    stored(db, "llm-twin", "invalid", "wrong_direction", req=2, issues=["counterexample: a Low of 47,000"])
    stored(db, "llm-right", "valid", "none", req=3)
    before = snapshot(tmp_path / "apab.db", skip=())
    got = judge_conflicts(db)
    assert snapshot(tmp_path / "apab.db", skip=()) == before
    assert (got["verdicts"], got["conflicts"]) == (3, 2)
    assert got["by_kind"] == {SAME_ARROW: 1, REVERSED_ARROW: 1}
    assert got["ids"] == ["reversed_arrow:llm-right:llm-wrong", "same_arrow:llm-twin:llm-wrong"]
    # a relationship re-saved with other constraints: its old verdict no longer counts
    r = db.get_relationship("llm-wrong")
    r.constraints = chain("L", reverse=True)
    assert db.save_relationship(r)
    assert judge_conflicts(db)["conflicts"] == 0
    assert "llm-wrong" not in stored_verdicts(db)[0]


# ====================================================================== the recheck


async def test_the_recheck_judges_each_valid_side_once_and_stores_the_second_verdict(db, tmp_path):
    rels = catalog(db, WRONG, TWIN, RIGHT)
    stored(db, "llm-twin", "invalid", "wrong_direction", uid="old", req=7,
           issues=["reversed", "counterexample: a Low of 47,000 makes L50K YES and L45K NO"])
    store, vr = observe_db(tmp_path, {k: rels[k] for k in ("llm-wrong", "llm-right")})
    (w1, w2) = windows(store, ("llm-wrong", T0 + 1, None, 9.0), ("llm-right", T0 + 2, None, 1.0))
    vr.on_window_open("llm-wrong", w1, -0.02, 10.0, T0 + 1)
    vr.on_window_open("llm-right", w2, -0.01, 10.0, T0 + 2)
    store.flush()
    first_calls: list[str] = []

    def judge(system, prompt, schema):
        if "<<<CLAIM" not in prompt:  # the night's first judgements (old judge: valid, valid)
            assert schema is VERDICT_SCHEMA
            first_calls.append(prompt)
            return answer()
        assert schema["required"][0] == "arrow_tests" and NOTES[ARROW_TEST][1] in system
        if "L50K" in prompt:
            assert "a Low of 47,000 makes L50K YES" in prompt and "may be wrong" in prompt
            assert "L45K -> L50K" in prompt  # the reverse, in this relationship's own aliases
            return answer("invalid", tests=[arrow("L50K -> L45K", holds=False)])
        assert "D50K -> D45K" in prompt  # llm-right sees the reverse in its aliases
        return answer(tests=[arrow(c) for c in chain("D", reverse=True)])

    be = FakeBackend({"verify": judge})
    s = settings(verify_conflict_recheck=True, verify_parallel=1)
    before = {rid: db.get_relationship(rid).status for rid in rels}
    night = await judge_night(db, s, be, observe_db=store.path, lock=Lock(), wall_ms=Wall())
    assert len(first_calls) == 2 and len(be.calls) == 4  # one more call per valid side
    summary = night.summary()
    assert summary["conflicts"]["count"] == 2 and summary["recheck"]["rechecked"] == 2
    assert summary["recheck"]["changed"] == 1 and summary["recheck"]["calls"] == 2
    assert "conflicts 2 (rechecked 2, no longer valid 1, 2 call(s))" in night.line()
    got = {r["rid"]: r for r in results(db).values()}
    wrong = got["llm-wrong"]
    assert (wrong["verdict"], wrong["failure_category"], wrong["calls"]) == ("invalid", "wrong_direction", 2)
    assert wrong["issues"][0].startswith(f"{RECHECK} (") and "first verdict valid / none / confidence high" in \
        wrong["issues"][0]
    # the header carries the time the second verdict was made (the rows keep the first's times)
    at = re.match(rf"{RECHECK} \(([^)]*)\) at (\d{{4}}-\d\d-\d\dT\d\d:\d\d:\d\dZ): first verdict ", wrong["issues"][0])
    assert at is not None and at.group(1) == "reversed_arrow:llm-right:llm-wrong, same_arrow:llm-twin:llm-wrong"
    assert recheck_time_ms(wrong["issues"]) is not None
    assert recheck_time_ms(wrong["issues"]) >= wrong["done_ms"] - wrong["done_ms"] % 1000
    assert any(i.startswith("counterexample: ") for i in wrong["issues"])
    right = got["llm-right"]
    assert (right["verdict"], right["calls"]) == ("valid", 2) and right["issues"][0].startswith(RECHECK)
    assert got["llm-twin"]["calls"] == 1 and got["llm-twin"]["issues"][0] == "reversed"  # never rechecked
    assert {rid: db.get_relationship(rid).status for rid in rels} == before  # no status change
    assert db._query("SELECT COUNT(*) AS n FROM verdict_templates")[0]["n"] == 0
    # a second night: llm-wrong is invalid now, so no conflict is left - and no call
    night2 = await judge_night(db, s, be, observe_db=store.path, lock=Lock(), wall_ms=Wall())
    assert len(be.calls) == 4 and night2.summary()["conflicts"]["count"] == 0 and night2.recheck == {}


async def test_without_the_recheck_setting_the_pass_reports_and_calls_nothing_more(db, tmp_path):
    rels = catalog(db, WRONG, TWIN)
    stored(db, "llm-twin", "invalid", "wrong_direction", uid="old", req=7)
    store, vr = observe_db(tmp_path, {"llm-wrong": rels["llm-wrong"]})
    (w1,) = windows(store, ("llm-wrong", T0 + 1, None, 9.0))
    vr.on_window_open("llm-wrong", w1, -0.02, 10.0, T0 + 1)
    store.flush()
    be = FakeBackend({"verify": [answer()]})
    night = await judge_night(db, settings(), be, observe_db=store.path, lock=Lock(), wall_ms=Wall())
    assert len(be.calls) == 1 and night.recheck == {}
    assert night.summary()["conflicts"]["ids"] == ["same_arrow:llm-twin:llm-wrong"]
    assert "conflicts 1; stopped: done" in night.line()


# ====================================================================== discover judge / judge-conflicts


def config(tmp_path):
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path}"\ndb_path = "{tmp_path / "apab.db"}"\n')
    return cfg


async def test_cli_judge_note_from_file_and_out(db, tmp_path, monkeypatch):
    catalog(db, WRONG, RIGHT)
    ids = tmp_path / "ids.txt"
    ids.write_text("# the suspects\nllm-wrong\n\nllm-right  # the true ladder\n")
    be = FakeBackend({"verify": [answer(tests=[arrow("L50K -> L45K")]),
                                 answer(tests=[arrow(c) for c in chain("D", reverse=True)])]})
    monkeypatch.setattr(cli, "_llm_backend", lambda settings, *a, **k: (be, settings))
    before = snapshot(tmp_path / "apab.db")
    out = tmp_path / "rows.json"
    result = await asyncio.to_thread(CliRunner().invoke, cli.app, [
        "--config", str(config(tmp_path)), "discover", "judge", "--from-file", str(ids), "--note", ARROW_TEST,
        "--out", str(out)])
    assert result.exit_code == 0, result.output
    assert snapshot(tmp_path / "apab.db") == before  # nothing but llm_calls
    assert all(NOTES[ARROW_TEST][1] in c["system"] for c in be.calls) and len(be.calls) == 2
    rows = json.loads(out.read_text())
    assert [r["id"] for r in rows] == ["llm-wrong", "llm-right"]
    assert (rows[0]["verdict"], rows[0]["answered"]) == ("uncertain", "valid")
    assert rows[0]["arrow_tests"][0]["constraint"] == "L50K -> L45K" and rows[1]["verdict"] == "valid"
    assert "arrow L50K -> L45K: holds" in result.output and "2 row(s) written" in result.output
    # the run's config is not changed: without --note, today's call
    be2 = FakeBackend({"verify": [answer()]})
    monkeypatch.setattr(cli, "_llm_backend", lambda settings, *a, **k: (be2, settings))
    result = await asyncio.to_thread(CliRunner().invoke, cli.app, [
        "--config", str(config(tmp_path)), "discover", "judge", "--id", "llm-wrong", "--json"])
    assert result.exit_code == 0 and be2.calls[0]["schema"] is VERDICT_SCHEMA
    # errors: no id, an unknown note
    for args in (["discover", "judge"], ["discover", "judge", "--id", "x", "--note", "typo"]):
        bad = CliRunner().invoke(cli.app, ["--config", str(config(tmp_path)), *args])
        assert bad.exit_code != 0


def test_cli_judge_conflicts_is_read_only(db, tmp_path):
    catalog(db, WRONG, TWIN)
    stored(db, "llm-wrong", "valid", "none", req=1)
    stored(db, "llm-twin", "invalid", "wrong_direction", req=2)
    before = snapshot(tmp_path / "apab.db", skip=())
    cfg = config(tmp_path)
    result = CliRunner().invoke(cli.app, ["--config", str(cfg), "discover", "judge-conflicts", "--json"])
    assert result.exit_code == 0, result.output
    got = json.loads(result.output)
    assert got["conflicts"] == 1 and got["ids"] == ["same_arrow:llm-twin:llm-wrong"]
    text = CliRunner().invoke(cli.app, ["--config", str(cfg), "discover", "judge-conflicts"]).output
    assert "1 conflict(s) among 2 verdict(s)" in text and "llm-wrong: L50K -> L45K" in text
    assert snapshot(tmp_path / "apab.db", skip=()) == before
