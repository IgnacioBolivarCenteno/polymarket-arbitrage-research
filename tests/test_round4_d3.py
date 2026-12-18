"""The deterministic guards behind auto-activation.

* A claim over a negRisk event's questions must keep every outcome the chain allows: each
  question winning alone (and, unless they are the complete v2 set, none of them winning).
* Inside a cumulative ("by <date>") event a date ladder runs earlier -> later: constraints
  that rule out "the later market YES, the earlier one NO" are rejected.
* ``enumerate_states`` bounds the work it does, not only the worlds it finds, and hitting
  that bound never counts as a pass.
"""

import re
import signal
from contextlib import contextmanager

import pytest

from apab.config import Settings
from apab.discovery.llm import FakeBackend
from apab.discovery.pipeline import (
    RULES_CHANGE,
    check_relationship,
    check_rules_changes,
    rules_baseline,
    run_discovery,
)
from apab.logic.dsl import DSLError, parse_constraint
from apab.logic.states import InfeasibleConstraints, TooManyStates, enumerate_states
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import Database

END = "2026-12-10T19:00:00Z"


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "d3.db")
    yield d
    d.close()


@contextmanager
def deadline(seconds):
    """Fail instead of hanging: the unbounded search this guards against runs for hours."""
    def expired(signum, frame):
        raise TimeoutError(f"still running after {seconds} s")
    old = signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, old)


def mk(cid, question, event, **kw):
    kw.setdefault("end_date", END)
    kw.setdefault("description", f"This market resolves YES if {question.lower()} Otherwise NO.")
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N",
                  event_id=event, event_title=f"Event {event}", **kw)


def rel(pairs, constraints, kind=RelationshipKind.INTRA_EVENT, rid="x"):
    return Relationship(rid, kind, "t", [RelationshipMarket(a, c) for a, c in pairs], list(constraints))


def settings(approval_mode="auto_all", max_states=None):
    s = Settings()
    s.discovery.cross_event_groups = True  # these tests cover the "most similar events" groups (off by default)
    # Pre-protocol pipeline behaviour these tests assert: verifiers run right after proposing
    # (discovery.verify_mode now defaults to "on_demand").
    s.discovery.verify_mode = "inline"
    # ...and every proposal verified by its own verifier calls (discovery.template_reuse would reuse
    # the verdict of an identical earlier relationship instead).
    s.discovery.template_reuse = False
    # ...and the LLM proposal is the first to save the chain (discovery.code_ladders would save the
    # catalog's ladder families PROPOSED at the start of the run, making the proposal a duplicate).
    s.discovery.code_ladders = False
    s.discovery.approval_mode = approval_mode
    if max_states is not None:
        s.strategy.max_states = max_states
    return s


def ref_for(prompt, needle):
    for ref, question in re.findall(r"### (M\d+)\nquestion: (.*)", prompt):
        if needle in question:
            return ref
    raise AssertionError(f"{needle!r} not in the proposer prompt")


def proposer(markets, constraints, extra_refs=()):
    """Proposer reply over ``markets`` = [(question needle, alias)], plus ``extra_refs`` = [(ref, alias)]
    that name no market of the group; nothing for a group without those markets."""
    def respond(system, prompt, schema):
        if any(needle not in prompt for needle, _ in markets):
            return {"relationships": [], "notes": ""}
        refs = [{"ref": ref_for(prompt, n), "alias": a} for n, a in markets]
        refs += [{"ref": r, "alias": a} for r, a in extra_refs]
        return {"relationships": [{"title": "t", "markets": refs, "constraints": list(constraints),
                                   "reasoning": "r", "edge_cases": [], "risks": [], "confidence": "high"}],
                "notes": ""}
    return respond


def ok():
    return {"verdict": "valid", "counterexample": "", "issues": [], "suggested_constraints": [], "confidence": "high",
            "failure_category": "none"}


def verify_calls(be):
    return [c for c in be.calls if c["purpose"] == "verify"]


def only_relationship(db):
    (r,) = db.list_relationships()
    return r


# ====================================================================== negRisk single winners

FED_Q = {"f50": "Fed decreases interest rates by 50+ bps after the December 2026 meeting?",
         "f25": "Fed decreases interest rates by 25 bps after the December 2026 meeting?",
         "fh": "No change in Fed interest rates after the December 2026 meeting?",
         "fk": "Fed increases interest rates by 25+ bps after the December 2026 meeting?"}
FED4 = (("CUT_50", "f50"), ("CUT_25", "f25"), ("HOLD", "fh"), ("HIKE", "fk"))


def fed():
    return {c: mk(c, q, "fed", neg_risk=True, neg_risk_market_id="0xnr") for c, q in FED_Q.items()}


def fed_check(pairs, constraints, extra=None, kind=RelationshipKind.INTRA_EVENT):
    ms = {**fed(), **(extra or {})}
    sets = {"fed": [ms[c] for c in FED_Q]}
    for m in (extra or {}).values():
        sets.setdefault(m.event_id, []).append(m)
    return check_relationship(rel(pairs, constraints, kind), ms, Settings(), event_markets=sets)


@pytest.mark.parametrize(("pairs", "constraints", "who"), [
    (FED4, ["CUT_50 -> CUT_25"], "CUT_50"),  # the ladder confusion over buckets
    (FED4[:2], ["CUT_50 <-> CUT_25"], "any one of CUT_50, CUT_25"),  # "duplicates" inside one event
    (FED4[:2], ["not xor(CUT_50, CUT_25)"], "any one of CUT_50, CUT_25"),
])
def test_u09_claims_that_rule_out_a_single_winner_are_rejected(pairs, constraints, who):
    problems = fed_check(pairs, constraints)
    assert any(f"rule out that {who} resolves YES while the rest of" in p and "negRisk event fed" in p
               for p in problems), problems


def v2_set():
    def pid(cond, outcome, arity=2):
        return str((2 << 248) | (987654321 << 120) | (arity << 104) | (cond << 8) | outcome)
    return {f"v{i}": Market(condition_id=f"v{i}", question=f"Will {n} win?", yes_token_id=pid(i, 0),
                            no_token_id=pid(i, 1), event_id="V", neg_risk=True, protocol_version="v2",
                            is_other=n == "Other", group_item_title=n, end_date=END)
            for i, n in enumerate(["Alice", "Bob", "Other"])}


def test_u09_complete_v2_exemption_still_needs_every_single_winner():
    ms = v2_set()
    pairs = (("ALICE", "v0"), ("BOB", "v1"), ("OTHER", "v2"))
    for constraints in (["ALICE or BOB"], ["ALICE or BOB", "OTHER -> not ALICE"]):
        problems = check_relationship(rel(pairs, constraints), ms, Settings(), event_markets={"V": list(ms.values())})
        assert any("rule out that OTHER resolves YES" in p for p in problems), problems
    assert check_relationship(rel(pairs, ["exactly_one(ALICE, BOB, OTHER)"]), ms, Settings(),
                              event_markets={"V": list(ms.values())}) == []


@pytest.mark.parametrize("constraints", [["at_most_one(CUT_50, CUT_25)"], ["CUT_50 -> not CUT_25"]])
def test_u09_valid_claims_inside_the_event_still_pass(constraints):
    assert fed_check(FED4[:2], constraints) == []


def test_u09_valid_cross_event_claims_still_pass():
    extra = {"any": mk("any", "Will the Fed cut rates after the December 2026 meeting?", "fedcut"),
             "hike": mk("hike", "Will the Fed hike rates after the December 2026 meeting?", "fedcut")}
    assert fed_check((("CUT_50", "f50"), ("CUT_25", "f25"), ("ANY", "any")), ["ANY <-> (CUT_50 or CUT_25)"],
                     extra, RelationshipKind.CROSS_EVENT) == []
    assert fed_check((("HIKE", "fk"), ("ANY_HIKE", "hike")), ["HIKE -> ANY_HIKE"],
                     extra, RelationshipKind.CROSS_EVENT) == []


@pytest.fixture
def fed_db(db):
    ms = fed()
    db.upsert_events([Event("fed", "fed", "Fed decision in December?", market_condition_ids=tuple(ms),
                            neg_risk=True, neg_risk_market_id="0xnr", liquidity=50_000.0)])
    db.upsert_markets(list(ms.values()))
    other = [mk("any", "Will the Fed cut rates after the December 2026 meeting?", "fedcut"),
             mk("big", "Will the Fed cut 50 bps after the December 2026 meeting?", "fedcut")]
    db.upsert_events([Event("fedcut", "fedcut", "Fed December decision: cuts?",
                            market_condition_ids=tuple(m.condition_id for m in other), liquidity=50_000.0)])
    db.upsert_markets(other)
    return db


async def test_u09_auto_all_never_activates_a_claim_that_rules_out_a_single_winner(fed_db):
    prop = proposer([(FED_Q[c], a) for a, c in FED4], ["CUT_50 -> CUT_25"])
    be = FakeBackend({"propose": prop, "verify": [ok()] * 4})
    rep = await run_discovery(fed_db, settings("auto_all"), be)
    assert rep.activated == 0 and rep.rejected == 1
    r = only_relationship(fed_db)
    assert r.status is RelationshipStatus.REJECTED and r.approved_by is None
    assert any("rule out that CUT_50 resolves YES" in p for p in r.verification["checks"]["problems"])
    assert verify_calls(be) == []  # rejected before any verifier call


def test_u09_rules_check_suspends_a_row_saved_before_the_check(fed_db):
    r = rel(FED4, ["CUT_50 -> CUT_25"])
    r.source, r.status, r.approved_by = "llm:test", RelationshipStatus.ACTIVE, "auto:auto_all"
    r.verification.update(rules_baseline(fed_db, r))
    fed_db.save_relationship(r)
    assert check_rules_changes(fed_db) == ["x"]
    saved = fed_db.get_relationship("x")
    assert saved.status is RelationshipStatus.SUSPENDED
    assert any("rule out that CUT_50 resolves YES" in p for p in saved.verification[RULES_CHANGE]["problems"])


# ====================================================================== date ladders

CF = {"dec": ("Ceasefire by December 31, 2026?", "2026-12-31T00:00:00Z"),
      "jan": ("Ceasefire by January 25, 2027?", "2027-01-25T00:00:00Z"),
      "mar": ("Ceasefire by March 31, 2027?", "2027-03-31T00:00:00Z")}


def ceasefire(cumulative=True, **dates):
    ms = {c: mk(c, q, "cf", end_date=dates.get(c, end)) for c, (q, end) in CF.items()}
    ev = Event("cf", "cf", "Ceasefire by ...?", market_condition_ids=tuple(ms), cumulative_markets=cumulative,
               liquidity=50_000.0)
    return ms, {"cf": ev}


def cf_check(pairs, constraints, cumulative=True, extra=None, **dates):
    ms, events = ceasefire(cumulative, **dates)
    for m in (extra or {}).values():
        ms[m.condition_id] = m
        events.setdefault(m.event_id, Event(m.event_id, m.event_id, "other", market_condition_ids=(m.condition_id,)))
    kind = RelationshipKind.CROSS_EVENT if extra else RelationshipKind.INTRA_EVENT
    return check_relationship(rel(pairs, constraints, kind), ms, Settings(), events=events)


@pytest.mark.parametrize(("pairs", "constraints"), [
    ((("BY_DEC", "dec"), ("BY_JAN", "jan")), ["BY_JAN -> BY_DEC"]),  # written backwards
    ((("BY_DEC", "jan"), ("BY_JAN", "dec")), ["BY_DEC -> BY_JAN"]),  # right-looking, aliases swapped
    ((("BY_DEC", "dec"), ("BY_JAN", "jan")), ["BY_DEC <-> BY_JAN"]),  # an equivalence across dates
    ((("BY_DEC", "dec"), ("BY_JAN", "jan")), ["not BY_JAN or BY_DEC"]),
])
def test_u17_backwards_date_ladders_are_rejected(pairs, constraints):
    problems = cf_check(pairs, constraints)
    later = next(a for a, c in pairs if c == "jan")
    earlier = next(a for a, c in pairs if c == "dec")
    assert any(f"rule out {later}=YES with {earlier}=NO" in p and "cumulative event cf" in p and "25 days" in p
               for p in problems), problems


def test_u17_one_backwards_rung_or_a_chain_through_another_event_is_rejected():
    three = (("DEC", "dec"), ("JAN", "jan"), ("MAR", "mar"))
    problems = cf_check(three, ["DEC -> JAN", "MAR -> JAN"])
    assert any("rule out MAR=YES with JAN=NO" in p for p in problems), problems
    assert not any("rule out JAN=YES with DEC=NO" in p for p in problems), problems
    x = {"x": mk("x", "Will the talks be held?", "talks")}
    problems = cf_check((("DEC", "dec"), ("JAN", "jan"), ("X", "x")), ["JAN -> X", "X -> DEC"], extra=x)
    assert any("rule out JAN=YES with DEC=NO" in p for p in problems), problems


def test_u17_ladders_in_the_right_direction_and_undated_claims_pass():
    pairs = (("BY_DEC", "dec"), ("BY_JAN", "jan"))
    assert cf_check(pairs, ["BY_DEC -> BY_JAN"]) == []
    assert cf_check((("DEC", "dec"), ("JAN", "jan"), ("MAR", "mar")), ["DEC -> JAN", "JAN -> MAR"]) == []
    # thresholds measured at one moment whose end dates differ by hours on one day are no date ladder
    assert cf_check((("HI", "dec"), ("LO", "jan")), ["HI -> LO"], dec="2026-12-31T19:00:00Z",
                    jan="2026-12-31T14:00:00Z") == []
    # only cumulative events are judged, and only when the caller passes the events
    assert cf_check(pairs, ["BY_JAN -> BY_DEC"], cumulative=False) == []
    ms, _ = ceasefire()
    assert check_relationship(rel(pairs, ["BY_JAN -> BY_DEC"]), ms, Settings()) == []


def cf_db(db, **dates):
    ms, events = ceasefire(**dates)
    db.upsert_events(list(events.values()))
    db.upsert_markets(list(ms.values()))
    return db


async def test_u17_auto_all_never_activates_a_backwards_date_ladder(db):
    cf_db(db)
    be = FakeBackend({"propose": proposer([("December 31", "BY_DEC"), ("January 25", "BY_JAN")], ["BY_JAN -> BY_DEC"]),
                      "verify": [ok()] * 4})
    rep = await run_discovery(db, settings("auto_all"), be)
    assert rep.activated == 0 and rep.rejected == 1
    r = only_relationship(db)
    assert r.status is RelationshipStatus.REJECTED and r.approved_by is None
    assert any("date ladder runs EARLIER -> LATER" in p for p in r.verification["checks"]["problems"])
    assert verify_calls(be) == []


async def test_u17_auto_all_waits_for_a_person_when_the_ladder_cannot_be_dated(db):
    cf_db(db, jan=None)
    be = FakeBackend({"propose": proposer([("December 31", "BY_DEC"), ("January 25", "BY_JAN")], ["BY_DEC -> BY_JAN"]),
                      "verify": [ok()] * 4})
    rep = await run_discovery(db, settings("auto_all"), be)
    assert rep.activated == 0 and rep.verified == 1
    r = only_relationship(db)
    assert r.status is RelationshipStatus.VERIFIED and r.approved_by is None
    assert any("no end date" in b and "BY_JAN" in b for b in r.verification["auto_activation_blocked"])


async def test_u17_correct_ladder_still_auto_activates(db):
    cf_db(db)
    be = FakeBackend({"propose": proposer([("December 31", "BY_DEC"), ("January 25", "BY_JAN")], ["BY_DEC -> BY_JAN"]),
                      "verify": [ok()] * 4})
    rep = await run_discovery(db, settings("auto_all"), be)
    assert rep.activated == 1
    assert only_relationship(db).status is RelationshipStatus.ACTIVE


# ====================================================================== bounded enumeration


def parity(names):
    expr = names[-1]
    for n in reversed(names[:-1]):
        expr = f"xor({n}, {expr})"
    return expr


def test_u18_search_that_finds_no_world_is_bounded():
    names = [f"A{i}" for i in range(40)]
    chain = parity(names)  # decidable only once every alias is set: no pruning, 2^40 leaves
    with deadline(10), pytest.raises(TooManyStates, match="too long to enumerate"):
        enumerate_states(names, [chain, f"not {chain}"], max_states=100)


def test_u18_padded_constraints_count_by_size():
    names = [f"A{i}" for i in range(14)]
    chain = parity(names)
    pad = "all(" + ", ".join(f"not {n} or {n}" for n in names * 40) + ")"  # always true, but costly to evaluate
    with deadline(10), pytest.raises(TooManyStates, match="too long to enumerate"):
        enumerate_states(names, [chain, f"not {chain}", pad], max_states=100)


def test_u18_bound_is_deterministic_and_leaves_room_for_real_relationships():
    names = [f"A{i}" for i in range(12)]
    chain = parity(names)
    for _ in range(2):  # the same answer every time (no clock involved)
        with pytest.raises(TooManyStates, match="too long to enumerate"):
            enumerate_states(names, [chain, f"not {chain}"], max_states=1)
    with pytest.raises(InfeasibleConstraints, match="no world satisfies"):
        enumerate_states(names, [chain, f"not {chain}"])  # small enough to search in full by default
    big = [f"C{i}" for i in range(1500)]  # a large negRisk partition
    assert enumerate_states(big, [f"at_most_one({', '.join(big)})"]).n_states == 1501
    free = [f"F{i}" for i in range(14)]  # 16,384 worlds
    assert enumerate_states(free, [f"F0 or not F0 or {free[1]}"]).n_states == 2 ** 14


async def test_u18_discovery_run_is_not_blocked_by_one_reply(db):
    db.upsert_events([Event("e", "e", "Two markets", market_condition_ids=("m1", "m2"), liquidity=50_000.0)])
    db.upsert_markets([mk("m1", "Will A happen by December?", "e"), mk("m2", "Will B happen by December?", "e")])
    names = ["P", "Q"] + [f"Z{i}" for i in range(38)]
    chain = parity(names)
    prop = proposer([("Will A", "P"), ("Will B", "Q")], [chain, f"not {chain}"],
                    extra_refs=[(f"M{900 + i}", n) for i, n in enumerate(names[2:])])
    be = FakeBackend({"propose": prop, "verify": [ok()] * 4})
    with deadline(20):
        rep = await run_discovery(db, settings("auto_all", max_states=100), be)
    assert rep.rejected == 1 and verify_calls(be) == []
    r = only_relationship(db)
    assert r.status is RelationshipStatus.REJECTED
    assert any(p.startswith("state space:") and "too long to enumerate" in p for p in r.verification["checks"]["problems"])


def test_u18_rules_check_treats_an_unsearchable_negrisk_claim_as_unverified(fed_db):
    names = [f"F{i}" for i in range(15)]  # 3 x 2^15 worlds: more than the default 20,000
    extra = [mk(f"x{i}", f"Will condition {i} hold?", "misc") for i in range(15)]
    fed_db.upsert_events([Event("misc", "misc", "Misc", market_condition_ids=tuple(m.condition_id for m in extra))])
    fed_db.upsert_markets(extra)
    r = rel([("CUT_50", "f50"), ("CUT_25", "f25"), *zip(names, (m.condition_id for m in extra), strict=True)],
            ["at_most_one(CUT_50, CUT_25)"], RelationshipKind.CROSS_EVENT)
    r.source, r.status, r.approved_by = "llm:test", RelationshipStatus.ACTIVE, "someone"
    r.verification.update(rules_baseline(fed_db, r))
    fed_db.save_relationship(r)
    assert check_rules_changes(fed_db) == ["x"]  # cannot be checked: not a pass
    saved = fed_db.get_relationship("x")
    assert saved.status is RelationshipStatus.SUSPENDED
    assert any(p.startswith("state space:") for p in saved.verification[RULES_CHANGE]["problems"])


def test_u18_too_many_markets_or_too_deep_nesting_is_refused_not_a_crash():
    names = [f"A{i}" for i in range(1500)]  # one search level per market: deeper than Python's recursion limit
    with pytest.raises(TooManyStates):  # raised RecursionError before
        enumerate_states(names, ["A0 -> A1"], max_states=100)
    with pytest.raises(DSLError, match="nested too deeply"):
        parse_constraint("not " * 5000 + "A0")
    rel_ = rel([("A", "m1"), ("B", "m2")], ["(" * 3000 + "A -> B" + ")" * 3000])
    ms = {c: mk(c, f"Will {c} happen?", "e") for c in ("m1", "m2")}
    assert any("nested too deeply" in p for p in check_relationship(rel_, ms, Settings()))


@pytest.mark.parametrize("shape", ["many markets", "deep nesting"])
async def test_u18_one_reply_cannot_crash_the_discovery_run(db, shape):
    db.upsert_events([Event("e", "e", "Two markets", market_condition_ids=("m1", "m2"), liquidity=50_000.0)])
    db.upsert_markets([mk("m1", "Will A happen by December?", "e"), mk("m2", "Will B happen by December?", "e")])
    if shape == "many markets":
        extra = [(f"M{900 + i}", f"Z{i}") for i in range(1500)]
        constraints = ["P -> Q"]
    else:
        extra = []
        constraints = ["not " * 5000 + "P -> Q"]
    be = FakeBackend({"propose": proposer([("Will A", "P"), ("Will B", "Q")], constraints, extra_refs=extra),
                      "verify": [ok()] * 4})
    with deadline(20):
        rep = await run_discovery(db, settings("auto_all"), be)  # raised RecursionError before
    assert rep.rejected == 1 and verify_calls(be) == []
    r = only_relationship(db)
    assert r.status is RelationshipStatus.REJECTED
    assert db.was_seen(r.verification["group_key"])  # not proposed again by the next run
