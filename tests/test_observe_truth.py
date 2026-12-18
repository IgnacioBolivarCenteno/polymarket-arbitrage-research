"""Ground truth at resolution (apab.observe.truth): consistent so far, held, (partial) violation,
a 50-50 resolution, a relationship that left the universe (awaiting resolution, swept), restart
persistence, Gamma's closedTime, and the Observer / runtime wiring. Offline: no network."""

import json
from types import SimpleNamespace

from apab.arb.detector import RelationshipEvaluator
from apab.config import Settings
from apab.logic.states import enumerate_states
from apab.models import Market, Relationship, RelationshipKind, RelationshipMarket
from apab.observe.runtime import ObserveRuntime
from apab.observe.store import ObservationStore
from apab.observe.truth import (
    AMBIGUOUS,
    AWAITING_SWEEP_MS,
    CONSISTENT,
    HELD,
    PAST_END_EVERY_MS,
    VIOLATED,
    RelTruth,
    parse_gamma_time,
)

NOW = 1_790_000_000_000
PAST = "2026-09-01T00:00:00Z"
FAR = "2027-09-01T00:00:00Z"


def market(cid, end=FAR):
    return Market(condition_id=cid, question=cid, yes_token_id=f"{cid}-Y", no_token_id=f"{cid}-N", end_date=end)


def rel(rid, members, constraints):
    return Relationship(id=rid, kind=RelationshipKind.CROSS_EVENT, title=rid,
                        markets=[RelationshipMarket(alias=a, condition_id=c) for a, c in members.items()],
                        constraints=list(constraints))


def ev(r, ends=None):
    space = enumerate_states(r.aliases(), r.constraints)
    return SimpleNamespace(rel=r, space=space,
                           markets={m.condition_id: market(m.condition_id, (ends or {}).get(m.condition_id, FAR))
                                    for m in r.markets})


def make(tmp_path, session_id=1):
    store = ObservationStore(tmp_path / "observe.db")
    return store, RelTruth(Settings(), store, session_id=session_id)


def row(store, rid):
    store.flush()
    r = store.query("SELECT * FROM obs_rel_truth WHERE rid = ?", (rid,))
    return dict(r[0]) if r else None


CHAIN = rel("chain", {"EARLY": "e", "LATE": "l"}, ["EARLY -> LATE"])  # by June -> by December
PART = rel("part", {"A": "a", "B": "b", "C": "c"}, ["exactly_one(A, B, C)"])


def test_first_sight_writes_a_row_then_resolutions_update_it(tmp_path):
    store, truth = make(tmp_path)
    truth.on_universe({"chain": ev(CHAIN)}, NOW)
    r = row(store, "chain")
    assert (r["state"], r["resolved_members"], r["total_members"], r["first_seen_ms"]) == (CONSISTENT, 0, 2, NOW)
    assert json.loads(r["members"]) == {"EARLY": "e", "LATE": "l"} and json.loads(r["constraints"]) == ["EARLY -> LATE"]
    truth.on_market_resolved("l", None, NOW)  # reported by the feed: no prices yet
    truth.on_market_resolved("l", (1.0, 0.0), NOW + 10)  # LATE YES: still consistent
    r = row(store, "chain")
    assert (r["state"], r["resolved_members"], r["learned_ms"]) == (CONSISTENT, 1, NOW + 10)
    truth.on_market_resolved("e", (0.0, 1.0), NOW + 20)  # EARLY NO, LATE YES: a feasible world
    r = row(store, "chain")
    assert (r["state"], r["resolved_members"], r["violation"], r["first_violation_ms"]) == (HELD, 2, None, None)
    assert json.loads(r["outcomes"])["e"] == {"alias": "EARLY", "yes": 0.0, "no": 1.0, "learned_ms": NOW + 20,
                                              "closed_ms": None, "uma_end_ms": None}  # uma_end_ms: schema 9
    assert truth.counters()["truth_held"] == 1


def test_partial_violation_names_members_outcomes_and_constraints(tmp_path):
    store, truth = make(tmp_path)
    truth.on_universe({"part": ev(PART), "chain": ev(CHAIN)}, NOW)
    truth.note_closed_time("a", NOW - 5000)
    truth.on_market_resolved("a", (1.0, 0.0), NOW)
    truth.on_market_resolved("b", (1.0, 0.0), NOW + 1)  # two YES of an exactly_one: violated, C unknown
    r = row(store, "part")
    assert (r["state"], r["resolved_members"], r["first_violation_ms"]) == (VIOLATED, 2, NOW + 1)
    assert json.loads(r["violation"]) == {"members": ["A", "B"], "outcomes": {"A": 1, "B": 1},
                                          "constraints": ["exactly_one(A, B, C)"]}
    assert r["exchange_ms"] == NOW - 5000
    truth.on_market_resolved("c", (0.0, 1.0), NOW + 2)  # all known now: still violated, first time kept
    r = row(store, "part")
    assert (r["state"], r["resolved_members"], r["first_violation_ms"]) == (VIOLATED, 3, NOW + 1)
    # the chain: EARLY YES and LATE NO is no feasible world
    truth.on_market_resolved("e", (1.0, 0.0), NOW + 3)
    truth.on_market_resolved("l", (0.0, 1.0), NOW + 4)
    assert row(store, "chain")["state"] == VIOLATED
    assert truth.counters()["truth_violated"] == 2


def test_a_fifty_fifty_resolution_is_ambiguous(tmp_path):
    store, truth = make(tmp_path)
    truth.on_universe({"part": ev(PART)}, NOW)
    truth.on_market_resolved("b", (0.5, 0.5), NOW)
    r = row(store, "part")
    assert (r["state"], r["resolved_members"]) == (AMBIGUOUS, 1)
    assert json.loads(r["outcomes"])["b"]["yes"] == 0.5
    assert "a" not in truth.resolution_candidates(NOW + AWAITING_SWEEP_MS * 2)  # final: no more questions


def test_a_relationship_that_left_the_universe_gets_its_final_row(tmp_path):
    store, truth = make(tmp_path)
    truth.on_universe({"chain": ev(CHAIN, ends={"e": PAST}), "part": ev(PART)}, NOW)
    # observed: only members past their end date are asked, at most every PAST_END_EVERY_MS
    assert truth.resolution_candidates(NOW) == {"e"}
    assert truth.resolution_candidates(NOW + 1) == set()
    assert truth.resolution_candidates(NOW + PAST_END_EVERY_MS) == {"e"}
    # its markets closed: it leaves the universe and awaits resolution (swept every 6 h)
    truth.on_universe({"part": ev(PART)}, NOW + 10)
    assert truth.counters()["truth_awaiting"] == 1
    assert truth.resolution_candidates(NOW + 20) == set()
    t = NOW + 10 + AWAITING_SWEEP_MS
    assert truth.resolution_candidates(t) == {"e", "l"}
    truth.on_market_resolved("e", (1.0, 0.0), t + 1)
    truth.on_market_resolved("l", (1.0, 0.0), t + 2)
    r = row(store, "chain")
    assert (r["state"], r["resolved_members"], r["last_in_universe_ms"]) == (HELD, 2, NOW)
    assert truth.resolution_candidates(t + 2 * AWAITING_SWEEP_MS) == set() and truth.counters()["truth_awaiting"] == 0


def test_restart_restores_rows_outcomes_and_awaiting_relationships(tmp_path):
    store, truth = make(tmp_path)
    truth.on_universe({"part": ev(PART)}, NOW)
    truth.on_market_resolved("a", (0.0, 1.0), NOW + 1)
    store.flush()
    again = RelTruth(Settings(), store, session_id=2)  # nothing observed yet: "part" awaits resolution
    assert again.resolution_candidates(NOW + 5) == {"b", "c"}  # the first check sweeps
    again.on_market_resolved("b", (1.0, 0.0), NOW + 6)  # worlds enumerated again from the stored constraints
    again.on_market_resolved("c", (0.0, 1.0), NOW + 7)
    r = row(store, "part")
    assert (r["state"], r["resolved_members"], r["session_id"]) == (HELD, 3, 2)
    assert json.loads(r["outcomes"])["a"]["learned_ms"] == NOW + 1


def test_a_changed_definition_is_judged_afresh(tmp_path):
    store, truth = make(tmp_path)
    truth.on_universe({"chain": ev(CHAIN)}, NOW)
    truth.on_market_resolved("e", (1.0, 0.0), NOW)
    truth.on_market_resolved("l", (0.0, 1.0), NOW)
    assert row(store, "chain")["state"] == VIOLATED
    fixed = rel("chain", {"EARLY": "e", "LATE": "l"}, ["LATE -> EARLY"])
    truth.on_universe({"chain": ev(fixed)}, NOW + 1)
    r = row(store, "chain")
    assert (r["state"], r["first_violation_ms"], json.loads(r["constraints"])) == (HELD, None, ["LATE -> EARLY"])


def test_parse_gamma_time():
    assert parse_gamma_time("2024-11-06 12:00:00+00") == 1_730_894_400_000
    assert parse_gamma_time("2024-11-06T12:00:00Z") == 1_730_894_400_000
    assert parse_gamma_time(None) is None and parse_gamma_time("soon") is None


def test_observer_and_runtime_wiring(tmp_path):
    from test_observe_core_recorder import make as make_env

    env = make_env(tmp_path)  # one negRisk partition "rel" over A..D, every member far from its end
    r = row(env.store, "rel")
    assert (r["state"], r["total_members"]) == (CONSISTENT, 4)
    assert "A" in env.obs.resolution_candidates(env.now)  # the VP hook's candidates still come through
    env.obs.note_closed_time("B", NOW)
    env.obs.on_market_resolved("B", (1.0, 0.0), env.now)
    env.obs.on_market_resolved("A", (1.0, 0.0), env.now)  # two YES of an at_most_one
    assert row(env.store, "rel")["state"] == VIOLATED
    assert env.obs.counters()["truth_violated"] == 1
    env.obs.on_universe_entries([SimpleNamespace(relationship=SimpleNamespace(id="rel"), panel_key="event:E1")], env.now)
    assert row(env.store, "rel")["panel_key"] == "event:E1"
    # the runtime hands Gamma's closedTime of a market found resolved to the observer
    seen = []
    # (and its umaEndDate since schema 9)
    fake = SimpleNamespace(observer=SimpleNamespace(note_closed_time=lambda c, ms, res: seen.append((c, ms, res))),
                           _error=lambda what: seen.append(what))
    ObserveRuntime._note_closed_time(fake, "X", {"closedTime": "2024-11-06 12:00:00+00",
                                                 "umaEndDate": "2024-11-06T14:00:00Z"})
    ObserveRuntime._note_closed_time(fake, "Y", {})
    assert seen == [("X", 1_730_894_400_000, 1_730_901_600_000), ("Y", None, None)]
    assert isinstance(env.evs["rel"], RelationshipEvaluator)
