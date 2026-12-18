"""Discovery guards around the rules check and the proposer's reply.

* A person's ``apab rel reject`` / ``approve`` saved while ``check_rules_changes`` runs (after it
  listed the relationship, before its suspension write) is never overwritten: the suspension is a
  compare-and-set that decides again on the stored row, so auto_all cannot re-activate a
  relationship the person rejected.
* Date-ladder rungs that end on different calendar days, daily "by" rungs included, are judged;
  only end dates hours apart within one day count as noise.
* The deterministic checks of one proposer reply share one work budget; proposals left when it
  runs out are not checked (never a pass) and the group is analysed again later.
* The rules check enumerates with the configured ``strategy.max_states``.

Each test imports what it needs from ``apab`` itself, so a missing name fails only that test,
not the whole module at import.
"""

from __future__ import annotations

from contextlib import contextmanager

import pytest
from test_disc_pipeline import LADDER, add, verdict
from test_disc_pipeline import mk as btc_market
from test_round4_d2 import change_rules
from test_round4_d3 import (
    cf_check,
    cf_db,
    deadline,
    mk,
    ok,
    parity,
    proposer,
    ref_for,
    rel,
    settings,
    verify_calls,
)

import apab.discovery.pipeline as pipeline
from apab.discovery.llm import FakeBackend
from apab.discovery.pipeline import check_relationship, check_rules_changes, rules_baseline, run_discovery
from apab.logic.states import TooManyStates, enumerate_states
from apab.models import Event, RelationshipKind, RelationshipStatus
from apab.storage.db import Database

ACTIVE, VERIFIED, SUSPENDED, REJECTED = (RelationshipStatus.ACTIVE, RelationshipStatus.VERIFIED,
                                         RelationshipStatus.SUSPENDED, RelationshipStatus.REJECTED)
CLARIFIED = "CLARIFIED: Coinbase BTC/USD instead of Binance"


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "d5.db")
    yield d
    d.close()


@pytest.fixture
def ladder(db):
    add(db, "btc", "Bitcoin thresholds", [btc_market("c150", "Will Bitcoin reach 150k by Dec 31?"),
                                          btc_market("c120", "Will Bitcoin reach 120k by Dec 31?")],
        cumulative_markets=True, description="Event-level rules: Binance BTC/USDT 1-minute candles.")
    return db


def ladder_backend() -> FakeBackend:
    return FakeBackend({"propose": LADDER, "verify": [verdict()] * 2})


def notes(db, rid) -> list[tuple[str, str | None]]:
    return [(n["note"], n.get("by")) for n in db.get_relationship(rid).verification.get("status_notes", [])]


# ============================================ a person's decision during the rules check


@contextmanager
def person_acts_during_the_check(db, monkeypatch, rid, act):
    """``act(other)`` runs on a second connection (``apab rel ...`` in another process) once the
    rules check has listed ``rid`` and reads its catalog, before it saves anything for it."""
    other = Database(db.path)
    real = pipeline._current_catalog
    acted: list[bool] = []

    def wrapped(db_, r, *args, **kw):
        if r.id == rid and not acted:
            acted.append(True)
            act(other)
        return real(db_, r, *args, **kw)

    monkeypatch.setattr(pipeline, "_current_catalog", wrapped)
    try:
        yield acted
    finally:
        monkeypatch.setattr(pipeline, "_current_catalog", real)
        other.close()


async def test_qd0_a_reject_saved_while_the_rules_check_suspends_is_kept(ladder, monkeypatch):
    s = settings("auto_all")
    (rid,) = (await run_discovery(ladder, s, ladder_backend())).relationship_ids
    assert ladder.get_relationship(rid).status is ACTIVE
    change_rules(ladder, "c150", description=CLARIFIED)
    reject = "rejected via CLI: the clarified rules break it"
    with person_acts_during_the_check(ladder, monkeypatch, rid,
                                      lambda other: other.set_relationship_status(rid, REJECTED, note=reject)) as acted:
        rep = await run_discovery(ladder, s, ladder_backend())
    assert acted
    rel_ = ladder.get_relationship(rid)
    # not: SUSPENDED over the reject (note erased), reopened, verified again and ACTIVE auto:auto_all
    assert rel_.status is REJECTED and rel_.approved_by == "auto:auto_all"  # the person's row, as they saved it
    assert notes(ladder, rid)[-1] == (reject, None)
    assert rep.rules_changed == [] and rep.groups_reopened == [] and rep.activated == 0 and rep.reverified == 0


async def test_qd0_an_approval_saved_while_the_rules_check_runs_keeps_its_note(ladder, monkeypatch):
    (rid,) = (await run_discovery(ladder, settings("manual"), ladder_backend())).relationship_ids
    assert ladder.get_relationship(rid).status is VERIFIED
    change_rules(ladder, "c150", description=CLARIFIED)

    def approve(other):
        other.set_relationship_status(rid, ACTIVE, approved_by="alice", note="approved via CLI")

    with person_acts_during_the_check(ladder, monkeypatch, rid, approve) as acted:
        # the approval accepted no rules change (nobody was shown one), so the stored row is suspended
        assert check_rules_changes(ladder) == [rid]
    assert acted
    rel_ = ladder.get_relationship(rid)
    assert rel_.status is SUSPENDED and rel_.approved_by == "alice"
    # not: the stale VERIFIED copy saved over it - the approval and its note erased
    assert notes(ladder, rid)[-2:] == [("approved via CLI", None), ("rules changed: HI", "auto:discovery")]


async def test_qd0_a_suspension_that_cannot_be_saved_fails_closed(ladder, monkeypatch):
    from apab.discovery.pipeline import RulesCheckNotSaved, rules_changes

    (rid,) = (await run_discovery(ladder, settings("auto_all"), ladder_backend())).relationship_ids
    change_rules(ladder, "c150", description=CLARIFIED)
    other = Database(ladder.path)
    save = ladder.save_relationship

    def someone_saves_first(r, **kw):  # every compare-and-set loses the race
        if r.id == rid and kw.get("expected_updated_at") is not None:
            other.set_relationship_status(rid, ACTIVE, note="touched")
        return save(r, **kw)

    monkeypatch.setattr(ladder, "save_relationship", someone_saves_first)
    try:
        with pytest.raises(RulesCheckNotSaved) as err:
            check_rules_changes(ladder)
        assert err.value.unsaved == [rid] and err.value.suspended == []
        assert ladder.get_relationship(rid).status is ACTIVE  # nothing overwritten: the last write was the other's
        assert notes(ladder, rid)[-1] == ("touched", None)
        assert rid in rules_changes(ladder)  # the read-only check still names it (the monitor keeps it out)
        rep = await run_discovery(ladder, settings("auto_all"), FakeBackend({}), max_groups=0)
        assert rep.rules_changed == [] and any("rules check" in e and rid in e for e in rep.errors)
    finally:
        other.close()


# ============================================ daily date-ladder rungs


DAILY = [
    {"dec": "2026-12-31T23:59:00Z", "jan": "2027-01-01T23:59:00Z"},  # 23:59Z rungs
    {"dec": "2026-12-31T00:00:00Z", "jan": "2027-01-01T00:00:00Z"},  # midnight rungs
    {"dec": "2026-12-31", "jan": "2027-01-01"},  # date-only rungs (Gamma's endDateIso)
    {"dec": "2026-12-31T23:59:00Z", "jan": "2027-01-01"},  # one minute apart, but on the next day
]


@pytest.mark.parametrize("dates", DAILY)
def test_qd1_backwards_daily_ladders_are_rejected(dates):
    pairs = (("BY_DEC", "dec"), ("BY_JAN", "jan"))
    problems = cf_check(pairs, ["BY_JAN -> BY_DEC"], **dates)  # not: [] (one day apart counted as noise)
    assert any("rule out BY_JAN=YES with BY_DEC=NO" in p and "ends 1 day after" in p for p in problems), problems
    assert cf_check(pairs, ["BY_DEC <-> BY_JAN"], **dates) != []
    assert cf_check(pairs, ["BY_DEC -> BY_JAN"], **dates) == []  # the right direction still passes


@pytest.mark.parametrize("dates", [
    {"dec": "2026-12-31T00:00:00Z", "jan": "2026-12-31T19:00:00Z"},
    {"dec": "2026-12-31T23:59:00Z", "jan": "2026-12-31"},  # date-only and 23:59Z of one day
    {"dec": "2026-12-31T00:00:00Z", "jan": "2026-12-31T23:59:59Z"},
])
def test_qd1_end_dates_hours_apart_on_one_day_are_no_ladder(dates):
    # thresholds measured at one moment: either member may end a few hours after the other
    assert cf_check((("HI", "dec"), ("LO", "jan")), ["HI -> LO"], **dates) == []
    assert cf_check((("HI", "jan"), ("LO", "dec")), ["HI -> LO"], **dates) == []


async def test_qd1_auto_all_never_activates_a_backwards_daily_ladder(db):
    cf_db(db, **DAILY[0])
    be = FakeBackend({"propose": proposer([("December 31", "BY_DEC"), ("January 25", "BY_JAN")], ["BY_JAN -> BY_DEC"]),
                      "verify": [ok()] * 4})
    rep = await run_discovery(db, settings("auto_all"), be)
    assert rep.activated == 0 and rep.rejected == 1 and verify_calls(be) == []  # not: ACTIVE auto:auto_all
    (r,) = db.list_relationships()
    assert r.status is REJECTED and r.approved_by is None
    assert any("date ladder runs EARLIER -> LATER" in p for p in r.verification["checks"]["problems"])


# ============================================ one work budget per proposer reply


def two_markets(db):
    db.upsert_events([Event("e", "e", "Two markets", market_condition_ids=("m1", "m2"), liquidity=50_000.0)])
    db.upsert_markets([mk("m1", "Will A happen by December?", "e"), mk("m2", "Will B happen by December?", "e")])


def unsearchable(prompt, i):
    """A proposal whose worlds cannot be found within the work bound: a parity chain and its
    negation, over a different number of aliases each (so it is no duplicate of another)."""
    names = ["P", "Q"] + [f"Z{i}_{j}" for j in range(14 + i)]
    chain = parity(names)
    refs = [{"ref": ref_for(prompt, "Will A"), "alias": "P"}, {"ref": ref_for(prompt, "Will B"), "alias": "Q"}]
    refs += [{"ref": f"M{900 + j}", "alias": a} for j, a in enumerate(names[2:])]
    return {"title": f"t{i}", "markets": refs, "constraints": [chain, f"not {chain}"], "reasoning": "r",
            "edge_cases": [], "risks": [], "confidence": "high"}


def valid(prompt):
    return {"title": "A implies B", "markets": [{"ref": ref_for(prompt, "Will A"), "alias": "P"},
                                                {"ref": ref_for(prompt, "Will B"), "alias": "Q"}],
            "constraints": ["P -> Q"], "reasoning": "r", "edge_cases": [], "risks": [], "confidence": "high"}


def reply(*kinds):
    def respond(system, prompt, schema):
        return {"relationships": [valid(prompt) if k == "valid" else unsearchable(prompt, i)
                                  for i, k in enumerate(kinds)], "notes": ""}
    return respond


async def test_qd2_one_reply_cannot_spend_more_than_its_work_budget(db):
    two_markets(db)
    be = FakeBackend({"propose": reply(*["unsearchable"] * 6), "verify": [ok()] * 4})
    with deadline(20):
        rep = await run_discovery(db, settings("auto_all", max_states=100), be)
    # not: all 6 enumerated to their bound and rejected (about 6 x 10 s at the default max_states)
    assert rep.rejected == 2 and rep.activated == 0 and verify_calls(be) == []
    saved = db.list_relationships()
    assert len(saved) == 2 and all(r.status is REJECTED for r in saved)
    assert all(any("too long to enumerate" in p for p in r.verification["checks"]["problems"]) for r in saved)
    assert any("4 of 6 proposal(s) not checked" in e for e in rep.errors), rep.errors
    assert not db.was_seen(saved[0].verification["group_key"])  # a later run analyses the group again


async def test_qd2_a_reply_with_one_unsearchable_proposal_still_checks_the_others(db):
    two_markets(db)
    be = FakeBackend({"propose": reply("unsearchable", "valid"), "verify": [ok()] * 4})
    rep = await run_discovery(db, settings("manual", max_states=100), be)
    assert rep.rejected == 1 and rep.verified == 1 and len(verify_calls(be)) == 2 and rep.errors == []
    good = next(r for r in db.list_relationships() if r.constraints == ["P -> Q"])
    assert good.status is VERIFIED and db.was_seen(good.verification["group_key"])


def test_qd2_enumerations_sharing_a_work_budget_stop_when_it_runs_out():
    from apab.logic.states import WORK_PER_STATE, WorkBudget, WorkBudgetExhausted

    names = [f"A{i}" for i in range(16)]
    chain = parity(names)
    shared = WorkBudget(2 * WORK_PER_STATE * 100)  # two enumerations' bound at max_states=100
    for _ in range(2):  # each stops at its own bound: a verdict on the relationship
        with pytest.raises(TooManyStates, match="too long to enumerate") as err:
            enumerate_states(names, [chain, f"not {chain}"], max_states=100, shared=shared)
        assert not isinstance(err.value, WorkBudgetExhausted)
    assert shared.remaining == 0
    with pytest.raises(WorkBudgetExhausted):  # nothing left: not judged, even a trivial one
        enumerate_states(["X", "Y"], ["X -> Y"], max_states=100, shared=shared)
    shared = WorkBudget(10_000)
    assert enumerate_states(["X", "Y"], ["X -> Y"], shared=shared).n_states == 3
    assert 0 < shared.remaining < 10_000  # charged with the work it did


# ============================================ the rules check's max_states

BIG = 100_000  # strategy.max_states above the default 20,000


def big_negrisk(db, approved_by="auto:auto_all") -> str:
    """A negRisk member N plus 15 other markets under ``N -> A0``: about 49,000 worlds."""
    ms = {"n": mk("n", "Will N win?", "neg", neg_risk=True)}
    ms |= {f"a{i}": mk(f"a{i}", f"Will A{i} happen?", "e") for i in range(15)}
    db.upsert_events([Event("neg", "neg", "Who wins?", market_condition_ids=("n",), liquidity=5e4),
                      Event("e", "e", "Others", market_condition_ids=tuple(c for c in ms if c != "n"), liquidity=5e4)])
    db.upsert_markets(list(ms.values()))
    r = rel([("N", "n")] + [(f"A{i}", f"a{i}") for i in range(15)], ["N -> A0"], RelationshipKind.CROSS_EVENT,
            rid="llm-big")
    assert check_relationship(r, ms, settings(max_states=BIG), event_markets={"neg": [ms["n"]]}) == []
    r.source, r.status = "llm:fake", ACTIVE
    r.approved_by, r.approved_at = approved_by, "2026-01-01T00:00:00.000000Z"
    r.verification = {"group_key": "k"}
    r.verification.update(rules_baseline(db, r))
    db.save_relationship(r)
    return r.id


def test_qd3_the_rules_check_enumerates_with_the_configured_max_states(db):
    from apab.discovery.pipeline import rules_changes

    rid = big_negrisk(db)
    assert rules_changes(db, max_states=BIG) == {}
    assert check_rules_changes(db, max_states=BIG) == []  # not: suspended by every check (20,000 worlds)
    assert db.get_relationship(rid).status is ACTIVE
    assert list(rules_changes(db)) == [rid]  # the default bound still cannot check it: no pass


async def test_f20_discovery_runs_the_rules_check_with_the_configured_max_states(db):
    rid = big_negrisk(db)
    rep = await run_discovery(db, settings("auto_all", max_states=BIG), FakeBackend({}), max_groups=0)
    assert rep.rules_changed == [] and db.get_relationship(rid).status is ACTIVE  # not: [rid], then re-verified


def test_f20_a_resume_is_settled_with_the_configured_max_states(db):
    from apab.discovery.pipeline import settle_rules_change

    rid = big_negrisk(db, approved_by="alice")
    change_rules(db, "a3", description="CLARIFIED: counted at the close")
    assert check_rules_changes(db, max_states=BIG) == [rid]
    db.set_relationship_status(rid, ACTIVE, approved_by="alice", note="resumed via CLI")
    assert settle_rules_change(db, rid, max_states=BIG) is True  # the catalog the suspension recorded: accepted
    assert check_rules_changes(db, max_states=BIG) == []
    assert db.get_relationship(rid).status is ACTIVE
