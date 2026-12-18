"""The date-ladder check across UTC midnight, the retries of a reply that used up its work
budget, and the cost of the checks of a reply that repeats markets.

* Thresholds measured at one moment whose end times are hours apart are no date ladder, also
  when those hours straddle 00:00Z (comparing only the calendar day would make Dec 30 19:00Z and
  Dec 31 00:00Z a backwards "1 day" ladder and reject a correct threshold ladder).
* A group whose reply keeps using up its work budget, with a reply that differs between calls,
  is still marked seen, so that a run does not ask the proposer again every time.
* The date-ladder check is bounded by the work budget: a reply repeating the group's cumulative
  markets under hundreds of aliases must not take seconds per proposal or save a list of
  problems quadratic in its aliases (about 100 MB for one reply).
"""
from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta

import pytest
from test_round4_d3 import cf_check, cf_db, deadline, mk, ok, proposer, settings, verify_calls
from test_round4_d5 import two_markets, unsearchable

from apab.config import Settings
from apab.discovery.llm import FakeBackend
from apab.discovery.pipeline import check_relationship, run_discovery
from apab.logic.states import WORK_PER_STATE, WorkBudget
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import Database


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "d6.db")
    yield d
    d.close()


# ============================================ end times hours apart across UTC midnight

ACROSS_MIDNIGHT = [
    {"dec": "2026-12-31T00:00:00Z", "jan": "2026-12-30T19:00:00Z"},  # 5 h apart
    {"dec": "2026-12-31T00:30:00Z", "jan": "2026-12-30T23:30:00Z"},  # one hour apart
    {"dec": "2026-12-31T04:59:00Z", "jan": "2026-12-30T23:59:00Z"},  # ET midnight vs 23:59Z
    {"dec": "2026-12-31T00:00:00Z", "jan": "2026-12-30T12:01:00Z"},  # just under 12 h
    {"dec": "2026-12-31T03:00:00+00:00", "jan": "2026-12-30T20:00:00-01:00"},  # offsets: 21:00Z the day before
]


@pytest.mark.parametrize("dates", ACROSS_MIDNIGHT)
def test_zd0_end_times_hours_apart_across_utc_midnight_are_no_ladder(dates):
    # thresholds measured at one moment: either member may end a few hours after the other
    assert cf_check((("HI", "dec"), ("LO", "jan")), ["HI -> LO"], **dates) == []  # not: "HI ends 1 day after LO"
    assert cf_check((("HI", "jan"), ("LO", "dec")), ["HI -> LO"], **dates) == []


async def test_zd0_auto_all_keeps_a_threshold_ladder_whose_end_times_straddle_midnight(db):
    cf_db(db, **ACROSS_MIDNIGHT[0])
    be = FakeBackend({"propose": proposer([("December 31", "HI"), ("January 25", "LO")], ["HI -> LO"]),
                      "verify": [ok()] * 4})
    rep = await run_discovery(db, settings("auto_all"), be)
    assert rep.rejected == 0 and rep.activated == 1, rep  # not: REJECTED as a backwards date ladder
    (r,) = db.list_relationships()
    assert r.status is RelationshipStatus.ACTIVE
    assert not any("date ladder" in p for p in r.verification["checks"]["problems"])


@pytest.mark.parametrize("dates", [
    {"dec": "2026-12-30T12:00:00Z", "jan": "2026-12-31T00:00:00Z"},  # 12 h apart on two days
    {"dec": "2026-12-31T23:59:00Z", "jan": "2027-01-01T23:59:00Z"},  # daily 23:59Z rungs
    {"dec": "2026-12-31T00:00:00Z", "jan": "2027-01-01T00:00:00Z"},  # daily midnight rungs
    {"dec": "2026-12-31", "jan": "2027-01-01"},  # daily date-only rungs
    {"dec": "2026-12-31T23:59:00Z", "jan": "2027-01-01"},  # a date-only end date has no time of day:
    {"dec": "2026-12-31", "jan": "2027-01-01T00:00:00Z"},  # only its day counts
    {"dec": "2026-12-31", "jan": "2027-01-01T04:59:00Z"},
])
def test_zd0_rungs_on_different_days_at_least_12_hours_apart_are_still_judged(dates):
    pairs = (("BY_DEC", "dec"), ("BY_JAN", "jan"))
    problems = cf_check(pairs, ["BY_JAN -> BY_DEC"], **dates)
    assert any("rule out BY_JAN=YES with BY_DEC=NO" in p and "ends 1 day after" in p for p in problems), problems
    assert cf_check(pairs, ["BY_DEC -> BY_JAN"], **dates) == []


# ============================================ retries of a reply that used up its work budget


async def test_zd1_a_varying_reply_that_keeps_using_up_the_budget_is_marked_seen_after_three_attempts(db):
    two_markets(db)
    calls = []

    def respond(system, prompt, schema):
        calls.append(1)
        base = 10 * len(calls)  # a different reply each time (other alias counts: other ids), as LLM replies are
        return {"relationships": [unsearchable(prompt, base + i) for i in range(3)], "notes": ""}

    reports = []
    with deadline(60):
        for _ in range(4):
            reports.append(await run_discovery(db, settings("auto_all", max_states=100),
                                               FakeBackend({"propose": respond})))
    # not: 4 proposer calls, 8 REJECTED rows and the group never seen (every run asks again, forever)
    assert len(calls) == 3
    assert [r.groups_examined for r in reports] == [1, 1, 1, 0]
    rows = db.list_relationships()
    assert len(rows) == 6 and all(r.status is RelationshipStatus.REJECTED for r in rows)
    key = rows[0].verification["group_key"]
    assert db.was_seen(key)
    assert any("1 of 3 proposal(s) not checked" in e and "analysed again" in e for e in reports[0].errors)
    assert any("1 of 3 proposal(s) not checked" in e and "marked seen" in e for e in reports[2].errors)
    (row,) = db._query("SELECT result FROM discovery_seen WHERE key = ?", (key,))
    assert json.loads(row["result"])["not_checked"] == 1


async def test_zd1_a_reply_that_repeats_still_converges_before_the_attempt_limit(db):
    two_markets(db)
    be = FakeBackend({"propose": lambda system, prompt, schema: {
        "relationships": [unsearchable(prompt, i) for i in range(3)], "notes": ""}})
    with deadline(60):
        first = await run_discovery(db, settings("auto_all", max_states=100), be)
        rows = db.list_relationships()
        assert first.rejected == 2 and not db.was_seen(rows[0].verification["group_key"])
        second = await run_discovery(db, settings("auto_all", max_states=100), be)
    # the two saved are duplicates now, so the third is checked within the budget: the group is done
    assert second.duplicates == 2 and second.rejected == 1 and second.errors == []
    key = rows[0].verification["group_key"]
    assert db.was_seen(key) and len(db.list_relationships()) == 3
    # a later analysis of the group (it was reopened) gets the full number of attempts again
    db.forget_seen(key)
    calls = []

    def respond(system, prompt, schema):
        calls.append(1)
        return {"relationships": [unsearchable(prompt, 10 * len(calls) + 20 + i) for i in range(3)], "notes": ""}

    with deadline(60):
        for _ in range(2):
            await run_discovery(db, settings("auto_all", max_states=100), FakeBackend({"propose": respond}))
    assert len(calls) == 2 and not db.was_seen(key)


# ============================================ the checks of a reply that repeats markets

N_MARKETS = 40


def cumulative_ladder():
    """A cumulative event of 40 daily rungs, c0 .. c39."""
    start = datetime(2026, 12, 1, 23, 59, tzinfo=UTC)
    ms = {}
    for i in range(N_MARKETS):
        cid = f"c{i}"
        end = (start + timedelta(days=i)).strftime("%Y-%m-%dT%H:%M:%SZ")
        ms[cid] = Market(condition_id=cid, question=f"Ceasefire by day {i}?", yes_token_id=f"{cid}-Y",
                         no_token_id=f"{cid}-N", event_id="cf", event_title="Ceasefire by ...?", end_date=end)
    return ms, {"cf": Event("cf", "cf", "Ceasefire by ...?", market_condition_ids=tuple(ms), cumulative_markets=True)}


def chain(n_aliases):
    """``A0 <-> A1 <-> ...``: two worlds (cheap to enumerate), every rung equivalent to every other."""
    aliases = [f"A{i}" for i in range(n_aliases)]
    rms = [RelationshipMarket(a, f"c{i % N_MARKETS}") for i, a in enumerate(aliases)]
    cons = [f"{aliases[i]} <-> {aliases[i + 1]}" for i in range(n_aliases - 1)]
    return Relationship("x", RelationshipKind.INTRA_EVENT, "t", rms, cons)


def test_zd2_aliases_repeating_markets_stop_the_checks_before_the_quadratic_ones():
    ms, events = cumulative_ladder()
    s = Settings()
    work = WorkBudget(2 * WORK_PER_STATE * s.strategy.max_states)
    with deadline(20):
        problems = check_relationship(chain(400), ms, s, events=events, work=work)
    # not: about 78,000 problems (every pair of aliases of two different rungs), several MB of text
    assert any("are the same market" in p for p in problems)
    assert not any("date ladder" in p for p in problems)  # not judged: rejected for the repeats already
    assert len(problems) == 400 - N_MARKETS  # one per alias that repeats a market
    assert sum(map(len, problems)) < 50_000


def test_zd2_backwards_pairs_of_distinct_rungs_are_reported_up_to_a_cap():
    ms, events = cumulative_ladder()
    problems = check_relationship(chain(N_MARKETS), ms, Settings(), events=events)
    ladder = [p for p in problems if p.startswith("constraints rule out") and "date ladder" in p]
    # every one of the 780 pairs of rungs is ruled out; was: one problem each (about 200 kB of text)
    assert ladder and len(ladder) <= 20
    assert any(f"{780 - len(ladder)} more pair" in p for p in problems), problems
    assert sum(map(len, problems)) < 10_000


def repeating_reply(n_aliases, k):
    def respond(system, prompt, schema):
        refs = re.findall(r"### (M\d+)\n", prompt)
        out = []
        for p in range(k):
            names = [f"A{p}_{i}" for i in range(n_aliases + p)]
            out.append({"title": f"t{p}", "markets": [{"ref": refs[i % len(refs)], "alias": a}
                                                       for i, a in enumerate(names)],
                        "constraints": [f"{names[i]} <-> {names[i + 1]}" for i in range(len(names) - 1)],
                        "reasoning": "r", "edge_cases": [], "risks": [], "confidence": "high"})
        return {"relationships": out, "notes": ""}
    return respond


def seed_ladder(db):
    ms, events = cumulative_ladder()
    db.upsert_events([Event("cf", "cf", "Ceasefire by ...?", market_condition_ids=tuple(ms),
                            cumulative_markets=True, liquidity=50_000.0)])
    db.upsert_markets([mk(m.condition_id, m.question, "cf", end_date=m.end_date) for m in ms.values()])


async def test_zd2_one_reply_cannot_save_a_problem_list_quadratic_in_its_aliases(db):
    seed_ladder(db)
    with deadline(30):
        rep = await run_discovery(db, settings("auto_all"), FakeBackend({"propose": repeating_reply(300, 2)}))
    assert rep.rejected == 2 and rep.errors == [] and rep.activated == 0
    rows = db.list_relationships()
    assert len(rows) == 2 and all(r.status is RelationshipStatus.REJECTED for r in rows)
    for r in rows:
        stored = r.verification["checks"]["problems"]
        assert any("are the same market" in p for p in stored)
        # not: about 40,000 problems and 10 MB of JSON per row; the stored list is capped
        assert len(stored) <= 50 and any("more problem" in p for p in stored), stored
        assert len(json.dumps(r.verification)) < 50_000


async def test_zd2_a_rejected_proposal_keeps_its_first_and_last_problems(db):
    seed_ladder(db)
    extra = [(f"M{900 + j}", f"X{j}") for j in range(60)]  # 60 refs that name no market of the group
    be = FakeBackend({"propose": proposer([("day 0?", "A"), ("day 1?", "B")], ["A -> B"], extra_refs=extra),
                      "verify": [ok()] * 4})
    rep = await run_discovery(db, settings("auto_all"), be)
    assert rep.rejected == 1 and verify_calls(be) == []
    (r,) = db.list_relationships()
    stored = r.verification["checks"]["problems"]
    # 60 unknown refs, 60 aliases without a catalog market, then the state space: 121 (not: all saved)
    assert len(stored) == 50 and "... and 72 more problem(s)" in stored
    assert stored[0] == "unknown market ref 'M900' (alias 'X0')"
    assert stored[-1].startswith("state space:")  # the checks of the whole relationship are kept
