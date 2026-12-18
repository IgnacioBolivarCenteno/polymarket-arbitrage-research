"""Code ladders (apab.discovery.ladders): families of markets whose rules differ in one slot."""

from __future__ import annotations

import json
import random
import time
from datetime import UTC, datetime

import pytest
from typer.testing import CliRunner

import apab.cli as cli
from apab.config import Settings
from apab.discovery import ladders
from apab.discovery.ladders import (
    BY,
    DOWN,
    LADDER,
    SOURCE,
    UP,
    LadderResult,
    build_code_ladders,
    find_ladders,
)
from apab.discovery.pipeline import (
    NEGRISK_EVENT_MARKETS,
    RULES_FINGERPRINTS,
    check_relationship,
    llm_relationship_id,
    proposal_to_relationship,
)
from apab.discovery.slots import find_slots, skeleton
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipStatus
from apab.storage.db import Database

NOW = datetime(2026, 11, 8, 12, 0, tzinfo=UTC)


def settings(**kw) -> Settings:
    s = Settings()
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def mk(cid: str, question: str, description: str = "", *, event: str = "e1", end: str = "2026-12-31T23:59:00Z",
       git: str = "", **kw) -> Market:
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, event_title=f"Event {event}", description=description, end_date=end,
                  group_item_title=git, **kw)


def ev(event_id: str, title: str | None = None, description: str = "", **kw) -> Event:
    return Event(event_id=event_id, slug=event_id, title=title or f"Event {event_id}", description=description, **kw)


def events_of(markets, **titles) -> dict[str, Event]:
    return {m.event_id: ev(m.event_id, titles.get(m.event_id)) for m in markets}


def run(markets, events=None, **kw) -> LadderResult:
    return find_ladders(markets, events if events is not None else events_of(markets), settings(**kw), now=NOW)


def chain(result: LadderResult, markets) -> list[list[str]]:
    """Each relationship's constraints as condition-id pairs "cidA -> cidB"."""
    out = []
    for rel in result.relationships:
        to_cid = {rm.alias: rm.condition_id for rm in rel.markets}
        out.append([" -> ".join(to_cid[a.strip()] for a in c.split("->")) for c in rel.constraints])
    return out


# ------------------------------------------------------------------------------ texts

LINK_RULES = ('This market will immediately resolve to "Yes" if any Binance 1 minute candle for LINK/USDT between '
              'market creation and December 31, 2026, 11:59 PM ET has a final "High" price equal to or greater than '
              'the price specified in the title. Otherwise, this market will resolve to "No".\n\nThe resolution source '
              'for this market is Binance.')


def link_ladder(prices=(16, 18, 20), event="link", created=None) -> list[Market]:
    created = created or {}
    return [mk(f"link{p}", f"Will Chainlink reach ${p} by December 31, 2026?", LINK_RULES, event=event,
               end="2027-01-01T05:00:00Z", git=f"↑ ${p}", created_at=created.get(p)) for p in prices]


def nfl(cid: str, yards: str, event: str = "nfl") -> Market:
    return mk(cid, f"Will Josh Allen have {yards}+ passing yards in the 2026-27 NFL regular season?",
              f'This market will resolve to "Yes" if the number of passing yards Josh Allen records during the 2026-27 '
              f'NFL regular season equals or exceeds {yards}. Otherwise, this market will resolve to "No".\n\nIf Josh '
              f'Allen does not play in the 2026-27 NFL regular season for any reason, this market will resolve to "No".',
              event=event, end="2027-01-12T23:59:00Z", git=f"{yards}+ passing yards")


def before(cid: str, day: int, *, end_day: int | None = None, event: str = "x", created: str | None = None,
           window: str = "before") -> Market:
    end_day = end_day or day
    return mk(cid, f"Will X happen before Nov {day}?",
              f'This market will resolve to "Yes" if X happens {window} November {day}, 2026, 11:59 PM ET. '
              'Otherwise, this market will resolve to "No".',
              event=event, end=f"2026-11-{end_day:02d}T04:59:00Z", git=f"Nov {day}", created_at=created)


# ------------------------------------------------------------------------------ directions


def test_up_ladder_reach_with_rules_comparator():
    ms = link_ladder()
    res = run(ms)
    assert len(res.relationships) == 1
    rel = res.relationships[0]
    assert chain(res, ms) == [["link18 -> link16", "link20 -> link18"]]  # higher threshold implies lower
    assert rel.status is RelationshipStatus.PROPOSED and rel.source == SOURCE == "code:ladder"
    assert rel.kind is RelationshipKind.INTRA_EVENT
    assert rel.title == "Ladder: Will Chainlink reach ⟨N⟩ by ⟨D⟩?"
    lad = rel.verification[LADDER]
    assert lad["direction"] == UP and lad["slot"]["kind"] == "number" and lad["slot"]["unit"] == "$"
    assert lad["comparator"] == ["reach", "equal to or greater than"]
    assert sorted(lad["values"].values()) == ["$16", "$18", "$20"]
    assert lad["family"]["size"] == 3 and lad["family"]["chunks"] == 1
    assert {"question", "group_item_title"} <= {o["field"] for o in lad["slot"]["occurrences"]}
    assert set(rel.verification[RULES_FINGERPRINTS]) == {m.condition_id for m in ms}
    assert rel.verification[NEGRISK_EVENT_MARKETS] == {}
    assert rel.verification["checks"]["problems"] == []
    alias_to_cid = {rm.alias: rm.condition_id for rm in rel.markets}
    assert rel.id == llm_relationship_id(alias_to_cid, rel.constraints)
    assert res.stats["families_found"] == 1 and res.stats["links"] == 2 and res.stats["markets_covered"] == 3
    assert check_relationship(rel, {m.condition_id: m for m in ms}, settings(), events=events_of(ms)) == []


def test_llm_proposal_of_the_same_chain_gets_the_same_id():
    ms = link_ladder()
    rel = run(ms).relationships[0]
    refs = {f"M{i}": m for i, m in enumerate(ms, 1)}
    proposal = {"markets": [{"ref": "M1", "alias": "L16"}, {"ref": "M2", "alias": "L18"}, {"ref": "M3", "alias": "L20"}],
                "constraints": ["implies(L20, L18)", "L18 -> L16"]}
    llm_rel, problems = proposal_to_relationship(proposal, refs, "llm:x")
    assert problems == [] and llm_rel.id == rel.id


def test_number_in_question_and_rules_nfl_plus():
    ms = [nfl("a", "3,099.5"), nfl("b", "3,349.5"), nfl("c", "3,849.5")]
    res = run(ms)
    assert chain(res, ms) == [["b -> a", "c -> b"]]
    assert res.relationships[0].verification[LADDER]["comparator"] == ["+", "equals or exceeds"]


def test_fdv_ladder_number_in_question_and_rules():
    def fdv(cid, v):
        return mk(cid, f"Will Lighter's FDV be above ${v}B one day after launch?",
                  f'This market will resolve to "Yes" if the Fully Diluted Valuation (FDV) of Lighter is above ${v}B '
                  '24 hours after its token launches. Otherwise, this market will resolve to "No".', event="fdv",
                  end="2027-06-30T23:59:00Z", git=f"${v}B")
    ms = [fdv("f1", 1), fdv("f2", "1.5"), fdv("f3", 3)]
    res = run(ms)
    assert chain(res, ms) == [["f2 -> f1", "f3 -> f2"]]


def test_down_ladder():
    def dip(cid, v):
        return mk(cid, f"Will the 5-year Treasury yield dip below {v}% in November?",
                  'This market will resolve to "Yes" if the 5-year Treasury yield published for any day in November '
                  '2026 is lower than the listed rate. Otherwise, this market will resolve to "No".', event="t5",
                  end="2026-12-01T04:59:00Z", git=f"↓ {v}%")
    ms = [dip("y1", "4.33"), dip("y2", "4.37"), dip("y3", "4.41")]
    res = run(ms)
    assert chain(res, ms) == [["y1 -> y2", "y2 -> y3"]]  # a lower threshold implies every higher one
    assert res.relationships[0].verification[LADDER]["direction"] == DOWN


def test_users_example_before_nov_12_and_nov_14():
    ms = [before("n14", 14), before("n12", 12)]
    res = run(ms)
    assert chain(res, ms) == [["n12 -> n14"]]  # earlier deadline implies the later one
    lad = res.relationships[0].verification[LADDER]
    assert lad["direction"] == BY and lad["slot"]["kind"] == "date" and lad["creation_window"] is None
    assert sorted(lad["values"].values()) == ["Nov 12", "Nov 14"]


def test_by_time_on_the_date_specified_in_the_title():
    def token(cid, date, end):
        return mk(cid, f"Will Axiom launch a token by {date}?",
                  'This market will resolve to "Yes" if Axiom officially launches a token by 11:59 PM ET on the date '
                  'specified in the title. Otherwise, this market will resolve to "No".', event="ax", end=end, git=date)
    ms = [token("t2", "June 30, 2027", "2027-07-01T03:59:00Z"), token("t1", "December 31, 2026", "2027-01-01T04:59:00Z")]
    res = run(ms)
    assert chain(res, ms) == [["t1 -> t2"]]
    assert "by <time> on" in res.relationships[0].verification[LADDER]["comparator"]


def test_year_rollover_dec_31_to_jan_15():
    def by(cid, date, end):
        return mk(cid, f"Will Y be announced by {date}?",
                  'This market will resolve to "Yes" if Y is officially announced by the specified date, 11:59 PM ET. '
                  'Otherwise, this market will resolve to "No".', event="y", end=end, git=date)
    ms = [by("jan", "January 15", "2027-01-16T04:59:00Z"), by("dec", "December 31", "2027-01-01T04:59:00Z")]
    res = run(ms)
    assert chain(res, ms) == [["dec -> jan"]]
    assert res.relationships[0].verification[LADDER]["values"] == {"DECEMBER_31": "December 31",
                                                                    "JANUARY_15": "January 15"}


def test_complement_sentence_reads_as_the_yes_condition():
    def ou(cid, v, no_rule):
        return mk(cid, f"Will Wagler record more than {v} three-pointers?",
                  f'This market will resolve to "Yes" if Wagler records more than {v} three-pointers made during the game.'
                  f'\n\nThis market will resolve to "No" if Wagler records {no_rule} during the game.',
                  event="g", end="2026-11-09T02:00:00Z")
    ms = [ou(c, v, f"{v} or fewer three-pointers") for c, v in (("a", "0.5"), ("b", "1.5"))]
    assert chain(run(ms), ms) == [["b -> a"]]  # "No if <= v" is the complement of "Yes if > v": UP
    ms = [ou(c, v, f"{v} three-pointers made or fewer") for c, v in (("a", "0.5"), ("b", "1.5"))]
    assert chain(run(ms), ms) == [["b -> a"]]  # a postfix may follow the value's noun (one or two words)
    ms = [ou(c, v, f"{v} three-pointers made in the game or fewer") for c, v in (("a", "0.5"), ("b", "1.5"))]
    assert run(ms).stats["deferred"] == {"no_comparator": 1}  # ... but no further


# ------------------------------------------------------------------------------ deferrals


def deferred(markets, events=None, **kw) -> dict[str, int]:
    res = run(markets, events, **kw)
    assert res.relationships == [], [r.constraints for r in res.relationships]
    return res.stats["deferred"]


def test_point_in_time_on_date_is_no_ladder():
    def on(cid, day, event):
        return mk(cid, f"Will the price of Bitcoin be above $70,000 on November {day}?",
                  'This market will resolve to "Yes" if the Binance BTC/USDT 1 minute candle for 12:00 ET on the date '
                  'specified in the title has a final "Close" price higher than the price specified in the title.',
                  event=event, end=f"2026-11-{day}T17:00:00Z", git="70,000")
    ms = [on("d12", 12, "b12"), on("d13", 13, "b13")]  # a daily series: the date varies across events
    evs = {"b12": ev("b12", "Bitcoin above ___ on November 12?"), "b13": ev("b13", "Bitcoin above ___ on November 13?")}
    assert deferred(ms, evs) == {"no_comparator": 1}


def test_ranges_and_bins_defer():
    def binned(cid, lo, hi):
        return mk(cid, f"Will the highest temperature in NYC be {lo}-{hi}°F on November 12?",
                  f'This market will resolve to "Yes" if the highest temperature recorded is between {lo}°F and '
                  f'{hi}°F.', event="nyc", end="2026-11-13T04:59:00Z", git=f"{lo}-{hi}°F")
    ms = [binned("b1", 60, 61), binned("b2", 62, 63), binned("b3", 64, 65)]
    assert deferred(ms) == {}  # two values vary at once: never one family

    def price_bin(cid, lo):
        return mk(cid, f"Will Bitcoin close at ${lo}k-$110k on November 12?",
                  f'This market will resolve to "Yes" if Bitcoin closes at ${lo}k-$110k.', event="bins")
    ms = [price_bin("p1", 100), price_bin("p2", 105)]
    assert set(deferred(ms)) == {"race_or_range"}


def test_spreads_defer():
    def spread(cid, v):
        return mk(cid, f"Spread: Lakers ({v})",
                  'This market will resolve to "Yes" if the Lakers win by more than the spread.', event="nba",
                  end="2026-11-09T04:00:00Z")
    ms = [spread("s1", "-5.5"), spread("s2", "-7.5")]
    assert deferred(ms) == {"no_comparator": 1}


def test_mixed_units_defer():
    ms = [mk("u1", "Will GDP growth be above 3% in Q4?", "Resolves Yes if growth is above 3%.", event="g"),
          mk("u2", "Will GDP growth be above $3 in Q4?", "Resolves Yes if growth is above $3.", event="g")]
    assert deferred(ms) == {"mixed_units": 1}


def test_negated_question_defers():
    def no_reach(cid, v):
        return mk(cid, f"Will Chainlink not reach ${v} by December 31, 2026?", LINK_RULES, event="nl",
                  end="2027-01-01T05:00:00Z")
    assert deferred([no_reach("a", 16), no_reach("b", 18)]) == {"negation": 1}

    def fail(cid, day):
        return mk(cid, f"Will the bill fail to pass by Nov {day}?", "", event="fb", end=f"2026-11-{day}T04:59:00Z")
    assert deferred([fail("c", 12), fail("d", 14)]) == {"negation": 1}


def test_rules_saying_no_for_the_condition_conflicts():
    def inverted(cid, v):
        return mk(cid, f"Will Bitcoin be above ${v}k on Dec 31?",
                  f'This market will resolve to "No" if Bitcoin is above ${v}k on December 31, 2026.', event="inv")
    assert deferred([inverted("a", 100), inverted("b", 120)]) == {"conflicting_directions": 1}


def test_rules_reference_or_label_of_the_other_direction_conflicts():
    def ref(cid, v, rules, git=""):
        return mk(cid, f"Will Amazon 2026 capex be above ${v}B?", rules, event="capex", git=git)
    below = 'This market will resolve to "Yes" if capex is below the listed amount. Otherwise "No".'
    assert deferred([ref("a", 170, below), ref("b", 180, below)]) == {"conflicting_directions": 1}
    above = 'This market will resolve to "Yes" if capex is above the listed amount. Otherwise "No".'
    assert deferred([ref("c", 170, above, "↓ $170B"), ref("d", 180, above, "↓ $180B")]) == {
        "conflicting_directions": 1}
    ms = [ref("e", 170, above, "↑ $170B"), ref("f", 180, above, "↑ $180B")]
    assert chain(run(ms), ms) == [["f -> e"]]


def test_touch_without_strict_comparator_defers():
    def reach(cid, v):  # from $100k, reaching $80k (falling) and $120k (rising) imply nothing about each other
        return mk(cid, f"Will Bitcoin reach ${v}k in December?",
                  f'This market will resolve to "Yes" if Bitcoin reaches ${v}k on Binance during December 2026.',
                  event="touch", end="2027-01-01T05:00:00Z")
    assert deferred([reach("a", 80), reach("b", 120)]) == {"touch_without_direction": 1}


def test_rules_that_never_mention_the_value_defer():
    def above(cid, v):
        return mk(cid, f"Will Bitcoin be above ${v}k by December 31?",
                  'This market resolves according to the Binance BTC/USDT price.', event="vague",
                  end="2027-01-01T05:00:00Z")
    assert deferred([above("a", 80), above("b", 120)]) == {"no_rules_reading": 1}


def test_hit_low_side_label_conflict_defers_and_strict_low_rules_make_a_down_ladder():
    def hit(cid, v, rules):
        return mk(cid, f"Will US gas hit ${v} (Low) in November?", rules, event="gas", end="2026-12-01T04:59:00Z",
                  git=f"↓ ${v}")
    vague = ('This market will resolve to "Yes" if the AAA national average hits the listed price (Low) in November '
             '2026.')
    assert deferred([hit("a", "3.75", vague), hit("b", "3.85", vague)]) == {"touch_without_direction": 1}
    strict = ('This market will resolve to "Yes" if the AAA national average for any day in November 2026 is equal to '
              'or below the price specified in the title. Otherwise, this market will resolve to "No".')
    ms = [hit("c", "3.75", strict), hit("d", "3.85", strict)]
    assert chain(run(ms), ms) == [["c -> d"]]
    # "hit $X (Low)" read as UP would be a wrong ladder: the "↑" label contradicts the "(Low)"
    wrong = [mk(c, f"Will US gas hit ${v} (Low) in November?", strict, event="gas2", git=f"↑ ${v}")
             for c, v in (("e", "3.75"), ("f", "3.85"))]
    assert deferred(wrong) == {"conflicting_directions": 1}


def test_race_defers():
    def race(cid, v):
        return mk(cid, f"Will Bitcoin hit ${v}k before $50k?",
                  'This market will resolve to "Yes" if the Binance High price is equal to or greater than the price '
                  'specified in the title before any Low price is equal to or below $50k.', event="race")
    assert deferred([race("a", 150), race("b", 200)]) == {"race_or_range": 1}
    # ... but "before 2027" is a deadline, not a race
    ms = [mk(c, f"Will the 5-year Treasury yield hit {v}% before 2027?",
             'Resolves "Yes" if the yield is higher than the listed rate on any day before January 1, 2027.',
             event="tsy") for c, v in (("c", "5.10"), ("d", "5.25"))]
    assert chain(run(ms), ms) == [["d -> c"]]


def test_number_under_a_deadline_word_defers():
    def cut(cid, bps):
        return mk(cid, f"Will the Fed cut rates by {bps} bps in December?", "", event="fed")
    assert deferred([cut("a", 25), cut("b", 50)]) == {"number_under_by": 1}


def test_ranks_defer():
    def rank(cid, n):
        return mk(cid, f"Will the film rank higher than {n} on the box office chart?", "", event="rank")
    assert deferred([rank("a", 5), rank("b", 10)]) == {"rank": 1}
    ordinal = [mk(c, f"Will Ferrari finish {o} or higher?", "", event="f1") for c, o in (("c", "3rd"), ("d", "5th"))]
    assert deferred(ordinal) == {"rank": 1}  # "3rd or higher" is rank <= 3: never read as a threshold


def test_relative_deadline_and_persistence_defer():
    def eve(cid, day):
        return mk(cid, f"Will X happen on the day before Nov {day}?", "", event="eve", end=f"2026-11-{day}T04:59:00Z")
    assert deferred([eve("a", 12), eve("b", 14)]) == {"time_unit": 1}

    def still(cid, day):
        return mk(cid, f"Will Smith still be CEO by Nov {day}?", "", event="ceo", end=f"2026-11-{day}T04:59:00Z")
    assert deferred([still("c", 12), still("d", 14)]) == {"persistence": 1}

    def over(cid, n):
        return mk(cid, f"Will Bitcoin rise 10% over {n} days?", "", event="over")
    assert deferred([over("e", 30), over("f", 60)]) == {"time_unit": 1}


def test_deadline_for_a_state_needs_an_any_time_word():
    def state(cid, day, question, rules):
        return mk(cid, question.format(day=day), rules.format(day=day), event="st", end=f"2026-11-{day}T04:59:00Z")
    q, on_the_day = "Will Bitcoin be above $100k by Nov {day}?", 'Resolves "Yes" if Bitcoin is above $100k by November {day}.'
    assert deferred([state("a", 12, q, on_the_day), state("b", 14, q, on_the_day)]) == {"state_deadline": 1}
    any_time = 'Resolves "Yes" if Bitcoin trades above $100k at any time by November {day}, 2026.'
    assert deferred([state("a", 12, q, any_time), state("b", 14, q, any_time)]) == {"state_deadline": 1}  # question
    q = "Will Bitcoin trade above $100k at any time by Nov {day}?"
    ms = [state("c", 12, q, any_time), state("d", 14, q, any_time)]
    assert chain(run(ms), ms) == [["c -> d"]]


def test_metadata_checks_defer():
    ms = [nfl("a", "100.5"), nfl("b", "200.5")]
    ms[1].end_date = "2027-03-01T00:00:00Z"
    assert deferred(ms) == {"end_dates_differ": 1}
    ms = [before("n12", 12, end_day=20), before("n14", 14, end_day=13)]
    assert deferred(ms) == {"end_dates_out_of_order": 1}
    ms = [nfl("a", "100.5"), nfl("b", "200.5")]
    ms[0].end_date = None
    assert deferred(ms) == {"end_date_missing": 1}
    ms = [before("n20", 20, end_day=10), before("n22", 22, end_day=11)]  # the markets end before their windows
    assert deferred(ms) == {"deadline_after_end": 1}


def test_deadline_without_inferable_year_defers():
    # infer_year finds the year within 183 days of the end date; February 29 has none near 2027
    ms = [mk(c, f"Will X happen by {d}?", "", event="far", end=end)
          for c, d, end in (("a", "February 28", "2027-03-01T00:00:00Z"), ("b", "February 29", "2027-03-02T00:00:00Z"))]
    assert deferred(ms) == {"deadline_year_unknown": 1}


def test_duplicate_values_are_left_out():
    ms = link_ladder((16, 18))
    dup = link_ladder((18,))[0]
    dup.condition_id = "copy18"
    res = run([*ms, dup])
    assert chain(res, ms) == [] and res.stats["deferred"] == {"duplicate_value": 1}
    res = run([*link_ladder((16, 18, 20)), dup])  # 16 and 20 are still a family (18 is ambiguous)
    assert [sorted(rm.condition_id for rm in r.markets) for r in res.relationships] == [["link16", "link20"]]


def test_exclusions():
    ms = link_ladder((16, 18, 20, 22, 24))
    ms[0].neg_risk = True
    ms[1].taker_delay_ms = 3000
    ms[2].end_date = "2026-11-01T00:00:00Z"  # ended before NOW
    res = run(ms)
    assert res.stats["excluded"] == {"ended": 1, "neg_risk": 1, "not_candidate": 1}
    assert [len(r.markets) for r in res.relationships] == [2]
    assert len(run(ms, skip_taker_delayed=False).relationships[0].markets) == 3
    closed = events_of(ms)
    closed["link"].closed = True
    assert run(ms, closed).stats["excluded"] == {"event_closed": 3, "neg_risk": 1, "not_candidate": 1}
    assert run(ms, {}).stats["excluded"]["event_missing"] == 3


def test_other_words_change_the_skeleton():
    a, b = link_ladder((16, 18))
    b.description = b.description.replace("Binance", "Coinbase")
    assert run([a, b]).relationships == [] and run([a, b]).stats["families_found"] == 0


# ------------------------------------------------------------------------------ creation windows


def test_creation_window_nested_and_not_nested():
    created = {16: "2026-10-01T00:00:00Z", 18: "2026-10-01T00:30:00Z", 20: "2026-10-01T00:00:00Z"}
    rel = run(link_ladder(created=created)).relationships[0]
    window = rel.verification[LADDER]["creation_window"]
    # 18 -> 16 (16 created 30 min earlier: nested), 20 -> 18 (18 created 30 min after 20: within 1 h)
    assert window["nested"] is True and set(window["created"].values()) == set(created.values())
    assert ladders.CREATION_NOTE not in rel.risks

    created[18] = "2026-10-05T00:00:00Z"  # created days after 20: 20 -> 18 is not nested
    rel = run(link_ladder(created=created)).relationships[0]
    window = rel.verification[LADDER]["creation_window"]
    assert window["nested"] is False and "created after" in window["note"]
    assert ladders.CREATION_NOTE in rel.risks and rel.status is RelationshipStatus.PROPOSED

    rel = run(link_ladder()).relationships[0]  # creation times unknown: proposed, with the note
    assert rel.verification[LADDER]["creation_window"]["nested"] is False
    assert ladders.CREATION_UNKNOWN_NOTE in rel.risks


def test_creation_window_by_ladder_between_market_creation_and():
    ms = [before("n12", 12, created="2026-10-02T00:00:00Z", window="between market creation and"),
          before("n14", 14, created="2026-10-01T00:00:00Z", window="between market creation and")]
    res = run(ms)
    lad = res.relationships[0].verification[LADDER]
    assert chain(res, ms) == [["n12 -> n14"]] and lad["creation_window"]["nested"] is True
    assert "between ... and" in lad["comparator"]


# ------------------------------------------------------------------------------ families


def test_cross_event_series():
    def ppg(cid, v, event):
        return mk(cid, f"Will Luka Doncic average {v}+ PPG in the 2026-27 NBA regular season?",
                  f'This market will resolve to "Yes" if Luka Doncic averages {v} or more points per game.',
                  event=event, end="2027-04-26T03:59:00Z", git="Luka Doncic")
    ms = [ppg("p25", 25, "ev25"), ppg("p30", 30, "ev30")]
    evs = {"ev25": ev("ev25", "NBA: 25+ PPG"), "ev30": ev("ev30", "NBA: 30+ PPG")}
    res = run(ms, evs)
    assert chain(res, ms) == [["p30 -> p25"]]
    rel = res.relationships[0]
    assert rel.kind is RelationshipKind.CROSS_EVENT
    assert [rm.alias for rm in rel.markets] == ["LUKA_DONCIC", "LUKA_DONCIC_2"]

    def by(cid, date, end, event):
        return mk(cid, f"Will China invade Taiwan by {date}?", 'Resolves "Yes" if China invades Taiwan by the '
                  'specified date, 11:59 PM ET.', event=event, end=end, git=date)
    ms = [by("t1", "June 30, 2027", "2027-07-01T03:59:00Z", "w1"), by("t2", "December 31, 2027",
                                                                   "2028-01-01T04:59:00Z", "w2")]
    res = run(ms, {"w1": ev("w1", "Taiwan"), "w2": ev("w2", "Taiwan")})
    assert chain(res, ms) == [["t1 -> t2"]] and res.relationships[0].kind is RelationshipKind.CROSS_EVENT


def test_long_family_is_split_into_overlapping_chunks():
    ms = link_ladder(tuple(range(10, 17)))
    res = run(ms, max_ladder_size=3)
    members = sorted([sorted(rm.condition_id for rm in r.markets) for r in res.relationships])
    assert members == [["link10", "link11", "link12"], ["link12", "link13", "link14"],
                       ["link14", "link15", "link16"]]
    assert {r.verification[LADDER]["family"]["chunks"] for r in res.relationships} == {3}
    assert res.stats["families_found"] == 1 and res.stats["families_chunked"] == 1 and res.stats["links"] == 6
    assert len(run(ms).relationships) == 1  # max_ladder_size 60 by default


def test_deterministic_regardless_of_input_order():
    ms = [*link_ladder((16, 18, 20)), *[nfl(c, v) for c, v in (("a", "100.5"), ("b", "200.5"))],
          before("n12", 12), before("n14", 14)]
    first = run(ms)
    shuffled = ms[:]
    random.Random(7).shuffle(shuffled)
    second = run(shuffled)
    assert [r.id for r in first.relationships] == [r.id for r in second.relationships] == sorted(
        r.id for r in first.relationships)
    assert [r.constraints for r in first.relationships] == [r.constraints for r in second.relationships]
    assert first.stats == second.stats


def test_performance_20k_market_catalog():
    rng = random.Random(1)
    ms: list[Market] = []
    for e in range(2000):
        kind = e % 4
        for j in range(10):
            cid = f"c{e}_{j}"
            if kind == 0:  # a threshold ladder
                ms.append(mk(cid, f"Will Asset{e} reach ${100 + 5 * j} by December 31, 2026?",
                             LINK_RULES.replace("LINK", f"A{e}"), event=f"e{e}", end="2027-01-01T05:00:00Z",
                             git=f"${100 + 5 * j}"))
            elif kind == 1:  # a date ladder
                ms.append(mk(cid, f"Will Thing{e} happen by November {10 + j}, 2026?",
                             f'This market will resolve to "Yes" if Thing{e} happens by November {10 + j}, 2026, '
                             f'11:59 PM ET. Otherwise, this market will resolve to "No".', event=f"e{e}",
                             end=f"2026-11-{11 + j}T04:59:00Z"))
            else:  # unrelated markets with long rules
                ms.append(mk(cid, f"Will candidate {rng.randrange(10**9)} win seat {e}?",
                             ("This market will resolve to Yes if the named candidate wins. " * 20)
                             + str(rng.randrange(10**6)), event=f"e{e}"))
    evs = events_of(ms)
    t = time.perf_counter()
    res = find_ladders(ms, evs, settings(), now=NOW)
    elapsed = time.perf_counter() - t
    assert res.stats["families_found"] == 1000 and res.stats["links"] == 9000
    assert elapsed < 10.0, elapsed


# ------------------------------------------------------------------------------ catalog


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "ladders.db")
    yield d
    d.close()


def store(db: Database, markets) -> None:
    db.upsert_events(events_of(markets).values())
    db.upsert_markets(markets)


def test_build_saves_proposed_and_rerun_is_idempotent(db):
    ms = [*link_ladder(), before("n12", 12, end_day=30), before("n14", 14, end_day=30)]
    for m in ms:
        m.end_date = "2099-01-01T00:00:00Z" if m.event_id == "link" else m.end_date
    store(db, ms)
    s = settings()
    report = build_code_ladders(db, s, dry_run=True)
    assert report.relationships >= 1 and report.saved == report.relationships and report.saved_ids == []
    assert db.list_relationships() == []
    report = build_code_ladders(db, s)
    assert report.saved == report.relationships and report.duplicates == 0 and report.check_failed == 0
    stored = db.list_relationships()
    assert {r.id for r in stored} == set(report.saved_ids)
    assert all(r.status is RelationshipStatus.PROPOSED and r.source == SOURCE for r in stored)
    again = build_code_ladders(db, s)
    assert again.saved == 0 and again.duplicates == report.saved and again.held == 0


def test_person_suspended_duplicate_is_left_untouched(db):
    ms = link_ladder()
    for m in ms:
        m.end_date = "2099-01-01T00:00:00Z"
    store(db, ms)
    s = settings()
    (rel_id,) = build_code_ladders(db, s).saved_ids
    db.set_relationship_status(rel_id, RelationshipStatus.SUSPENDED, note="looks wrong")
    before_row = db.get_relationship(rel_id)
    report = build_code_ladders(db, s)
    after_row = db.get_relationship(rel_id)
    assert report.saved == 0 and report.duplicates == 1 and report.held == 1
    assert after_row.status is RelationshipStatus.SUSPENDED and after_row.updated_at == before_row.updated_at
    assert after_row.verification == before_row.verification


def test_ladder_failing_the_deterministic_checks_is_not_saved(db, monkeypatch):
    ms = link_ladder()
    for m in ms:
        m.end_date = "2099-01-01T00:00:00Z"
    store(db, ms)
    real = ladders.find_ladders

    def broken(*a, **kw):
        res = real(*a, **kw)
        rel: Relationship = res.relationships[0]
        rel.constraints = [f"{rel.markets[0].alias} -> {rel.markets[0].alias}"]  # constrains nothing
        return res

    monkeypatch.setattr(ladders, "find_ladders", broken)
    report = build_code_ladders(db, settings())
    assert report.saved == 0 and report.check_failed == 1 and db.list_relationships() == []
    assert any("unconstrained" in p for p in next(iter(report.problems.values())))


def test_cli_discover_ladders(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("APAB_CONFIG", raising=False)
    cfg = tmp_path / "config.toml"
    cfg.write_text(f'[general]\ndata_dir = "{tmp_path / "data"}"\ndb_path = "{tmp_path / "data" / "x.db"}"\n')
    db = Database(tmp_path / "data" / "x.db")
    ms = link_ladder()
    for m in ms:
        m.end_date = "2099-01-01T00:00:00Z"
    store(db, ms)
    db.close()
    runner = CliRunner()
    res = runner.invoke(cli.app, ["--config", str(cfg), "discover", "ladders", "--dry-run", "--json"],
                        env={"COLUMNS": "250"})
    assert res.exit_code == 0, res.output
    data = json.loads(res.output)
    assert data["dry_run"] is True and data["families"] == 1 and data["saved"] == 1 and data["saved_ids"] == []
    res = runner.invoke(cli.app, ["--config", str(cfg), "discover", "ladders"], env={"COLUMNS": "250"})
    assert res.exit_code == 0, res.output
    assert "code ladders: 1 family -> 1 relationship(s), 2 link(s), 3 market(s)" in res.output
    assert "saved: 1" in res.output
    res = runner.invoke(cli.app, ["--config", str(cfg), "discover", "ladders"], env={"COLUMNS": "250"})
    assert "saved: 0; already stored: 1" in res.output


# ------------------------------------------------------------------------------ slots (extension)


@pytest.mark.parametrize("text", [
    "measured at the airport on 10 Nov '26. The value for November 2026 and 5 PM ET or 11:59 PM ET.",
    "typically at 5 PM ET on Friday, then 9 am local time, 12:00 UTC and 10 Nov.",
])
def test_find_slots_never_overlap_when_later_patterns_match_earlier_text(text):
    slots = find_slots(text)
    assert all(a.end <= b.start for a, b in zip(slots, slots[1:], strict=False))
    assert skeleton(text)  # must not raise "overlapping slots"
    assert not any(s.kind == "number" and s.raw in ("10", "2026", "5", "9") for s in slots)


# ------------------------------------------------------------------------------ families that are not ladders
# Without the clause gates of ``ladders._gate`` each family below would be proposed as a WRONG
# ladder; the comment of each case gives a world in which the implication fails.

YES_NO = 'Otherwise, this market will resolve to "No".'


def _r1_numbers(cid_prefix: str, question: str, rules: str, values, event: str) -> list[Market]:
    return [mk(f"{cid_prefix}{v}", question.format(x=v), f'This market will resolve to "Yes" if {rules.format(x=v)} '
               + YES_NO, event=event) for v in values]


def _r1_dates(cid_prefix: str, question: str, rules: str, event: str) -> list[Market]:
    return [mk(f"{cid_prefix}{d}", question.format(d=d), f'This market will resolve to "Yes" if {rules.format(d=d)} '
               + YES_NO, event=event, end=end)
            for d, end in (("November 30", "2026-11-30T23:59:00Z"), ("December 31", "2026-12-31T23:59:00Z"))]


R1_WRONG_LADDERS = {
    # a race with the value in the second leg: BTC 100k -> 65k -> 150k makes A(60k) Yes, A(70k) No
    "f1a_race_second_leg_below": (_r1_numbers(
        "race", "Will Bitcoin reach $150,000 before it dips below ${x}?",
        'any Binance 1 minute candle for BTC/USDT has a final "High" price equal to or greater than $150,000 before '
        'any Binance 1 minute candle for BTC/USDT has a final "Low" price below ${x}.',
        ("60,000", "70,000", "80,000"), "race"), "race_or_range"),
    "f1b_race_second_leg_reaches": (_r1_numbers(
        "eth", "Will Ethereum reach $5,000 before Bitcoin reaches ${x}?",
        'any Binance 1 minute candle for ETH/USDT has a final "High" price equal to or greater than $5,000 before '
        'any Binance 1 minute candle for BTC/USDT has a final "High" price equal to or greater than ${x}.',
        ("120,000", "130,000", "150,000"), "raceup"), "race_or_range"),
    "f1c_cut_before_inflation_below": (_r1_numbers(
        "fed", "Will the Fed cut rates before CPI inflation falls below {x}%?",
        "the FOMC announces a cut of the federal funds target range before any BLS CPI release reports "
        "year-over-year inflation below {x}%.", ("2.5", "3.0"), "fed"), "race_or_range"),
    "f1d_race_first": (_r1_numbers(
        "first", "Will Bitcoin hit $150,000 first, or fall below ${x} first?",
        "Bitcoin reaches $150,000 before it falls below ${x}.", ("60,000", "80,000"), "first"), "race_or_range"),
    # an outer count bounded from above: two 7.1s and two 6.7s make A(7.0) Yes, A(6.5) No
    "f2a_fewer_than_n_events": (_r1_numbers(
        "q", "Will there be fewer than 3 earthquakes of magnitude {x}+ worldwide in 2026?",
        "fewer than 3 earthquakes of magnitude {x} or greater occur worldwide between January 1, 2026 and "
        "December 31, 2026, per the USGS.", ("6.5", "7.0", "7.5"), "quake"), "second_quantity"),
    "f2b_exactly_n_events": (_r1_numbers(
        "x", "Will exactly 2 earthquakes of magnitude {x}+ occur in 2026?",
        "exactly 2 earthquakes of magnitude {x} or greater occur worldwide in 2026, per the USGS.",
        ("6.5", "7.0"), "exq"), "second_quantity"),
    "f2c_fewer_days_above": (_r1_numbers(
        "d", "Will Bitcoin close above ${x} on fewer than 10 days in December?",
        "the Binance BTC/USDT daily close is above ${x} on fewer than 10 days of December 2026.",
        ("100,000", "110,000"), "days"), "second_quantity"),
    # a deadline over a count that need not grow: one cut in November and one in December
    "f3a_exactly_one_by": (_r1_dates(
        "once", "Will the Fed cut rates only once by {d}?",
        "the FOMC announces exactly one cut to the federal funds target range between market creation and {d}, "
        "2026, 11:59 PM ET.", "once"), "second_quantity"),
    "f3b_two_or_fewer_by": (_r1_dates(
        "st", "Will two or fewer hurricanes make US landfall by {d}?",
        "two or fewer hurricanes make landfall in the United States between market creation and {d}, 2026, "
        "11:59 PM ET, per the NHC.", "storms"), "second_quantity"),
    # a window over a comparison: BTC ahead on Nov 30, behind on Dec 31
    "f4a_outperform_between": (_r1_dates(
        "perf", "Will Bitcoin outperform Ethereum between November 1 and {d}?",
        "Bitcoin's percentage price change is greater than Ethereum's percentage price change between November 1, "
        "2026 and {d}, 2026, using Binance daily closes.", "perf"), "state_deadline"),  # "outperform": a state
    "f4b_more_snow_than_from_to": ([mk(f"snow{d}", f"Will NYC get more snow than Boston from December 1 to {d}?",
                                       'This market will resolve to "Yes" if the total snowfall recorded at Central '
                                       'Park is higher than the total recorded at Boston Logan from December 1, 2026 '
                                       f'to {d}, 2027, per NOAA. ' + YES_NO, event="snow", end=end)
                                    for d, end in (("January 31", "2027-01-31T23:59:00Z"),
                                                   ("February 28", "2027-02-28T23:59:00Z"))], "aggregate_window"),
    # a state with a deadline and no number after the comparator ("by" may mean "on")
    "f5a_state_vs_entity_by": (_r1_dates(
        "mc", "Will Tesla be worth more than Apple by {d}?",
        "Tesla's market capitalization is greater than Apple's market capitalization by {d}, 2026, 11:59 PM ET, "
        "according to companiesmarketcap.com.", "mcap"), "state_deadline"),
    "f5b_state_rank_one_by": (_r1_dates(
        "app", "Will ChatGPT be the #1 free app on the App Store by {d}?",
        "ChatGPT is the #1 free app on the US Apple App Store by {d}, 2026, 11:59 PM ET.", "app"), "state_deadline"),
    # a number naming the comparand: price 95, 50-DMA 100, 200-DMA 80
    "f6a_moving_average_window": (_r1_numbers(
        "dma", "Will Bitcoin close above the {x} day moving average on December 31?",
        "the Binance BTC/USDT daily close on December 31, 2026 is above the {x} day simple moving average of daily "
        "closes.", (50, 100, 200), "dma"), "no_comparator"),
    "f6b_years_as_comparands": ([mk(f"y{y}", f"Will Tesla deliver more than {y} levels in 2026?",
                                    f"Resolves \"Yes\" if Tesla's 2026 deliveries are higher than {y} deliveries. "
                                    'Otherwise "No".', event="tsla") for y in (2023, 2024)], "label_value"),
    "f6c_above_the_year_high": (_r1_numbers(
        "h", "Will Bitcoin close 2026 above the {x} high?",
        "the Binance BTC/USDT close on December 31, 2026 is above the {x} high.", (2021, 2024), "hi"), "label_value"),
    "f6d_version_qualifier": (_r1_numbers(
        "v", "Will Claude Opus {x}+ debut at an output token price of at least $15?",
        "Anthropic's next Claude Opus model (version {x} or higher) debuts at a standard output token price of at "
        "least $15 per million tokens.", ("5.6", "5.7"), "opus"), "label_value"),
    # a window length: -2.2 % a day for 10 days
    "f7_over_n_consecutive_days": (_r1_numbers(
        "drop", "Will Bitcoin fall 20% over {x} consecutive days in 2026?",
        "the Binance BTC/USDT close falls by 20% or more over {x} consecutive days at any time in 2026.",
        (5, 10), "drop"), "time_unit"),
    # an inverted scale: a #15 peak is "higher than 20" but not "higher than 10"
    "f8_chart_peak_higher_than": (_r1_numbers(
        "ch", "Will 'Song' peak higher than {x} on the Billboard Hot 100?",
        "the song's peak on any Billboard Hot 100 chart dated in 2026 is higher than {x}.", (10, 20, 40), "bb"),
        "rank"),
}


@pytest.mark.parametrize("case", sorted(R1_WRONG_LADDERS))
def test_r1_wrong_ladders_defer(case):
    markets, reason = R1_WRONG_LADDERS[case]
    assert deferred(markets) == {reason: 1}


def test_r1_gates_keep_the_real_catalog_shapes():
    """Shapes from the real catalog that the gates must still accept (they were checked against a
    dry run on the Nov 8 catalog: no family lost)."""
    # "on or before the listed end date": a deadline reference, not a race
    fx = [mk(f"fx{v}", f"Will EUR/USD hit {v} (High) in 2026?",
             'This market will resolve to "Yes" if the Investing.com high price ("H") for any EUR/USD hourly candle '
             'for an hour on or before the listed end date (ET) is equal to or above the listed price. ' + YES_NO,
             event="fx") for v in ("1.20", "1.22")]
    assert chain(run(fx), fx) == [["fx1.22 -> fx1.20"]]
    # an outer count bounded from below keeps the order
    eq = [mk(f"eq{v}", f"{v} or above earthquake before 2027?",
             f'This market will resolve to "Yes" if 1 or more earthquakes with a magnitude of {v} or higher occur '
             'anywhere on Earth between December 8, 2025 12:00 PM ET, and December 31, 2026, 11:59PM ET. ' + YES_NO,
             event="eq") for v in ("9.0", "10.0")]
    assert chain(run(eq), eq) == [["eq10.0 -> eq9.0"]]
    # a constant version qualifier, the price varies
    op = [mk(f"op{v}", f"Will Claude Opus 5.6+ debut at an output token price of at least ${v} by June 30, 2027?",
             "This market will resolve to \"Yes\" if Anthropic's next Claude Opus model (5.6+) debuts at a standard "
             "output token price of at least the specified price, in USD per million tokens. " + YES_NO,
             event="op", end="2027-06-30T23:59:00Z") for v in (15, 20)]
    assert chain(run(op), op) == [["op20 -> op15"]]
    # an event deadline: "return" and "other than" are no aggregate or comparison
    ret = _r1_dates("ret", "Will Flávio Bolsonaro return to Brazil by {d}, 2026?",
                    "Flávio Bolsonaro returns to Brazil between market creation and the specified date, 11:59 PM ET.",
                    "ret")
    assert chain(run(ret), ret) == [["retNovember 30 -> retDecember 31"]]
    lp = _r1_dates("lp", "Le Pen endorses non-Bardella PM by {d}, 2026?",
                   "Marine Le Pen publicly names someone other than Jordan Bardella as Prime Minister by the specified "
                   "date, 11:59 PM Paris time.", "lp")
    assert chain(run(lp), lp) == [["lpNovember 30 -> lpDecember 31"]]
    # "only if" is no count
    bk = _r1_dates("bk", "Will Acme announce bankruptcy by {d}, 2026?",
                   "Acme files for bankruptcy by the listed date, 11:59 PM ET. A petition filed by its creditors will "
                   "qualify only if the court enters an order for relief on that petition by the listed date.", "bk")
    assert chain(run(bk), bk) == [["bkNovember 30 -> bkDecember 31"]]


def test_r1_over_under_line_reads_from_both_rules_sides():
    """'Points O/U 9.5' names a line, no direction: the rules decide, only when they state the Yes
    side and its complement as the No side, agreeing (recall)."""
    def prop(cid, v, no_side=True, yes="more than {v} points"):
        rules = f'This market will resolve to "Yes" if Jayson Tatum scores {yes.format(v=v)} during the game.'
        if no_side:
            rules += f'\n\nThis market will resolve to "No" if Jayson Tatum scores {v} points or fewer during the game.'
        return mk(cid, f"Jayson Tatum: Points O/U {v}", rules, event="nba", git=f"Jayson Tatum: Points O/U {v}",
                  end="2026-11-09T02:00:00Z")
    ms = [prop("a", "20.5"), prop("b", "25.5"), prop("c", "30.5")]
    res = run(ms)
    assert chain(res, ms) == [["b -> a", "c -> b"]]
    assert res.relationships[0].verification[LADDER]["direction"] == UP
    assert deferred([prop("a", "20.5", False), prop("b", "25.5", False)]) == {"no_comparator": 1}  # Yes side only
    # the No side must be the complement of the Yes side: "fewer than" on the Yes side conflicts
    assert deferred([prop("a", "20.5", yes="fewer than {v} points"),
                     prop("b", "25.5", yes="fewer than {v} points")]) == {"conflicting_directions": 1}


def test_r1_sentence_boundaries_are_linear_on_long_word_runs():
    ladders._boundaries.cache_clear()
    text = "Ref " + "A" * 40000 + " end. Next sentence. U.S. rules. e.g. 1.5. x"
    t = time.perf_counter()
    bounds = ladders._boundaries(text)
    assert time.perf_counter() - t < 0.5
    assert [text[:b].split()[-1] for b in bounds] == ["end.", "sentence.", "rules.", "1.5."]  # not "U.S.", "e.g."
