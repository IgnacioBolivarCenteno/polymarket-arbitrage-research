"""Title screen (discovery/screen.py): the plan that puts every pair of events in front of the
screener, its prompt and reply parsing, the stored pairs as candidate groups, and the screen step
of run_discovery. Offline: FakeBackend only."""

import asyncio
import json
import re
from dataclasses import replace
from itertools import combinations

import pytest

from apab.config import Settings
from apab.discovery.candidates import (
    KIND_CROSS,
    KIND_PAIR,
    TIER_BULK,
    TIER_TOP,
    load_events,
    market_name,
    pair_parts,
    ranked_candidate_groups,
    tier_of,
    tiered_candidate_groups,
)
from apab.discovery.llm import FakeBackend, LLMError, estimate_cost
from apab.discovery.pipeline import run_discovery
from apab.discovery.screen import (
    SCREEN,
    SCREEN_SCHEMA,
    SCREEN_SYSTEM,
    ScreenCall,
    build_screen_prompt,
    event_line,
    parse_screen_reply,
    plan_screening,
)
from apab.models import Event, Market
from apab.storage.db import SCREEN_CALL_PREFIX, Database

HAIKU = "claude-haiku-5-5"


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "screen.db")
    yield d
    d.close()


def settings(**kw):
    s = Settings()
    s.discovery.code_ladders = False
    s.discovery.proposer_runs = 1
    s.discovery.screen_runs = 1
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def add(db, event_id, title, questions, *, neg_risk=False, items=None, liquidity=1000.0, end="2026-12-31T00:00:00Z"):
    markets = [Market(condition_id=f"c{event_id}_{i}", question=q, yes_token_id=f"y{event_id}_{i}",
                      no_token_id=f"n{event_id}_{i}", event_id=event_id, event_title=title, end_date=end,
                      description=f"Rules of: {q}", group_item_title=(items[i] if items else ""), neg_risk=neg_risk)
               for i, q in enumerate(questions)]
    db.upsert_events([Event(event_id, f"slug-{event_id}", title, liquidity=liquidity, neg_risk=neg_risk,
                            end_date=end, market_condition_ids=tuple(m.condition_id for m in markets))])
    db.upsert_markets(markets)


def topic_catalog(db, topics, per_topic, start=1):
    """``per_topic`` single-market events per topic word; ids are consecutive numbers from ``start``."""
    n = start
    for i in range(per_topic):
        for topic in topics:
            add(db, str(n), f"Will {topic} pass level {i}?", [f"Will {topic} pass level {i} this year?"])
            n += 1
    return n


def listed_together(plan):
    """Every unordered pair of events that shares at least one planned call."""
    out = set()
    for block in plan:
        for call in block.calls:
            out.update(combinations(sorted(call.events), 2))
    return out


# ------------------------------------------------------------------------------------------ lines and prompt


def test_event_line_formats(db):
    add(db, "1", "Fed decision in December?", ["Will the Fed cut 25 bps?", "Will the Fed hold?"], neg_risk=True,
        items=["25 bps cut", "No change"], end="2026-12-10T00:00:00Z")
    add(db, "2", "Will Bitcoin hit $150k?", ["Will Bitcoin  hit\n$150k?"])  # the question repeats the title
    add(db, "5", "Bitcoin at $150k", ["Will Bitcoin hit $150k in 2026?"])
    add(db, "3", "Fed cut by...?", ["Fed cut by March?", "Fed cut by June?"], items=["Fed", "Fed"])
    add(db, "4", "Big list", [f"Q{i}?" for i in range(20)], items=[f"item {i}" for i in range(20)])
    infos = load_events(db, Settings())
    line = {e: event_line("E001", infos[e].event, infos[e].markets) for e in infos}
    assert line["1"] == ("E001 | Fed decision in December? | ends 2026-12-10 | 2 markets (outcome list, at most one "
                         "resolves YES): 25 bps cut; No change")
    assert line["2"] == "E001 | Will Bitcoin hit $150k? | ends 2026-12-31 | 1 market"
    assert line["5"] == "E001 | Bitcoin at $150k | ends 2026-12-31 | 1 market: Will Bitcoin hit $150k in 2026?"
    # item titles that do not tell the markets apart: the questions instead
    assert line["3"].endswith("2 markets (separate yes/no markets): Fed cut by March?; Fed cut by June?")
    assert line["4"].count(";") == 14 and line["4"].endswith("; (+6 more)")


def test_prompt_refs_and_reply_parsing(db):
    topic_catalog(db, ["bitcoin", "ethereum"], 2)
    infos = load_events(db, Settings())
    prompt, refs = build_screen_prompt(["3", "1"], ["4"], infos)
    assert refs == {"E001": "3", "E002": "1", "E003": "4"}
    lines = prompt.strip().split("\n")
    assert lines[0].startswith("NEW EVENTS") and [ln.split(" | ")[0] for ln in lines[1:3]] == ["E001", "E002"]
    assert lines[3:5] == ["", "EARLIER EVENTS"] and lines[5].startswith("E003 | ") and len(lines) == 6
    assert "EARLIER" not in build_screen_prompt(["3", "1"], [], infos)[0]  # a block on its own: one part
    assert "E012" in SCREEN_SYSTEM and "FORCE or EXCLUDE" in SCREEN_SYSTEM and "NEW EVENTS" in SCREEN_SYSTEM

    reply = {"pairs": [
        {"a": "E002", "b": "E001", "relation": "same  asset\nthreshold", "strength": "possible"},
        {"a": "e001", "b": " E002 ", "relation": "nested thresholds", "strength": "likely"},  # the same pair: likely wins
        {"a": "E003", "b": "E003", "relation": "itself", "strength": "likely"},
        {"a": "E009", "b": "E001", "relation": "unknown ref", "strength": "likely"},
        {"a": "E001", "b": "E003", "relation": "x" * 500, "strength": "possible"},
    ]}
    pairs, unusable = parse_screen_reply(reply, refs)
    assert unusable == 2
    assert pairs == [("1", "3", "likely", "nested thresholds"), ("3", "4", "possible", "x" * 200)]
    assert parse_screen_reply({"pairs": []}, refs) == ([], 0)
    # with the call's block given, a pair of two EARLIER events is left out (and is not "unusable")
    assert parse_screen_reply(reply, refs, {"3"}) == ([("1", "3", "likely", "nested thresholds"),
                                                       ("3", "4", "possible", "x" * 200)], 2)
    assert parse_screen_reply(reply, refs, {"4"}) == ([("3", "4", "possible", "x" * 200)], 2)


# ------------------------------------------------------------------------------------------ plan


def test_plan_lists_every_pair_of_similar_events_once_screened(db):
    topic_catalog(db, ["bitcoin", "ethereum", "solana"], 8)  # 24 events, three topics that share no topic word
    infos = load_events(db, Settings())
    plan = plan_screening(infos, set(), block_size=4, min_similarity=0.05)
    assert sorted(e for b in plan for e in b.events) == sorted(infos)  # every event in exactly one block
    assert all(len(b.events) <= 4 for b in plan)
    assert all(len(c.events) <= 8 and c.block == tuple(b.events) for b in plan for c in b.calls)
    together = listed_together(plan)
    topic = {e: infos[e].event.title.split()[1] for e in infos}
    same_topic = {p for p in combinations(sorted(infos), 2) if topic[p[0]] == topic[p[1]]}
    assert same_topic <= together
    # the similarity floor spares calls: far fewer than every pair of blocks
    assert sum(len(b.calls) for b in plan) < len(plan) * (len(plan) - 1) // 2
    # deterministic
    again = plan_screening(infos, set(), block_size=4, min_similarity=0.05)
    assert [(b.events, b.calls) for b in again] == [(b.events, b.calls) for b in plan]


def test_plan_lists_events_that_share_only_a_tag(db):
    topic_catalog(db, ["bitcoin", "ethereum", "solana"], 6)
    for eid, title, tags in (("801", "Will Venezuela become 51st state?", ("Venezuela", "Politics")),
                             ("802", "Will US annex any territory in 2026?", ("Politics", " venezuela "))):
        add(db, eid, title, [title])
        ev = db.get_event(eid)
        db.upsert_events([replace(ev, tags=tags)])
    add(db, "803", "Zebra crossing", ["Completely different words?"])
    infos = load_events(db, Settings())
    assert infos["801"].event.tags == ("Venezuela", "Politics")
    together = listed_together(plan_screening(infos, set(), block_size=4, min_similarity=0.1))
    assert ("801", "802") in together and ("801", "803") not in together


def test_plan_without_a_floor_lists_every_pair(db):
    topic_catalog(db, ["bitcoin", "ethereum", "solana"], 5)
    add(db, "900", "Unrelated words entirely", ["Something nobody else mentions?"])
    infos = load_events(db, Settings())
    plan = plan_screening(infos, set(), block_size=4, min_similarity=0.0)
    assert listed_together(plan) == set(combinations(sorted(infos), 2))


def test_plan_screens_only_new_events_against_the_screened_ones(db):
    nxt = topic_catalog(db, ["bitcoin", "ethereum", "solana"], 6)
    infos = load_events(db, Settings())
    old = set(infos)
    add(db, str(nxt), "Will bitcoin pass level 99?", ["Will bitcoin pass level 99 this year?"])
    add(db, str(nxt + 1), "Will ethereum pass level 99?", ["Will ethereum pass level 99 this year?"])
    infos = load_events(db, Settings())
    plan = plan_screening(infos, old, block_size=4, min_similarity=0.05)
    new = {str(nxt), str(nxt + 1)}
    assert {e for b in plan for e in b.events} == new
    together = listed_together(plan)
    for e in new:  # each new event meets every old event of its topic
        word = infos[e].event.title.split()[1]
        for o in old:
            if infos[o].event.title.split()[1] == word:
                assert tuple(sorted((e, o))) in together
    assert plan_screening(infos, set(infos)) == []
    # a single new event with nothing similar needs no call, and still gets its (empty) block
    add(db, "9999", "Zebra crossing", ["Completely different words?"])
    infos = load_events(db, Settings())
    plan = plan_screening(infos, set(infos) - {"9999"}, block_size=4, min_similarity=0.05)
    assert [(b.events, b.calls) for b in plan] == [(["9999"], [])]


def test_call_key_depends_on_its_events():
    a, b = ScreenCall(("1", "2"), ("3",)), ScreenCall(("1", "2"), ("4",))
    assert a.key.startswith(SCREEN_CALL_PREFIX) and a.key != b.key and a.key == ScreenCall(("1", "2"), ("3",)).key
    assert ScreenCall(("1", "2"), ("3",)).key != ScreenCall(("1",), ("2", "3")).key


# ------------------------------------------------------------------------------------------ stored pairs


def test_pairs_are_stored_once_and_upgraded(db):
    assert db.add_screen_pair("2", "1", "possible", "maybe", HAIKU) is True
    assert db.add_screen_pair("1", "2", "possible", "again", HAIKU) is False
    assert db.screen_pairs("likely") == []
    assert db.add_screen_pair("1", "2", "likely", "nested", HAIKU) is True  # became likely now
    assert db.add_screen_pair("2", "1", "possible", "weaker later", HAIKU) is False  # never downgraded
    (row,) = db.screen_pairs()
    assert (row["event_a"], row["event_b"], row["strength"], row["relation"], row["flags"]) == (
        "1", "2", "likely", "nested", 4)
    with pytest.raises(ValueError):
        db.add_screen_pair("1", "1", "likely")
    with pytest.raises(ValueError):
        db.add_screen_pair("1", "2", "certain")
    db.mark_events_screened(["1", "2"])
    db.mark_seen(SCREEN_CALL_PREFIX + "x")
    db.mark_seen("other")
    db.clear_screen()
    assert db.screen_pairs() == [] and db.screened_events() == set()
    assert not db.was_seen(SCREEN_CALL_PREFIX + "x") and db.was_seen("other")


def test_likely_pairs_become_candidate_groups(db):
    add(db, "1", "Fed decision in December?", ["Fed cuts 25 bps in December?", "Fed holds in December?"], neg_risk=True)
    add(db, "2", "How many Fed cuts in 2026?", ["Zero cuts in 2026?", "One cut in 2026?", "Two cuts in 2026?"],
        neg_risk=True)
    add(db, "3", "Will Zelenskyy visit Moscow?", ["Will Zelenskyy visit Moscow?"])
    add(db, "4", "Huge", [f"Outcome {i} wins?" for i in range(30)], neg_risk=True)
    s = settings(cross_event_groups=False, screen_min_strength="likely")
    assert ranked_candidate_groups(db, s) == []  # negRisk events and a single market: no intra-event group
    db.add_screen_pair("2", "1", "likely", "cut in December -> at least one cut", HAIKU)
    db.add_screen_pair("1", "3", "possible", "nothing", HAIKU)  # not analysed with screen_min_strength "likely"
    db.add_screen_pair("1", "77", "likely", "an event that is closed or unknown", HAIKU)
    (g,) = ranked_candidate_groups(db, s)
    assert g.kind == KIND_PAIR and g.event_ids == ["1", "2"] and g.rank == 1
    assert sorted(g.condition_ids) == ["c1_0", "c1_1", "c2_0", "c2_1", "c2_2"]
    assert "cut in December -> at least one cut" in g.reason and "How many Fed cuts in 2026?" in g.reason
    key = g.key
    # stable: the same pair and rules give the same key; a rules change gives a new one
    assert ranked_candidate_groups(db, s)[0].key == key
    m = db.get_markets(["c2_0"])["c2_0"]
    db.upsert_markets([replace(m, description="New rules.")])
    assert ranked_candidate_groups(db, s)[0].key != key
    # by default "possible" pairs are groups too, ranked behind the likely ones
    both = ranked_candidate_groups(db, settings(cross_event_groups=False))
    assert [(g.event_ids, g.kind) for g in both] == [(["1", "2"], KIND_PAIR), (["1", "3"], KIND_PAIR)]
    # the two events share the group's market cap: a short one leaves its room to the long one
    db.add_screen_pair("4", "2", "likely", "big", HAIKU)
    big = next(g for g in ranked_candidate_groups(db, s) if "4" in g.event_ids)
    assert len(big.condition_ids) == 33 and "part" not in big.reason
    # title_screen off: stored pairs are not used
    assert ranked_candidate_groups(db, settings(cross_event_groups=False, title_screen=False)) == []


def _ids(parts):
    return [[m.condition_id for m in p] for p in parts]


def test_pair_too_big_for_one_group_short_event_meets_every_market(db):
    add(db, "1", "Will any player reach 100 points?", ["Any player 100+?", "Any rookie 100+?"])
    add(db, "2", "Who reaches 100 points?", [f"Player {i} 100+?" for i in range(90)], neg_risk=True)
    infos = load_events(db, settings())
    parts = pair_parts(infos["1"].markets, infos["2"].markets, 40)
    assert [len(p) for p in parts] == [40, 40, 16]
    assert all(p[0].condition_id == "c1_0" and p[1].condition_id == "c1_1" for p in parts)  # the short event, whole
    assert sorted(c for p in _ids(parts) for c in p if c.startswith("c2_")) == sorted(f"c2_{i}" for i in range(90))
    assert _ids(pair_parts(infos["2"].markets, infos["1"].markets, 40))[0][-2:] == ["c1_0", "c1_1"]  # event order kept
    assert pair_parts(infos["1"].markets, [], 40) == []
    # as candidate groups: one per part, same pair, own keys, the part named in the reason
    db.add_screen_pair("1", "2", "likely", "a player -> any player", HAIKU)
    s = settings(cross_event_groups=False)
    groups = [g for g in ranked_candidate_groups(db, s) if g.kind == KIND_PAIR]
    assert len(groups) == 3 and len({g.key for g in groups}) == 3 and all(g.event_ids == ["1", "2"] for g in groups)
    assert sorted(g.details["part"] for g in groups) == [1, 2, 3] and all("of 3)" in g.reason for g in groups)
    assert all(tier_of(g, 300) == TIER_BULK for g in groups)
    # screen_split_pairs off: one group, the short event whole and the first markets of the long one
    (one,) = [g for g in ranked_candidate_groups(db, settings(cross_event_groups=False, screen_split_pairs=False))
              if g.kind == KIND_PAIR]
    assert len(one.condition_ids) == 40 and one.condition_ids[:2] == ["c1_0", "c1_1"]
    assert one.condition_ids[2:] == sorted(f"c2_{i}" for i in range(90))[:38]


def test_pair_of_two_long_lists_is_matched_by_market_name(db):
    names = [f"Player {chr(65 + i // 26)}{chr(65 + i % 26)}" for i in range(50)]
    add(db, "1", "Who scores 100+ points?", [f"Will {n} score 100+ points?" for n in names] + ["Will nobody?"],
        items=[*names, "Nobody"], neg_risk=True)
    add(db, "2", "Who scores 80+ points?", [f"Will {n} score 80+ points?" for n in reversed(names[:45])]
        + [f"Other {i} 80+?" for i in range(25)],
        items=[*(n.upper() + "." for n in reversed(names[:45])), *(f"Other {i}" for i in range(25))], neg_risk=True)
    infos = load_events(db, settings())
    a, b = infos["1"].markets, infos["2"].markets
    parts = pair_parts(a, b, 40)
    assert all(len(p) <= 40 for p in parts) and parts == pair_parts(list(reversed(a)), list(reversed(b)), 40)
    name_of = {m.condition_id: market_name(m) for m in [*a, *b]}
    assert name_of["c1_0"] == name_of["c2_44"] == "player aa"  # case and punctuation do not matter
    shown = [{name_of[c] for c in p if c.startswith("c1_")} & {name_of[c] for c in p if c.startswith("c2_")}
             for p in _ids(parts)]
    assert set().union(*shown) == {n.lower() for n in names[:45]}  # every shared name: its markets in one part
    assert [len(s) for s in shown] == [20, 20, 5, 0]
    # the names of one event only go slice by slice; a slice without a counterpart is not a part
    rest = _ids(parts)[3]
    assert sorted(c for c in rest if c.startswith("c1_")) == sorted(["c1_45", "c1_46", "c1_47", "c1_48", "c1_49", "c1_50"])
    assert [c for c in rest if c.startswith("c2_")] == [f"c2_{i}" for i in range(45, 65)]
    assert not any(f"c2_{i}" in p for p in _ids(parts) for i in range(65, 70))
    # a small_side of 0 turns a short event into name matching too
    assert len(pair_parts(a[:3], b, 40, small_side=0)) < len(pair_parts(a[:3], b, 40))


def test_pair_groups_are_bulk_tier_and_take_no_top_place(db):
    add(db, "1", "Rate ladder", ["Rate above 3?", "Rate above 4?"])  # intra-event groups
    add(db, "2", "Price ladder", ["Price above 3?", "Price above 4?"])
    add(db, "3", "Zebra", ["Zebra seen?"])
    db.add_screen_pair("1", "3", "likely", "x", HAIKU)
    s = settings(cross_event_groups=False, top_groups=2)
    groups = tiered_candidate_groups(db, s, limit=10)
    assert [g.kind for g in groups] == [KIND_PAIR, "intra_event", "intra_event"]  # the pair ranks first
    assert [g.tier for g in groups] == [TIER_BULK, TIER_TOP, TIER_TOP]  # ... and still both others are top tier
    assert [g.rank for g in groups] == [1, 2, 3] and [g.tier_rank for g in groups] == [0, 1, 2]
    assert tier_of(groups[0], 100) == TIER_BULK


def test_cross_event_groups_are_off_unless_switched_on(db):
    topic_catalog(db, ["bitcoin", "ethereum", "solana"], 3)
    assert ranked_candidate_groups(db, settings()) == []
    assert any(g.kind == KIND_CROSS for g in ranked_candidate_groups(db, settings(cross_event_groups=True)))


# ------------------------------------------------------------------------------------------ the run step


def flag_same_topic(strength="likely"):
    """A screener that flags every pair of listed events whose titles share their second word."""
    def respond(system, prompt, schema):
        assert system == SCREEN_SYSTEM and schema == SCREEN_SCHEMA
        rows = [ln.split(" | ") for ln in prompt.split("\n") if re.match(r"E\d+ \| ", ln)]
        pairs = [{"a": x[0], "b": y[0], "relation": "same topic", "strength": strength}
                 for x, y in combinations(rows, 2) if x[1].split()[1] == y[1].split()[1]]
        return {"pairs": pairs}
    return respond


def proposer(system, prompt, schema):
    return {"relationships": [], "notes": ""}


async def test_run_screens_then_analyses_the_pair_groups(db):
    topic_catalog(db, ["bitcoin", "ethereum", "solana"], 3)  # single-market events: no group without the screen
    s = settings(cross_event_groups=False, screen_block_size=4, screen_min_similarity=0.05)
    backend = FakeBackend({SCREEN: flag_same_topic(), "propose": proposer}, usage={SCREEN: (1000, 500)})
    report = await run_discovery(db, s, backend, screen=True)
    assert report.errors == []
    screen_calls = [c for c in backend.calls if c["purpose"] == SCREEN]
    assert report.screen_calls == len(screen_calls) > 0
    assert all(c["model"] == HAIKU and c["effort"] == "medium" for c in screen_calls)
    assert report.screen_events == 9 and report.screen_pending == 0 and db.screened_events() == set("123456789")
    assert report.screen_pairs == 9 == len(db.screen_pairs("likely"))  # 3 pairs per topic
    assert report.groups_examined == 9 and report.llm_calls == len(screen_calls) + 9
    assert report.cost_by_tier[SCREEN] == pytest.approx(len(screen_calls) * estimate_cost(HAIKU, 1000, 500))
    prompts = [c["prompt"] for c in backend.calls if c["purpose"].startswith("propose")]
    assert all(len(re.findall(r"### M\d+\n", p)) == 2 for p in prompts)  # each group: the two events' markets

    # a second run has nothing to screen and nothing to analyse
    backend2 = FakeBackend({})
    report2 = await run_discovery(db, s, backend2, screen=True)
    assert backend2.calls == [] and report2.errors == [] and report2.screen_calls == 0

    # a new event is screened against the events it shares words with, and only it
    add(db, "10", "Will bitcoin pass level 7?", ["Will bitcoin pass level 7 this year?"])
    backend3 = FakeBackend({SCREEN: flag_same_topic(), "propose": proposer})
    report3 = await run_discovery(db, s, backend3, screen=True)
    screens = [c for c in backend3.calls if c["purpose"] == SCREEN]
    assert len(screens) == 1 and "level 7" in screens[0]["prompt"]
    assert "ethereum" not in screens[0]["prompt"] and "solana" not in screens[0]["prompt"]
    assert report3.screen_events == 1 and report3.screen_pairs == 3 and report3.groups_examined == 3


async def test_run_without_screen_flag_or_setting_makes_no_screen_call(db):
    topic_catalog(db, ["bitcoin"], 3)
    for s, flag in ((settings(), False), (settings(title_screen=False), True)):
        backend = FakeBackend({"propose": proposer})
        report = await run_discovery(db, s, backend, screen=flag)
        assert all(c["purpose"] != SCREEN for c in backend.calls) and report.screen_calls == 0
        assert db.screened_events() == set()
        db.clear_seen()


async def test_failed_call_leaves_its_block_for_a_later_run(db):
    topic_catalog(db, ["bitcoin", "ethereum", "solana"], 4)  # 12 events
    s = settings(cross_event_groups=False, screen_block_size=2, screen_min_similarity=0.05)
    infos = load_events(db, s)
    plan = plan_screening(infos, set(), block_size=2, min_similarity=0.05)
    total = sum(len(b.calls) for b in plan)
    fail_at = next(i for i, b in enumerate(plan) if len(b.calls) >= 2)  # a block with several calls
    before = sum(len(b.calls) for b in plan[:fail_at])
    answers = flag_same_topic("possible")
    seen = {"n": 0}

    def flaky(system, prompt, schema):
        seen["n"] += 1
        if seen["n"] == before + 1:
            return LLMError("boom")
        return answers(system, prompt, schema)

    backend = FakeBackend({SCREEN: flaky, "propose": proposer})
    report = await run_discovery(db, s, backend, screen=True)
    failed_block = plan[fail_at]
    assert len(report.errors) == 1 and "title screen" in report.errors[0]
    assert report.screen_calls == total - 1  # the other calls of the block and the later blocks still ran
    assert db.screened_events() == set(infos) - set(failed_block.events)
    assert report.screen_pending == len(failed_block.events)
    assert db.was_seen(failed_block.calls[1].key) and not db.was_seen(failed_block.calls[0].key)
    assert db.screen_pairs("likely") == [] and len(db.screen_pairs("possible")) > 0

    # the later run screens the failed block's events again, with everything screened meanwhile
    backend2 = FakeBackend({SCREEN: answers, "propose": proposer})
    report2 = await run_discovery(db, s, backend2, screen=True)
    assert report2.errors == [] and db.screened_events() == set(infos) and report2.screen_pending == 0
    assert 0 < report2.screen_calls < total
    topic = {e: infos[e].event.title.split()[1] for e in infos}
    flagged = {(r["event_a"], r["event_b"]) for r in db.screen_pairs()}
    assert flagged == {p for p in combinations(sorted(infos), 2) if topic[p[0]] == topic[p[1]]}


async def test_budget_stops_the_screen_and_a_later_run_resumes(db):
    topic_catalog(db, ["bitcoin", "ethereum", "solana"], 4)
    s = settings(cross_event_groups=False, screen_block_size=2, screen_min_similarity=0.05, max_llm_calls_per_run=3)
    infos = load_events(db, s)
    total = sum(len(b.calls) for b in plan_screening(infos, set(), block_size=2, min_similarity=0.05))
    assert total > 3
    backend = FakeBackend({SCREEN: flag_same_topic("possible"), "propose": proposer})
    report = await run_discovery(db, s, backend, screen=True)
    assert report.budget_exhausted and report.screen_calls == 3 and report.groups_examined == 0
    assert report.screen_pending > 0 and len(db.screened_events()) == len(infos) - report.screen_pending
    calls = 3
    for _ in range(20):
        backend = FakeBackend({SCREEN: flag_same_topic("possible"), "propose": proposer})
        report = await run_discovery(db, s, backend, screen=True)
        calls += report.screen_calls
        if not report.screen_pending:
            break
    assert db.screened_events() == set(infos)
    assert calls == total  # finished calls of an interrupted block are not repeated


async def test_cost_cap_stops_the_screen(db):
    topic_catalog(db, ["bitcoin", "ethereum", "solana"], 4)
    one = estimate_cost(HAIKU, 1000, 500)
    s = settings(cross_event_groups=False, screen_block_size=2, screen_min_similarity=0.05,
                 max_cost_usd_per_run=2.5 * one)
    backend = FakeBackend({SCREEN: flag_same_topic("possible")}, usage={SCREEN: (1000, 500)})
    db.record_llm_call("fake", HAIKU, SCREEN, input_tokens=1000, output_tokens=500, api_cost_usd=one,
                       ts="2020-01-01T00:00:00.000000Z")  # a recorded call: the estimate of the next one
    report = await run_discovery(db, s, backend, screen=True)
    assert report.cost_cap and report.screen_calls == 2 and "title screen" in report.errors[-1]
    assert report.groups_examined == 0


class SlowBackend(FakeBackend):
    """A FakeBackend whose calls take time, so that calls in flight together can be counted."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.in_flight = 0
        self.most_in_flight = 0

    async def complete_json(self, **kw):
        self.in_flight += 1
        self.most_in_flight = max(self.most_in_flight, self.in_flight)
        try:
            await asyncio.sleep(0.01)
            return await super().complete_json(**kw)
        finally:
            self.in_flight -= 1


async def test_screen_calls_of_a_block_run_together_and_give_the_same_result(db, tmp_path):
    topics = ["bitcoin", "ethereum", "solana"]
    topic_catalog(db, topics, 4)
    other = Database(tmp_path / "one_at_a_time.db")
    try:
        topic_catalog(other, topics, 4)
        base = dict(cross_event_groups=False, screen_block_size=2, screen_min_similarity=0.05, screen_runs=2)
        fast = SlowBackend({SCREEN: flag_same_topic(), "propose": proposer})
        report = await run_discovery(db, settings(max_parallel_calls=3, **base), fast, screen=True)
        slow = SlowBackend({SCREEN: flag_same_topic(), "propose": proposer})
        report1 = await run_discovery(other, settings(max_parallel_calls=1, **base), slow, screen=True)
        assert report.errors == [] and report1.errors == []
        screens = [c for c in fast.calls if c["purpose"] == SCREEN]
        assert 1 < fast.most_in_flight <= 3 and len(screens) > 3
        assert report.screen_calls == report1.screen_calls == len(screens)
        assert report.screen_pending == 0 and db.screened_events() == other.screened_events()
        def stored(d):
            return [{k: v for k, v in dict(r).items() if not k.endswith("_at")} for r in d.screen_pairs()]

        assert stored(db) == stored(other) and stored(db)
        assert report.screen_pairs == report1.screen_pairs
    finally:
        other.close()


async def test_a_stop_during_parallel_screen_calls_keeps_the_replies_that_arrived(db):
    topic_catalog(db, ["bitcoin", "ethereum", "solana"], 4)
    s = settings(cross_event_groups=False, screen_block_size=2, screen_min_similarity=0.05, max_parallel_calls=3,
                 max_llm_calls_per_run=5)
    infos = load_events(db, s)
    total = sum(len(b.calls) for b in plan_screening(infos, set(), block_size=2, min_similarity=0.05))
    assert total > 5
    backend = SlowBackend({SCREEN: flag_same_topic("possible"), "propose": proposer})
    report = await run_discovery(db, s, backend, screen=True)
    assert report.budget_exhausted and report.screen_calls == 5 == len(backend.calls)
    calls = 5
    for _ in range(20):
        backend = SlowBackend({SCREEN: flag_same_topic("possible"), "propose": proposer})
        report = await run_discovery(db, s, backend, screen=True)
        calls += report.screen_calls
        if not report.screen_pending:
            break
    assert db.screened_events() == set(infos) and calls == total  # no finished call is asked twice


def test_settings_defaults_and_bounds():
    d = Settings().discovery
    assert (d.title_screen, d.cross_event_groups, d.screen_model, d.screen_effort) == (True, False, HAIKU, "medium")
    assert (d.screen_block_size, d.screen_min_similarity, d.screen_min_strength) == (30, 0.1, "possible")
    assert d.screen_split_pairs is True
    for bad in ({"screen_block_size": 1}, {"screen_min_similarity": 1.5}):
        with pytest.raises(ValueError):
            Settings(discovery=bad)
    assert json.dumps(SCREEN_SCHEMA)  # plain JSON schema


async def test_every_screen_call_is_asked_screen_runs_times_and_the_pairs_add_up(db):
    topic_catalog(db, ["bitcoin", "ethereum"], 3)
    s = settings(cross_event_groups=False, screen_block_size=6, screen_min_similarity=0.05, screen_runs=2)
    base = flag_same_topic()
    seen: list[str] = []

    def respond(system, prompt, schema):
        """The first reply to a listing flags the bitcoin pairs only, the second the ethereum ones only."""
        full = base(system, prompt, schema)
        first = prompt not in seen
        seen.append(prompt)
        lines = dict(re.findall(r"^(E\d+) \| ([^|]+)", prompt, re.M))
        keep = "bitcoin" if first else "ethereum"
        return {"pairs": [p for p in full["pairs"] if keep in lines[p["a"]]]}

    backend = FakeBackend({SCREEN: respond, "propose": proposer}, usage={SCREEN: (1000, 500)})
    report = await run_discovery(db, s, backend, screen=True)
    screens = [c for c in backend.calls if c["purpose"] == SCREEN]
    planned = sum(len(b.calls) for b in plan_screening(load_events(db, s), set(), block_size=6, min_similarity=0.05))
    assert report.errors == [] and len(screens) == 2 * planned == report.screen_calls
    assert sorted(c["prompt"] for c in screens[::2]) == sorted(c["prompt"] for c in screens[1::2])
    assert report.screen_pairs == 6 == len(db.screen_pairs())  # 3 pairs from each reply
    assert report.screen_events == 6 and report.screen_pending == 0

    # nothing is asked again
    backend2 = FakeBackend({})
    report2 = await run_discovery(db, s, backend2, screen=True)
    assert backend2.calls == [] and report2.screen_calls == 0


async def test_a_failed_second_reply_leaves_the_block_and_only_it_is_asked_again(db):
    topic_catalog(db, ["bitcoin"], 3)
    s = settings(cross_event_groups=False, screen_block_size=6, screen_min_similarity=0.05, screen_runs=2)
    n = {"calls": 0}
    base = flag_same_topic()

    def flaky(system, prompt, schema):
        n["calls"] += 1
        if n["calls"] == 2:
            raise LLMError("boom")
        return base(system, prompt, schema)

    report = await run_discovery(db, s, FakeBackend({SCREEN: flaky, "propose": proposer}), screen=True)
    assert report.screen_calls == 1 and report.screen_events == 0 and db.screened_events() == set()
    assert any("title screen" in e for e in report.errors)
    backend = FakeBackend({SCREEN: base, "propose": proposer})
    report = await run_discovery(db, s, backend, screen=True)
    assert len([c for c in backend.calls if c["purpose"] == SCREEN]) == 1  # the missing second reply only
    assert report.screen_events == 3 and db.screened_events() == set("123")
