"""Verdict templates: ``templates.template_key`` (the same key exactly when the verifier faces the
same question) and verdict reuse in an inline discovery run (both verdicts, the audit sample,
conflicts and the suspension of inheritors). Offline: FakeBackend only."""

from __future__ import annotations

import re
from dataclasses import replace

import pytest

from apab.config import Settings
from apab.discovery.llm import FakeBackend
from apab.discovery.pipeline import (
    AUDIT_NOTE,
    AUTOMATION,
    TEMPLATE_AUDIT,
    TEMPLATE_KEY,
    TEMPLATE_OF,
    TEMPLATE_SUSPENDED,
    run_discovery,
    suspend_template_inheritors,
    template_suspended,
)
from apab.discovery.templates import (
    EXACT_ABS_MAX,
    KEY_PREFIX,
    audit_selected,
    template_counters,
    template_key,
)
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import Database

INTRA, CROSS = RelationshipKind.INTRA_EVENT, RelationshipKind.CROSS_EVENT
VERIFIED, ACTIVE, REJECTED = RelationshipStatus.VERIFIED, RelationshipStatus.ACTIVE, RelationshipStatus.REJECTED
SUSPENDED = RelationshipStatus.SUSPENDED

RULES = ("This market will resolve to \"Yes\" if Bitcoin trades at or above {price} on Binance BTC/USDT at any "
         "time between market creation and {deadline}, 11:59 PM ET. Otherwise, the market will resolve to \"No\".")
EVENT_RULES = "Binance BTC/USDT 1-minute candles, high prices. Created for the week of {week}."


def mk(cid: str, deadline: str, end: str, *, event: str = "w1", price: str = "$100,000", question: str | None = None,
       created: str | None = "2026-11-01T10:00:00Z", **kw) -> Market:
    return Market(condition_id=cid, question=question or f"Will Bitcoin hit {price} by {deadline}?",
                  yes_token_id=f"{cid}y", no_token_id=f"{cid}n", event_id=event, event_title="Bitcoin hits a price by ...?",
                  description=kw.pop("description", RULES.format(price=price, deadline=deadline)),
                  end_date=end, created_at=created, **kw)


def ev(eid: str, cids, week: str = "November 9, 2026", **kw) -> Event:
    return Event(eid, eid, "Bitcoin hits a price by ...?", description=kw.pop("description", EVENT_RULES.format(week=week)),
                 market_condition_ids=tuple(cids), **kw)


def ladder(a: Market, b: Market, constraints=("EARLY -> LATE",), kind=INTRA, aliases=("EARLY", "LATE")) -> Relationship:
    return Relationship(id="r", kind=kind, title="t", markets=[RelationshipMarket(aliases[0], a.condition_id),
                                                               RelationshipMarket(aliases[1], b.condition_id)],
                        constraints=list(constraints))


def key(rel: Relationship, markets, events=None, event_markets=None) -> str:
    by_cid = {m.condition_id: m for m in markets}
    if events is None:
        events = {}
        for m in markets:
            events.setdefault(m.event_id, ev(m.event_id, [x.condition_id for x in markets if x.event_id == m.event_id]))
    return template_key(rel, by_cid, events, event_markets=event_markets)


def week1():
    a = mk("a1", "November 12, 2026", "2026-11-13T04:59:00Z")
    b = mk("b1", "November 14, 2026", "2026-11-15T04:59:00Z")
    return a, b


def base_key(**kw) -> str:
    a, b = week1()
    return key(ladder(a, b, **kw), [a, b])


# ====================================================================== same key


def test_two_date_ladders_of_a_recurring_series_share_a_key():
    a, b = week1()
    a2 = mk("a2", "November 19, 2026", "2026-11-20T04:59:00Z", event="w2", created="2026-11-08T10:00:00Z")
    b2 = mk("b2", "November 21, 2026", "2026-11-22T04:59:00Z", event="w2", created="2026-11-08T10:00:00Z")
    k1 = key(ladder(a, b), [a, b], {"w1": ev("w1", ["a1", "b1"])})
    k2 = key(ladder(a2, b2), [a2, b2], {"w2": ev("w2", ["a2", "b2"], week="November 16, 2026")})
    assert k1 == k2 and k1.startswith(KEY_PREFIX)


def test_key_ignores_member_order_aliases_and_condition_ids():
    a, b = week1()
    k = key(ladder(a, b), [a, b])
    swapped = Relationship(id="other", kind=INTRA, title="other title", reasoning="other",
                           markets=[RelationshipMarket("Z_LATE", "b1"), RelationshipMarket("Y_EARLY", "a1")],
                           constraints=["Y_EARLY -> Z_LATE  # a comment"])
    assert key(swapped, [a, b]) == k
    renamed_a, renamed_b = replace(a, condition_id="zz"), replace(b, condition_id="aa")
    assert key(ladder(renamed_a, renamed_b), [renamed_a, renamed_b]) == k


def test_equal_canonical_constraints_share_a_key():
    assert base_key(constraints=["EARLY -> LATE"]) == base_key(constraints=["implies(EARLY, LATE)"])
    assert base_key(constraints=["EARLY -> LATE"]) == base_key(constraints=["(EARLY)  ->  LATE", "# note only"])


def test_threshold_ladders_with_other_values_in_the_same_order_share_a_key():
    def thresholds(hi, lo, eid):
        a = mk(f"{eid}h", "December 31, 2026", "2027-01-01T04:59:00Z", event=eid, price=hi)
        b = mk(f"{eid}l", "December 31, 2026", "2027-01-01T04:59:00Z", event=eid, price=lo)
        return key(ladder(a, b, constraints=["HI -> LO"], aliases=("HI", "LO")), [a, b])
    assert thresholds("$150,000", "$120,000", "e1") == thresholds("$95,000", "$90,000", "e2")
    assert thresholds("$150,000", "$120,000", "e1") != thresholds("$120,000", "$150,000", "e2")  # order
    assert thresholds("$150,000", "$120,000", "e1") != thresholds("$150,000", "$150,000", "e2")  # equality


def test_key_is_deterministic():
    assert base_key() == base_key()


# ====================================================================== near misses


def _variant(**changes) -> str:
    """The key of week 1 with one member (b) changed."""
    a, b = week1()
    b = replace(b, **changes)
    return key(ladder(a, b), [a, b])


@pytest.mark.parametrize("changes", [
    {"question": "Will Bitcoin reach $100,000 by November 14, 2026?"},  # one word
    {"description": RULES.format(price="$100,000", deadline="November 14, 2026").replace("Binance", "Coinbase")},
    {"resolution_source": "https://www.binance.com"},
    {"group_item_title": "Nov 14"},
    {"event_title": "Bitcoin reaches a price by ...?"},
    {"clarifications": ("Trades on Binance.US count too.",)},
])
def test_one_word_of_one_field_changes_the_key(changes):
    assert _variant(**changes) != base_key()


@pytest.mark.parametrize("flag", ["neg_risk", "neg_risk_augmented", "is_other", "is_placeholder"])
def test_a_market_flag_changes_the_key(flag):
    assert _variant(**{flag: True}) != base_key()


def test_protocol_version_changes_the_key():
    assert _variant(protocol_version="v2") != base_key()


@pytest.mark.parametrize("flag", ["neg_risk", "neg_risk_augmented", "cumulative_markets"])
def test_an_event_flag_changes_the_key(flag):
    a, b = week1()
    plain = key(ladder(a, b), [a, b], {"w1": ev("w1", ["a1", "b1"])})
    flagged = key(ladder(a, b), [a, b], {"w1": ev("w1", ["a1", "b1"], **{flag: True})})
    assert plain != flagged


def test_event_description_and_missing_event_change_the_key():
    a, b = week1()
    k = key(ladder(a, b), [a, b], {"w1": ev("w1", ["a1", "b1"])})
    assert key(ladder(a, b), [a, b], {"w1": ev("w1", ["a1", "b1"], description="Coinbase candles.")}) != k
    assert key(ladder(a, b), [a, b], {}) != k  # an event not in the catalog


def test_the_number_of_markets_the_event_lists_changes_the_key():
    a, b = week1()
    assert key(ladder(a, b), [a, b], {"w1": ev("w1", ["a1", "b1", "c1"])}) != key(ladder(a, b), [a, b])


def test_order_of_two_deadlines_changes_the_key():
    a, b = week1()
    backwards = key(ladder(b, a), [a, b])  # LATE -> EARLY written over the same markets
    assert backwards != base_key()


def test_swapping_the_deadlines_between_texts_and_end_dates_changes_the_key():
    a, b = week1()
    # the texts say Nov 12 / Nov 14, but the end dates are the other way round
    a_late, b_early = replace(a, end_date=b.end_date), replace(b, end_date=a.end_date)
    assert key(ladder(a_late, b_early), [a_late, b_early]) != base_key()


def test_equal_deadlines_change_the_key():
    a, b = week1()
    same = mk("b1", "November 12, 2026", "2026-11-15T04:59:00Z")
    assert key(ladder(a, same), [a, same]) != base_key()


def test_creation_order_changes_the_key():
    a, b = week1()
    later = replace(b, created_at="2026-11-05T10:00:00Z")
    earlier = replace(b, created_at="2026-10-01T10:00:00Z")
    assert len({base_key(), key(ladder(a, later), [a, later]), key(ladder(a, earlier), [a, earlier])}) == 3
    unknown = replace(b, created_at=None)
    assert key(ladder(a, unknown), [a, unknown]) != base_key()


def test_a_sign_changes_the_key():
    def spread(value):
        # one wording for both members (one member_sig), else every value is kept exactly
        a = mk("a1", "December 30, 2026", "2027-01-01T04:59:00Z", question=f"Will the spread close at {value}?")
        b = mk("b1", "December 31, 2026", "2027-01-01T04:59:00Z", question=f"Will the spread close at {value}?")
        return key(ladder(a, b), [a, b])
    assert abs(15.5) > EXACT_ABS_MAX  # outside the exact-value range: only the sign tells them apart
    assert spread("(-15.5)") != spread("(+15.5)") and spread("(+15.5)") == spread("(+17.5)")


def test_a_half_versus_a_whole_spread_changes_the_key():
    def spread(value):
        a = mk("a1", "December 31, 2026", "2027-01-01T04:59:00Z", question=f"Will the favourite cover {value}?")
        return key(ladder(a, week1()[1]), [a, week1()[1]])
    assert spread("-15.5") != spread("-15")


def test_small_values_keep_their_exact_value():
    def top(n):
        a = mk("a1", "December 31, 2026", "2027-01-01T04:59:00Z", question=f"Will Alice finish in the Top {n}?")
        b = mk("b1", "December 31, 2026", "2027-01-01T04:59:00Z", question="Will Alice win?")
        return key(ladder(a, b, constraints=["EARLY <-> LATE"]), [a, b])
    assert top(1) != top(3)  # "Top 1" is a win; "Top 3" is not


def test_a_bare_year_is_compared_with_the_dates():
    def in_year(year):
        a = mk("a1", "December 31, 2026", "2027-01-01T04:59:00Z", question=f"Will X launch in {year}?")
        return key(ladder(a, week1()[1]), [a, week1()[1]])
    assert in_year(2026) != in_year(2027)


def test_times_of_day_are_compared_literally():
    a, b = week1()
    other = replace(b, description=b.description.replace("11:59 PM ET", "12:00 PM ET"))
    assert key(ladder(a, other), [a, other]) != base_key()


def test_units_change_the_key():
    a, b = week1()
    pct = replace(b, question="Will Bitcoin hit 100,000% by November 14, 2026?")
    usd = replace(b, question="Will Bitcoin hit 100,000 by November 14, 2026?")
    assert len({base_key(), key(ladder(a, pct), [a, pct]), key(ladder(a, usd), [a, usd])}) == 3


def test_field_boundaries_are_kept():
    a, b = week1()
    one = replace(b, question="Will Bitcoin hit", description="$100,000 by November 14, 2026?")
    two = replace(b, question="Will Bitcoin hit $100,000", description="by November 14, 2026?")
    assert key(ladder(a, one), [a, one]) != key(ladder(a, two), [a, two])


def test_text_cannot_imitate_a_placeholder():
    a, b = week1()
    fake = replace(b, question="Will Bitcoin hit ⟨N⟩ by November 14, 2026?")
    real = replace(b, question="Will Bitcoin hit 5 by November 14, 2026?")
    assert key(ladder(a, fake), [a, fake]) != key(ladder(a, real), [a, real])


def test_a_range_end_after_a_date_is_ordered_as_a_date():
    def window(text):
        a = mk("a1", "December 31, 2026", "2027-01-01T04:59:00Z", question=f"Will X happen {text}?")
        return key(ladder(a, week1()[1]), [a, week1()[1]])
    assert window("between Nov 12-14, 2026") != window("between Nov 12-28, 2026")  # Nov 14 vs Nov 28 vs Nov 14 (b)


def test_event_structure_changes_the_key():
    a, b = week1()
    b_other = replace(b, event_id="w9")
    events = {"w1": ev("w1", ["a1"]), "w9": ev("w9", ["b1"])}
    one = key(ladder(a, b, kind=CROSS), [a, b], {"w1": ev("w1", ["a1", "b1"])})
    two = key(ladder(a, b_other, kind=CROSS), [a, b_other], events)
    assert one != two


def test_the_kind_changes_the_key():
    assert base_key(kind=CROSS) != base_key(kind=INTRA)


@pytest.mark.parametrize("constraints", [["LATE -> EARLY"], ["EARLY <-> LATE"], ["at_most_one(EARLY, LATE)"],
                                         ["EARLY -> LATE", "at_most_one(EARLY, LATE)"], ["not EARLY or LATE"]])
def test_a_different_constraint_changes_the_key(constraints):
    assert base_key(constraints=constraints) != base_key()


def test_exactly_one_versus_at_most_one():
    assert base_key(constraints=["exactly_one(EARLY, LATE)"]) != base_key(constraints=["at_most_one(EARLY, LATE)"])


def test_other_markets_of_the_event_change_the_key():
    a, b = week1()
    c = mk("c1", "November 16, 2026", "2026-11-17T04:59:00Z")
    rel = ladder(a, b)
    events = {"w1": ev("w1", ["a1", "b1"])}
    base = key(rel, [a, b], events, {"w1": [a, b]})
    assert key(rel, [a, b], events, {"w1": [a, b, c]}) != base  # one more market in the event
    assert key(rel, [a, b], events, {"w1": [a, b, replace(c, closed=True)]}) != key(rel, [a, b], events, {"w1": [a, b, c]})
    assert key(rel, [a, b], events) != base  # with vs without the event's markets


def test_a_member_missing_from_the_markets_raises():
    a, b = week1()
    with pytest.raises(ValueError):
        template_key(ladder(a, b), {"a1": a}, {})


def test_audit_selection_is_deterministic_and_follows_the_share():
    ids = [f"llm-{i:04d}" for i in range(2000)]
    picked = [i for i in ids if audit_selected(i, "tpl2-x", 0.05)]
    assert picked == [i for i in ids if audit_selected(i, "tpl2-x", 0.05)]
    assert 50 <= len(picked) <= 150
    assert not any(audit_selected(i, "tpl2-x", 0.0) for i in ids) and all(audit_selected(i, "tpl2-x", 1.0) for i in ids)


# ====================================================================== reuse in an inline run


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "templates.db")
    yield d
    d.close()


def settings(**kw) -> Settings:
    s = Settings()
    s.discovery.verify_mode = "inline"
    s.discovery.proposer_runs = 1
    s.discovery.min_event_liquidity_usd = 1e15  # intra-event groups only
    s.discovery.template_audit_share = 0.0
    # These tests follow LLM proposals: no code ladder may save the chain first (it would make the
    # proposal a duplicate); tests/test_protocol_integration.py covers code ladders end to end.
    s.discovery.code_ladders = False
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


WEEKS = {"w1": ("November 12, 2026", "November 14, 2026"), "w2": ("November 19, 2026", "November 21, 2026"),
         "w3": ("November 26, 2026", "November 28, 2026"), "w4": ("December 3, 2026", "December 5, 2026")}
END = {"November 12, 2026": "2026-11-13T04:59:00Z", "November 14, 2026": "2026-11-15T04:59:00Z",
       "November 19, 2026": "2026-11-20T04:59:00Z", "November 21, 2026": "2026-11-22T04:59:00Z",
       "November 26, 2026": "2026-11-27T04:59:00Z", "November 28, 2026": "2026-11-29T04:59:00Z",
       "December 3, 2026": "2026-12-04T04:59:00Z", "December 5, 2026": "2026-12-06T04:59:00Z"}


def series(db, weeks=("w1", "w2", "w3")):
    for n, eid in enumerate(weeks):
        early, late = WEEKS[eid]
        ms = [mk(f"{eid}a", early, END[early], event=eid), mk(f"{eid}b", late, END[late], event=eid)]
        db.upsert_events([replace(ev(eid, [m.condition_id for m in ms]), liquidity=1e6 / (n + 1))])
        db.upsert_markets(ms)


def by_deadline(system, prompt, schema):
    """Proposer: EARLY -> LATE over the group's two markets (the earlier deadline first)."""
    found = re.findall(r"### (M\d+)\nquestion: Will Bitcoin hit \$100,000 by (\w+) (\d+), 2026\?", prompt)
    order = {"November": 11, "December": 12}
    found.sort(key=lambda f: (order[f[1]], int(f[2])))
    return {"relationships": [{"title": "earlier deadline implies later", "markets": [
        {"ref": found[0][0], "alias": "EARLY"}, {"ref": found[1][0], "alias": "LATE"}],
        "constraints": ["EARLY -> LATE"], "reasoning": "r", "edge_cases": [], "risks": [], "confidence": "high"}],
        "notes": ""}


def verdict(v="valid", confidence="high"):
    return {"verdict": v, "counterexample": "" if v == "valid" else "a world", "issues": [],
            "suggested_constraints": [], "confidence": confidence, "failure_category": "none" if v == "valid" else "other"}


def verify_calls(be):
    return [c for c in be.calls if c["purpose"] == "verify"]


def rels_by_event(db):
    out = {}
    for r in db.list_relationships():
        out[r.markets[0].condition_id[:2]] = r
    return out


async def test_a_valid_verdict_is_reused_for_the_rest_of_the_series(db):
    series(db)
    be = FakeBackend({"propose": by_deadline, "verify": [verdict(), verdict()]})
    rep = await run_discovery(db, settings(), be)
    assert len(verify_calls(be)) == 2  # only the first week was verified
    assert rep.verified == 3 and rep.template_reused == 2 and rep.rejected == 0
    rels = rels_by_event(db)
    source = rels["w1"]
    assert source.status is VERIFIED and TEMPLATE_OF not in source.verification
    key = source.verification[TEMPLATE_KEY]
    tpl = db.get_verdict_template(key)
    assert tpl["verdict"] == "valid" and tpl["relationship_id"] == source.id and tpl["verifiers"] == 2
    for eid in ("w2", "w3"):
        rel = rels[eid]
        assert rel.status is VERIFIED and rel.verification[TEMPLATE_KEY] == key
        assert rel.verification[TEMPLATE_OF]["key"] == key
        assert rel.verification[TEMPLATE_OF]["relationship_id"] == source.id
        assert "verdicts" not in rel.verification
    assert template_counters(db) == {"reused": 2, "audited": 0, "agreed": 0, "disagreed": 0}


async def test_a_reused_valid_verdict_never_activates_under_auto_all(db):
    series(db, ("w1", "w2"))
    be = FakeBackend({"propose": by_deadline, "verify": [verdict(), verdict()]})
    rep = await run_discovery(db, settings(approval_mode="auto_all"), be)
    rels = rels_by_event(db)
    assert rels["w1"].status is ACTIVE and rep.activated == 1
    assert rels["w2"].status is VERIFIED and rels["w2"].approved_by is None
    (blocker,) = rels["w2"].verification["auto_activation_blocked"]
    assert "verdict reused from template" in blocker and rels["w1"].id in blocker
    assert "needs its own verification for automatic activation" in blocker


async def test_an_invalid_verdict_is_reused_as_a_rejection(db):
    series(db)
    be = FakeBackend({"propose": by_deadline, "verify": [verdict("valid"), verdict("uncertain")]})
    rep = await run_discovery(db, settings(), be)
    assert len(verify_calls(be)) == 2 and rep.rejected == 3 and rep.template_reused == 2
    rels = rels_by_event(db)
    tpl = db.get_verdict_template(rels["w1"].verification[TEMPLATE_KEY])
    assert tpl["verdict"] == "invalid" and tpl["verifiers"] == 2 and "uncertain" in tpl["data"]["summary"]
    assert all(rels[e].status is REJECTED for e in ("w2", "w3"))
    assert rels["w2"].verification[TEMPLATE_OF]["verdict"] == "invalid"


async def test_a_low_confidence_valid_counts_as_dissent(db):
    series(db, ("w1",))
    be = FakeBackend({"propose": by_deadline, "verify": [verdict("valid", "low")]})
    await run_discovery(db, settings(), be)
    (rel,) = db.list_relationships()
    assert rel.status is REJECTED and db.get_verdict_template(rel.verification[TEMPLATE_KEY])["verdict"] == "invalid"


async def test_a_valid_template_from_fewer_verifiers_is_not_reused(db):
    series(db, ("w1", "w2"))
    be = FakeBackend({"propose": by_deadline, "verify": [verdict()] * 3})
    await run_discovery(db, settings(num_verifiers=1, candidate_groups_per_run=1), be)
    assert len(verify_calls(be)) == 1
    be2 = FakeBackend({"propose": by_deadline, "verify": [verdict()] * 3})
    rep = await run_discovery(db, settings(num_verifiers=2), be2)
    assert len(verify_calls(be2)) == 2 and rep.template_reused == 0 and rep.verified == 1
    tpl = db.get_verdict_template(rels_by_event(db)["w2"].verification[TEMPLATE_KEY])
    assert tpl["verifiers"] == 2  # refreshed by the complete outcome


async def test_reuse_off_verifies_everything_and_writes_no_template(db):
    series(db)
    be = FakeBackend({"propose": by_deadline, "verify": [verdict()] * 6})
    rep = await run_discovery(db, settings(template_reuse=False), be)
    assert len(verify_calls(be)) == 6 and rep.template_reused == 0
    assert db.verdict_template_stats()["total"] == 0
    assert all(TEMPLATE_KEY not in r.verification for r in db.list_relationships())


async def test_check_rejections_write_no_template(db):
    series(db, ("w1",))

    def low(system, prompt, schema):
        out = by_deadline(system, prompt, schema)
        out["relationships"][0]["confidence"] = "low"
        return out

    be = FakeBackend({"propose": low, "verify": [verdict()] * 2})
    rep = await run_discovery(db, settings(), be)
    assert rep.rejected == 1 and not verify_calls(be) and db.verdict_template_stats()["total"] == 0


async def test_an_agreeing_audit_counts_and_keeps_the_template(db):
    series(db, ("w1", "w2"))
    be = FakeBackend({"propose": by_deadline, "verify": [verdict()] * 4})
    rep = await run_discovery(db, settings(template_audit_share=1.0), be)
    assert len(verify_calls(be)) == 4 and rep.template_audited == 1 and rep.template_reused == 0
    rel = rels_by_event(db)["w2"]
    assert rel.status is VERIFIED and TEMPLATE_OF not in rel.verification
    assert rel.verification[TEMPLATE_AUDIT]["agreed"] is True and rel.verification[TEMPLATE_AUDIT]["audit"] is True
    assert template_counters(db) == {"reused": 0, "audited": 1, "agreed": 1, "disagreed": 0}
    assert db.verdict_template_stats()["conflict"] == 0


async def test_a_disagreeing_audit_stops_reuse_and_suspends_the_inheritors(db):
    series(db, ("w1", "w2", "w3", "w4"))
    # weeks 1-2: week 1 verified, week 2 inherits its verdict
    be = FakeBackend({"propose": by_deadline, "verify": [verdict(), verdict()]})
    await run_discovery(db, settings(candidate_groups_per_run=2), be)
    rels = rels_by_event(db)
    inheritor = rels["w2"]
    assert inheritor.status is VERIFIED and TEMPLATE_OF in inheritor.verification
    db.set_relationship_status(inheritor.id, ACTIVE, approved_by="human")  # a person approved it
    key = rels["w1"].verification[TEMPLATE_KEY]
    # week 3 is audited and its verifiers disagree
    be2 = FakeBackend({"propose": by_deadline, "verify": [verdict("invalid")]})
    rep = await run_discovery(db, settings(template_audit_share=1.0, candidate_groups_per_run=1), be2)
    assert rep.template_audited == 1 and rep.template_disagreed == 1 and rep.rejected == 1
    assert rep.suspended_by_audit == [inheritor.id]
    tpl = db.get_verdict_template(key)
    assert tpl["conflict"] is True and AUDIT_NOTE in tpl["data"]["conflicts"][0]["note"]
    rels = rels_by_event(db)
    assert rels["w3"].verification[TEMPLATE_AUDIT]["agreed"] is False
    held = rels["w2"]
    assert held.status is SUSPENDED and held.verification[TEMPLATE_SUSPENDED]["key"] == key
    assert held.verification["status_notes"][-1]["by"] == AUTOMATION
    assert held.verification["status_notes"][-1]["note"].startswith(AUDIT_NOTE)
    assert template_suspended(held)
    assert rels["w1"].status is VERIFIED  # the template's source verified for itself: untouched
    # no further reuse: week 4 is verified for real although no audit picks it
    be3 = FakeBackend({"propose": by_deadline, "verify": [verdict("invalid")]})
    rep3 = await run_discovery(db, settings(), be3)
    assert len(verify_calls(be3)) == 1 and rep3.template_reused == 0 and rep3.rejected == 1
    # a real verification that disagrees with a template already in conflict adds no second
    # conflict, and the template keeps the verdict and the disagreement it holds
    assert rels_by_event(db)["w4"].verification[TEMPLATE_AUDIT] | {"at": None} == {
        "key": key, "audit": False, "template_verdict": "valid", "template_relationship": rels["w1"].id,
        "verdict": "invalid", "agreed": False, "at": None}
    tpl = db.get_verdict_template(key)
    assert len(tpl["data"]["conflicts"]) == 1 and tpl["verdict"] == "valid" and tpl["relationship_id"] == rels["w1"].id
    assert template_counters(db)["disagreed"] == 1 and rep3.template_disagreed == 0


def _inheritor(db, rid: str, key: str, status=VERIFIED) -> Relationship:
    a, b = week1()
    db.upsert_markets([a, b])
    rel = ladder(a, b)
    rel = replace(rel, id=rid, status=status, verification={TEMPLATE_OF: {"key": key, "relationship_id": "src"}})
    db.save_relationship(rel)
    return db.get_relationship(rid)


def test_suspend_template_inheritors_leaves_others_and_a_persons_decision_alone(db):
    _inheritor(db, "r1", "k1")
    _inheritor(db, "r2", "k1", status=ACTIVE)
    _inheritor(db, "r3", "k2")
    _inheritor(db, "r4", "k1", status=REJECTED)
    assert suspend_template_inheritors(db, "k1", f"{AUDIT_NOTE}: test") == ["r1", "r2"]
    assert db.get_relationship("r3").status is VERIFIED and db.get_relationship("r4").status is REJECTED
    db.set_relationship_status("r1", REJECTED, note="a person rejected it")
    assert suspend_template_inheritors(db, "k1", f"{AUDIT_NOTE}: again") == []
    assert db.get_relationship("r1").status is REJECTED
    assert not template_suspended(db.get_relationship("r1"))


async def test_a_template_key_failure_is_never_fatal(db, monkeypatch, caplog):
    import apab.discovery.pipeline as pipeline_mod

    def broken(*args, **kwargs):
        raise RuntimeError("bug")

    monkeypatch.setattr(pipeline_mod, "template_key", broken)
    series(db, ("w1", "w2"))
    be = FakeBackend({"propose": by_deadline, "verify": [verdict()] * 4})
    rep = await run_discovery(db, settings(), be)
    assert rep.verified == 2 and len(verify_calls(be)) == 4 and rep.template_reused == 0
    assert db.verdict_template_stats()["total"] == 0 and "no template key" in caplog.text


# ------------------------------------------------------------------------------ units and wordings in the key


def _close_above(cid: str, value: str, event: str = "px") -> Market:
    return Market(condition_id=cid, question=f"Will XYZ close above {value} on November 30?", yes_token_id=f"{cid}y",
                  no_token_id=f"{cid}n", event_id=event, event_title="XYZ close",
                  description=f"Resolves Yes if the XYZ/USD Binance close on November 30, 2026 is above {value}.",
                  end_date="2026-11-30T23:59:00Z", created_at="2026-11-01T10:00:00Z")


def test_the_order_between_units_is_in_the_key():
    """60¢ -> $0.50 (valid) and 40¢ -> $0.50 (invalid) rank each unit on its own; the
    cross-unit rank (cents as dollars, percent as a fraction) tells them apart. All members have one
    wording here, so it is the cross-unit rank alone that does."""
    a60, a40, b50 = _close_above("a60", "60¢"), _close_above("a40", "40¢"), _close_above("b50", "$0.50")
    good = ladder(a60, b50, constraints=("A -> B",), aliases=("A", "B"))
    bad = ladder(a40, b50, constraints=("A -> B",), aliases=("A", "B"))
    assert key(good, [a60, a40, b50]) != key(bad, [a60, a40, b50])
    c70 = _close_above("c70", "70¢")  # same cross-unit order as 60¢ -> $0.50: one key
    assert key(ladder(c70, b50, constraints=("A -> B",), aliases=("A", "B")), [c70, a40, b50]) == \
        key(good, [a60, a40, b50])
    d95, d105, n100 = (_close_above(c, v) for c, v in (("d95", "$95,000"), ("d105", "$105,000"), ("n100", "100,000")))
    assert key(ladder(d105, n100), [d95, d105, n100]) != key(ladder(d95, n100), [d95, d105, n100])


def _share(cid: str, who: str, pct: int) -> Market:
    return Market(condition_id=cid, question=f"Will {who} win more than {pct}% of the vote in the runoff?",
                  yes_token_id=f"{cid}y", no_token_id=f"{cid}n", event_id="runoff", event_title="Runoff",
                  description=f"Resolves Yes if {who} receives more than {pct}% of the valid votes in the runoff.",
                  end_date="2026-11-30T23:59:00Z", created_at="2026-11-01T10:00:00Z")


def test_members_worded_differently_keep_their_exact_values():
    """at_most_one(Alice > 60%, Bob > 45%) is valid (shares sum to at most 100),
    at_most_one(Alice > 60%, Bob > 30%) is not; their values have the same order. Members that
    are not one template keep their exact values; a ladder of one wording still shares its key."""
    a60, b45, b30 = _share("a60", "Alice", 60), _share("b45", "Bob", 45), _share("b30", "Bob", 30)
    ms = [a60, b45, b30]
    good = ladder(a60, b45, constraints=("at_most_one(A, B)",), aliases=("A", "B"))
    bad = ladder(a60, b30, constraints=("at_most_one(A, B)",), aliases=("A", "B"))
    assert key(good, ms) != key(bad, ms)
    b55, b65, b40 = _share("b55", "Bob", 55), _share("b65", "Bob", 65), _share("b40", "Bob", 40)
    ms = [b30, b40, b45, b55, b65]
    assert key(ladder(b45, b30, constraints=("A -> B",), aliases=("A", "B")), ms) == \
        key(ladder(b65, b55, constraints=("A -> B",), aliases=("A", "B")), ms)  # one wording: order only
