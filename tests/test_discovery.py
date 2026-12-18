"""Tests for discovery prompts, the LLM pipeline (FakeBackend) and the catalog sync."""

import json
import re
from pathlib import Path

import httpx
import pytest

from apab.config import Settings
from apab.discovery.catalog import sync_catalog
from apab.discovery.llm import FakeBackend, LLMError, UsageLimitReached, schema_errors
from apab.discovery.pipeline import (
    check_relationship,
    llm_relationship_id,
    relationship_risk_notes,
    run_discovery,
)
from apab.discovery.prompts import (
    PROPOSAL_SCHEMA,
    PROPOSER_SYSTEM,
    VERDICT_SCHEMA,
    VERIFIER_SYSTEM,
    build_proposer_prompt,
    build_verifier_prompt,
    market_refs,
)
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.polymarket.gamma import GammaClient
from apab.polymarket.http import ApiError
from apab.storage.db import Database

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "disc.db")
    yield d
    d.close()


def settings(**kw):
    s = Settings()
    s.discovery.cross_event_groups = True  # these tests cover the "most similar events" groups (off by default)
    # Pre-protocol pipeline behaviour these tests assert: verifiers run right after proposing
    # (discovery.verify_mode now defaults to "on_demand").
    s.discovery.verify_mode = "inline"
    # ...and every proposal verified by its own verifier calls (discovery.template_reuse would reuse
    # the verdict of an identical earlier relationship instead).
    s.discovery.template_reuse = False
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def mk(cid, question, event="btc", **kw):
    kw.setdefault("end_date", "2026-12-31T00:00:00Z")
    kw.setdefault("description", f"This market resolves YES if {question.lower()} Otherwise NO.")
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, event_title=f"Event {event}", **kw)


def add(db, event_id, title, markets, **kw):
    kw.setdefault("liquidity", 5000.0)
    db.upsert_events([Event(event_id, event_id, title,
                            market_condition_ids=tuple(m.condition_id for m in markets), **kw)])
    db.upsert_markets(markets)


@pytest.fixture
def ladder(db):
    """One cumulative non-negRisk event with a 150k and a 120k threshold market."""
    add(db, "btc", "Bitcoin thresholds", [
        mk("c150", "Will Bitcoin reach 150k by Dec 31?"),
        mk("c120", "Will Bitcoin reach 120k by Dec 31?"),
    ], cumulative_markets=True)
    return db


def refs_in(prompt):
    """{keyword: ref} parsed from a proposer prompt, e.g. {"150k": "M1", "120k": "M2"}."""
    out = {}
    for ref, question in re.findall(r"### (M\d+)\nquestion: (.*)", prompt):
        for word in ("150k", "120k", "200k", "cut", "hike"):
            if word in question:
                out[word] = ref
    return out


def ladder_proposal(constraints=None, confidence="high", extra_markets=()):
    def respond(system, prompt, schema):
        r = refs_in(prompt)
        markets = [{"ref": r["150k"], "alias": "HI"}, {"ref": r["120k"], "alias": "LO"}, *extra_markets]
        return {"relationships": [{
            "title": "150k implies 120k", "markets": markets,
            "constraints": constraints if constraints is not None else ["HI -> LO"],
            "reasoning": "Reaching 150k means passing 120k first.", "edge_cases": ["same source"],
            "risks": ["oracle"], "confidence": confidence,
        }], "notes": ""}
    return respond


def verdict(v="valid", confidence="high"):
    return {"verdict": v, "counterexample": "" if v == "valid" else "a world", "issues": [],
            "suggested_constraints": [], "confidence": confidence, "failure_category": "none" if v == "valid" else "other"}


def llm_rows(db):
    return [dict(r) for r in db.conn.execute("SELECT * FROM llm_calls ORDER BY id")]


# ====================================================================== prompts


def _walk_objects(schema, path="$"):
    if isinstance(schema, dict):
        if schema.get("type") == "object":
            yield path, schema
        for k, v in schema.items():
            yield from _walk_objects(v, f"{path}.{k}")
    elif isinstance(schema, list):
        for i, v in enumerate(schema):
            yield from _walk_objects(v, f"{path}[{i}]")


@pytest.mark.parametrize("schema", [PROPOSAL_SCHEMA, VERDICT_SCHEMA])
def test_schemas_are_strict(schema):
    objects = list(_walk_objects(schema))
    assert objects
    for path, obj in objects:
        assert obj.get("additionalProperties") is False, path
        assert sorted(obj["required"]) == sorted(obj["properties"]), path


def test_schemas_accept_and_reject():
    good = ladder_proposal()(None, "### M1\nquestion: 150k?\n### M2\nquestion: 120k?", None)
    assert schema_errors(good, PROPOSAL_SCHEMA) == []
    bad = json.loads(json.dumps(good))
    bad["relationships"][0]["confidence"] = "certain"
    bad["relationships"][0]["extra"] = 1
    assert len(schema_errors(bad, PROPOSAL_SCHEMA)) == 2
    assert schema_errors(verdict(), VERDICT_SCHEMA) == []
    assert schema_errors({**verdict(), "verdict": "maybe"}, VERDICT_SCHEMA)


def test_system_prompts_teach_dsl_and_caution():
    for text in ("exactly_one", "at_most_one", "->", "<->", "implies"):
        assert text in PROPOSER_SYSTEM and text in VERIFIER_SYSTEM
    for text in ("GUARANTEED", "50-50", "Other", "ties", "resolution sources", "empty"):
        assert text in PROPOSER_SYSTEM
    assert "counterexample" in VERIFIER_SYSTEM and '"valid" ONLY' in VERIFIER_SYSTEM


def test_proposer_prompt_has_refs_and_full_rules():
    long_rules = "Rule sentence. " * 2000 + "THE-VERY-END"
    ms = [mk("a", "Will A happen?", description=long_rules, group_item_title="Alpha",
             resolution_source="https://src.example"),
          mk("b", "Will B happen?", event="other", neg_risk=True, neg_risk_augmented=True, is_other=True)]
    ev = Event("btc", "btc", "Bitcoin thresholds", description="Event-level rules", cumulative_markets=True,
               market_condition_ids=("a", "x", "y"))
    prompt = build_proposer_prompt(ms, {"btc": ev})
    assert long_rules in prompt  # never truncated
    assert list(market_refs(ms)) == ["M1", "M2"] and market_refs(ms)["M2"] is ms[1]
    assert "### M1\nquestion: Will A happen?" in prompt and "### M2" in prompt
    assert "group item title: Alpha" in prompt and "https://src.example" in prompt
    assert "end date: 2026-12-31" in prompt and "cumulative" in prompt and "Event-level rules" in prompt
    assert "only 1 of this event's 3 markets" in prompt
    assert "catch-all 'Other'" in prompt and "50-50" in prompt


def test_verifier_prompt_uses_aliases_and_constraints():
    ms = {"a": mk("a", "Will A happen?"), "b": mk("b", "Will B happen?")}
    rel = Relationship("r", RelationshipKind.INTRA_EVENT, "A implies B",
                       [RelationshipMarket("AA", "a"), RelationshipMarket("BB", "b"),
                        RelationshipMarket("CC", "zz")], ["AA -> BB"], reasoning="SECRET REASONING")
    prompt = build_verifier_prompt(rel, ms)
    assert "AA -> BB" in prompt and "### AA" in prompt and "### BB" in prompt
    assert "not in the catalog" in prompt
    assert "SECRET REASONING" not in prompt
    assert ms["a"].description in prompt


# ====================================================================== deterministic checks


def _rel(constraints, markets=(("HI", "c150"), ("LO", "c120"))):
    return Relationship("r", RelationshipKind.INTRA_EVENT, "t", [RelationshipMarket(a, c) for a, c in markets],
                        list(constraints))


@pytest.fixture
def mkts():
    return {"c150": mk("c150", "150k?"), "c120": mk("c120", "120k?"), "cx": mk("cx", "x?", closed=True),
            "cp": mk("cp", "p?", is_placeholder=True)}


def test_check_relationship_ok(mkts):
    assert check_relationship(_rel(["HI -> LO"]), mkts, Settings()) == []


@pytest.mark.parametrize(
    ("constraints", "markets", "needle"),
    [
        (["HI ->"], None, "invalid constraints"),
        (["HI -> NOPE"], None, "undeclared"),
        ([], None, "at least one constraint"),
        (["HI or not HI"], None, "unconstrained"),
        (["HI"], None, "force"),
        (["HI and not HI"], None, "state space"),
        (["HI -> LO"], (("HI", "c150"), ("LO", "unknown")), "does not map"),
        (["HI -> LO"], (("HI", "c150"), ("LO", "c150")), "same market"),
        (["HI -> LO"], (("HI", "c150"), ("LO", "cx")), "closed"),
        (["HI -> LO"], (("HI", "c150"), ("LO", "cp")), "tradeable"),
        (["HI -> LO"], (("HI", "c150"), ("and", "c120")), "reserved"),
        (["HI -> HI"], (("HI", "c150"),), "two markets"),
    ],
)
def test_check_relationship_problems(mkts, constraints, markets, needle):
    rel = _rel(constraints, markets) if markets else _rel(constraints)
    problems = check_relationship(rel, mkts, Settings())
    assert problems and any(needle in p for p in problems), problems


def test_check_relationship_too_many_states(mkts):
    many = {f"c{i}": mk(f"c{i}", f"q{i}?") for i in range(12)}
    rel = _rel(["at_least_one(" + ", ".join(f"A{i}" for i in range(12)) + ")"],
               [(f"A{i}", f"c{i}") for i in range(12)])
    s = Settings()
    s.strategy.max_states = 100
    assert any("more than 100" in p for p in check_relationship(rel, many, s))


def test_risk_notes(mkts):
    mkts["c120"].end_date = "2027-06-30T00:00:00Z"
    mkts["c120"].resolution_source = "a"
    mkts["c150"].resolution_source = "b"
    mkts["c120"].event_id = "other"
    notes = " ".join(relationship_risk_notes(_rel(["HI -> LO"]), mkts))
    assert "end dates differ by 181 days" in notes and "different resolution sources" in notes
    assert "50-50" in notes and "different events" in notes


def test_llm_relationship_id_is_alias_independent():
    a = llm_relationship_id({"A": "c1", "B": "c2"}, ["A -> B", "at_most_one(A,B)"])
    b = llm_relationship_id({"X": "c1", "Y": "c2"}, ["at_most_one(X, Y)", "X->Y"])
    c = llm_relationship_id({"X": "c1", "Y": "c2"}, ["Y -> X"])
    assert a == b != c and a.startswith("llm-") and len(a) == 20


# ====================================================================== pipeline


async def test_valid_proposal_is_verified(ladder):
    be = FakeBackend({"propose": ladder_proposal(), "verify": [verdict(), verdict()]})
    rep = await run_discovery(ladder, settings(), be)
    assert (rep.groups_examined, rep.proposed, rep.verified, rep.activated, rep.rejected) == (1, 1, 1, 0, 0)
    assert rep.llm_calls == 3 and rep.errors == []
    # the only group is in the top tier (top_groups 300): the top proposer, purpose "propose:top"
    assert [c["purpose"] for c in be.calls] == ["propose:top", "verify", "verify"]
    assert be.calls[0]["model"] == "claude-sonnet-5-5" and be.calls[0]["effort"] == "high"
    assert be.calls[0]["schema"] is PROPOSAL_SCHEMA and be.calls[1]["schema"] is VERDICT_SCHEMA
    (rel,) = ladder.list_relationships()
    assert rel.id == rep.relationship_ids[0]
    assert rel.status is RelationshipStatus.VERIFIED and rel.approved_by is None
    assert rel.kind is RelationshipKind.INTRA_EVENT and rel.source == "llm:claude-sonnet-5-5"
    assert {m.alias: m.condition_id for m in rel.markets} == {"HI": "c150", "LO": "c120"}
    assert len(rel.verification["verdicts"]) == 2 and rel.verification["checks"]["problems"] == []
    assert "oracle" in rel.risks
    rows = llm_rows(ladder)
    assert [r["purpose"] for r in rows] == ["propose:top", "verify", "verify"] and all(r["ok"] for r in rows)
    assert ladder.list_relationships() and all(ladder.was_seen(k) for k in [rel.verification["group_key"]])


async def test_auto_all_activates(ladder):
    be = FakeBackend({"propose": ladder_proposal(), "verify": [verdict(), verdict()]})
    rep = await run_discovery(ladder, settings(approval_mode="auto_all"), be)
    assert rep.activated == 1 and rep.verified == 1
    (rel,) = ladder.list_relationships()
    assert rel.status is RelationshipStatus.ACTIVE and rel.approved_by == "auto:auto_all" and rel.approved_at


async def test_auto_negrisk_does_not_activate_llm_relationships(ladder):
    be = FakeBackend({"propose": ladder_proposal(), "verify": [verdict(), verdict()]})
    await run_discovery(ladder, settings(approval_mode="auto_negrisk"), be)
    assert ladder.list_relationships()[0].status is RelationshipStatus.VERIFIED


@pytest.mark.parametrize(("verdicts", "n_verify"), [
    ([verdict(), verdict("invalid")], 2),
    ([verdict("uncertain"), verdict()], 1),  # first dissent stops further verifier calls
    ([verdict("valid", confidence="low"), verdict()], 1),
])
async def test_dissenting_verifier_rejects(ladder, verdicts, n_verify):
    be = FakeBackend({"propose": ladder_proposal(), "verify": verdicts})
    rep = await run_discovery(ladder, settings(), be)
    assert rep.rejected == 1 and rep.verified == 0
    assert [c["purpose"] for c in be.calls].count("verify") == n_verify
    (rel,) = ladder.list_relationships()
    assert rel.status is RelationshipStatus.REJECTED
    assert len(rel.verification["verdicts"]) == n_verify


@pytest.mark.parametrize(("proposal", "needle"), [
    (ladder_proposal(constraints=["HI -> (LO"]), "invalid constraints"),
    (ladder_proposal(extra_markets=[{"ref": "M9", "alias": "GHOST"}]), "unknown market ref 'M9'"),
    (ladder_proposal(constraints=["HI or not HI"]), "unconstrained"),
    (ladder_proposal(confidence="low"), "confidence is low"),
])
async def test_deterministic_rejection_without_verifiers(ladder, proposal, needle):
    be = FakeBackend({"propose": proposal})
    rep = await run_discovery(ladder, settings(), be)
    assert rep.rejected == 1 and rep.llm_calls == 1
    assert [c["purpose"] for c in be.calls] == ["propose:top"]
    (rel,) = ladder.list_relationships()
    assert rel.status is RelationshipStatus.REJECTED
    assert any(needle in p for p in rel.verification["checks"]["problems"])


async def test_unknown_ref_relationship_is_cross_event_and_saved(ladder):
    be = FakeBackend({"propose": ladder_proposal(extra_markets=[{"ref": "M9", "alias": "GHOST"}])})
    await run_discovery(ladder, settings(), be)
    (rel,) = ladder.list_relationships()
    assert rel.kind is RelationshipKind.CROSS_EVENT
    assert any(m.alias == "GHOST" and m.condition_id == "" for m in rel.markets)


async def test_cross_event_kind(db):
    add(db, "btc", "Bitcoin 150k in 2026", [mk("c150", "Will Bitcoin reach 150k in 2026?", event="btc"),
                                           mk("c200", "Will Bitcoin reach 200k in 2026?", event="btc")])
    add(db, "btc2", "Bitcoin 120k in 2026", [mk("c120", "Will Bitcoin reach 120k in 2026?", event="btc2"),
                                            mk("c100", "Will Bitcoin reach 100k in 2026?", event="btc2")])

    def respond(system, prompt, schema):
        r = refs_in(prompt)
        if "150k" not in r or "120k" not in r:
            return {"relationships": [], "notes": "nothing"}
        return ladder_proposal()(system, prompt, schema)

    be = FakeBackend({"propose": respond, "verify": [verdict()] * 10})
    rep = await run_discovery(db, settings(), be)
    kinds = {r.kind for r in db.list_relationships()}
    assert RelationshipKind.CROSS_EVENT in kinds and rep.verified >= 1


async def test_duplicates_are_skipped(ladder):
    be = FakeBackend({"propose": ladder_proposal(), "verify": [verdict(), verdict()]})
    await run_discovery(ladder, settings(), be)
    ladder.conn.execute("DELETE FROM discovery_seen")
    be2 = FakeBackend({"propose": ladder_proposal()})
    rep = await run_discovery(ladder, settings(), be2)
    assert rep.duplicates == 1 and rep.proposed == 0 and rep.llm_calls == 1
    assert len(ladder.list_relationships()) == 1


async def test_usage_limit_on_proposer_stops_run(ladder):
    add(ladder, "fed", "Fed", [mk("f1", "Will the Fed cut?", event="fed"),
                               mk("f2", "Will the Fed hike?", event="fed")])
    be = FakeBackend({"propose": [UsageLimitReached("hit your weekly limit")]})
    rep = await run_discovery(ladder, settings(), be)
    assert rep.usage_limit_reached and rep.llm_calls == 1 and rep.groups_examined == 1
    assert any("usage limit" in e for e in rep.errors)
    rows = llm_rows(ladder)
    assert len(rows) == 1 and rows[0]["ok"] == 0 and "UsageLimitReached" in rows[0]["error"]
    assert ladder.conn.execute("SELECT COUNT(*) FROM discovery_seen").fetchone()[0] == 0


async def test_usage_limit_during_verification_saves_nothing(ladder):
    be = FakeBackend({"propose": ladder_proposal(), "verify": [verdict(), UsageLimitReached("limit")]})
    rep = await run_discovery(ladder, settings(), be)
    assert rep.usage_limit_reached and rep.llm_calls == 3 and rep.proposed == 0
    assert ladder.list_relationships() == []
    assert ladder.conn.execute("SELECT COUNT(*) FROM discovery_seen").fetchone()[0] == 0
    assert [r["ok"] for r in llm_rows(ladder)] == [1, 1, 0]


async def test_llm_error_on_one_group_continues(ladder):
    add(ladder, "fed", "Fed", [mk("f1", "Will the Fed cut?", event="fed"),
                               mk("f2", "Will the Fed hike?", event="fed")])
    be = FakeBackend({"propose": [LLMError("boom"), {"relationships": [], "notes": "none"}]})
    rep = await run_discovery(ladder, settings(), be)
    assert rep.groups_examined == 2 and rep.llm_calls == 2 and not rep.usage_limit_reached
    assert len(rep.errors) == 1 and "boom" in rep.errors[0]
    assert [r["ok"] for r in llm_rows(ladder)] == [0, 1]
    assert ladder.conn.execute("SELECT COUNT(*) FROM discovery_seen").fetchone()[0] == 1


async def test_verifier_error_leaves_group_unseen(ladder):
    be = FakeBackend({"propose": ladder_proposal(), "verify": [LLMError("transient")]})
    rep = await run_discovery(ladder, settings(), be)
    assert rep.proposed == 0 and ladder.list_relationships() == []
    assert any("transient" in e for e in rep.errors)
    assert ladder.conn.execute("SELECT COUNT(*) FROM discovery_seen").fetchone()[0] == 0


async def test_call_budget(ladder):
    add(ladder, "fed", "Fed", [mk("f1", "Will the Fed cut?", event="fed"),
                               mk("f2", "Will the Fed hike?", event="fed")])
    be = FakeBackend({"propose": [{"relationships": [], "notes": ""}] * 5})
    rep = await run_discovery(ladder, settings(max_llm_calls_per_run=3), be)
    # a group needs room for 1 proposer + 2 verifier calls: after one group only 2 of 3 calls are left
    assert rep.groups_examined == 1 and rep.llm_calls == 1 and rep.budget_exhausted
    rep = await run_discovery(ladder, settings(max_llm_calls_per_run=0), FakeBackend())
    assert rep.groups_examined == 0 and rep.llm_calls == 0 and rep.budget_exhausted


async def test_budget_exhausted_mid_verification(ladder):
    two = ladder_proposal()
    be = FakeBackend({
        "propose": lambda s, p, sc: {**two(s, p, sc), "relationships": two(s, p, sc)["relationships"] + [
            {**two(s, p, sc)["relationships"][0], "constraints": ["at_most_one(HI, LO) or (HI -> LO)", "HI -> LO"]}
        ]},
        "verify": [verdict()] * 10,
    })
    rep = await run_discovery(ladder, settings(max_llm_calls_per_run=4), be)
    assert rep.llm_calls == 4 and rep.verified == 1 and rep.budget_exhausted
    assert len(ladder.list_relationships()) == 1
    assert ladder.conn.execute("SELECT COUNT(*) FROM discovery_seen").fetchone()[0] == 0


async def test_max_groups_and_seen(ladder):
    be = FakeBackend({"propose": [{"relationships": [], "notes": ""}] * 3})
    rep = await run_discovery(ladder, settings(), be, max_groups=0)
    assert rep.groups_examined == 0 and be.calls == []
    await run_discovery(ladder, settings(), be)
    rep = await run_discovery(ladder, settings(), be)  # group already seen
    assert rep.groups_examined == 0 and len(be.calls) == 1


async def test_cost_and_tokens_are_recorded(ladder):
    class CostlyBackend(FakeBackend):
        async def complete_json(self, **kw):
            res = await super().complete_json(**kw)
            res.input_tokens, res.output_tokens, res.cost_usd = 1000, 200, 0.5
            return res

    be = CostlyBackend({"propose": {"relationships": [], "notes": ""}})
    await run_discovery(ladder, settings(), be)
    (row,) = llm_rows(ladder)
    assert (row["backend"], row["input_tokens"], row["output_tokens"], row["cost_usd"]) == ("fake", 1000, 200, 0.5)


# ====================================================================== catalog sync


def raw_market(cid, n, *, closed=False, outcomes='["Yes", "No"]', neg_risk=False, **kw):
    return {
        "id": f"m{n}", "question": f"Question {n}?", "conditionId": cid, "outcomes": outcomes,
        "clobTokenIds": json.dumps([str(10**20 + 2 * n), str(10**20 + 2 * n + 1)]),
        "active": True, "closed": closed, "enableOrderBook": True, "acceptingOrders": True,
        "negRisk": neg_risk, "description": f"Rules {n}", **kw,
    }


def raw_event(eid, markets, **kw):
    return {"id": eid, "slug": f"s{eid}", "title": f"Event {eid}", "markets": markets, "liquidity": "1000", **kw}


class FakeGamma:
    def __init__(self, events, fail_after=None):
        self.events = events
        self.fail_after = fail_after
        self.closed_generators = 0
        self.calls = []

    async def iter_events(self, *, closed=False, limit=100, **filters):
        self.calls.append({"closed": closed, "limit": limit, **filters})
        try:
            for i, e in enumerate(self.events):
                if self.fail_after is not None and i >= self.fail_after:
                    raise ApiError(503, "unavailable", "https://gamma/events/keyset")
                yield e
        finally:
            self.closed_generators += 1


def catalog_events():
    return [
        raw_event("1", [raw_market("0xa", 1), raw_market("0xb", 2),
                        raw_market("0xbad", 3, outcomes='["A", "B", "C"]')]),
        raw_event("2", [raw_market("0xc", 4, neg_risk=True), raw_market("0xd", 5, neg_risk=True)], negRisk=True),
        {"slug": "no-id", "markets": []},
        "not-an-object",
    ]


async def test_sync_catalog_full(db):
    gamma = FakeGamma(catalog_events())
    stats = await sync_catalog(db, gamma, batch_events=1)
    assert gamma.calls == [{"closed": False, "limit": 100}]
    assert (stats.events, stats.markets, stats.skipped_markets, stats.neg_risk_events) == (2, 4, 1, 1)
    assert stats.skipped_events == 2 and stats.complete and stats.errors == []
    assert {m.condition_id for m in db.list_markets(active_only=False)} == {"0xa", "0xb", "0xc", "0xd"}
    assert db.get_event("2").neg_risk and db.get_market("0xa").description == "Rules 1"


async def test_full_sync_closes_unlisted_markets(db):
    await sync_catalog(db, FakeGamma(catalog_events()))
    events = catalog_events()
    events[0]["markets"] = [raw_market("0xa", 1)]  # 0xb disappeared from event 1
    del events[1]  # event 2 is gone entirely
    stats = await sync_catalog(db, FakeGamma(events))
    assert stats.retired_markets == 3 and stats.retired_events == 1
    assert db.get_market("0xb").closed and db.get_market("0xc").closed and db.get_market("0xd").closed
    assert not db.get_market("0xa").closed
    assert db.get_event("2").closed and not db.get_event("1").closed
    assert [m.condition_id for m in db.list_markets()] == ["0xa"]


async def test_partial_sync_never_retires(db):
    await sync_catalog(db, FakeGamma(catalog_events()))
    gamma = FakeGamma([raw_event("1", [raw_market("0xa", 1)])] + catalog_events())
    stats = await sync_catalog(db, gamma, max_events=1)
    assert stats.events == 1 and not stats.complete and stats.retired_markets == 0
    assert gamma.closed_generators == 1  # the paginator was closed when we stopped early
    assert not db.get_market("0xc").closed


async def test_sync_error_keeps_progress_and_retires_nothing(db):
    await sync_catalog(db, FakeGamma(catalog_events()))
    events = [raw_event("9", [raw_market("0xz", 9)])] + catalog_events()
    stats = await sync_catalog(db, FakeGamma(events, fail_after=1))
    assert not stats.complete and stats.errors and "503" in stats.errors[0]
    assert db.get_market("0xz") is not None
    assert not db.get_market("0xc").closed and stats.retired_markets == 0


async def test_empty_listing_retires_nothing(db):
    await sync_catalog(db, FakeGamma(catalog_events()))
    stats = await sync_catalog(db, FakeGamma([]))
    assert stats.retired_markets == 0 and stats.errors
    assert not db.get_market("0xa").closed


async def test_sync_with_real_gamma_client_and_mock_transport(db):
    pages = {None: "gamma_keyset_page1.json", "MTAy": "gamma_keyset_page2.json", "MTA0": "gamma_keyset_page3.json"}
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/events/keyset"
        seen.append(dict(request.url.params))
        cursor = request.url.params.get("after_cursor")
        return httpx.Response(200, content=(FIXTURES / pages[cursor]).read_bytes())

    gamma = GammaClient("https://gamma.test", max_rps=1000, transport=httpx.MockTransport(handler))
    try:
        stats = await sync_catalog(db, gamma)
    finally:
        await gamma.aclose()
    assert stats.complete and stats.events == 5
    assert all(p["closed"] == "false" for p in seen) and len(seen) == 3
    assert {e.event_id for e in db.list_events(active_only=False)} == {"101", "102", "103", "104", "105"}
