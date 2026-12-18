"""Discovery protocol, proposer side: prompt notes (and the current time in the user message),
proposer runs per group (union, dedupe, incomplete runs, call budget and cost estimate), the
"created:" line, on-demand verification mode (saved PROPOSED, no verifier calls; rules changes
send a relationship back to PROPOSED) and compare_proposers with runs. Offline: FakeBackend only."""

from __future__ import annotations

import json
import re
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone

import pytest

from apab.config import PROMPT_NOTES, Settings
from apab.discovery.candidates import TIER_BULK, TIER_TOP
from apab.discovery.compare import compare_proposers
from apab.discovery.llm import FakeBackend, LLMError, UsageLimitReached, estimate_cost
from apab.discovery.pipeline import (
    AUTOMATION,
    FALLBACK_PROPOSER_TOKENS,
    FALLBACK_VERIFIER_TOKENS,
    NEGRISK_EVENT_MARKETS,
    PROPOSER_MODEL,
    PROPOSER_RUN,
    PROPOSER_RUNS,
    PROPOSER_TIER,
    RULES_FINGERPRINTS,
    RUN_CAP,
    TOP_REPLY_KV,
    estimate_group_cost,
    fallback_group_cost,
    run_discovery,
)
from apab.discovery.prompts import (
    NOTES,
    PROPOSER_SYSTEM,
    VERIFIER_SYSTEM,
    build_proposer_prompt,
    build_verifier_prompt,
    current_time_line,
    format_market,
    prompt_time,
    proposer_system,
    verifier_system,
)
from apab.models import Event, Market, Relationship, RelationshipKind, RelationshipMarket, RelationshipStatus
from apab.storage.db import Database

SONNET, HAIKU, OPUS = "claude-sonnet-5-5", "claude-haiku-5-5", "claude-opus-5-5"
PROPOSED, VERIFIED, REJECTED = RelationshipStatus.PROPOSED, RelationshipStatus.VERIFIED, RelationshipStatus.REJECTED
TIME_LINE = re.compile(r"^Current time: \d{4}-\d{2}-\d{2} \d{2}:\d{2} UTC\n\n")


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "runs.db")
    yield d
    d.close()


def settings(**kw) -> Settings:
    s = Settings()
    s.discovery.min_event_liquidity_usd = 1e15  # intra-event groups only
    s.discovery.template_reuse = False  # every proposal gets its own verifier calls (inline tests)
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def mk(cid, question, event, **kw):
    kw.setdefault("end_date", "2026-12-31T00:00:00Z")
    kw.setdefault("description", f"This market resolves YES if {question.lower()} Otherwise NO.")
    return Market(condition_id=cid, question=question, yes_token_id=f"{cid}y", no_token_id=f"{cid}n",
                  event_id=event, event_title=f"Event {event}", **kw)


def add(db, event_id, asset, levels, liquidity):
    markets = [mk(f"{event_id}{i}", f"Will {asset} reach {lv}k by Dec 31?", event_id) for i, lv in enumerate(levels)]
    db.upsert_events([Event(event_id, event_id, f"{asset} thresholds", liquidity=liquidity,
                            market_condition_ids=tuple(m.condition_id for m in markets))])
    db.upsert_markets(markets)
    return markets


@pytest.fixture
def one(db):
    add(db, "a", "Bitcoin", (150, 120, 100), 1e6)
    return db


def refs(prompt):
    return re.findall(r"### (M\d+)\n", prompt)


def chain(*pairs, notes=""):
    """A proposer reply: one implication per (higher ref index, lower ref index, aliases)."""
    def respond(system, prompt, schema):
        m = refs(prompt)
        return {"relationships": [{
            "title": f"{a} implies {b}", "markets": [{"ref": m[hi], "alias": a}, {"ref": m[lo], "alias": b}],
            "constraints": [f"{a} -> {b}"], "reasoning": "nested", "edge_cases": [], "risks": [],
            "confidence": "high"} for hi, lo, (a, b) in pairs], "notes": notes}
    return respond


def replies(*fns):
    """Proposer replies consumed in order (one per call)."""
    queue = list(fns)

    def respond(system, prompt, schema):
        fn = queue.pop(0)
        if isinstance(fn, Exception):
            raise fn
        return fn(system, prompt, schema)
    return respond


def verdict(v="valid"):
    return {"verdict": v, "counterexample": "" if v == "valid" else "a world", "issues": [],
            "suggested_constraints": [], "confidence": "high", "failure_category": "none" if v == "valid" else "other"}


def calls(be, purpose):
    return [c for c in be.calls if c["purpose"] == purpose]


def seen_summary(db, key=None):
    rows = db.conn.execute("SELECT key, result FROM discovery_seen").fetchall()
    if key is not None:
        rows = [r for r in rows if r["key"] == key]
    (row,) = rows
    return json.loads(row["result"])


# ====================================================================== prompt notes


def test_no_notes_gives_the_plain_system_texts():
    assert proposer_system([]) == PROPOSER_SYSTEM and verifier_system(()) == VERIFIER_SYSTEM


@pytest.mark.parametrize("note", PROMPT_NOTES)
def test_each_note_appears_only_when_configured(note):
    others = [n for n in PROMPT_NOTES if n != note]
    with_it, without = proposer_system([note]), proposer_system(others)
    assert NOTES[note][0] in with_it and NOTES[note][0] not in without
    assert with_it.startswith(PROPOSER_SYSTEM)
    v_with, v_without = verifier_system([note]), verifier_system(others)
    assert NOTES[note][1] in v_with and NOTES[note][1] not in v_without and v_with.startswith(VERIFIER_SYSTEM)


def test_notes_are_in_a_fixed_order_and_unknown_names_raise():
    assert proposer_system(["shared_5050", "live_now"]) == proposer_system(["live_now", "shared_5050"])
    with pytest.raises(ValueError):
        proposer_system(["live_now", "typo"])


def test_note_texts_name_what_they_are_about():
    assert "created at different times" in NOTES["live_now"][0] and "risks" in NOTES["live_now"][0]
    assert "not a counterexample" in NOTES["live_now"][1] and "issues" in NOTES["live_now"][1]
    assert "exactly_one" in NOTES["outcome_sets"][0] and "at_most_one" in NOTES["outcome_sets"][0]
    assert "same trigger" in NOTES["shared_5050"][0] and "only one of them" in NOTES["shared_5050"][0]
    for proposer, verifier in NOTES.values():  # the system text never carries a time
        assert not re.search(r"\d{4}-\d{2}-\d{2}", proposer + verifier)


def test_the_time_goes_first_into_the_user_message():
    ms = [mk("x1", "Will Bitcoin reach 150k by Dec 31?", "a"), mk("x2", "Will Bitcoin reach 120k by Dec 31?", "a")]
    now = datetime(2026, 11, 8, 21, 30, 59, tzinfo=UTC)
    assert build_proposer_prompt(ms, now=now).startswith("Current time: 2026-11-08 21:30 UTC\n\nFind relationships")
    assert not build_proposer_prompt(ms).startswith("Current time")
    rel = Relationship("r", RelationshipKind.INTRA_EVENT, "t", [RelationshipMarket("HI", "x1"),
                                                                RelationshipMarket("LO", "x2")], ["HI -> LO"])
    by_cid = {m.condition_id: m for m in ms}
    assert build_verifier_prompt(rel, by_cid, now=now).startswith("Current time: 2026-11-08 21:30 UTC\n\nConstraints")
    assert not build_verifier_prompt(rel, by_cid).startswith("Current time")
    assert current_time_line(datetime(2026, 11, 8, 23, 5, tzinfo=timezone(timedelta(hours=2)))) == \
        "Current time: 2026-11-08 21:05 UTC"
    assert current_time_line(datetime(2026, 11, 8, 23, 5)) == "Current time: 2026-11-08 23:05 UTC"  # naive = UTC
    assert prompt_time(["outcome_sets"], now) is None and prompt_time(["live_now"], now) == now
    assert prompt_time(["live_now"]) is not None


def test_format_market_shows_when_the_market_was_created():
    m = mk("x1", "Will Bitcoin reach 150k by Dec 31?", "a")
    assert "\ncreated: unknown\n" in format_market("M1", m)
    assert "\ncreated: 2026-11-01T10:00:00Z\n" in format_market("M1", replace(m, created_at="2026-11-01T10:00:00Z"))


async def test_a_run_uses_the_configured_notes_for_proposer_and_verifiers(one):
    be = FakeBackend({"propose": chain((0, 1, ("HI", "LO"))), "verify": [verdict(), verdict()]})
    await run_discovery(one, settings(verify_mode="inline", prompt_notes=["live_now", "outcome_sets"],
                                      verifier_notes=["shared_5050"]), be)
    (p,) = calls(be, "propose:top")
    assert p["system"] == proposer_system(["live_now", "outcome_sets"]) and TIME_LINE.match(p["prompt"])
    for v in calls(be, "verify"):
        assert v["system"] == verifier_system(["shared_5050"]) and not v["prompt"].startswith("Current time")


async def test_without_notes_the_prompts_are_the_plain_ones(one):
    be = FakeBackend({"propose": chain((0, 1, ("HI", "LO"))), "verify": [verdict(), verdict()]})
    await run_discovery(one, settings(verify_mode="inline", prompt_notes=[], verifier_notes=[]), be)
    assert {c["system"] for c in calls(be, "propose:top")} == {PROPOSER_SYSTEM}
    assert {c["system"] for c in calls(be, "verify")} == {VERIFIER_SYSTEM}
    assert not any(c["prompt"].startswith("Current time") for c in be.calls)


async def test_default_notes_put_live_now_into_both_prompts(one):
    be = FakeBackend({"propose": chain((0, 1, ("HI", "LO"))), "verify": [verdict(), verdict()]})
    await run_discovery(one, settings(verify_mode="inline"), be)
    assert all(NOTES["live_now"][0] in c["system"] for c in calls(be, "propose:top"))
    assert all(NOTES["live_now"][1] in c["system"] and TIME_LINE.match(c["prompt"]) for c in calls(be, "verify"))


# ====================================================================== proposer runs


async def test_bulk_runs_are_unioned_and_deduplicated(one):
    # run 1: HI -> MID; run 2: the same relationship under other aliases, plus MID -> LO
    be = FakeBackend({"propose": replies(chain((0, 1, ("HI", "MID")), notes="first"),
                                         chain((0, 1, ("X", "Y")), (1, 2, ("MID", "LO")), notes="second"))})
    rep = await run_discovery(one, settings(top_groups=0, proposer_runs=2, verify_mode="on_demand"), be)
    bulk = calls(be, "propose:bulk")
    assert len(bulk) == 2 and bulk[0]["prompt"] == bulk[1]["prompt"] and bulk[0]["system"] == bulk[1]["system"]
    assert rep.proposer_runs == 2 and rep.proposed == 2 and rep.pending == 2 and rep.duplicates == 0
    rels = {r.title: r for r in one.list_relationships()}
    assert set(rels) == {"HI implies MID", "MID implies LO"}  # the first proposal of a relationship is kept
    assert (rels["HI implies MID"].verification[PROPOSER_RUN], rels["MID implies LO"].verification[PROPOSER_RUN]) == (1, 2)
    assert {r.verification[PROPOSER_RUNS] for r in rels.values()} == {2}
    assert {r.verification[PROPOSER_TIER] for r in rels.values()} == {TIER_BULK}
    summary = seen_summary(one)
    assert summary["runs"] == 2 and summary["run_proposals"] == [1, 2] and summary["proposals"] == 2
    assert summary["notes"] == "first | second" and sorted(summary["ids"]) == sorted(r.id for r in rels.values())
    assert summary[PROPOSER_MODEL] == HAIKU


async def test_top_tier_runs_follow_top_proposer_runs(one):
    be = FakeBackend({"propose": replies(chain((0, 1, ("HI", "MID"))), chain((1, 2, ("MID", "LO"))),
                                         chain((0, 1, ("A", "B"))))})
    await run_discovery(one, settings(top_groups=5, top_proposer_runs=3, proposer_runs=1, verify_mode="on_demand"), be)
    assert len(calls(be, "propose:top")) == 3 and not calls(be, "propose:bulk")
    (key,) = [r["key"] for r in one.conn.execute("SELECT key FROM discovery_seen")]
    top = json.loads(one.get_kv(TOP_REPLY_KV + key))
    assert len(top["ids"]) == 2 and top["model"] == SONNET  # compare.py: the top reply ids are the union


async def test_a_failed_run_keeps_the_others_but_leaves_the_group_unseen(one):
    be = FakeBackend({"propose": replies(chain((0, 1, ("HI", "MID"))), LLMError("boom"))})
    rep = await run_discovery(one, settings(top_groups=0, proposer_runs=2, verify_mode="on_demand"), be)
    assert rep.proposed == 1 and any("proposer failed (run 2 of 2): boom" in e for e in rep.errors)
    assert one.conn.execute("SELECT COUNT(*) FROM discovery_seen").fetchone()[0] == 0
    # the next run asks again; the relationship saved already is a duplicate there
    be2 = FakeBackend({"propose": chain((0, 1, ("HI", "MID")), (1, 2, ("MID", "LO")))})
    rep2 = await run_discovery(one, settings(top_groups=0, proposer_runs=2, verify_mode="on_demand"), be2)
    assert len(calls(be2, "propose:bulk")) == 2 and rep2.duplicates == 1 and rep2.proposed == 1
    assert seen_summary(one)["run_proposals"] == [2, 2]


async def test_every_run_failing_saves_nothing(one):
    be = FakeBackend({"propose": replies(LLMError("a"), LLMError("b"))})
    rep = await run_discovery(one, settings(top_groups=0, proposer_runs=2), be)
    assert rep.proposed == 0 and rep.proposer_runs == 0 and len(rep.errors) == 2
    assert one.conn.execute("SELECT COUNT(*) FROM discovery_seen").fetchone()[0] == 0


async def test_a_usage_limit_in_a_later_run_stops_the_run_without_processing(one):
    be = FakeBackend({"propose": replies(chain((0, 1, ("HI", "MID"))), UsageLimitReached("limit"))})
    rep = await run_discovery(one, settings(top_groups=0, proposer_runs=2), be)
    assert rep.usage_limit_reached and rep.proposed == 0
    assert one.conn.execute("SELECT COUNT(*) FROM discovery_seen").fetchone()[0] == 0


async def test_the_call_budget_counts_every_run_and_inline_verifiers_only(one):
    s = settings(top_groups=0, proposer_runs=2, max_llm_calls_per_run=3, verify_mode="inline")
    be = FakeBackend({"propose": chain((0, 1, ("HI", "MID")))})
    rep = await run_discovery(one, s, be)
    assert be.calls == [] and rep.budget_exhausted and "4 calls needed, 3 left" in rep.errors[-1]
    be2 = FakeBackend({"propose": chain((0, 1, ("HI", "MID")))})
    rep2 = await run_discovery(one, settings(top_groups=0, proposer_runs=2, max_llm_calls_per_run=2,
                                             verify_mode="on_demand"), be2)
    assert len(be2.calls) == 2 and rep2.pending == 1 and not rep2.budget_exhausted


def test_group_cost_estimates_count_runs_and_only_inline_verifiers(db):
    s = settings()
    one_run = fallback_group_cost(s, TIER_BULK)
    proposer = estimate_cost(HAIKU, *FALLBACK_PROPOSER_TOKENS)
    verifiers = 2 * 2 * estimate_cost(OPUS, *FALLBACK_VERIFIER_TOKENS)
    assert one_run == pytest.approx(proposer + verifiers)
    assert fallback_group_cost(s, TIER_BULK, runs=2) == pytest.approx(2 * proposer + verifiers)
    assert fallback_group_cost(s, TIER_BULK, runs=2, verify=False) == pytest.approx(2 * proposer)
    assert estimate_group_cost(db, s, TIER_BULK, runs=3, verify=False) == pytest.approx(3 * proposer)
    # recorded: a group of two runs (0.1 + 0.1) followed by two verifier calls (0.5 + 0.5)
    for purpose, usd in [("propose:bulk", 0.1), ("propose:bulk", 0.1), ("verify", 0.5), ("verify", 0.5)]:
        db.record_llm_call("fake", HAIKU, purpose, ok=True, api_cost_usd=usd)
    assert estimate_group_cost(db, s, TIER_BULK, runs=2) == pytest.approx(1.2)  # the group's cost
    assert estimate_group_cost(db, s, TIER_BULK, runs=2, verify=False) == pytest.approx(0.2)
    assert estimate_group_cost(db, s, TIER_BULK) == pytest.approx(0.6)  # one run per group: as before


async def test_the_cost_cap_check_before_a_group_counts_its_runs(one):
    proposer = estimate_cost(HAIKU, *FALLBACK_PROPOSER_TOKENS)
    cap = 1.5 * proposer  # one run fits, two do not
    be = FakeBackend({"propose": chain((0, 1, ("HI", "MID")))})
    rep = await run_discovery(one, settings(top_groups=0, proposer_runs=2, verify_mode="on_demand",
                                            max_cost_usd_per_run=cap), be)
    assert be.calls == [] and rep.cost_cap == RUN_CAP
    be1 = FakeBackend({"propose": chain((0, 1, ("HI", "MID")))})
    rep1 = await run_discovery(one, settings(top_groups=0, proposer_runs=1, verify_mode="on_demand",
                                             max_cost_usd_per_run=cap), be1)
    assert len(be1.calls) == 1 and rep1.pending == 1


# ====================================================================== on-demand verification mode


async def test_on_demand_saves_proposed_without_verifier_calls(one):
    be = FakeBackend({"propose": chain((0, 1, ("HI", "MID")))})
    rep = await run_discovery(one, settings(top_groups=5, top_proposer_runs=1), be)  # default verify_mode
    assert Settings().discovery.verify_mode == "on_demand"
    assert not calls(be, "verify") and rep.pending == 1 and rep.proposed == 1 and rep.verified == 0
    (rel,) = one.list_relationships()
    assert rel.status is PROPOSED and rel.approved_by is None
    v = rel.verification
    assert v["checks"]["problems"] == [] and v["checks"]["risk_notes"]
    assert set(v[RULES_FINGERPRINTS]) == {"a0", "a1"} and NEGRISK_EVENT_MARKETS in v
    assert (v[PROPOSER_TIER], v[PROPOSER_MODEL]) == (TIER_TOP, SONNET) and "verdicts" not in v
    assert rel.risks  # the risk notes


async def test_on_demand_still_rejects_check_problems(one):
    def backwards(system, prompt, schema):
        out = chain((0, 1, ("HI", "LO")))(system, prompt, schema)
        out["relationships"][0]["confidence"] = "low"
        return out

    be = FakeBackend({"propose": backwards})
    rep = await run_discovery(one, settings(top_groups=5), be)
    (rel,) = one.list_relationships()
    assert rel.status is REJECTED and rep.rejected == 1 and rep.pending == 0
    assert "proposer confidence is low" in rel.verification["checks"]["problems"]


async def test_on_demand_rules_change_sends_a_verified_relationship_back_to_proposed(one):
    be = FakeBackend({"propose": chain((0, 1, ("HI", "MID"))), "verify": [verdict(), verdict()]})
    await run_discovery(one, settings(top_groups=5, verify_mode="inline"), be)
    (rel,) = one.list_relationships()
    assert rel.status is VERIFIED
    created = rel.created_at
    m = one.get_market("a0")
    one.upsert_markets([replace(m, description=m.description + " Binance only.")])
    be2 = FakeBackend({"propose": chain((0, 1, ("HI", "MID")))})
    rep = await run_discovery(one, settings(top_groups=5), be2)
    assert rep.rules_changed == [rel.id] and rep.reverified == 1 and rep.pending == 1 and not calls(be2, "verify")
    again = one.get_relationship(rel.id)
    assert again.status is PROPOSED and again.created_at == created and "verdicts" not in again.verification
    notes = again.verification["status_notes"]
    assert notes[0]["status"] == "suspended" and notes[-1]["status"] == "proposed"
    assert notes[-1]["by"] == AUTOMATION and "verified on demand" in notes[-1]["note"]
    assert again.verification[RULES_FINGERPRINTS]["a0"] != rel.verification[RULES_FINGERPRINTS]["a0"]


async def test_on_demand_never_touches_a_persons_hold(one):
    be = FakeBackend({"propose": chain((0, 1, ("HI", "MID")))})
    await run_discovery(one, settings(top_groups=5), be)
    (rel,) = one.list_relationships()
    one.set_relationship_status(rel.id, RelationshipStatus.SUSPENDED, note="a person looks at it")
    one.conn.execute("DELETE FROM discovery_seen")
    rep = await run_discovery(one, settings(top_groups=5), FakeBackend({"propose": chain((0, 1, ("HI", "MID")))}))
    assert rep.duplicates == 1 and one.get_relationship(rel.id).status is RelationshipStatus.SUSPENDED


# ====================================================================== compare with runs


async def test_compare_unions_the_bulk_runs(one):
    be = FakeBackend({"propose": chain((0, 1, ("HI", "MID")), (1, 2, ("MID", "LO")))})
    await run_discovery(one, settings(top_groups=1, verify_mode="on_demand"), be)
    bulk = FakeBackend({"compare": replies(chain((0, 1, ("X", "Y"))), chain((1, 2, ("P", "Q")), (0, 2, ("R", "S"))))})
    out = await compare_proposers(one, settings(top_groups=1, proposer_runs=2), bulk, groups=5)
    assert len(bulk.calls) == 2 and out["llm_calls"] == 2 and bulk.calls[0]["prompt"] == bulk.calls[1]["prompt"]
    assert bulk.calls[0]["system"] == proposer_system(Settings().discovery.prompt_notes)
    (g,) = out["groups"]
    assert len(g["both"]) == 2 and not g["only_top"] and len(g["only_bulk"]) == 1


async def test_compare_does_not_count_a_group_with_a_failed_run(one):
    be = FakeBackend({"propose": chain((0, 1, ("HI", "MID")))})
    await run_discovery(one, settings(top_groups=1, verify_mode="on_demand"), be)
    bulk = FakeBackend({"compare": replies(chain((0, 1, ("X", "Y"))), LLMError("down"))})
    out = await compare_proposers(one, settings(top_groups=1, proposer_runs=2), bulk, groups=5)
    (g,) = out["groups"]
    assert "run 2 of 2" in g["error"] and out["groups_compared"] == 0


async def test_union_processes_the_most_confident_copy_whatever_the_run_order(one):
    """Run 1 proposes a relationship with confidence "low", run 2 the same one with
    "high": the confident copy is processed (PROPOSED, not REJECTED for low confidence), with the
    risks of both copies merged."""
    def conf(level, risk):
        def respond(system, prompt, schema):
            out = chain((0, 1, ("HI", "MID")))(system, prompt, schema)
            out["relationships"][0].update(confidence=level, risks=[risk])
            return out
        return respond
    for order in (("low", "high"), ("high", "low")):
        for r in one.list_relationships():
            one.conn.execute("DELETE FROM relationships WHERE id = ?", (r.id,))
        one.clear_seen()
        be = FakeBackend({"propose": replies(*(conf(level, f"risk {level}") for level in order))})
        await run_discovery(one, settings(top_groups=0, proposer_runs=2, verify_mode="on_demand"), be)
        (rel,) = one.list_relationships()
        assert rel.status is RelationshipStatus.PROPOSED, order
        assert rel.verification[PROPOSER_RUN] == order.index("high") + 1
        assert "proposer confidence is low" not in rel.verification["checks"]["problems"]
        assert {"risk low", "risk high"} <= set(rel.risks)
