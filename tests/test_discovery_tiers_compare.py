"""compare_proposers: the bulk proposer's recall on top-tier groups the top proposer analysed.
Offline: FakeBackend only."""

import re

import pytest

from apab.config import Settings
from apab.discovery.compare import compare_proposers, top_reply
from apab.discovery.llm import FakeBackend, LLMError, UsageLimitReached, estimate_cost
from apab.discovery.pipeline import DAY_CAP, RUN_CAP, run_discovery
from apab.discovery.prompts import PROPOSAL_SCHEMA
from apab.models import Event, Market
from apab.storage.db import Database

HAIKU = "claude-haiku-5-5"


@pytest.fixture
def db(tmp_path):
    d = Database(tmp_path / "compare.db")
    yield d
    d.close()


def settings(**kw):
    s = Settings()
    # Pre-protocol pipeline behaviour these tests assert: verifiers run right after proposing
    # (discovery.verify_mode now defaults to "on_demand").
    s.discovery.verify_mode = "inline"
    # ...and every proposal verified by its own verifier calls (discovery.template_reuse would reuse
    # the verdict of an identical earlier relationship instead).
    s.discovery.template_reuse = False
    # ...and one bulk-tier proposer call per group (discovery.proposer_runs defaults to 4).
    s.discovery.proposer_runs = 1
    s.discovery.min_event_liquidity_usd = 1e15  # intra-event groups only
    s.discovery.top_groups = 1
    for k, v in kw.items():
        setattr(s.discovery, k, v)
    return s


def add(db, event_id, asset, levels, liquidity):
    markets = [Market(condition_id=f"{event_id}{i}", question=f"Will {asset} reach {lv}k by Dec 31?",
                      yes_token_id=f"{event_id}{i}y", no_token_id=f"{event_id}{i}n", event_id=event_id,
                      event_title=asset, end_date="2026-12-31T00:00:00Z",
                      description=f"Resolves YES if {asset} trades at {lv}k or more.")
               for i, lv in enumerate(levels)]
    db.upsert_events([Event(event_id, event_id, f"{asset} thresholds", liquidity=liquidity,
                            market_condition_ids=tuple(m.condition_id for m in markets))])
    db.upsert_markets(markets)


@pytest.fixture
def catalog(db):
    add(db, "a", "Bitcoin", (150, 120, 100), 1e7)  # top tier (top_groups 1)
    add(db, "b", "Ethereum", (15, 12), 1e3)  # bulk tier
    return db


def proposing(*pairs):
    """A proposer reply: one implication per (higher ref index, lower ref index, aliases) over M1..Mn."""
    def respond(system, prompt, schema):
        refs = re.findall(r"### (M\d+)\n", prompt)
        rels = []
        for hi, lo, (a, b) in pairs:
            if max(hi, lo) < len(refs):
                rels.append({"title": f"{a} implies {b}", "markets": [{"ref": refs[hi], "alias": a},
                                                                      {"ref": refs[lo], "alias": b}],
                             "constraints": [f"{a} -> {b}"], "reasoning": "nested", "edge_cases": [], "risks": [],
                             "confidence": "high"})
        return {"relationships": rels, "notes": ""}
    return respond


def verdict():
    return {"verdict": "valid", "counterexample": "", "issues": [], "suggested_constraints": [], "confidence": "high",
            "failure_category": "none"}


def snapshot(db):
    tables = {t: [tuple(r) for r in db.conn.execute(f"SELECT * FROM {t} ORDER BY 1")]
              for t in ("relationships", "relationship_markets", "discovery_seen", "kv")}
    return tables, db.conn.execute("SELECT COUNT(*) FROM llm_calls").fetchone()[0]


async def analysed(db):
    """Group "a" analysed by the top proposer (A: M1 -> M2, B: M2 -> M3), "b" by the bulk one."""
    top = FakeBackend({"propose:top": proposing((0, 1, ("HI", "MID")), (1, 2, ("MID", "LO"))),
                       "propose:bulk": proposing(), "verify": [verdict()] * 4})
    rep = await run_discovery(db, settings(), top)
    assert rep.verified == 2 and rep.groups_by_tier == {"top": 1, "bulk": 1}
    return top


async def test_compare_reports_what_both_and_each_proposer_found(catalog):
    top = await analysed(catalog)
    before, calls = snapshot(catalog)
    # B again under other aliases, plus C (M1 -> M3) that the top proposer did not propose
    bulk = FakeBackend({"compare": proposing((1, 2, ("X", "Y")), (0, 2, ("P", "Q")))}, usage={"compare": (20_000, 2_000)})
    out = await compare_proposers(catalog, settings(), bulk, groups=20)
    (call,) = bulk.calls
    assert (call["purpose"], call["model"], call["effort"]) == ("compare:bulk", HAIKU, "medium")
    assert call["schema"] is PROPOSAL_SCHEMA and call["prompt"] == top.calls[0]["prompt"]  # the same task
    assert (out["groups_eligible"], out["groups_compared"], out["llm_calls"], out["stopped"]) == (1, 1, 1, "")
    (g,) = out["groups"]
    assert g["rank"] == 1 and g["error"] is None and g["bulk_model"] == HAIKU and g["top_model"] == "claude-sonnet-5-5"
    assert [i["title"] for i in g["both"]] == ["MID implies LO"] and g["both"][0]["status"] == "verified"
    assert [i["title"] for i in g["only_top"]] == ["HI implies MID"]
    assert [(i["title"], i["markets"]) for i in g["only_bulk"]] == [("P implies Q", {"P": "a0", "Q": "a2"})]
    assert out["totals"] == {"top": 2, "bulk": 2, "both": 1, "only_top": 1, "only_bulk": 1, "top_verified": 2,
                             "top_verified_found": 1}
    assert out["recall"] == 0.5 and out["recall_verified"] == 0.5
    assert out["cost_usd"] == pytest.approx(estimate_cost(HAIKU, 20_000, 2_000))
    # proposals only: nothing saved or changed but the llm_calls row of the bulk call
    after, calls_after = snapshot(catalog)
    assert after == before and calls_after == calls + 1
    row = dict(catalog.conn.execute("SELECT * FROM llm_calls ORDER BY id DESC LIMIT 1").fetchone())
    assert (row["purpose"], row["model"], row["ok"]) == ("compare:bulk", HAIKU, 1)
    assert row["api_cost_usd"] == pytest.approx(out["cost_usd"])


async def test_only_top_tier_groups_the_top_proposer_analysed_are_compared(catalog):
    await analysed(catalog)
    assert top_reply(catalog, "nope") is None
    bulk = FakeBackend({"compare": proposing()})
    # "b" is in the top tier now, but the bulk proposer analysed it: nothing to compare it with
    out = await compare_proposers(catalog, settings(top_groups=2), bulk, groups=5)
    assert out["groups_eligible"] == 1 and out["groups_compared"] == 1 and len(bulk.calls) == 1
    assert out["groups"][0]["only_top"] and not out["groups"][0]["both"] and out["recall"] == 0.0
    out = await compare_proposers(catalog, settings(top_groups=0), bulk, groups=5)
    assert out["groups_eligible"] == 0 and out["groups"] == [] and out["recall"] is None
    out = await compare_proposers(catalog, settings(), bulk, groups=0)
    assert out["groups_compared"] == 0 and len(bulk.calls) == 1


async def test_compare_respects_the_cost_caps_and_the_call_budget(catalog):
    await analysed(catalog)
    catalog.conn.execute("DELETE FROM llm_calls")  # no bulk call on record: estimated at the fallback
    bulk = FakeBackend({"compare": proposing()})
    out = await compare_proposers(catalog, settings(max_cost_usd_per_run=0.001), bulk)  # ~0.009 USD on Haiku
    assert out["stopped"] == RUN_CAP and out["groups_compared"] == 0 and bulk.calls == []
    assert "max_cost_usd_per_run 0.00 USD" in out["errors"][0]
    catalog.record_llm_call("claude_cli", "claude-opus-5-5", "verify", api_cost_usd=25.0)
    out = await compare_proposers(catalog, settings(), bulk)
    assert out["stopped"] == DAY_CAP and bulk.calls == [] and out["day_cost_usd"] == pytest.approx(25.0)
    out = await compare_proposers(catalog, settings(max_cost_usd_per_day=0.0, max_llm_calls_per_run=0), bulk)
    assert out["stopped"] == "max_llm_calls_per_run" and bulk.calls == []


async def test_compare_failures(catalog):
    await analysed(catalog)
    bad = {"relationships": [{"title": "no markets"}], "notes": ""}
    out = await compare_proposers(catalog, settings(), FakeBackend({"compare": [bad]}))
    (g,) = out["groups"]
    assert out["groups_compared"] == 0 and "does not match schema" in g["error"] and out["stopped"] == ""
    assert out["totals"]["top"] == 0 and out["recall"] is None  # a failed group counts for nothing
    out = await compare_proposers(catalog, settings(), FakeBackend({"compare": [UsageLimitReached("weekly")]}))
    assert out["stopped"] == "usage_limit" and out["groups"] == []
    out = await compare_proposers(catalog, settings(), FakeBackend({"compare": [LLMError("boom")]}))
    assert "boom" in out["groups"][0]["error"]
    failed = catalog.conn.execute("SELECT ok, api_cost_usd FROM llm_calls WHERE purpose = 'compare:bulk'").fetchall()
    assert [tuple(r) for r in failed] == [(0, 0.0)] * 3
